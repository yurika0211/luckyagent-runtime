package credentials

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"time"
)

// PluginGrant is built from a digest-verified, enabled installation by the
// host. It contains no secret and cannot specify a URL, headers or arguments.
type PluginGrant struct {
	revision   string
	Name       string `json:"name"`
	Version    string `json:"version"`
	Digest     string `json:"digest"`
	Installed  string `json:"installed_at"`
	Scope      string `json:"scope"`
	Service    string `json:"service"`
	Purpose    string `json:"purpose"`
	Field      string `json:"field"`
	Permission string `json:"permission"`
}

func (g PluginGrant) matches(e envelope) bool {
	r := e.Recipe
	if g.Name == "" || g.Version == "" || g.Digest == "" || g.Installed == "" || g.Scope != r.Scope || g.Service != r.Service || g.Purpose != r.Purpose || g.Permission != "http.read_status" {
		return false
	}
	return g.Field == "access_token" && r.Auth == "bearer" || g.Field == "api_key" && r.Auth == "api_key"
}

// BindPlugin is a management operation. An existing grant must be explicitly
// revoked before rebinding. Rotation updates the generation in the same tx.
func (s *Store) BindPlugin(ctx context.Context, g PluginGrant, id string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	e, err := s.loadManaged(ctx, tx, id)
	if err != nil || e.State != "active" || !g.matches(e) {
		return ErrRestricted
	}
	b, _ := json.Marshal(g)
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return ErrRestricted
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO plugin_credentials(plugin,id,grant_json,revision,stamp)
 SELECT ?,?,?,?,updated_at FROM credentials WHERE id=? AND scope=? AND aad_version=2`, g.Name, id, string(b), hex.EncodeToString(nonce[:]), id, g.Scope)
	if err != nil {
		return ErrRestricted
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrRestricted
	}
	if err = audit(ctx, tx, id, "plugin_bound"); err != nil {
		return err
	}
	return tx.Commit()
}
func (s *Store) UnbindPlugin(ctx context.Context, plugin string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var id string
	if err = tx.QueryRowContext(ctx, "DELETE FROM plugin_credentials WHERE plugin=? RETURNING id", plugin).Scan(&id); err != nil {
		return ErrRestricted
	}
	if err = audit(ctx, tx, id, "plugin_unbound"); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) binding(ctx context.Context, db reader, g PluginGrant) (id, rev string, r Recipe, err error) {
	b, _ := json.Marshal(g)
	var profile string
	err = db.QueryRowContext(ctx, `SELECT c.id,p.revision,r.profile FROM plugin_credentials p JOIN credentials c ON p.id=c.id AND p.stamp=c.updated_at JOIN credential_recipes r ON r.id=c.id
 WHERE p.plugin=? AND p.grant_json=? AND c.aad_version=2 AND c.scope=? AND r.state IN ('active','backoff')`, g.Name, string(b), g.Scope).Scan(&id, &rev, &profile)
	if err != nil || (g.revision != "" && rev != g.revision) || json.Unmarshal([]byte(profile), &r) != nil || !r.valid() || !g.matches(envelope{Recipe: r}) {
		err = ErrRestricted
	}
	return
}
func (s *Store) PluginBound(ctx context.Context, g PluginGrant) bool {
	_, _, _, err := s.binding(ctx, s.db, g)
	return err == nil
}

// PinPlugin fixes the binding before the host asks for per-call approval.
// A revoke followed by rebind cannot inherit the pending approval.
func (s *Store) PinPlugin(ctx context.Context, g PluginGrant) (PluginGrant, error) {
	_, rev, _, err := s.binding(ctx, s.db, g)
	if err != nil {
		return PluginGrant{}, ErrRestricted
	}
	g.revision = rev
	return g, nil
}
func (g PluginGrant) SameInstallation(other PluginGrant) bool {
	g.revision = ""
	other.revision = ""
	return g == other
}

// PluginStatus performs exactly the confirmed recipe and returns only a
// success bit. Do not expose upstream errors, headers, status text or bodies.
func (s *Store) PluginStatus(ctx context.Context, g PluginGrant, verify func() bool) (bool, error) {
	if g.revision == "" {
		return false, ErrRestricted
	}
	return s.pluginStatus(ctx, g, verify, restrictedTransport())
}
func (s *Store) pluginStatus(parent context.Context, g PluginGrant, verify func() bool, transport http.RoundTripper) (bool, error) {
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	if verify == nil || !verify() {
		return false, ErrRestricted
	}
	id, rev, r, err := s.binding(ctx, s.db, g)
	if err != nil {
		return false, ErrRestricted
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, "https://"+r.Host+r.Path, nil)
	if err != nil {
		return false, ErrRestricted
	}
	check := func(tx *sql.Tx) error {
		ref, generation, current, err := s.binding(ctx, tx, g)
		if err != nil || ref != id || generation != rev || current != r || !verify() {
			return ErrRestricted
		}
		return nil
	}
	client := &http.Client{}
	var success bool
	err = s.withHTTP(ctx, id, req, client, r.Auth, g.Scope, transport, func(secret []byte) error {
		// Linearize the final dispatch authorization with binding revocation.
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return ErrRestricted
		}
		defer tx.Rollback()
		if check(tx) != nil || ctx.Err() != nil {
			return ErrRestricted
		}
		if err = audit(ctx, tx, id, "plugin_status"); err != nil {
			return ErrRestricted
		}
		if err = tx.Commit(); err != nil {
			return ErrRestricted
		}
		if r.Auth == "bearer" {
			req.Header.Set("Authorization", "Bearer "+string(secret))
		} else {
			req.Header.Set("X-API-Key", string(secret))
		}
		resp, err := client.Do(req)
		if err != nil {
			return ErrRestricted
		}
		resp.Body.Close()
		success = resp.StatusCode >= 200 && resp.StatusCode < 300
		return nil
	}, check)
	if err != nil {
		return false, ErrRestricted
	}
	return success, nil
}
