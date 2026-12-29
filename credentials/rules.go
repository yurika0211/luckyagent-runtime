package credentials

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"time"
)

// Action is assembled only by trusted execution code. Parameters are hashed
// before storage. Session is an in-memory incarnation, never a chat identifier.
type Action struct {
	generation                                                         string
	Principal, Session, Operation, Credential, Scope, Caller, Template string
	Parameters                                                         map[string]any
	Plugin                                                             *PluginGrant
}
type Rule struct {
	ID         string `json:"id"`
	Credential string `json:"credential_id"`
	Operation  string `json:"operation"`
	Caller     string `json:"caller"`
	Scope      string `json:"scope"`
	Until      int64  `json:"expires_at"`
}

func (s *Store) action(ctx context.Context, tx *sql.Tx, a Action) (string, string, string, error) {
	if a.Principal == "" || a.Session == "" || a.Caller == "" || a.Operation == "" || a.Scope == "" {
		return "", "", "", ErrRestricted
	}
	rev := ""
	if a.Plugin != nil {
		if a.Plugin.revision == "" || a.Plugin.Scope != a.Scope {
			return "", "", "", ErrRestricted
		}
		id, r, _, err := s.binding(ctx, tx, *a.Plugin)
		if err != nil {
			return "", "", "", ErrRestricted
		}
		a.Credential = id
		rev = r
	}
	var stamp string
	if tx.QueryRowContext(ctx, `SELECT updated_at FROM credentials c WHERE id=? AND scope=? AND (aad_version=1 OR EXISTS (SELECT 1 FROM credential_recipes r WHERE r.id=c.id AND r.state='active'))`, a.Credential, a.Scope).Scan(&stamp) != nil {
		return "", "", "", ErrRestricted
	}
	if a.generation != "" && a.generation != stamp {
		return "", "", "", ErrRestricted
	}
	session := a.Session
	a.Session = ""
	b, err := json.Marshal([]any{a, rev, stamp})
	if err != nil {
		return "", "", "", ErrRestricted
	}
	digest := sha256.Sum256(b)
	return hex.EncodeToString(digest[:]), session, a.Credential, nil
}

// RuleDecision only skips a prompt for an exact match. All tool checks remain.
func (s *Store) RuleDecision(ctx context.Context, a Action) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	hash, session, id, err := s.action(ctx, tx, a)
	if err != nil {
		return false, err
	}
	var found bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM credential_rules WHERE fingerprint=? AND (session='' OR (session=? AND expires>unixepoch())))`, hash, session).Scan(&found)
	if err != nil || !found {
		return false, err
	}
	if err = audit(ctx, tx, id, "rule_used"); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
func (s *Store) Remember(ctx context.Context, a Action, decision string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	hash, session, id, err := s.action(ctx, tx, a)
	if err != nil {
		return err
	}
	var until int64
	switch decision {
	case "allow_session":
		until = time.Now().Add(time.Hour).Unix()
	case "allow_always":
		session = ""
	default:
		return ErrRestricted
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO credential_rules(rule_id,id,fingerprint,session,expires,operation,caller,scope) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(fingerprint,session) DO UPDATE SET expires=excluded.expires`, rand.Text(), id, hash, session, until, a.Operation, a.Caller, a.Scope); err != nil {
		return err
	}
	if err = audit(ctx, tx, id, decision); err != nil {
		return err
	}
	return tx.Commit()
}
func (s *Store) Rules(ctx context.Context) ([]Rule, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT rule_id,id,operation,caller,scope,expires FROM credential_rules WHERE expires=0 OR expires>unixepoch() ORDER BY rule_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	rules := []Rule{}
	for rows.Next() {
		var r Rule
		if err = rows.Scan(&r.ID, &r.Credential, &r.Operation, &r.Caller, &r.Scope, &r.Until); err != nil {
			return nil, err
		}
		rules = append(rules, r)
	}
	return rules, rows.Err()
}
func (s *Store) RevokeRule(ctx context.Context, rule string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var id string
	if tx.QueryRowContext(ctx, "DELETE FROM credential_rules WHERE rule_id=? RETURNING id", rule).Scan(&id) != nil {
		return ErrRestricted
	}
	if err = audit(ctx, tx, id, "rule_revoked"); err != nil {
		return err
	}
	return tx.Commit()
}

// PinAction binds an outstanding approval to a specific credential version.
func (s *Store) PinAction(ctx context.Context, a Action) (Action, error) {
	if a.Plugin != nil {
		return a, nil
	}
	if err := s.db.QueryRowContext(ctx, "SELECT updated_at FROM credentials WHERE id=? AND scope=?", a.Credential, a.Scope).Scan(&a.generation); err != nil {
		return Action{}, ErrRestricted
	}
	return a, nil
}
