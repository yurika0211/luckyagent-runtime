package credentials

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const managedVersion = 2
const effectiveState = "CASE WHEN state='active' AND expires!=0 AND expires<=unixepoch() THEN 'expired' ELSE state END"

// PutConfirmed is the masked user input boundary. Ordinary kinds retain the
// legacy storage format and never opt in to cross-session disclosure.
func (s *Store) PutConfirmed(ctx context.Context, id, kind, scope string, b []byte) error {
	ctx = context.WithValue(ensureContext(ctx), createOnly{}, true)
	if strings.TrimSpace(kind) == NetEaseMailKind {
		normalized, err := NormalizeScope(scope)
		if err != nil || normalized != NetEaseMailScope {
			return ErrProfile
		}
		return s.ImportNetEaseMail(ctx, id, b)
	}
	if strings.TrimSpace(kind) == tencentMapAuth {
		normalized, err := NormalizeScope(scope)
		if err != nil || normalized != TencentMapScope {
			return ErrProfile
		}
		return s.ImportTencentMapKey(ctx, id, b)
	}
	if strings.TrimSpace(kind) != "managed_http" {
		return s.PutBytes(ctx, id, kind, scope, b)
	}
	var input struct {
		Recipe Recipe `json:"recipe"`
	}
	scope, err := NormalizeScope(scope)
	if err != nil || json.Unmarshal(b, &input) != nil || input.Recipe.Scope != scope {
		return ErrProfile
	}
	return s.ImportHTTP(ctx, id, b)
}

var ErrProfile = errors.New("invalid credential profile")
var ErrRestricted = errors.New("credential operation not permitted")
var ErrReauthorize = errors.New("credential requires reauthorization")
var ErrRevoked = errors.New("credential revoked")
var ErrRetry = errors.New("credential refresh temporarily unavailable")

// Recipe contains only fields explicitly declared public by the operator.
// No free-form URLs, query values, arbitrary headers or body templates.
type Recipe struct {
	Alias   string `json:"alias"`
	Service string `json:"service"`
	Purpose string `json:"purpose"`
	Host    string `json:"host"`
	Path    string `json:"path"`
	Method  string `json:"method"`
	Auth    string `json:"auth_type"`
	Scope   string `json:"scope"`
}
type OAuthGrant struct {
	Revocation string    `json:"revocation_endpoint,omitempty"`
	Provider   string    `json:"provider"`
	Issuer     string    `json:"issuer"`
	Endpoint   string    `json:"token_endpoint"`
	ClientID   string    `json:"client_id"`
	Scope      string    `json:"scope"`
	TokenType  string    `json:"token_type"`
	Access     string    `json:"access_token"`
	Refresh    string    `json:"refresh_token"`
	Expires    time.Time `json:"expires_at"`
}
type envelope struct {
	Recipe   Recipe        `json:"recipe"`
	OAuth    *OAuthGrant   `json:"oauth,omitempty"`
	Mail     *mailIdentity `json:"mail,omitempty"`
	Value    string        `json:"value,omitempty"`
	State    string        `json:"state,omitempty"`
	Retry    time.Time     `json:"retry_at,omitempty"`
	Failures int           `json:"failures,omitempty"`
}

var label = regexp.MustCompile(`^[\pL\pN_.-]{2,48}$`)
var pathLabel = regexp.MustCompile(`^(/[a-zA-Z0-9_-]{1,32}){1,6}$`)
var domain = regexp.MustCompile(`^([a-z0-9-]+\.)+[a-z]{2,24}$`)

func validToken(t string) bool {
	return len(t) > 0 && len(t) <= 16384 && !strings.ContainsAny(t, " \r\n\t\x00")
}
func (e envelope) valid(id string) bool {
	r := e.Recipe
	if !r.valid() {
		return false
	}
	public, _ := json.Marshal(r)
	leaks := func(v string) bool { return v != "" && (bytes.Contains(public, []byte(v)) || strings.Contains(id, v)) }
	if r.Auth == neteaseMailAuth {
		return e.Mail.valid() && e.OAuth == nil && e.Value == "" && !leaks(e.Mail.Account) && !leaks(e.Mail.ClientCode)
	}
	if e.Mail != nil {
		return false
	}
	if r.Auth == googleAuth {
		return e.validGoogle(leaks)
	}
	if e.OAuth == nil {
		return validToken(e.Value) && !leaks(e.Value)
	}
	g := e.OAuth
	return g.validProvider() && g.TokenType == "Bearer" && r.Auth == "bearer" && e.Value == "" && validToken(g.Access) && !leaks(g.Access) && (g.Refresh == "" || validToken(g.Refresh) && !leaks(g.Refresh)) && !g.Expires.IsZero()
}
func (e envelope) kind() string {
	if e.Recipe.Auth == neteaseMailAuth {
		return NetEaseMailKind
	}
	return "managed_http"
}
func (r Recipe) valid() bool {
	if r.Auth == neteaseMailAuth {
		return r == neteaseMailRecipe()
	}
	if r.Auth == googleAuth {
		return r == googleRecipe(r.Service)
	}
	if r.Auth == tencentMapAuth {
		return r == tencentMapRecipe()
	}
	if !label.MatchString(r.Alias) || !label.MatchString(r.Service) || !label.MatchString(r.Purpose) || !label.MatchString(r.Scope) || !domain.MatchString(r.Host) || !pathLabel.MatchString(r.Path) || (r.Method != "GET" && r.Method != "HEAD") || (r.Auth != "bearer" && r.Auth != "api_key") {
		return false
	}
	return true
}
func (g OAuthGrant) trusted(endpoint string) bool {
	u, err := url.Parse(endpoint)
	return err == nil && u.Scheme == "https" && u.User == nil && domain.MatchString(u.Host) && pathLabel.MatchString(u.Path) && g.Issuer == "https://"+u.Host && endpoint == g.Issuer+u.Path
}
func (g OAuthGrant) validProvider() bool {
	return g.trusted(g.Endpoint) && (g.Revocation == "" || g.trusted(g.Revocation) && g.Revocation != g.Endpoint) && label.MatchString(g.Provider) && validToken(g.ClientID) && strings.TrimSpace(g.Scope) != ""
}

// ImportHTTP takes a user-supplied hidden JSON document, never model arguments.
func (s *Store) ImportHTTP(ctx context.Context, id string, b []byte) error {
	id, err := ValidateID(id)
	if err != nil {
		return err
	}
	var e envelope
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if len(b) > 65536 || dec.Decode(&e) != nil || dec.Decode(new(any)) != io.EOF || !e.valid(id) || (e.Recipe.Auth == googleAuth || e.Recipe.Auth == tencentMapAuth || e.Recipe.Auth == neteaseMailAuth) || e.State != "" || e.Failures != 0 || !e.Retry.IsZero() {
		return ErrProfile
	}
	e.State = "active"
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = s.save(ctx, tx, id, e, "import"); err != nil {
		return err
	}
	return tx.Commit()
}
func (s *Store) save(ctx context.Context, tx *sql.Tx, id string, e envelope, event string) error {
	data, err := json.Marshal(e)
	if err != nil {
		return ErrProfile
	}
	defer zero(data)
	r := e.Recipe
	var previous string
	if event == "import" {
		if _, err = tx.ExecContext(ctx, `UPDATE plugin_credentials SET grant_json=json_set(grant_json,'$.state','revoked') WHERE id=?`, id); err != nil {
			return err
		}
	} else if err = tx.QueryRowContext(ctx, "SELECT updated_at FROM credentials WHERE id=?", id).Scan(&previous); err != nil {
		return err
	}
	if previous != "" {
		ctx = context.WithValue(ctx, expectedGeneration{}, previous)
	}
	if err = s.write(ctx, tx, id, e.kind(), r.Scope, data, managedVersion); err != nil {
		return err
	}
	if previous != "" {
		if _, err = tx.ExecContext(ctx, "UPDATE plugin_credentials SET stamp=(SELECT updated_at FROM credentials WHERE id=?) WHERE id=? AND stamp=?", id, id, previous); err != nil {
			return err
		}
	}
	profile, _ := json.Marshal(r)
	var expires int64
	if e.OAuth != nil && !e.OAuth.Expires.IsZero() {
		expires = e.OAuth.Expires.Unix()
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO credential_recipes VALUES(?,?,?,?,?,?)", id, strings.ToLower(r.Service), strings.ToLower(r.Purpose), string(profile), e.State, expires); err != nil {
		return err
	}
	return audit(ctx, tx, id, event)
}
func audit(ctx context.Context, tx *sql.Tx, id, event string) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO credential_events VALUES(?,?,?)", time.Now().Unix(), id, event)
	return err
}

// FindRecipe searches only the separate opt-in projection after host approval.
func (s *Store) FindRecipe(ctx context.Context, session, q, scope string) (string, error) {
	scope, err := NormalizeScope(scope)
	q = strings.ToLower(strings.TrimSpace(q))
	if err != nil || strings.TrimSpace(session) == "" || !label.MatchString(q) {
		return "", ErrRestricted
	}
	// Exact hits take priority. Recheck the scope, status and generation
	// after any asynchronous vector work before returning a template.
	id, stamp, err := s.semanticRecipe(ctx, q, scope)
	if err != nil {
		return "", err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT r.id,r.profile,`+effectiveState+` FROM credential_recipes r JOIN credentials c USING(id)
 WHERE c.scope=? AND c.aad_version=2 AND c.kind='managed_http' AND (r.service=? OR r.purpose=? OR
 (r.id=? AND c.updated_at=? AND r.state='active' AND NOT EXISTS(
 SELECT 1 FROM credential_recipes rr JOIN credentials cc USING(id)
 WHERE cc.scope=? AND cc.kind='managed_http' AND (rr.service=? OR rr.purpose=?))))
 ORDER BY r.id LIMIT 3`, scope, q, q, id, stamp, scope, q, q)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	out := []map[string]string{}
	for rows.Next() {
		var id, p, state string
		if err = rows.Scan(&id, &p, &state); err != nil {
			return "", err
		}
		var r Recipe
		if json.Unmarshal([]byte(p), &r) != nil || !r.valid() || r.Scope != scope {
			return "", ErrProfile
		}
		field := "Authorization: Bearer"
		if r.Auth == "api_key" {
			field = "X-API-Key"
		}
		item := map[string]string{"credential_ref": id, "name": r.Alias, "description": r.Purpose, "service": r.Service, "credential_scope": r.Scope, "auth_type": r.Auth, "state": state}
		if r.Auth == googleAuth {
			item["field"] = "仅限 Google 宿主只读代理"
		} else if r.Auth == tencentMapAuth {
			item["operation"] = TencentMapStatus
			item["field"] = "仅限腾讯地图宿主代理"
		} else {
			item["field"] = field
			item["method"] = r.Method
			item["url_template"] = "https://" + r.Host + r.Path
		}
		out = append(out, item)
	}
	if err = rows.Err(); err != nil {
		return "", err
	}
	for _, item := range out {
		if _, err = s.db.ExecContext(ctx, "INSERT INTO credential_events VALUES(?,?,?)", time.Now().Unix(), item["credential_ref"], "discovery"); err != nil {
			return "", err
		}
	}
	b, _ := json.Marshal(out)
	return string(b), ctx.Err()
}

func (r Recipe) allows(req *http.Request, auth string) bool {
	return r.Auth != googleAuth && r.Auth != tencentMapAuth && r.Auth != neteaseMailAuth && req != nil && req.URL != nil && req.Method == r.Method && req.URL.String() == "https://"+r.Host+r.Path && auth == r.Auth && (req.Host == "" || req.Host == r.Host) && req.ContentLength == 0
}
