package credentials

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/yurika0211/luckyagent-tools/search"
)

// Validate the actual address at dial time, not a previous DNS answer.
// Neither environment proxies nor redirects receive the grant.
func restrictedTransport() *http.Transport {
	return &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil || port != "443" {
			return nil, ErrRestricted
		}
		ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		if err != nil || len(ips) == 0 {
			return nil, ErrRestricted
		}
		for _, ip := range ips {
			ip = ip.Unmap()
			if !ip.IsGlobalUnicast() || ip.IsPrivate() || search.ValidateFetchURL("https://"+net.JoinHostPort(ip.String(), port)) != nil {
				return nil, ErrRestricted
			}
		}
		return (&net.Dialer{}).DialContext(ctx, network, net.JoinHostPort(ips[0].String(), port))
	}}
}
func noRedirect(*http.Request, []*http.Request) error { return ErrRestricted }
func scopes(s string) string                          { f := strings.Fields(s); sort.Strings(f); return strings.Join(f, " ") }

func (g *OAuthGrant) refresh(ctx context.Context, transport http.RoundTripper) error {
	if g.Refresh == "" {
		return ErrReauthorize
	}
	form := url.Values{"grant_type": {"refresh_token"}, "refresh_token": {g.Refresh}, "client_id": {g.ClientID}, "scope": {g.Scope}}
	return g.exchange(ctx, transport, form)
}
func (g *OAuthGrant) exchange(ctx context.Context, transport http.RoundTripper, form url.Values) error {
	req, err := http.NewRequestWithContext(ctx, "POST", g.Endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return ErrReauthorize
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	client := http.Client{Timeout: 4 * time.Second, Transport: transport, CheckRedirect: noRedirect}
	resp, err := client.Do(req)
	if err != nil {
		return ErrRetry
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	defer zero(b)
	if err != nil || len(b) > 65536 {
		return ErrRetry
	}
	var result struct {
		Error   string  `json:"error"`
		Access  string  `json:"access_token"`
		Refresh string  `json:"refresh_token"`
		Type    string  `json:"token_type"`
		Scope   *string `json:"scope"`
		Seconds int64   `json:"expires_in"`
	}
	if json.Unmarshal(b, &result) != nil {
		return ErrRetry
	}
	switch result.Error {
	case "invalid_grant", "invalid_client", "invalid_scope":
		return ErrReauthorize
	case "revoked", "token_revoked":
		return ErrRevoked
	}
	if resp.StatusCode != 200 || result.Error != "" {
		return ErrRetry
	}
	if !strings.EqualFold(result.Type, "Bearer") || !validToken(result.Access) || result.Seconds <= 0 || result.Seconds > 31536000 || result.Scope != nil && scopes(*result.Scope) != scopes(g.Scope) {
		return ErrReauthorize
	}
	if result.Refresh != "" {
		if !validToken(result.Refresh) {
			return ErrReauthorize
		}
		g.Refresh = result.Refresh
	}
	g.Access = result.Access
	g.Expires = time.Now().UTC().Add(time.Duration(result.Seconds) * time.Second)
	return nil
}

func (s *Store) loadManaged(ctx context.Context, tx *sql.Tx, id string) (e envelope, err error) {
	err = s.read(ctx, tx, id, managedVersion, func(kind, scope string, b []byte) error {
		if json.Unmarshal(b, &e) != nil || kind != "managed_http" || e.Recipe.Scope != scope || !e.valid(id) {
			return ErrProfile
		}
		return nil
	})
	return
}

// RevokeHTTP blocks future local use. Remote revocation is provider-owned.
func (s *Store) RevokeHTTP(ctx context.Context, id string) error {
	return s.revoke(ctx, id, nil)
}
func (s *Store) revoke(ctx context.Context, id string, remote http.RoundTripper) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	e, err := s.loadManaged(ctx, tx, id)
	if err != nil {
		return err
	}
	e.State = "revoked"
	if err = s.save(ctx, tx, id, e, "revoked"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil || remote == nil {
		return err
	}
	return s.revokeRemote(ctx, id, e.OAuth, remote)
}

func (s *Store) WithHTTP(ctx context.Context, id string, req *http.Request, client *http.Client, auth, scope string, use func([]byte) error) error {
	return s.withHTTP(ctx, id, req, client, auth, scope, restrictedTransport(), use)
}
func (s *Store) withHTTP(ctx context.Context, id string, req *http.Request, client *http.Client, auth, scope string, transport http.RoundTripper, use func([]byte) error, checks ...func(*sql.Tx) error) error {
	var version int
	if err := s.db.QueryRowContext(ctx, "SELECT aad_version FROM credentials WHERE id=?", id).Scan(&version); err != nil {
		return ErrRestricted
	}
	if version == aadVersion {
		if len(checks) > 0 {
			return ErrRestricted
		}
		return s.WithScopedCredential(ctx, id, scope, use)
	}
	// BEGIN IMMEDIATE serializes rotation across distinct stores and processes.
	// Commit before handing only the access token to the single HTTP operation.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if s.checkApproval(ctx, tx, id) != nil {
		return ErrRestricted
	}
	for _, check := range checks {
		if err = check(tx); err != nil {
			return err
		}
	}
	e, err := s.loadManaged(ctx, tx, id)
	if err != nil {
		return err
	}
	scope, err = NormalizeScope(scope)
	if err != nil || scope != e.Recipe.Scope || !e.Recipe.allows(req, auth) || client == nil {
		return ErrRestricted
	}
	for k := range req.Header {
		if k != "User-Agent" {
			return ErrRestricted
		}
	}
	switch e.State {
	case "revoked":
		return ErrRevoked
	case "reauthorize":
		return ErrReauthorize
	case "backoff":
		if time.Now().Before(e.Retry) {
			return ErrRetry
		}
	case "active":
	default:
		return ErrRestricted
	}
	value := e.Value
	if g := e.OAuth; g != nil {
		if !time.Now().Before(g.Expires) {
			refreshErr := g.refresh(ctx, transport)
			event := "rotated"
			switch {
			case errors.Is(refreshErr, ErrRevoked):
				e.State = "revoked"
				event = e.State
			case errors.Is(refreshErr, ErrReauthorize):
				e.State = "reauthorize"
				event = e.State
			case refreshErr != nil:
				e.State = "backoff"
				e.Failures = min(8, e.Failures+1)
				e.Retry = time.Now().Add(time.Second << e.Failures)
				event = e.State
			default:
				e.State = "active"
				e.Failures = 0
				e.Retry = time.Time{}
			}
			if err = s.save(ctx, tx, id, e, event); err != nil {
				return err
			}
			if refreshErr != nil {
				if err = tx.Commit(); err != nil {
					return err
				}
				return refreshErr
			}
		}
		value = g.Access
	}
	if err = audit(ctx, tx, id, "http_authorized"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	client.CheckRedirect = noRedirect
	client.Transport = transport
	b := []byte(value)
	defer zero(b)
	return use(b)
}
