package credentials

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

var ErrAuthorization = errors.New("OAuth authorization did not complete")
var ErrRemoteUnsupported = errors.New("local access revoked; remote revocation endpoint not configured")
var ErrRemoteUnconfirmed = errors.New("local access revoked; provider revocation not confirmed")

// AuthorizeHTTP is only for an interactive host. The user must supply the
// trusted endpoints and explicitly follow the displayed URL in their browser.
func (s *Store) AuthorizeHTTP(ctx context.Context, id string, input []byte, present func(string) error) error {
	return s.authorize(ctx, id, input, present, restrictedTransport())
}

func (s *Store) authorize(ctx context.Context, id string, input []byte, present func(string) error, transport http.RoundTripper) error {
	var spec struct {
		Recipe Recipe     `json:"recipe"`
		Auth   string     `json:"authorization_endpoint"`
		OAuth  OAuthGrant `json:"oauth"`
	}
	dec := json.NewDecoder(bytes.NewReader(input))
	dec.DisallowUnknownFields()
	id, err := ValidateID(id)
	g := &spec.OAuth
	if err != nil || present == nil || len(input) > 65536 || dec.Decode(&spec) != nil || dec.Decode(new(any)) != io.EOF || !spec.Recipe.valid() || spec.Recipe.Auth != "bearer" || !g.validProvider() || !g.trusted(spec.Auth) || spec.Auth == g.Endpoint || spec.Auth == g.Revocation || g.Access != "" || g.Refresh != "" || !g.Expires.IsZero() || g.TokenType != "" {
		return ErrProfile
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	if err = ctx.Err(); err != nil {
		return err
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return ErrAuthorization
	}
	defer listener.Close()
	host := listener.Addr().String()
	redirect := "http://" + host + "/oauth/callback"
	state := rand.Text()
	verifier := rand.Text() + rand.Text()
	hash := sha256.Sum256([]byte(verifier))
	params := url.Values{"response_type": {"code"}, "client_id": {g.ClientID}, "scope": {g.Scope}, "redirect_uri": {redirect}, "state": {state}, "code_challenge_method": {"S256"}, "code_challenge": {base64.RawURLEncoding.EncodeToString(hash[:])}}
	cb := &callback{host: host, state: state, issuer: g.Issuer, done: make(chan string, 1)}
	server := http.Server{Handler: cb, ReadHeaderTimeout: 4 * time.Second, WriteTimeout: 4 * time.Second, MaxHeaderBytes: 8192, ErrorLog: log.New(io.Discard, "", 0)}
	server.SetKeepAlivesEnabled(false)
	defer server.Close()
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = server.Serve(listener) }()
	if err = present(spec.Auth + "?" + params.Encode()); err != nil {
		return ErrAuthorization
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-stopped:
		return ErrAuthorization
	case code := <-cb.done:
		if code == "" {
			return ErrAuthorization
		}
		form := url.Values{"grant_type": {"authorization_code"}, "code": {code}, "redirect_uri": {redirect}, "code_verifier": {verifier}, "client_id": {g.ClientID}}
		if err = g.exchange(ctx, transport, form); err != nil {
			return ErrAuthorization
		}
		g.TokenType = "Bearer"
		data, err := json.Marshal(envelope{Recipe: spec.Recipe, OAuth: g})
		if err != nil {
			return ErrProfile
		}
		defer zero(data)
		return s.ImportHTTP(ctx, id, data)
	}
}

type callback struct {
	host, state, issuer string
	used                atomic.Bool
	done                chan string
}

func (c *callback) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Content-Security-Policy", "default-src 'none'")
	q, err := url.ParseQuery(r.URL.RawQuery)
	ip, _, _ := net.SplitHostPort(r.RemoteAddr)
	if err != nil || ip != "127.0.0.1" || r.Method != "GET" || r.Host != c.host || r.URL.IsAbs() || r.URL.EscapedPath() != "/oauth/callback" || len(q["state"]) != 1 || subtle.ConstantTimeCompare([]byte(q.Get("state")), []byte(c.state)) != 1 || q.Has("iss") && (len(q["iss"]) != 1 || q.Get("iss") != c.issuer) || q.Has("error") == q.Has("code") || len(q["error"]) > 1 || len(q["code"]) > 1 || q.Has("code") && !validToken(q.Get("code")) {
		http.Error(w, "Invalid callback", 400)
		return
	}
	if !c.used.CompareAndSwap(false, true) {
		http.Error(w, "Already handled", 409)
		return
	}
	_, _ = io.WriteString(w, "Return to the terminal to check authorization.")
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
	c.done <- q.Get("code")
}

// RevokeRemote commits the local denial first, even if the provider fails.
// Only the configured origin can receive the refresh and access tokens.
func (s *Store) RevokeRemote(ctx context.Context, id string) error {
	return s.revoke(ctx, id, restrictedTransport())
}
func (s *Store) revokeRemote(ctx context.Context, id string, g *OAuthGrant, transport http.RoundTripper) error {
	event := "remote_unconfirmed"
	defer func() {
		auditCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_, _ = s.db.ExecContext(auditCtx, "INSERT INTO credential_events VALUES(?,?,?)", time.Now().Unix(), id, event)
	}()
	if g == nil || g.Revocation == "" {
		event = "remote_unconfigured"
		return ErrRemoteUnsupported
	}
	client := http.Client{Transport: transport, CheckRedirect: noRedirect, Timeout: 4 * time.Second}
	var failed bool
	for _, item := range []struct{ hint, value string }{{"refresh_token", g.Refresh}, {"access_token", g.Access}} {
		if item.value == "" {
			continue
		}
		form := url.Values{"client_id": {g.ClientID}, "token_type_hint": {item.hint}, "token": {item.value}}
		req, err := http.NewRequestWithContext(ctx, "POST", g.Revocation, strings.NewReader(form.Encode()))
		if err != nil {
			return ErrRemoteUnconfirmed
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		resp, err := client.Do(req)
		if err != nil {
			failed = true
			continue
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			failed = true
		}
	}
	if failed {
		return ErrRemoteUnconfirmed
	}
	event = "remote_acknowledged"
	return nil
}
