package credentials

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"
)

const (
	GoogleGmailPlugin    = "gmail-managed"
	GoogleCalendarPlugin = "google-calendar-managed"
	googleAuth           = "google_plugin_oauth"
	googleIssuer         = "https://oauth2.googleapis.com"
	googleScopePrefix    = "https://www.googleapis.com/auth/"
)

var (
	googleClientID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,180}\.apps\.googleusercontent\.com$`)
	googleToken    = regexp.MustCompile(`^[A-Za-z0-9_./~+=-]+$`)
)

func googleRecipe(plugin string) Recipe {
	r := Recipe{Alias: plugin, Service: plugin, Scope: plugin, Method: http.MethodGet, Auth: googleAuth}
	switch plugin {
	case GoogleGmailPlugin:
		r.Purpose, r.Host, r.Path = "gmail-read", "gmail.googleapis.com", "/gmail/v1/users/me/messages"
	case GoogleCalendarPlugin:
		r.Purpose, r.Host, r.Path = "calendar-read", "www.googleapis.com", "/calendar/v3/calendars/primary/events"
	default:
		return Recipe{}
	}
	return r
}

func (g PluginGrant) IsGoogleOAuth() bool {
	r := googleRecipe(g.Name)
	if r.Auth == "" || g.Scope != r.Scope || g.Service != r.Service || g.Purpose != r.Purpose || g.Field != "access_token" {
		return false
	}
	return (g.Name == GoogleGmailPlugin && g.Permission == "google_gmail.read") ||
		(g.Name == GoogleCalendarPlugin && g.Permission == "google_calendar.read")
}

// Legacy Google clients can have overlapping incremental scopes. Accept only
// the reviewed sets, require a relevant read grant and expose no write routes.
func googleScopes(plugin, scope string) bool {
	if scope == "" || len(scope) > 4096 {
		return false
	}
	seen := map[string]bool{}
	read := false
	for _, s := range strings.Split(scope, " ") {
		if seen[s] {
			return false
		}
		seen[s] = true
		switch s {
		case googleScopePrefix + "gmail.modify", googleScopePrefix + "gmail.readonly":
			read = read || plugin == GoogleGmailPlugin
		case googleScopePrefix + "calendar.readonly", googleScopePrefix + "calendar.events", googleScopePrefix + "calendar.events.readonly":
			read = read || plugin == GoogleCalendarPlugin
		case "openid", googleScopePrefix + "userinfo.email", googleScopePrefix + "userinfo.profile", googleScopePrefix + "gmail.send":
		default:
			return false
		}
	}
	return read
}

func (e envelope) validGoogle(leaks func(string) bool) bool {
	g := e.OAuth
	safe := func(s string) bool { return len(s) >= 8 && len(s) <= 4096 && googleToken.MatchString(s) && !leaks(s) }
	return g != nil && g.Provider == "google" && g.Issuer == googleIssuer && g.Endpoint == googleIssuer+"/token" &&
		g.Revocation == "" && googleClientID.MatchString(g.ClientID) && !leaks(g.ClientID) && googleScopes(e.Recipe.Service, g.Scope) &&
		g.TokenType == "Bearer" && safe(e.Value) && safe(g.Refresh) &&
		((g.Access == "" && g.Expires.IsZero()) || (safe(g.Access) && !g.Expires.IsZero()))
}

// ImportGoogleOAuth is a local, create-only onboarding boundary. The host
// supplies four normalized fields. No access token, URL, binding or approval
// is accepted from the source document. Value holds the encrypted client
// secret and must never be passed through the generic WithHTTP API.
func (s *Store) ImportGoogleOAuth(ctx context.Context, id string, grant PluginGrant, data []byte) error {
	id, err := ValidateID(id)
	if err != nil || !grant.IsGoogleOAuth() || !grant.Trusted || grant.Version == "" || grant.Installed == "" || grant.Digest == "" || len(data) > 32768 {
		return ErrProfile
	}
	d := json.NewDecoder(bytes.NewReader(data))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return ErrProfile
	}
	fields := map[string]string{}
	for d.More() {
		name, err := d.Token()
		key, ok := name.(string)
		if err != nil || !ok {
			return ErrProfile
		}
		switch key {
		case "client_id", "client_secret", "scope", "refresh_token":
		default:
			return ErrProfile
		}
		if _, dup := fields[key]; dup {
			return ErrProfile
		}
		var value string
		if d.Decode(&value) != nil || value == "" {
			return ErrProfile
		}
		fields[key] = value
	}
	if tok, err := d.Token(); err != nil || tok != json.Delim('}') || d.Decode(new(any)) != io.EOF {
		return ErrProfile
	}
	e := envelope{Recipe: googleRecipe(grant.Name), State: "active", Value: fields["client_secret"], OAuth: &OAuthGrant{
		Provider: "google", Issuer: googleIssuer, Endpoint: googleIssuer + "/token", TokenType: "Bearer",
		ClientID: fields["client_id"], Refresh: fields["refresh_token"], Scope: fields["scope"],
	}}
	if !e.valid(id) {
		return ErrProfile
	}
	ctx = context.WithValue(ensureContext(ctx), createOnly{}, true)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ErrRestricted
	}
	defer tx.Rollback()
	if s.save(ctx, tx, id, e, "import") != nil || tx.Commit() != nil {
		return ErrRestricted
	}
	return nil
}
