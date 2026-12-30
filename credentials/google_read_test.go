package credentials

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

func googleFixture(t *testing.T, calendar bool) (*Store, PluginGrant, Action, []byte) {
	t.Helper()
	s, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	g := PluginGrant{Trusted: true, Version: "0.1.0", Digest: "fixture", Installed: "fixture-installed", Name: GoogleGmailPlugin, Field: "access_token", Permission: "google_gmail.read", Purpose: "gmail-read"}
	scope := "gmail.modify " + googleScopePrefix + "gmail.send"
	op := "google_gmail_messages"
	args := map[string]any{"q": "from:fixture@example.invalid &is:unread", "limit": float64(3)}
	if calendar {
		g.Name, g.Permission, g.Purpose = GoogleCalendarPlugin, "google_calendar.read", "calendar-read"
		scope = "calendar.readonly " + googleScopePrefix + "calendar.events"
		op = "google_calendar_events"
		args = map[string]any{"timeMin": "2026-02-10T00:00:00+08:00", "timeMax": "2026-02-11T00:00:00+08:00"}
	}
	g.Scope, g.Service = g.Name, g.Name
	b, _ := json.Marshal(map[string]string{"client_id": "123-fixture.apps.googleusercontent.com", "client_secret": "synthetic-client", "refresh_token": "synthetic-refresh", "scope": googleScopePrefix + scope + " " + googleScopePrefix + "userinfo.email"})
	ctx := context.Background()
	if s.ImportGoogleOAuth(ctx, "fixture", g, b) != nil || s.ImportGoogleOAuth(ctx, "fixture", g, b) == nil {
		t.Fatal("create-only import failed")
	}
	g = g.ForPrincipal("test-owner")
	if s.PluginBound(ctx, g) || s.BindPlugin(ctx, g, "fixture") != nil {
		t.Fatal("expected explicit binding")
	}
	g, err = s.PinPlugin(ctx, g)
	if err != nil {
		t.Fatal(err)
	}
	a, err := s.PinAction(ctx, Action{Principal: "test-owner", Session: "test-session", Caller: "ws/" + g.Name, Operation: op, Scope: g.Scope, Parameters: args, Plugin: &g})
	if err != nil {
		t.Fatal(err)
	}
	return s, g, a, b
}
func googleYes() bool { return true }
func googleOK(body string) *http.Response {
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json; charset=UTF-8"}}, Body: io.NopCloser(strings.NewReader(body))}
}

const googleRefreshOK = `{"access_token":"synthetic-access","token_type":"Bearer","expires_in":3600}`

func TestGoogleImportRestrictions(t *testing.T) {
	s, g, _, data := googleFixture(t, false)
	ctx := context.Background()
	for _, doc := range []string{
		strings.Replace(string(data), "gmail.modify", "gmail.metadata", 1),
		strings.Replace(string(data), "gmail.modify", "calendar.events", 1),
		strings.Replace(string(data), "gmail.send", "drive", 1),
		strings.Replace(string(data), "apps.googleusercontent.com", "example.invalid", 1),
		strings.Replace(string(data), "{", `{"client_id":"other",`, 1),
		strings.Replace(string(data), "{", `{"token_uri":"https://example.invalid",`, 1),
		string(data) + "{}",
	} {
		if err := s.ImportGoogleOAuth(ctx, "other", g, []byte(doc)); err != ErrProfile {
			t.Fatal("invalid import accepted")
		}
	}
	forged := g
	forged.Trusted = false
	if s.ImportGoogleOAuth(ctx, "other", forged, data) == nil {
		t.Fatal("untrusted bundle")
	}
	r := googleRecipe(g.Name)
	req, _ := http.NewRequest("GET", "https://"+r.Host+r.Path, nil)
	if s.WithHTTP(ctx, "fixture", req, &http.Client{}, r.Auth, r.Scope, func([]byte) error { t.Fatal("generic secret disclosure"); return nil }) == nil {
		t.Fatal("generic HTTP allowed")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	e, err := s.loadManaged(ctx, tx, "fixture")
	tx.Rollback()
	if err != nil || e.OAuth.Access != "" {
		t.Fatal("must start without an access token")
	}
	e.State = ""
	doc, _ := json.Marshal(e)
	if s.ImportHTTP(ctx, "other", doc) == nil {
		t.Fatal("generic import bypass")
	}
	meta, err := s.FindRecipe(ctx, "session", g.Name, g.Name)
	if err != nil || strings.Contains(meta, "synthetic-") || strings.Contains(meta, "url_template") {
		t.Fatal("unsafe discovery")
	}
}

func TestGoogleReadApprovedRefreshAndReuse(t *testing.T) {
	for _, cal := range []bool{false, true} {
		s, g, a, _ := googleFixture(t, cal)
		base := context.Background()
		if err := s.Remember(base, a, "allow_session"); err != nil {
			t.Fatal(err)
		}
		ctx := WithApprovedAction(base, a, true, googleYes)
		calls := 0
		tr := mapTransportFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			if calls == 1 {
				if r.Method != "POST" || r.URL.String() != "https://oauth2.googleapis.com/token" || r.Header.Get("Authorization") != "" || r.ParseForm() != nil || len(r.PostForm) != 4 || r.PostForm.Get("grant_type") != "refresh_token" || r.PostForm.Get("refresh_token") != "synthetic-refresh" || r.PostForm.Get("client_secret") != "synthetic-client" || r.PostForm.Get("client_id") != "123-fixture.apps.googleusercontent.com" {
					t.Fatal("wrong refresh boundary")
				}
				return googleOK(googleRefreshOK), nil
			}
			if r.Method != "GET" || r.URL.Scheme != "https" || r.Header.Get("Authorization") != "Bearer synthetic-access" || strings.Contains(r.URL.String(), "synthetic-") {
				t.Fatal("wrong resource auth")
			}
			q := r.URL.Query()
			if cal {
				if r.URL.Host != "www.googleapis.com" || r.URL.Path != "/calendar/v3/calendars/primary/events" || q.Get("timeMin") != "2026-02-09T16:00:00Z" || q.Get("maxResults") != "10" {
					t.Fatal("calendar route")
				}
				return googleOK(`{"items":[{"id":"abc123","description":"excluded"}]}`), nil
			}
			if r.URL.Host != "gmail.googleapis.com" || r.URL.Path != "/gmail/v1/users/me/messages" || q.Get("q") != a.Parameters["q"] || q.Get("maxResults") != "3" {
				t.Fatal("gmail route")
			}
			return googleOK(`{"messages":[{"id":"abc123","body":"excluded"}]}`), nil
		})
		run := func(ctx context.Context) error {
			result, err := s.googleRead(ctx, g, a.Operation, a.Parameters, googleYes, tr)
			if err == nil && (!strings.Contains(string(result), "abc123") || strings.Contains(string(result), "excluded")) {
				t.Fatal("projection")
			}
			return err
		}
		if err := run(ctx); err != nil {
			t.Fatal(err)
		}
		if run(ctx) == nil || calls != 2 {
			t.Fatal("stale generation survived rotation")
		}
		a, err := s.PinAction(base, a)
		if err != nil {
			t.Fatal(err)
		}
		if err = run(WithApprovedAction(base, a, false, googleYes)); err != nil || calls != 3 {
			t.Fatal("access token not reused after reapproval")
		}
	}
}

func TestGoogleReadAuthorityAndRoutes(t *testing.T) {
	s, g, a, _ := googleFixture(t, false)
	base := context.Background()
	deny := mapTransportFunc(func(*http.Request) (*http.Response, error) { t.Fatal("unexpected request"); return nil, ErrRestricted })
	ctx := WithApprovedAction(base, a, false, googleYes)
	if _, err := s.googleRead(base, g, a.Operation, a.Parameters, googleYes, deny); err == nil {
		t.Fatal("missing approval")
	}
	if _, err := s.googleRead(ctx, g, a.Operation, map[string]any{}, googleYes, deny); err == nil {
		t.Fatal("changed parameters")
	}
	if _, err := s.googleRead(ctx, g.ForPrincipal("other"), a.Operation, a.Parameters, googleYes, deny); err == nil {
		t.Fatal("changed principal")
	}
	for _, bad := range []map[string]any{{"url": "https://example.invalid"}, {"q": "ok\nbad"}, {"limit": 51.0}, {"limit": 0.5}, {"access_token": "dummy"}} {
		if GoogleArguments(g, a.Operation, bad) == nil {
			t.Fatal("bad arguments")
		}
	}
	if GoogleArguments(g, "google_calendar_event", map[string]any{"id": "abc"}) == nil {
		t.Fatal("wrong service")
	}
	for _, cal := range []bool{false, true} {
		_, grant, _, _ := googleFixture(t, cal)
		op := "google_gmail_message"
		if cal {
			op = "google_calendar_event"
		}
		if GoogleArguments(grant, op, map[string]any{"id": "abc123"}) != nil || GoogleArguments(grant, op, map[string]any{"id": "../abc"}) == nil {
			t.Fatal("unsafe resource id")
		}
	}
	if s.UnbindPluginFor(base, g.Name, "test-owner") != nil || s.BindPlugin(base, g, "fixture") != nil {
		t.Fatal("rebind")
	}
	if _, err := s.googleRead(ctx, g, a.Operation, a.Parameters, googleYes, deny); err == nil {
		t.Fatal("stale binding approval")
	}
}

func TestGoogleReadFailuresAndRevocation(t *testing.T) {
	for _, failure := range []string{"scope", "redirect", "revoked", "provider", "revoke-in-flight", "cancel"} {
		t.Run(failure, func(t *testing.T) {
			s, g, a, _ := googleFixture(t, false)
			base := context.Background()
			live := true
			ctx := WithApprovedAction(base, a, false, func() bool { return live })
			calls := 0
			tr := mapTransportFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					switch failure {
					case "scope":
						return googleOK(`{"token_type":"Bearer","access_token":"synthetic-access","scope":"openid","expires_in":3600}`), nil
					case "redirect":
						resp := googleOK("{}")
						resp.StatusCode = 307
						resp.Header.Set("Location", "https://example.invalid")
						return resp, nil
					case "revoked":
						return googleOK(`{"error":"invalid_grant","error_description":"synthetic-refresh"}`), nil
					case "cancel":
						live = false
					}
					return googleOK(googleRefreshOK), nil
				}
				if calls != 2 || r.URL.Host != "gmail.googleapis.com" {
					t.Fatal("unexpected dispatch")
				}
				if failure == "provider" {
					return nil, errors.New("synthetic-access")
				}
				if failure != "revoke-in-flight" || s.RevokeHTTP(base, "fixture") != nil {
					t.Fatal("unexpected call or revocation failed")
				}
				return googleOK(`{"messages":[{"id":"abc123"}]}`), nil
			})
			result, err := s.googleRead(ctx, g, a.Operation, a.Parameters, googleYes, tr)
			if err == nil || result != nil || strings.Contains(err.Error(), "synthetic-") {
				t.Fatal("unsafe result")
			}
			if (failure == "revoked" || failure == "scope" || failure == "revoke-in-flight") && s.PluginBound(base, g) {
				t.Fatal("revoked grant usable")
			}
		})
	}
}

func TestGoogleRejectedAccessAndResultBounds(t *testing.T) {
	s, g, a, _ := googleFixture(t, false)
	ctx := WithApprovedAction(context.Background(), a, false, googleYes)
	a.Parameters["q"] = "changed"
	deny := mapTransportFunc(func(*http.Request) (*http.Response, error) { t.Fatal("aliased approval"); return nil, ErrRestricted })
	if _, err := s.googleRead(ctx, g, a.Operation, a.Parameters, googleYes, deny); err == nil {
		t.Fatal("mutated approval accepted")
	}
	ctx = WithApprovedAction(context.Background(), a, false, googleYes)
	calls := 0
	tr := mapTransportFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			return googleOK(googleRefreshOK), nil
		}
		resp := googleOK("{}")
		resp.StatusCode = 401
		return resp, nil
	})
	if _, err := s.googleRead(ctx, g, a.Operation, a.Parameters, googleYes, tr); err != ErrGoogleUnavailable || calls != 2 {
		t.Fatal("unexpected retry")
	}
	tx, err := s.db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	e, err := s.loadManaged(context.Background(), tx, "fixture")
	tx.Rollback()
	if err != nil || e.OAuth.Access != "" || e.OAuth.Refresh != "synthetic-refresh" {
		t.Fatal("bad invalidation")
	}
	req, _ := http.NewRequest("GET", "https://example.invalid/events/ok?maxResults=1", nil)
	if googleResultMatches(req, "google_calendar_event", json.RawMessage(`{"id":"wrong"}`)) || googleResultMatches(req, "google_calendar_events", json.RawMessage(`{"items":[{},{}]}`)) {
		t.Fatal("result exceeded approval")
	}
}
