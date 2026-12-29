package credentials

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type mockKeys struct {
	key  []byte
	fail bool
}

func (m *mockKeys) Wrap(ctx context.Context, d, a []byte) ([]byte, []byte, error) {
	if m.fail {
		return nil, nil, errors.New("SYNTHETIC_SERVICE_PRIVATE")
	}
	return seal(m.key, d, a)
}
func (m *mockKeys) Unwrap(ctx context.Context, d, n, a []byte) ([]byte, error) {
	return open(m.key, d, n, a)
}
func TestBrokerRewrap(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	s := fixture(t, dir)
	if s.Put(ctx, "old", "generic", "default", "SYNTHETIC") != nil || s.ImportHTTP(ctx, "agenda", []byte(sample)) != nil {
		t.Fatal("fixture")
	}
	var before, after []byte
	snapshot := func(out *[]byte) {
		if err := s.db.QueryRow("SELECT ciphertext FROM credentials WHERE id='agenda'").Scan(out); err != nil {
			t.Fatal(err)
		}
	}
	snapshot(&before)
	keys := &mockKeys{key: bytes.Repeat([]byte{42}, 32)}
	services := map[string]KeyService{"test-v2": keys}
	k, err := NewStoreWithKeys(dir, "test-v2", services)
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	if k.Rewrap(ctx, "old", "missing") == nil {
		t.Fatal("partial batch committed")
	}
	read := func(store *Store) error {
		return store.WithCredential(ctx, "old", func(b []byte) error {
			if string(b) != "SYNTHETIC" {
				t.Fatal("changed payload")
			}
			return nil
		})
	}
	if read(s) != nil {
		t.Fatal("failed rollback")
	}
	keys.fail = true
	if err = k.Rewrap(ctx, "old"); err == nil || strings.Contains(err.Error(), "PRIVATE") {
		t.Fatal("service error not sanitized")
	}
	keys.fail = false
	if err = k.Rewrap(ctx, "old", "agenda"); err != nil {
		t.Fatal(err)
	}
	if read(k) != nil || read(s) == nil {
		t.Fatal("unexpected key fallback")
	}
	if got, err := k.FindRecipe(ctx, "test", "calendar", "work"); err != nil || !strings.Contains(got, "agenda") {
		t.Fatal("lost recipe")
	}
	back, err := NewStoreWithKeys(dir, "", services)
	if err != nil {
		t.Fatal(err)
	}
	defer back.Close()
	if back.Rewrap(ctx, "old", "agenda") != nil || read(s) != nil {
		t.Fatal("failed reverse rewrap")
	}
	snapshot(&after)
	if !bytes.Equal(before, after) {
		t.Fatal("payload changed")
	}
}

type brokerFake struct{ refresh, api int }

func (f *brokerFake) RoundTrip(r *http.Request) (*http.Response, error) {
	data := "SYNTHETIC_REFLECTED"
	switch r.URL.String() {
	case "https://auth.example.com/token":
		f.refresh++
		data = `{"access_token":"ROTATED_PRIVATE","refresh_token":"REFRESH_NEW","token_type":"Bearer","expires_in":900}`
	case "https://api.example.com/v1/list":
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer ROTATED_PRIVATE" {
			return nil, ErrRestricted
		}
		f.api++
	default:
		return nil, ErrRestricted
	}
	return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(data))}, nil
}
func TestBrokerPluginLifecycle(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	s := fixture(t, dir)
	if err := s.ImportHTTP(ctx, "agenda", []byte(sample)); err != nil {
		t.Fatal(err)
	}
	g := PluginGrant{Trusted: true, Name: "demo", Version: "1.0.0", Digest: "fixed", Installed: "first", Service: "calendar", Scope: "work", Purpose: "events", Field: "access_token", Permission: "http.read_status"}.ForPrincipal("local-cli")
	f := &brokerFake{}
	check := func(grant PluginGrant, trust bool, want bool) {
		t.Helper()
		calls := f.api
		ok, err := s.pluginStatus(ctx, grant, func() bool { return trust }, f)
		if ok != want || (err == nil) != want || !want && f.api != calls {
			t.Fatal("unexpected authorization", err)
		}
	}
	check(g, true, false)
	other := g
	other.Name = "other"
	if s.BindPlugin(ctx, g, "agenda") != nil || s.BindPlugin(ctx, other, "agenda") != nil || s.BindPlugin(ctx, g, "agenda") == nil {
		t.Fatal("binding")
	}
	pinned, err := s.PinPlugin(ctx, g)
	if err != nil {
		t.Fatal(err)
	}
	if s.UnbindPlugin(ctx, g.Name) != nil || s.BindPlugin(ctx, g, "agenda") != nil {
		t.Fatal("rebind")
	}
	check(pinned, true, false)
	check(g, false, false)
	for _, mutate := range []func(*PluginGrant){func(g *PluginGrant) { g.Scope = "default" }, func(g *PluginGrant) { g.Version = "2" }, func(g *PluginGrant) { g.Digest = "tamper" }, func(g *PluginGrant) { g.Field = "refresh_token" }, func(g *PluginGrant) { g.Installed = "new" }} {
		bad := g
		mutate(&bad)
		check(bad, true, false)
	}
	if f.refresh != 0 {
		t.Fatal("unapproved refresh")
	}
	check(g, true, true)
	if err := s.UnbindPlugin(ctx, g.Name); err != nil {
		t.Fatal(err)
	}
	check(g, true, false)
	s = fixture(t, dir)
	check(other, true, true)
	if f.api != 2 || f.refresh != 1 {
		t.Fatal("unexpected operations")
	}
	if err := s.RevokeHTTP(ctx, "agenda"); err != nil {
		t.Fatal(err)
	}
	check(other, true, false)
}

func TestHostKeySelectionAndScope(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	k := &mockKeys{key: bytes.Repeat([]byte{17}, 32)}
	if err := ConfigureKeyServices(dir, "demo", map[string]KeyService{"demo": k}); err != nil {
		t.Fatal(err)
	}
	s := fixture(t, dir)
	if err := s.PutConfirmed(ctx, "old", "generic", "work", []byte("FIRST")); err != nil {
		t.Fatal(err)
	}
	if s.PutConfirmed(ctx, "old", "generic", "work", []byte("REPLACED")) == nil {
		t.Fatal("existing record overwritten")
	}
	if s.WithScopedCredential(ctx, "old", "default", func([]byte) error { t.Fatal("cross scope"); return nil }) == nil {
		t.Fatal("scope")
	}
	if err := s.WithScopedCredential(ctx, "old", "work", func(b []byte) error {
		if string(b) != "FIRST" {
			t.Fatal("changed")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	k.fail = true
	if s.Put(ctx, "new", "generic", "work", "FAIL") == nil {
		t.Fatal("unexpected local fallback")
	}
}

func TestDispatchAuthorization(t *testing.T) {
	s := fixture(t, t.TempDir())
	ctx := context.Background()
	if s.Put(ctx, "demo", "generic", "default", "SYNTHETIC") != nil {
		t.Fatal("fixture")
	}
	a, err := s.PinAction(ctx, Action{Credential: "demo", Caller: "cli", Session: "fresh", Operation: "terminal", Principal: "owner", Scope: "default"})
	if err != nil || s.Remember(ctx, a, "allow_always") != nil {
		t.Fatal("pin")
	}
	live := true
	use := func(saved bool, want bool) {
		t.Helper()
		called := false
		err := s.WithScopedCredential(WithApprovedAction(ctx, a, saved, func() bool { return live }), "demo", "default", func([]byte) error { called = true; return nil })
		if called != want || (err == nil) != want {
			t.Fatal("dispatch mismatch")
		}
	}
	use(true, true)
	list, err := s.RulesFor(ctx, a.Principal)
	if err != nil || len(list) != 1 {
		t.Fatal("owner scope")
	}
	if rows, e := s.RulesFor(ctx, "foreign"); e != nil || len(rows) > 0 || s.RevokeRuleFor(ctx, list[0].ID, "foreign") == nil {
		t.Fatal("cross-owner rules")
	}
	if s.RevokeRuleFor(ctx, list[0].ID, a.Principal) != nil {
		t.Fatal("revoke")
	}
	use(true, false)
	live = false
	use(false, false)
	live = true
	if s.Put(ctx, "demo", "generic", "default", "NEW_SYNTHETIC") != nil {
		t.Fatal("replacement")
	}
	use(false, false)
}

func TestBindingOwnerAndState(t *testing.T) {
	dir := t.TempDir()
	s := fixture(t, dir)
	ctx := context.Background()
	if s.ImportHTTP(ctx, "agenda", []byte(sample)) != nil {
		t.Fatal("profile")
	}
	g := PluginGrant{Trusted: true, Name: "demo", Version: "1", Installed: "first", Digest: "snapshot", Permission: "http.read_status", Field: "access_token", Service: "calendar", Purpose: "events", Scope: "work"}
	alice := g.ForPrincipal("alice")
	bob := g.ForPrincipal("bob")
	if s.BindPlugin(ctx, g, "agenda") == nil || s.BindPlugin(ctx, alice, "missing") == nil || s.BindPlugin(ctx, alice, "agenda") != nil {
		t.Fatal("binding")
	}
	if s.PluginBound(ctx, bob) || s.UnbindPluginFor(ctx, "demo", "bob") == nil {
		t.Fatal("cross-principal slot")
	}
	if status, _ := s.PluginBindingState(ctx, bob); status != "unbound" {
		t.Fatal("foreign state")
	}
	pinned, err := s.PinPlugin(ctx, alice)
	if err != nil {
		t.Fatal("pin")
	}
	a := Action{Principal: "alice", Session: "instance", Credential: "agenda", Scope: "work", Operation: "http.read_status", Plugin: &pinned, Caller: "cli/demo", Parameters: map[string]any{"scope": "work"}}
	if s.Remember(ctx, a, "allow_session") != nil {
		t.Fatal("grant")
	}
	for _, change := range []func(*Action){
		func(a *Action) { a.Principal = "bob" }, func(a *Action) { a.Operation = "write" }, func(a *Action) { a.Credential = "other" }, func(a *Action) { a.Parameters = map[string]any{"scope": "work", "id": "agenda"} },
	} {
		bad := a
		change(&bad)
		if s.Remember(ctx, bad, "allow_always") == nil {
			t.Fatal("broadened grant")
		}
	}
	if s.BindPlugin(ctx, bob, "agenda") != nil || s.UnbindPluginFor(ctx, "demo", "alice") != nil {
		t.Fatal("independent owners")
	}
	s = fixture(t, dir)
	if state, err := s.PluginBindingState(ctx, alice); err != nil || state != "revoked" || s.PluginBound(ctx, alice) || !s.PluginBound(ctx, bob) {
		t.Fatal("revocation not independent")
	}
	if s.BindPlugin(ctx, alice, "agenda") != nil {
		t.Fatal("rebind")
	}
	if ok, _ := s.RuleDecision(ctx, a); ok {
		t.Fatal("stale grant")
	}
	if s.RevokeHTTP(ctx, "agenda") != nil {
		t.Fatal("revoke profile")
	}
	if state, _ := s.PluginBindingState(ctx, bob); state != "active" || s.PluginBound(ctx, bob) || s.PluginBound(ctx, alice) {
		t.Fatal("credential and binding state conflated")
	}
}

func TestRotationCannotResurrectRevokedCredential(t *testing.T) {
	dir := t.TempDir()
	s, other := fixture(t, dir), fixture(t, dir)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	if s.ImportHTTP(ctx, "workkey", []byte(sample)) != nil {
		t.Fatal("setup")
	}
	var previous string
	if err := s.db.QueryRow("SELECT updated_at FROM credentials WHERE id='workkey'").Scan(&previous); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			return
		}
		io.WriteString(w, `{"token_type":"Bearer","access_token":"NEW_PRIVATE","refresh_token":"ROTATED_PRIVATE","expires_in":900}`)
	}))
	defer server.Close()
	done := make(chan error, 2)
	go func() { done <- call(ctx, s, server.URL, "work") }()
	select {
	case <-ctx.Done():
		t.Fatal("timeout")
	case <-started:
	}
	go func() { done <- other.RevokeHTTP(ctx, "workkey") }()
	close(release)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if err := s.write(context.WithValue(ctx, expectedGeneration{}, previous), s.db, "workkey", "managed_http", "work", []byte(sample), managedVersion); err == nil {
		t.Fatal("stale write succeeded")
	}
	if err := call(ctx, s, server.URL, "work"); !errors.Is(err, ErrRevoked) {
		t.Fatal("revoked grant revived")
	}
}

func TestCanceledPluginRefreshDoesNotDispatch(t *testing.T) {
	s := fixture(t, t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g := PluginGrant{Trusted: true, Name: "demo", Version: "1", Installed: "first", Digest: "snapshot", Permission: "http.read_status", Field: "access_token", Service: "calendar", Purpose: "events", Scope: "work"}.ForPrincipal("alice")
	if s.ImportHTTP(ctx, "agenda", []byte(sample)) != nil || s.BindPlugin(ctx, g, "agenda") != nil {
		t.Fatal("setup")
	}
	transport := cancelRefresh{cancel: cancel}
	if _, err := s.pluginStatus(ctx, g, func() bool { return true }, &transport); err == nil || transport.dispatched {
		t.Fatal("cancelled refresh dispatched")
	}
	f := &brokerFake{}
	if ok, err := s.pluginStatus(context.Background(), g, func() bool { return true }, f); err != nil || !ok || f.refresh != 1 {
		t.Fatal("cancellation damaged original")
	}
}

type cancelRefresh struct {
	cancel     context.CancelFunc
	dispatched bool
}

func (f *cancelRefresh) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host == "auth.example.com" {
		f.cancel()
		return nil, context.Canceled
	}
	f.dispatched = true
	return nil, ErrRestricted
}
