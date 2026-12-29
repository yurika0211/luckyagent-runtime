package credentials

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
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
	g := PluginGrant{Name: "demo", Version: "1.0.0", Digest: "fixed", Installed: "first", Service: "calendar", Scope: "work", Purpose: "events", Field: "access_token", Permission: "http.read_status"}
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
