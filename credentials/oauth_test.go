package credentials

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const sample = `{"recipe":{"alias":"agenda","service":"calendar","purpose":"events","host":"api.example.com","path":"/v1/list","method":"GET","auth_type":"bearer","scope":"work"},"oauth":{"issuer":"https://auth.example.com","provider":"demo","client_id":"public","scope":"events.read","token_endpoint":"https://auth.example.com/token","access_token":"OLD_PRIVATE","refresh_token":"REFRESH_PRIVATE","token_type":"Bearer","expires_at":"2000-01-01T00:00:00Z"}}`

func fixture(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

type fakeEndpoint struct{ server string }

func (f fakeEndpoint) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.String() != "https://auth.example.com/token" {
		return nil, ErrRestricted
	}
	u, _ := url.Parse(f.server)
	r = r.Clone(r.Context())
	r.URL = u
	return http.DefaultTransport.RoundTrip(r)
}
func call(ctx context.Context, s *Store, endpoint, scope string) error {
	req, _ := http.NewRequest("GET", "https://api.example.com/v1/list", nil)
	return s.withHTTP(ctx, "workkey", req, &http.Client{}, "bearer", scope, fakeEndpoint{endpoint}, func(b []byte) error {
		if string(b) != "NEW_PRIVATE" {
			return errors.New("unexpected token")
		}
		return nil
	})
}
func TestCredentialRotation(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	s := fixture(t, dir)
	if err := s.ImportHTTP(ctx, "workkey", []byte(sample)); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.PostFormValue("refresh_token") != "REFRESH_PRIVATE" || r.PostFormValue("scope") != "events.read" {
			t.Error("bad grant")
		}
		fmt.Fprint(w, `{"access_token":"NEW_PRIVATE","refresh_token":"ROTATED_PRIVATE","token_type":"Bearer","expires_in":900}`)
	}))
	defer server.Close()
	if err := call(ctx, s, server.URL, "default"); !errors.Is(err, ErrRestricted) {
		t.Fatal(err)
	}
	if err := s.WithCredential(ctx, "workkey", func([]byte) error { t.Fatal("raw grant"); return nil }); err == nil {
		t.Fatal("raw read allowed")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if call(canceled, s, server.URL, "work") == nil || calls.Load() != 0 {
		t.Fatal("permission bypass")
	}
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		store := fixture(t, dir)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := call(ctx, store, server.URL, "work"); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatal("duplicate refresh")
	}
	if err := s.read(ctx, s.db, "workkey", 2, func(_, _ string, b []byte) error {
		var e envelope
		if json.Unmarshal(b, &e) != nil || e.OAuth.Refresh != "ROTATED_PRIVATE" {
			t.Fatal("rotation lost")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, session := range []string{"one", "two"} {
		result, err := s.FindRecipe(ctx, session, "events", "work")
		if err != nil || !strings.Contains(result, "agenda") || strings.Contains(result, "PRIVATE") || strings.Contains(result, "auth.example") {
			t.Fatal("unsafe discovery")
		}
	}
	if out, _ := s.FindRecipe(ctx, "two", "calendar", "default"); out != "[]" {
		t.Fatal("scope leak")
	}
	if err := s.RevokeHTTP(ctx, "workkey"); err != nil {
		t.Fatal(err)
	}
	if err := call(ctx, s, server.URL, "work"); !errors.Is(err, ErrRevoked) {
		t.Fatal(err)
	}
}
func TestCredentialFailure(t *testing.T) {
	for _, tc := range []struct {
		body string
		want error
	}{
		{`{"error":"invalid_grant","error_description":"REFRESH_PRIVATE"}`, ErrReauthorize},
		{`{"error":"revoked"}`, ErrRevoked},
		{`{"token_type":"Bearer","access_token":"NEW_PRIVATE","expires_in":60,"scope":"admin"}`, ErrReauthorize},
		{"network", ErrRetry},
	} {
		s := fixture(t, t.TempDir())
		ctx := context.Background()
		if err := s.ImportHTTP(ctx, "workkey", []byte(sample)); err != nil {
			t.Fatal(err)
		}
		var count atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			count.Add(1)
			if tc.body == "network" {
				panic(http.ErrAbortHandler)
			}
			fmt.Fprint(w, tc.body)
		}))
		for i := 0; i < 2; i++ {
			if err := call(ctx, s, srv.URL, "work"); !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
		}
		srv.Close()
		if count.Load() != 1 {
			t.Fatal("no backoff")
		}
		if err := s.read(ctx, s.db, "workkey", 2, func(_, _ string, b []byte) error {
			if !strings.Contains(string(b), "OLD_PRIVATE") {
				t.Fatal("lost old grant")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}
func TestCredentialCompatibilityRollback(t *testing.T) {
	ctx := context.Background()
	s := fixture(t, t.TempDir())
	if err := s.Put(ctx, "workkey", "generic", "", "legacy"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`CREATE TRIGGER fail BEFORE INSERT ON credential_recipes BEGIN SELECT RAISE(ABORT,'failure'); END`); err != nil {
		t.Fatal(err)
	}
	if s.ImportHTTP(ctx, "workkey", []byte(sample)) == nil {
		t.Fatal("expected failure")
	}
	if err := s.WithCredential(ctx, "workkey", func(b []byte) error {
		if string(b) != "legacy" {
			t.Fatal("lost legacy")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{strings.Replace(sample, "agenda", "OLD_PRIVATE", 1), strings.Replace(sample, "/v1/list", "/v1/list?token=bad", 1), strings.Replace(sample, "https://auth.example.com/token", "https://evil.example.com/token", 1)} {
		if !errors.Is(s.ImportHTTP(ctx, "workkey", []byte(bad)), ErrProfile) {
			t.Fatal("unsafe profile")
		}
	}
	req, _ := http.NewRequest("GET", "https://wrong.example.com/v1/list", nil)
	if (Recipe{Host: "api.example.com", Path: "/v1/list", Auth: "bearer", Method: "GET"}).allows(req, "bearer") {
		t.Fatal("host bypass")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if _, err := restrictedTransport().DialContext(ctx, "tcp", "127.0.0.1:443"); !errors.Is(err, ErrRestricted) {
		t.Fatal("loopback allowed")
	}
}
