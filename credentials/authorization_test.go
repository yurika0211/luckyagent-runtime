package credentials

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const authorizationSpec = `{"recipe":{"alias":"agenda","service":"calendar","purpose":"events","host":"api.example.com","path":"/v1/list","method":"GET","auth_type":"bearer","scope":"work"},"authorization_endpoint":"https://auth.example.com/authorize","oauth":{"issuer":"https://auth.example.com","provider":"demo","client_id":"public","scope":"events.read","token_endpoint":"https://auth.example.com/token","revocation_endpoint":"https://auth.example.com/revoke"}}`

func TestCredentialBrowserGrant(t *testing.T) {
	s := fixture(t, t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	var challenge, redirect string
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		v := r.PostFormValue("code_verifier")
		h := sha256.Sum256([]byte(v))
		if len(v) < 43 || base64.RawURLEncoding.EncodeToString(h[:]) != challenge || r.PostFormValue("code") != "FAKE_CODE" || r.PostFormValue("redirect_uri") != redirect || r.PostFormValue("grant_type") != "authorization_code" {
			t.Error("incorrect PKCE binding")
		}
		fmt.Fprint(w, `{"token_type":"bearer","access_token":"NEW_PRIVATE","refresh_token":"REFRESH_PRIVATE","expires_in":300}`)
	}))
	defer server.Close()
	present := func(link string) error {
		u, err := url.Parse(link)
		if err != nil {
			return err
		}
		p := u.Query()
		redirect = p.Get("redirect_uri")
		challenge = p.Get("code_challenge")
		if !strings.HasPrefix(redirect, "http://127.0.0.1:") || p.Get("scope") != "events.read" || p.Get("code_challenge_method") != "S256" || p.Get("state") == "" || p.Has("code_verifier") {
			t.Fatal("unsafe authorization URL")
		}
		for _, state := range []string{"wrong", p.Get("state")} {
			resp, err := http.Get(redirect + "?code=FAKE_CODE&state=" + state)
			if err != nil {
				return err
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if strings.Contains(string(b), "FAKE_CODE") || state == "wrong" && resp.StatusCode != 400 || state != "wrong" && resp.StatusCode != 200 {
				t.Fatal("callback response")
			}
		}
		return nil
	}
	if err := s.authorize(ctx, "workkey", []byte(authorizationSpec), present, fakeEndpoint{server.URL}); err != nil {
		t.Fatal(err)
	}
	if err := call(ctx, s, server.URL, "work"); err != nil || requests.Load() != 1 {
		t.Fatal("grant not saved", err)
	}
	if _, err := http.Get(redirect); err == nil {
		t.Fatal("listener remains open")
	}
}

func TestCredentialCallbackValidation(t *testing.T) {
	c := callback{host: "127.0.0.1:5050", state: "abc", issuer: "https://auth.example.com", done: make(chan string, 1)}
	invoke := func(path, host string) int {
		r := httptest.NewRequest("GET", path, nil)
		r.Host = host
		r.RemoteAddr = "127.0.0.1:5000"
		w := httptest.NewRecorder()
		c.ServeHTTP(w, r)
		return w.Code
	}
	valid := "/oauth/callback?state=abc&code=fake"
	for _, bad := range []string{valid + "&code=bad", valid + "&state=x", valid + "&error=denied", valid + "&iss=wrong", "/bad?state=abc&code=x", "/oauth/callback?code=x"} {
		if invoke(bad, c.host) != 400 {
			t.Fatal("invalid callback accepted")
		}
	}
	if invoke(valid, "evil.example") != 400 || invoke(valid, c.host) != 200 || invoke(valid, c.host) != 409 {
		t.Fatal("host or replay check")
	}
	s := fixture(t, t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := s.authorize(ctx, "demo", []byte(authorizationSpec), func(string) error { return nil }, fakeEndpoint{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	for _, path := range []string{"authorize", "token", "revoke"} {
		invalid := strings.Replace(authorizationSpec, "auth.example.com/"+path, "evil.example.com/"+path, 1)
		if err := s.AuthorizeHTTP(context.Background(), "demo", []byte(invalid), func(string) error { t.Fatal("untrusted URL"); return nil }); !errors.Is(err, ErrProfile) {
			t.Fatal(err)
		}
	}
}

type revokeTransport struct{ base string }

func (f revokeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.String() != "https://auth.example.com/revoke" {
		return nil, ErrRestricted
	}
	u, _ := url.Parse(f.base)
	r := req.Clone(req.Context())
	r.URL = u
	return http.DefaultTransport.RoundTrip(r)
}
func TestCredentialRemoteRevocation(t *testing.T) {
	for _, code := range []int{200, 503, 307} {
		s := fixture(t, t.TempDir())
		ctx := context.Background()
		withEndpoint := strings.Replace(sample, `"provider"`, `"revocation_endpoint":"https://auth.example.com/revoke","provider"`, 1)
		if err := s.ImportHTTP(ctx, "workkey", []byte(withEndpoint)); err != nil {
			t.Fatal(err)
		}
		var count atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := call(ctx, s, "", "work"); !errors.Is(err, ErrRevoked) {
				t.Error("local access still active")
			}
			expected := map[string]string{"refresh_token": "REFRESH_PRIVATE", "access_token": "OLD_PRIVATE"}
			if r.Method != "POST" || r.PostFormValue("client_id") != "public" || r.PostFormValue("token") != expected[r.PostFormValue("token_type_hint")] {
				t.Error("invalid request")
			}
			count.Add(1)
			w.Header().Set("Location", "https://evil.example.com")
			w.WriteHeader(code)
			fmt.Fprint(w, "REFRESH_PRIVATE")
		}))
		err := s.revoke(ctx, "workkey", revokeTransport{server.URL})
		server.Close()
		if code == 200 && err != nil || code != 200 && !errors.Is(err, ErrRemoteUnconfirmed) || count.Load() != 2 {
			t.Fatal("unexpected revoke outcome", err)
		}
	}
	s := fixture(t, t.TempDir())
	ctx := context.Background()
	if err := s.ImportHTTP(ctx, "workkey", []byte(sample)); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(s.revoke(ctx, "workkey", fakeEndpoint{}), ErrRemoteUnsupported) || !errors.Is(call(ctx, s, "", "work"), ErrRevoked) {
		t.Fatal("missing endpoint fallback")
	}
}
