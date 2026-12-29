package credentials

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestCredentialMetadataLegacyAndIsolation(t *testing.T) {
	ctx := context.Background()
	s := fixture(t, t.TempDir())
	for _, id := range []string{"admin-demo", "admin-other", "admin-extra", "admin", "admin-final"} {
		if err := s.Put(ctx, id, "generic", "default", "SYNTHETIC_PRIVATE"); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Put(ctx, "admin-hidden", "generic", "other", "SYNTHETIC_PRIVATE"); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, "admin-provider", "llm_api_key", "default", "SYNTHETIC_PRIVATE"); err != nil {
		t.Fatal(err)
	}
	m, err := s.FindMetadata(ctx, "Admin", "", "generic")
	if err != nil || len(m) != 3 || m[0].Ref != "admin" || m[1].Ref != "admin-demo" || m[1].State != "legacy" || m[1].Purpose != "" || m[1].Alias != "" {
		t.Fatal("legacy ranking", err)
	}
	b, _ := json.Marshal(m)
	for _, bad := range []string{"PRIVATE", "hidden", "provider", "ciphertext", "nonce", "wrapped", "purpose", "alias", "http"} {
		if strings.Contains(string(b), bad) {
			t.Fatal("unexpected projection")
		}
	}
	for _, q := range []string{"", "*", "%", "_", "a", "../admin", "admin OR 1"} {
		if _, err := s.FindMetadata(ctx, q, "", ""); err == nil {
			t.Fatal("unsafe query")
		}
	}
	for _, q := range []string{"nope", "provider", "hidden", "generic"} {
		if out, err := s.FindMetadata(ctx, q, "", ""); err != nil || len(out) != 0 {
			t.Fatal("visibility")
		}
	}
	var hits int
	if err := s.db.QueryRow("SELECT count(*) FROM credential_events WHERE event='metadata_lookup'").Scan(&hits); err != nil || hits != 3 {
		t.Fatal("missing audit")
	}
}
func TestCredentialMetadataRecipeStatus(t *testing.T) {
	ctx := context.Background()
	s := fixture(t, t.TempDir())
	if err := s.ImportHTTP(ctx, "sample-ref", []byte(sample)); err != nil {
		t.Fatal(err)
	}
	if out, err := s.FindMetadata(ctx, "agenda", "work", ""); err != nil || len(out) != 0 {
		t.Fatal("expired disclosed", err)
	}
	active := strings.Replace(sample, "2000-01-01", "2099-01-01", 1)
	if err := s.ImportHTTP(ctx, "sample-ref", []byte(active)); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{"agenda", "calendar", "events", "sample-ref"} {
		out, err := s.FindMetadata(ctx, q, "work", "managed_http")
		if err != nil || len(out) != 1 || out[0].Purpose != "events" || out[0].State != "active" {
			t.Fatal("profile missing", err)
		}
	}
	if err := s.RevokeHTTP(ctx, "sample-ref"); err != nil {
		t.Fatal(err)
	}
	if out, err := s.FindMetadata(ctx, "agenda", "work", ""); err != nil || len(out) != 0 {
		t.Fatal("revoked disclosed")
	}
}

func TestNaturalMetadata(t *testing.T) {
	s := fixture(t, t.TempDir())
	ctx := context.Background()
	if err := s.Put(ctx, "admin-demo", "generic", "work", "SYNTHETIC_PRIVATE"); err != nil {
		t.Fatal(err)
	}
	if err := s.ImportHTTP(ctx, "opaque-ref", []byte(strings.Replace(sample, "2000-01-01", "2099-01-01", 1))); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ q, kind, want string }{{"please find my admin credentials", "generic", "admin-demo"}, {"帮我查 admin 凭据", "generic", "admin-demo"}, {"check calendar events", "managed_http", "opaque-ref"}} {
		hits, err := s.FindMetadata(ctx, tc.q, "work", tc.kind)
		if err != nil || len(hits) != 1 || hits[0].Ref != tc.want {
			t.Fatal(tc.q, err)
		}
	}
	ranked := WithRecipeRanker(ctx, func(ctx context.Context, q string, docs []string) int {
		if len(docs) != 1 || docs[0] != "calendar events" {
			t.Fatal("unsafe projection")
		}
		return 0
	})
	hits, err := s.FindMetadata(ranked, "check schedule", "work", "managed_http")
	if err != nil || len(hits) != 1 {
		t.Fatal(err)
	}
}
