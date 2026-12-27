package credentials

import (
	"context"
	"strings"
	"testing"
)

func TestCredentialScopedSemanticProjection(t *testing.T) {
	s := fixture(t, t.TempDir())
	ctx := context.Background()
	if err := s.ImportHTTP(ctx, "workkey", []byte(sample)); err != nil {
		t.Fatal(err)
	}
	other := strings.Replace(strings.Replace(sample, "work", "other", 1), "calendar", "hidden", 1)
	if err := s.ImportHTTP(ctx, "otherkey", []byte(other)); err != nil {
		t.Fatal(err)
	}
	calls := 0
	ranked := WithRecipeRanker(ctx, func(_ context.Context, q string, docs []string) int {
		calls++
		if len(docs) != 1 || docs[0] != "calendar events" || q != "schedule" {
			t.Fatal("unexpected vector payload")
		}
		return 0
	})
	if out, err := s.FindRecipe(ranked, "second", "schedule", "work"); err != nil || !strings.Contains(out, "workkey") || strings.Contains(out, "otherkey") || strings.Contains(out, "PRIVATE") {
		t.Fatal("scope leak", err)
	}
	if _, err := s.FindRecipe(ranked, "", "schedule", "work"); err == nil {
		t.Fatal("anonymous discovery")
	}
	for _, q := range []string{"REFRESH_PRIVATE", "calendar"} {
		_, _ = s.FindRecipe(ranked, "second", q, "work")
	}
	if calls != 1 {
		t.Fatal("unexpected vector request")
	}
	changed := WithRecipeRanker(ctx, func(context.Context, string, []string) int {
		if err := s.RevokeHTTP(ctx, "workkey"); err != nil {
			t.Fatal(err)
		}
		return 0
	})
	if out, err := s.FindRecipe(changed, "second", "schedule", "work"); err != nil || out != "[]" {
		t.Fatal("stale grant returned", err)
	}
}
