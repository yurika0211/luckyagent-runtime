package credentials

import (
	"context"
	"testing"
)

func TestCredentialRuleLifetime(t *testing.T) {
	dir := t.TempDir()
	s := fixture(t, dir)
	ctx := context.Background()
	if err := s.Put(ctx, "demo", "generic", "work", "PRIVATE"); err != nil {
		t.Fatal(err)
	}
	a := Action{Principal: "alice", Caller: "cli", Operation: "read", Credential: "demo", Scope: "work", Session: "first", Template: "fixed", Parameters: map[string]any{"limit": 1}}
	check := func(a Action, want bool) {
		t.Helper()
		got, err := s.RuleDecision(ctx, a)
		if err != nil || got != want {
			t.Fatal("decision", got, err)
		}
	}
	check(a, false)
	if s.Remember(ctx, a, "allow") == nil {
		t.Fatal("one-time persisted")
	}
	if err := s.Remember(ctx, a, "allow_session"); err != nil {
		t.Fatal(err)
	}
	check(a, true)
	a.Session = "second"
	check(a, false)
	if err := s.Remember(ctx, a, "allow_always"); err != nil {
		t.Fatal(err)
	}
	s = fixture(t, dir)
	a.Session = "third"
	check(a, true)
	b := a
	b.Principal = "bob"
	check(b, false)
	b = a
	b.Template = "different"
	check(b, false)
	b = a
	b.Parameters = map[string]any{"limit": 2}
	check(b, false)
	rows, err := s.Rules(ctx)
	if err != nil || len(rows) != 2 {
		t.Fatal(err)
	}
	for _, r := range rows {
		if err = s.RevokeRule(ctx, r.ID); err != nil {
			t.Fatal(err)
		}
	}
	check(a, false)
}
