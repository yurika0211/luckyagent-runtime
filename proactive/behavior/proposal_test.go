package behavior

import (
	"context"
	"testing"
)

func TestSameFingerprintProducesOneProposal(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	first, ok, err := store.Opportunity(ctx, "user-1", 1, Intent{
		Project: "Desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the failing crate"}, Evidence: []string{"e1"},
	})
	if err != nil || !ok || first.MergeIntoExisting || first.ProposalID == "" {
		t.Fatalf("first = %+v ok=%v err=%v", first, ok, err)
	}
	second, ok, err := store.Opportunity(ctx, "user-1", 2, Intent{
		Project: " desk ", Goal: "Fix   the build", Question: "Why does cargo test fail",
		AcceptanceCriteria: []string{"name the failing crate"}, Evidence: []string{"e2"},
	})
	if err != nil || !ok || !second.MergeIntoExisting || second.ProposalID != "" {
		t.Fatalf("same fingerprint created another proposal: %+v err=%v", second, err)
	}
	if second.Fingerprint != first.Fingerprint {
		t.Fatal("normalized fingerprint diverged")
	}
	var rows int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_proposals`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("proposal rows = %d", rows)
	}
}

func TestDifferentQuestionIsADifferentProposal(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	left, ok, err := store.Opportunity(ctx, "user-1", 1, Intent{
		Project: "desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the crate"},
	})
	if err != nil || !ok {
		t.Fatalf("left missing: %v", err)
	}
	right, ok, err := store.Opportunity(ctx, "user-1", 1, Intent{
		Project: "desk", Goal: "fix the build", Question: "why does go test fail",
		AcceptanceCriteria: []string{"name the package"},
	})
	if err != nil || !ok || right.MergeIntoExisting || right.Fingerprint == left.Fingerprint {
		t.Fatalf("different question was merged: %+v err=%v", right, err)
	}
}

func TestSimilarityDoesNotMergeDifferentFields(t *testing.T) {
	a := Fingerprint("billing", "reduce latency", "which query is slow")
	b := Fingerprint("billing", "reduce latency", "which query is slower")
	c := Fingerprint("billing-api", "reduce latency", "which query is slow")
	if a == b || a == c {
		t.Fatalf("similarity collapsed distinct fields: %s %s %s", a, b, c)
	}
}

func TestUnknownIntentProducesNoProposal(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	if proposal, ok, err := store.Opportunity(ctx, "user-1", 3, Intent{Unknown: true, Question: "maybe", AcceptanceCriteria: []string{"x"}}); ok || err != nil {
		t.Fatalf("unknown produced %+v err=%v", proposal, err)
	}
	if proposal, ok, err := store.Opportunity(ctx, "user-1", 3, Intent{Project: "p", Goal: "g"}); ok || err != nil {
		t.Fatalf("intent without a question produced %+v err=%v", proposal, err)
	}
	if proposal, ok, err := store.Opportunity(ctx, "user-1", 3, Intent{Question: "what changed"}); ok || err != nil {
		t.Fatalf("intent without acceptance produced %+v err=%v", proposal, err)
	}
}
