package behavior

import "testing"

func TestSameFingerprintProducesOneProposal(t *testing.T) {
	store := &Store{}
	open := map[string]bool{}
	first, ok := store.Opportunity("user-1", 1, Intent{
		Project: "Desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the failing crate"}, Evidence: []string{"e1"},
	}, open)
	if !ok || first.MergeIntoExisting || first.ProposalID == "" {
		t.Fatalf("first = %+v ok=%v", first, ok)
	}
	open[first.Fingerprint] = true
	second, ok := store.Opportunity("user-1", 2, Intent{
		Project: " desk ", Goal: "Fix   the build", Question: "Why does cargo test fail",
		AcceptanceCriteria: []string{"name the failing crate"}, Evidence: []string{"e2"},
	}, open)
	if !ok || !second.MergeIntoExisting || second.ProposalID != "" {
		t.Fatalf("same fingerprint created another proposal: %+v", second)
	}
	if second.Fingerprint != first.Fingerprint {
		t.Fatal("normalized fingerprint diverged")
	}
}

func TestDifferentQuestionIsADifferentProposal(t *testing.T) {
	store := &Store{}
	left, ok := store.Opportunity("user-1", 1, Intent{
		Project: "desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the crate"},
	}, nil)
	if !ok {
		t.Fatal("left missing")
	}
	right, ok := store.Opportunity("user-1", 1, Intent{
		Project: "desk", Goal: "fix the build", Question: "why does go test fail",
		AcceptanceCriteria: []string{"name the package"},
	}, map[string]bool{left.Fingerprint: true})
	if !ok || right.MergeIntoExisting || right.Fingerprint == left.Fingerprint {
		t.Fatalf("different question was merged: %+v", right)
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
	store := &Store{}
	if proposal, ok := store.Opportunity("user-1", 3, Intent{Unknown: true, Question: "maybe", AcceptanceCriteria: []string{"x"}}, nil); ok {
		t.Fatalf("unknown produced %+v", proposal)
	}
	if proposal, ok := store.Opportunity("user-1", 3, Intent{Project: "p", Goal: "g"}, nil); ok {
		t.Fatalf("intent without a question produced %+v", proposal)
	}
	if proposal, ok := store.Opportunity("user-1", 3, Intent{Question: "what changed"}, nil); ok {
		t.Fatalf("intent without acceptance produced %+v", proposal)
	}
}
