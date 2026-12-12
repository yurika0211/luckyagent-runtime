package behavior

import (
	"context"
	"strings"
	"testing"
	"time"
)

func headForProposal(t *testing.T, store *Store, scope string, seq uint64) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()
	if _, err := store.db.ExecContext(ctx, `
		INSERT INTO intent_snapshots (
			snapshot_id, seq, source_batch_id, scope_id, body, observed_until,
			valid_until, authorization_scope, grant_generation, current, source, device_id
		) VALUES (?, ?, 'batch', ?, '{}', ?, ?, 'collect', 1, 1, 'own_focus', 'local')`,
		scope+"-snap-"+itoa(seq), seq, scope, utc(now), utc(now.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `
		INSERT INTO intent_snapshot_head (scope_id, seq, snapshot_id, valid_until)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(scope_id) DO UPDATE SET seq = excluded.seq, snapshot_id = excluded.snapshot_id, valid_until = excluded.valid_until`,
		scope, seq, scope+"-snap-"+itoa(seq), utc(now.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	if err := store.SetDeviceGrant(ctx, scope, "own_focus", "local", 1, true, false, utc(now)); err != nil {
		t.Fatal(err)
	}
}

func TestSameFingerprintProducesOneProposal(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	headForProposal(t, store, "user-1", 1)
	first, ok, err := store.Opportunity(ctx, "user-1", 1, Intent{
		Project: "Desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the failing crate"}, Evidence: []string{"e1"},
	})
	if err != nil || !ok || first.MergeIntoExisting || first.ProposalID == "" {
		t.Fatalf("first = %+v ok=%v err=%v", first, ok, err)
	}
	second, ok, err := store.Opportunity(ctx, "user-1", 1, Intent{
		Project: " desk ", Goal: "Fix   the build", Question: "Why does cargo test fail",
		AcceptanceCriteria: []string{"name the failing crate"}, Evidence: []string{"e2"},
	})
	if err != nil || !ok || !second.MergeIntoExisting || second.ProposalID != first.ProposalID || second.Outcome != OutcomeMerged {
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
	var body string
	if err := store.db.QueryRow(`SELECT body FROM behavior_proposals`).Scan(&body); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(body, "e1") || !strings.Contains(body, "e2") {
		t.Fatalf("merge did not keep both evidence quotes: %s", body)
	}
	third, ok, err := store.Opportunity(ctx, "user-1", 1, Intent{
		Project: "desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the failing crate"}, Evidence: []string{"e2"},
	})
	if err != nil || !ok || third.ProposalID != first.ProposalID {
		t.Fatalf("repeat merge: %+v err=%v", third, err)
	}
	if err := store.db.QueryRow(`SELECT body FROM behavior_proposals`).Scan(&body); err != nil {
		t.Fatal(err)
	}
	if strings.Count(body, `"e2"`) != 1 {
		t.Fatalf("repeat merge duplicated evidence: %s", body)
	}
}

func TestQuestionDoesNotChangeFingerprint(t *testing.T) {
	left := Intent{Project: "desk", Goal: "fix the build", Question: "why does cargo test fail"}
	right := Intent{Project: "desk", Goal: "fix the build", Question: "why does go test fail"}
	if Fingerprint(left) != Fingerprint(right) {
		t.Fatal("question rewrite produced a different fingerprint")
	}
	if Fingerprint(left) == Fingerprint(Intent{Project: "other", Goal: left.Goal, Question: left.Question}) {
		t.Fatal("different project shared a fingerprint")
	}
	if Fingerprint(left) == Fingerprint(Intent{Project: left.Project, Goal: "explain the crash", Question: left.Question}) {
		t.Fatal("different goal shared a fingerprint")
	}
}

func TestNormalizedGoalSharesFingerprint(t *testing.T) {
	left := Fingerprint(Intent{Project: " Desk ", Goal: "  Fix   the build!! "})
	right := Fingerprint(Intent{Project: "desk", Goal: "fix the build"})
	if left != right {
		t.Fatal("goal normalization diverged")
	}
}

func TestSameObjectDifferentQuestionDoesNotInsertSecondOpenProposal(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	headForProposal(t, store, "user-1", 1)
	left, ok, err := store.Opportunity(ctx, "user-1", 1, Intent{
		Project: "desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the crate"}, Evidence: []string{"e1"},
	})
	if err != nil || !ok || left.MergeIntoExisting {
		t.Fatalf("left missing: %+v err=%v", left, err)
	}
	right, ok, err := store.Opportunity(ctx, "user-1", 1, Intent{
		Project: "desk", Goal: "fix the build", Question: "why does go test fail",
		AcceptanceCriteria: []string{"name the package"}, Evidence: []string{"e2"},
	})
	if err != nil || !ok || !right.MergeIntoExisting || right.ProposalID != left.ProposalID || right.Fingerprint != left.Fingerprint {
		t.Fatalf("different question inserted another open proposal: %+v err=%v", right, err)
	}
	var rows int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_proposals WHERE open = 1`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("open proposal rows = %d", rows)
	}
}

func TestDifferentProjectOrGoalInsertsAnotherProposal(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	headForProposal(t, store, "user-1", 1)
	left, ok, err := store.Opportunity(ctx, "user-1", 1, Intent{
		Project: "desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the crate"},
	})
	if err != nil || !ok {
		t.Fatalf("left missing: %v", err)
	}
	right, ok, err := store.Opportunity(ctx, "user-1", 1, Intent{
		Project: "desk", Goal: "explain the crash", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the crate"},
	})
	if err != nil || !ok || right.MergeIntoExisting || right.Fingerprint == left.Fingerprint {
		t.Fatalf("different goal was merged: %+v err=%v", right, err)
	}
	other, ok, err := store.Opportunity(ctx, "user-1", 1, Intent{
		Project: "billing", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the crate"},
	})
	if err != nil || !ok || other.MergeIntoExisting || other.Fingerprint == left.Fingerprint {
		t.Fatalf("different project was merged: %+v err=%v", other, err)
	}
	var rows int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_proposals`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 3 {
		t.Fatalf("proposal rows = %d", rows)
	}
}

func TestNonHeadSnapshotCreatesNoProposal(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	headForProposal(t, store, "user-1", 1)
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	if _, err := store.db.ExecContext(ctx, `
		INSERT INTO intent_snapshots (
			snapshot_id, seq, source_batch_id, scope_id, body, observed_until,
			valid_until, authorization_scope, grant_generation, current, source, device_id
		) VALUES ('old-snap', 2, 'batch', 'user-1', '{}', ?, ?, 'collect', 1, 0, 'own_focus', 'local')`,
		utc(now), utc(now.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	proposal, ok, err := store.Opportunity(ctx, "user-1", 2, Intent{
		Project: "p", Goal: "g", Question: "q", AcceptanceCriteria: []string{"done"},
	})
	if err != nil || ok || proposal.ProposalID != "" {
		t.Fatalf("non-head snapshot created %+v ok=%v err=%v", proposal, ok, err)
	}
}

func TestMissingSnapshotCreatesNoProposal(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	proposal, ok, err := store.Opportunity(ctx, "user-1", 9, Intent{
		Project: "p", Goal: "g", Question: "q", AcceptanceCriteria: []string{"done"},
	})
	if err != nil || ok || proposal.ProposalID != "" {
		t.Fatalf("missing snapshot created %+v ok=%v err=%v", proposal, ok, err)
	}
}

func TestUnknownIntentProducesNoProposal(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	headForProposal(t, store, "user-1", 3)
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
