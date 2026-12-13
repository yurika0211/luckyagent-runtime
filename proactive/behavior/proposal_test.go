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
	if strings.Count(body, "e2") != 1 {
		t.Fatalf("repeat merge duplicated evidence: %s", body)
	}
}

func TestDifferentQuestionIsADifferentProposal(t *testing.T) {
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

func TestCloseProposalDropsItFromOpenList(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	headForProposal(t, store, "user-1", 1)
	created, ok, err := store.Opportunity(ctx, "user-1", 1, Intent{
		Project: "desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the failing crate"},
	})
	if err != nil || !ok {
		t.Fatalf("create: %+v ok=%v err=%v", created, ok, err)
	}
	var open int
	if err := store.db.QueryRow(`SELECT open FROM behavior_proposals WHERE proposal_id = ?`, created.ProposalID).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if open != 1 {
		t.Fatalf("open after insert = %d", open)
	}
	listed, err := store.ListProposals(ctx, "user-1", true)
	if err != nil || len(listed) != 1 || listed[0].ProposalID != created.ProposalID {
		t.Fatalf("open list after insert = %+v err=%v", listed, err)
	}
	if err := store.CloseProposal(ctx, "user-1", created.ProposalID); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT open FROM behavior_proposals WHERE proposal_id = ?`, created.ProposalID).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if open != 0 {
		t.Fatalf("open after close = %d", open)
	}
	listed, err = store.ListProposals(ctx, "user-1", true)
	if err != nil || len(listed) != 0 {
		t.Fatalf("open list after close = %+v err=%v", listed, err)
	}
	all, err := store.ListProposals(ctx, "user-1", false)
	if err != nil || len(all) != 1 {
		t.Fatalf("closed proposal left the full list: %+v err=%v", all, err)
	}
	if err := store.CloseProposal(ctx, "user-1", created.Fingerprint); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT open FROM behavior_proposals WHERE proposal_id = ?`, created.ProposalID).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if open != 0 {
		t.Fatalf("second close changed open to %d", open)
	}
}

func TestExpiredSnapshotIsNotAnOpenProposal(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	headForProposal(t, store, "user-1", 1)
	created, ok, err := store.Opportunity(ctx, "user-1", 1, Intent{
		Project: "desk", Goal: "fix the build", Question: "why does the snapshot expire",
		AcceptanceCriteria: []string{"name the deadline"},
	})
	if err != nil || !ok {
		t.Fatalf("create: %+v ok=%v err=%v", created, ok, err)
	}
	past := utc(time.Now().UTC().Add(-time.Minute))
	if _, err := store.db.Exec(`UPDATE intent_snapshots SET valid_until = ? WHERE scope_id = ? AND seq = 1`, past, "user-1"); err != nil {
		t.Fatal(err)
	}
	listed, err := store.ListProposals(ctx, "user-1", true)
	if err != nil || len(listed) != 0 {
		t.Fatalf("expired proposal stayed open: %+v err=%v", listed, err)
	}
	var open int
	if err := store.db.QueryRow(`SELECT open FROM behavior_proposals WHERE proposal_id = ?`, created.ProposalID).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if open != 1 {
		t.Fatalf("expiry filter wrote open = %d", open)
	}
	all, err := store.ListProposals(ctx, "user-1", false)
	if err != nil || len(all) != 1 || all[0].ProposalID != created.ProposalID {
		t.Fatalf("expired proposal missing from full list: %+v err=%v", all, err)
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

func TestMergeMovesProposalOffExpiredSnapshot(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	intent := Intent{
		Project: "desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the failing crate"}, Evidence: []string{"e1"},
	}
	headForProposal(t, store, "user-1", 1)
	created, ok, err := store.Opportunity(ctx, "user-1", 1, intent)
	if err != nil || !ok {
		t.Fatalf("create: %+v ok=%v err=%v", created, ok, err)
	}
	// Head moves to seq 2 and the first snapshot expires.
	headForProposal(t, store, "user-1", 2)
	past := utc(time.Now().UTC().Add(-time.Minute))
	if _, err := store.db.Exec(`UPDATE intent_snapshots SET valid_until = ? WHERE scope_id = ? AND seq = 1`, past, "user-1"); err != nil {
		t.Fatal(err)
	}
	intent.Evidence = []string{"e2"}
	merged, ok, err := store.Opportunity(ctx, "user-1", 2, intent)
	if err != nil || !ok || merged.Outcome != OutcomeMerged || merged.ProposalID != created.ProposalID || merged.SnapshotSeq != 2 {
		t.Fatalf("merge: %+v ok=%v err=%v", merged, ok, err)
	}
	var seq uint64
	if err := store.db.QueryRow(`SELECT snapshot_seq FROM behavior_proposals`).Scan(&seq); err != nil || seq != 2 {
		t.Fatalf("stored snapshot_seq = %d err=%v", seq, err)
	}
	listed, err := store.ListProposals(ctx, "user-1", true)
	if err != nil || len(listed) != 1 || listed[0].ProposalID != created.ProposalID || listed[0].SnapshotSeq != 2 {
		t.Fatalf("active proposal missing from open list: %+v err=%v", listed, err)
	}
}

func TestClosedProposalDoesNotAbsorbNewOccurrence(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	intent := Intent{
		Project: "desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the failing crate"}, Evidence: []string{"e1"},
	}
	headForProposal(t, store, "user-1", 1)
	first, ok, err := store.Opportunity(ctx, "user-1", 1, intent)
	if err != nil || !ok {
		t.Fatalf("create: %+v ok=%v err=%v", first, ok, err)
	}
	if err := store.CloseProposal(ctx, "user-1", first.ProposalID); err != nil {
		t.Fatal(err)
	}
	headForProposal(t, store, "user-1", 2)
	intent.Evidence = []string{"e2"}
	again, ok, err := store.Opportunity(ctx, "user-1", 2, intent)
	if err != nil || !ok || again.Outcome != OutcomeCreated || again.MergeIntoExisting || again.SnapshotSeq != 2 {
		t.Fatalf("closed proposal absorbed the new occurrence: %+v ok=%v err=%v", again, ok, err)
	}
	listed, err := store.ListProposals(ctx, "user-1", true)
	if err != nil || len(listed) != 1 || listed[0].ProposalID != again.ProposalID {
		t.Fatalf("new occurrence not in open list: %+v err=%v", listed, err)
	}
	if len(listed[0].Evidence) != 1 || listed[0].Evidence[0] != "e2" {
		t.Fatalf("reopened proposal carried stale evidence: %+v", listed[0].Evidence)
	}
	var rows int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_proposals`).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("rows = %d err=%v", rows, err)
	}
}
