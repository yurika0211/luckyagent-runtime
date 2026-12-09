package behavior

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func seedHeadSnapshot(t *testing.T, store *Store, now time.Time) (uint64, uint64) {
	t.Helper()
	ctx := context.Background()
	gen, err := store.bumpDeviceGrant(ctx, nil, "user-1", "own_focus", "dev-a", true, false, utc(now))
	if err != nil {
		t.Fatalf("bumpDeviceGrant: %v", err)
	}
	if _, err := store.db.ExecContext(ctx, `
		INSERT INTO intent_snapshots (
			snapshot_id, seq, source_batch_id, scope_id, body,
			observed_until, valid_until, authorization_scope, grant_generation,
			current, source, device_id, consumed, consume_reason
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, 0, '')`,
		"snap-1", 1, "batch-1", "user-1", `{"goal":"check"}`,
		utc(now), utc(now.Add(time.Hour)), "own_focus", gen, "own_focus", "dev-a",
	); err != nil {
		t.Fatalf("insert snapshot: %v", err)
	}
	if _, err := store.db.ExecContext(ctx, `
		INSERT INTO intent_snapshot_head (scope_id, seq, snapshot_id, valid_until)
		VALUES ('user-1', 1, 'snap-1', ?)`, utc(now.Add(time.Hour))); err != nil {
		t.Fatalf("insert head: %v", err)
	}
	return 1, gen
}

func TestRecommendationThreeGatesAndNoIdleReeval(t *testing.T) {
	ctx := context.Background()
	store, err := Open(filepath.Join(t.TempDir(), "behavior.db"))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer store.Close()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	headSeq, gen := seedHeadSnapshot(t, store, now)

	// Reject raw tool output in summary.
	if _, err := store.StageRecommendation(ctx, Recommendation{
		RecommendationID: "rec-bad",
		ScopeID:          "user-1",
		TaskID:           "t-1",
		ResultRef:        "res-1",
		SafeTitle:        "title",
		SafeSummary:      "tool_output: secret stdout",
	}, now); err == nil {
		t.Fatal("expected StageRecommendation to reject raw tool_output")
	}

	// Stale intent seq stays Held.
	stale, err := store.StageRecommendation(ctx, Recommendation{
		RecommendationID:   "rec-stale",
		ScopeID:            "user-1",
		TaskID:             "t-stale",
		ResultRef:          "res-stale",
		SafeTitle:          "Old insight",
		SafeSummary:        "Safe summary only",
		EvaluatedIntentSeq: headSeq + 99,
		GrantSource:        "own_focus",
		GrantDeviceID:      "dev-a",
		GrantGeneration:    gen,
	}, now)
	if err != nil {
		t.Fatalf("StageRecommendation stale: %v", err)
	}
	var worthCalls atomic.Int32
	worthFn := func(context.Context, Recommendation) (bool, error) {
		worthCalls.Add(1)
		return true, nil
	}
	activityFn := func(state string) bool { return state == "idle" }

	gotStale, err := store.EvaluateRecommendation(ctx, "user-1", stale.RecommendationID, "idle", "v1", worthFn, activityFn, now)
	if err != nil {
		t.Fatalf("EvaluateRecommendation stale: %v", err)
	}
	if gotStale.State != RecStateHeld {
		t.Fatalf("stale state = %s, want held", gotStale.State)
	}

	// Valid recommendation passes all 3 gates once; repeated scans do not re-call worthFn.
	rec, err := store.StageRecommendation(ctx, Recommendation{
		RecommendationID: "rec-1",
		ScopeID:          "user-1",
		TaskID:           "t-1",
		SessionID:        "sess-1",
		ResultRef:        "res-1",
		SafeTitle:        "PR summary ready",
		SafeSummary:      "Found 2 pending checks",
		GrantSource:      "own_focus",
		GrantDeviceID:    "dev-a",
		GrantGeneration:  gen,
	}, now)
	if err != nil {
		t.Fatalf("StageRecommendation: %v", err)
	}
	for i := 0; i < 5; i++ {
		rec, err = store.EvaluateRecommendation(ctx, "user-1", rec.RecommendationID, "idle", "v1", worthFn, activityFn, now.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatalf("EvaluateRecommendation scan %d: %v", i, err)
		}
		if rec.State != RecStateEligible {
			t.Fatalf("scan %d state = %s, want eligible", i, rec.State)
		}
	}
	if worthCalls.Load() != 1 {
		t.Fatalf("worthCalls = %d, want 1 across 5 identical scans", worthCalls.Load())
	}

	// Activity becomes busy -> demotes Eligible back to Held.
	rec, err = store.EvaluateRecommendation(ctx, "user-1", rec.RecommendationID, "typing_fast", "v1", worthFn, activityFn, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("EvaluateRecommendation busy: %v", err)
	}
	if rec.State != RecStateHeld {
		t.Fatalf("busy state = %s, want held", rec.State)
	}
}

func TestGlobalClaimAckUnknownAndQuotaRace(t *testing.T) {
	ctx := context.Background()
	store, err := Open(filepath.Join(t.TempDir(), "behavior.db"))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer store.Close()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	_, gen := seedHeadSnapshot(t, store, now)

	for _, id := range []string{"rec-a", "rec-b"} {
		if _, err := store.StageRecommendation(ctx, Recommendation{
			RecommendationID: id,
			ScopeID:          "user-1",
			TaskID:           "task-" + id,
			ResultRef:        "ref-" + id,
			SafeTitle:        "Title " + id,
			SafeSummary:      "Summary " + id,
			GrantSource:      "own_focus",
			GrantDeviceID:    "dev-a",
			GrantGeneration:  gen,
		}, now); err != nil {
			t.Fatalf("StageRecommendation %s: %v", id, err)
		}
		if _, err := store.EvaluateRecommendation(ctx, "user-1", id, "idle", "v1", nil, nil, now); err != nil {
			t.Fatalf("EvaluateRecommendation %s: %v", id, err)
		}
	}

	// Two devices race to claim rec-a -> only 1 succeeds.
	var wins atomic.Int32
	var winClaim DeliveryClaim
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, dev := range []string{"dev-1", "dev-2"} {
		wg.Add(1)
		go func(d string) {
			defer wg.Done()
			<-start
			clm, ok, err := store.ClaimRecommendation(ctx, "user-1", "rec-a", d, 2, now)
			if err == nil && ok {
				wins.Add(1)
				mu.Lock()
				winClaim = clm
				mu.Unlock()
			}
		}(dev)
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("concurrent claim wins = %d, want 1", wins.Load())
	}

	// Mark Unknown -> second device still cannot claim; wrong device cannot reconcile.
	if err := store.MarkDeliveryUnknown(ctx, "user-1", "rec-a", winClaim.DeviceID, winClaim.ClaimToken, now); err != nil {
		t.Fatalf("MarkDeliveryUnknown: %v", err)
	}
	if _, _, err := store.ClaimRecommendation(ctx, "user-1", "rec-a", "other-dev", 2, now); !errors.Is(err, ErrAlreadyClaimed) {
		t.Fatalf("other device claim while unknown err = %v, want ErrAlreadyClaimed", err)
	}
	if err := store.ReconcileUnknownDelivery(ctx, "user-1", "rec-a", "other-dev", winClaim.ClaimToken, ReconcileNeverSubmitted, now); !errors.Is(err, ErrDeviceMismatch) {
		t.Fatalf("wrong device reconcile err = %v, want ErrDeviceMismatch", err)
	}

	// ReconcileNeverSubmitted frees quota and returns rec-a to Eligible.
	if err := store.ReconcileUnknownDelivery(ctx, "user-1", "rec-a", winClaim.DeviceID, winClaim.ClaimToken, ReconcileNeverSubmitted, now); err != nil {
		t.Fatalf("ReconcileNeverSubmitted: %v", err)
	}
	recA, _ := store.GetRecommendation(ctx, "rec-a")
	if recA.State != RecStateEligible {
		t.Fatalf("rec-a after ReconcileNeverSubmitted = %s, want eligible", recA.State)
	}

	// Daily limit = 1: rec-a claims it, rec-b stays Held with ErrAttentionQuota.
	clmA, ok, err := store.ClaimRecommendation(ctx, "user-1", "rec-a", "dev-1", 1, now)
	if err != nil || !ok {
		t.Fatalf("Claim rec-a: ok=%v err=%v", ok, err)
	}
	if _, _, err := store.ClaimRecommendation(ctx, "user-1", "rec-b", "dev-1", 1, now); !errors.Is(err, ErrAttentionQuota) {
		t.Fatalf("Claim rec-b err = %v, want ErrAttentionQuota", err)
	}
	recB, _ := store.GetRecommendation(ctx, "rec-b")
	if recB.State != RecStateHeld {
		t.Fatalf("rec-b when quota exhausted = %s, want held", recB.State)
	}

	// AckDelivery once, then repeat ACK -> idempotent, does not reset last_consumed_at.
	already, err := store.AckDelivery(ctx, "user-1", "rec-a", "dev-1", clmA.ClaimToken, now.Add(time.Minute))
	if err != nil || already {
		t.Fatalf("first AckDelivery: already=%v err=%v", already, err)
	}
	already, err = store.AckDelivery(ctx, "user-1", "rec-a", "dev-1", clmA.ClaimToken, now.Add(10*time.Minute))
	if err != nil || !already {
		t.Fatalf("repeat AckDelivery: already=%v err=%v", already, err)
	}
	var lastConsumed string
	if err := store.db.QueryRowContext(ctx, `SELECT last_consumed_at FROM attention_daily_budget WHERE scope_id = 'user-1'`).Scan(&lastConsumed); err != nil {
		t.Fatalf("query last_consumed_at: %v", err)
	}
	if lastConsumed != utc(now.Add(time.Minute)) {
		t.Fatalf("last_consumed_at = %s, want %s (repeat ACK must not reset cooldown)", lastConsumed, utc(now.Add(time.Minute)))
	}
}

func TestRevokeGrantInvalidatesInFlightAndPreservesCompleted(t *testing.T) {
	ctx := context.Background()
	store, err := Open(filepath.Join(t.TempDir(), "behavior.db"))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer store.Close()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	_, gen := seedHeadSnapshot(t, store, now)
	collector := newCollector(t, store)

	if err := store.BindProactiveTask(ctx, ProactiveTaskBinding{
		TaskID:          "task-inflight",
		ScopeID:         "user-1",
		ProposalID:      "prop-1",
		SnapshotSeq:     1,
		GrantSource:     "own_focus",
		GrantDeviceID:   "dev-a",
		GrantGeneration: gen,
		State:           TaskBindingRunning,
	}, now); err != nil {
		t.Fatalf("BindProactiveTask inflight: %v", err)
	}
	if err := store.BindProactiveTask(ctx, ProactiveTaskBinding{
		TaskID:          "task-done",
		ScopeID:         "user-1",
		ProposalID:      "prop-0",
		SnapshotSeq:     1,
		GrantSource:     "own_focus",
		GrantDeviceID:   "dev-a",
		GrantGeneration: gen,
		State:           TaskBindingCompleted,
		ResultSummary:   "completed history",
	}, now); err != nil {
		t.Fatalf("BindProactiveTask done: %v", err)
	}
	if _, err := store.StageRecommendation(ctx, Recommendation{
		RecommendationID: "rec-live",
		ScopeID:          "user-1",
		TaskID:           "task-inflight",
		ResultRef:        "ref-live",
		SafeTitle:        "Live",
		SafeSummary:      "Summary",
		GrantSource:      "own_focus",
		GrantDeviceID:    "dev-a",
		GrantGeneration:  gen,
	}, now); err != nil {
		t.Fatalf("StageRecommendation: %v", err)
	}
	if _, err := store.EvaluateRecommendation(ctx, "user-1", "rec-live", "idle", "v1", nil, nil, now); err != nil {
		t.Fatalf("EvaluateRecommendation: %v", err)
	}

	if _, err := collector.RevokeDevice(ctx, "user-1", SourceOwnFocus, "dev-a", now.Add(time.Minute)); err != nil {
		t.Fatalf("RevokeDevice: %v", err)
	}

	// Old snapshot cannot resume.
	canResume, err := store.CanResumeSnapshot(ctx, "user-1", 1, now.Add(2*time.Minute))
	var revokedErr ErrGrantRevoked
	if canResume || !errors.As(err, &revokedErr) {
		t.Fatalf("CanResumeSnapshot = (%v, %v), want (false, ErrGrantRevoked)", canResume, err)
	}

	// In-flight task flagged pause_requested + needs_revalidation; completed task preserved.
	inflight, err := store.GetProactiveTaskBinding(ctx, "task-inflight")
	if err != nil {
		t.Fatalf("GetProactiveTaskBinding inflight: %v", err)
	}
	if !inflight.PauseRequested || !inflight.NeedsRevalidation || inflight.State != TaskBindingSuspended {
		t.Fatalf("unexpected inflight binding after revoke: %+v", inflight)
	}
	done, err := store.GetProactiveTaskBinding(ctx, "task-done")
	if err != nil || done.State != TaskBindingCompleted || done.ResultSummary != "completed history" {
		t.Fatalf("completed task history must stay intact, got %+v err=%v", done, err)
	}

	// Recommendation demoted to Held with NeedsRevalidation.
	rec, err := store.GetRecommendation(ctx, "rec-live")
	if err != nil {
		t.Fatalf("GetRecommendation: %v", err)
	}
	if rec.State != RecStateHeld || !rec.NeedsRevalidation {
		t.Fatalf("rec after revoke = %+v, want held + NeedsRevalidation", rec)
	}
}
