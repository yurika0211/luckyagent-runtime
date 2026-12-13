package behavior

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/proactive"
	"github.com/yurika0211/luckyagent-runtime/provider"
)

type recordingProvider struct {
	content string
	got     string
	calls   int
}

func (p *recordingProvider) Name() string { return "recording" }
func (p *recordingProvider) Chat(_ context.Context, messages []provider.Message) (*provider.Response, error) {
	p.calls++
	if len(messages) > 0 {
		p.got = messages[0].Content
	}
	return &provider.Response{Content: p.content, Model: "recording"}, nil
}
func (p *recordingProvider) ChatStream(context.Context, []provider.Message) (<-chan provider.StreamChunk, error) {
	return nil, nil
}
func (p *recordingProvider) Validate() error { return nil }
func (p *recordingProvider) LastTokenUsage() (int, bool) {
	if p.calls == 0 {
		return 0, false
	}
	return 4, true
}

type fixedContext struct{ lines []ContextLine }

func (f fixedContext) Recent(context.Context, string, int) ([]ContextLine, error) {
	return f.lines, nil
}

func TestProviderSeesSanitizedSummaryAndContext(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 21, 0, 0, 0, time.UTC)
	collector := newCollector(t, store)
	generation, err := collector.Authorize(ctx, "user-1", SourceOwnFocus, now)
	if err != nil {
		t.Fatal(err)
	}
	inserted, err := collector.Record(ctx, Observation{
		EventID: "focus-real-1", Source: SourceOwnFocus, AppID: "lucky-agent",
		ScopeID: "user-1", Summary: "LuckyAgent window focused",
		GrantGeneration: generation, ObservedAt: now,
	}, now)
	if err != nil || !inserted {
		t.Fatalf("record: inserted=%v err=%v", inserted, err)
	}
	llm := &recordingProvider{content: `{
		"project":"desktop","goal":"notice own focus","question":"which window was focused",
		"confidence":0.9,"evidence":["LuckyAgent window focused"],
		"acceptance_criteria":["proposal quotes the summary"]
	}`}
	model := &ProviderModel{
		Provider: llm, Store: store, IntentValid: time.Hour, ObservedUntil: now,
		Context: fixedContext{lines: []ContextLine{{Role: "user", Text: "keep the build green"}}},
	}
	size := 1
	ttl := time.Hour
	valid := time.Hour
	task := time.Hour
	tokens := 1000
	conc := 1
	controller, err := NewController(store, Settings{
		Enabled: true, BatchSize: &size, EventTTL: &ttl, IntentValid: &valid,
		TaskValidity: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
	}, model, model.Context, "user-1")
	if err != nil {
		t.Fatal(err)
	}
	controller.now = func() time.Time { return now }
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if llm.calls != 1 {
		t.Fatalf("provider calls = %d", llm.calls)
	}
	if !strings.Contains(llm.got, "LuckyAgent window focused") || !strings.Contains(llm.got, "keep the build green") {
		t.Fatalf("provider did not receive summary and context:\n%s", llm.got)
	}
	if strings.Contains(llm.got, "batch_id") {
		t.Fatalf("prompt used the transport id as the intent input:\n%s", llm.got)
	}
	latest, ok, err := store.LatestSnapshot(ctx, "user-1", now)
	if err != nil || !ok {
		t.Fatalf("snapshot: ok=%v err=%v", ok, err)
	}
	var proposalID string
	if err := store.db.QueryRow(`SELECT proposal_id FROM behavior_proposals WHERE scope_id = 'user-1'`).Scan(&proposalID); err != nil {
		t.Fatalf("controller did not write a proposal: %v", err)
	}
	t.Logf("event_id=focus-real-1 batch_id=%s seq=%d snapshot_id=%s proposal_id=%s", latest.SourceBatchID, latest.Seq, latest.SnapshotID, proposalID)
	t.Logf("model_input=%s", llm.got)
	t.Logf("model_output=%s", llm.content)

	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if llm.calls != 1 {
		t.Fatalf("idle loop called the model again: %d", llm.calls)
	}
}

func TestUploadOffAndBudgetStopTheModel(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 21, 10, 0, 0, time.UTC)
	collector := newCollector(t, store)
	generation, err := collector.Authorize(ctx, "user-1", SourceOwnFocus, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := collector.Record(ctx, Observation{
		EventID: "focus-budget", Source: SourceOwnFocus, AppID: "lucky-agent",
		ScopeID: "user-1", Summary: "LuckyAgent window focused",
		GrantGeneration: generation, ObservedAt: now,
	}, now); err != nil {
		t.Fatal(err)
	}
	llm := &recordingProvider{content: `{"project":"p","goal":"g","question":"q","confidence":0.5,"evidence":["LuckyAgent window focused"],"acceptance_criteria":["x"]}`}
	model := &ProviderModel{Provider: llm, Store: store, IntentValid: time.Hour, ObservedUntil: now}
	size, tokens, conc := 1, 20, 1
	ttl, valid, task := time.Hour, time.Hour, time.Hour
	controller, err := NewController(store, Settings{
		Enabled: true, BatchSize: &size, EventTTL: &ttl, IntentValid: &valid,
		TaskValidity: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
	}, model, nil, "user-1")
	if err != nil {
		t.Fatal(err)
	}
	controller.now = func() time.Time { return now }
	controller.SetReservation(0, 17)
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if llm.calls != 0 {
		t.Fatalf("upload off still called the model %d times", llm.calls)
	}
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	open, err := store.OpenCount(ctx, "user-1", now)
	if err != nil {
		t.Fatal(err)
	}
	batches, err := store.SealedBatches(ctx, "user-1")
	if err != nil {
		t.Fatal(err)
	}
	upload, err := store.UploadEnabled(ctx, "user-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if llm.calls != 1 {
		t.Fatalf("calls after upload = %d open=%d sealed=%d upload=%v err=%v", llm.calls, open, len(batches), upload, controller.LastError())
	}
	if _, err := collector.Record(ctx, Observation{
		EventID: "focus-budget-2", Source: SourceOwnFocus, AppID: "lucky-agent",
		ScopeID: "user-1", Summary: "LuckyAgent window focused again",
		GrantGeneration: generation, ObservedAt: now,
	}, now); err != nil {
		t.Fatal(err)
	}
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if llm.calls != 1 {
		t.Fatalf("budget exhaustion called the model again: %d", llm.calls)
	}
}

func TestSameIntentKeepsOneProposalAndADifferentIntentAddsAnother(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 21, 10, 0, 0, time.UTC)
	collector := newCollector(t, store)
	generation, err := collector.Authorize(ctx, "user-1", SourceOwnFocus, now)
	if err != nil {
		t.Fatal(err)
	}
	record := func(id, summary string, at time.Time) {
		t.Helper()
		if _, err := collector.Record(ctx, Observation{
			EventID: id, Source: SourceOwnFocus, AppID: "lucky-agent",
			ScopeID: "user-1", Summary: summary,
			GrantGeneration: generation, ObservedAt: at,
		}, at); err != nil {
			t.Fatal(err)
		}
	}
	record("same-1", "LuckyAgent window focused", now)
	record("same-2", "LuckyAgent window focused again", now.Add(time.Second))
	same := `{
		"project":"desktop","goal":"notice own focus","question":"which window was focused",
		"confidence":0.9,"evidence":["LuckyAgent window focused"],
		"acceptance_criteria":["proposal quotes the summary"]
	}`
	other := `{
		"project":"desktop","goal":"notice own focus","question":"which window was blurred",
		"confidence":0.9,"evidence":["LuckyAgent window blurred"],
		"acceptance_criteria":["proposal quotes the blur"]
	}`
	llm := &recordingProvider{content: same}
	model := &ProviderModel{Provider: llm, Store: store, IntentValid: time.Hour, ObservedUntil: now}
	size, tokens, conc := 1, 2000, 1
	ttl, valid, task := time.Hour, time.Hour, time.Hour
	settings := Settings{
		Enabled: true, BatchSize: &size, EventTTL: &ttl, IntentValid: &valid,
		TaskValidity: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
	}
	controller, err := NewController(store, settings, model, nil, "user-1")
	if err != nil {
		t.Fatal(err)
	}
	controller.now = func() time.Time { return now }
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if controller.LastOutcome() != OutcomeCreated {
		t.Fatalf("first outcome = %s", controller.LastOutcome())
	}
	record("same-3", "LuckyAgent window focused", now.Add(2*time.Second))
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if controller.LastOutcome() != OutcomeMerged {
		t.Fatalf("second same intent outcome = %s", controller.LastOutcome())
	}
	// A later authorize bumps the live generation. The current head still
	// carries the generation it was published with, so it is not merged and
	// the reason is stored on the row.
	bumped, err := collector.Authorize(ctx, "user-1", SourceOwnFocus, now.Add(4*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if bumped == generation {
		t.Fatal("second authorize did not raise the grant generation")
	}
	if _, err := store.db.Exec(`UPDATE intent_snapshots SET consumed = 0, consume_reason = ''`); err != nil {
		t.Fatal(err)
	}
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if controller.LastOutcome() != "skipped_unauthorized" {
		t.Fatalf("superseded grant outcome = %s", controller.LastOutcome())
	}
	var grantReason string
	var grantConsumed int
	if err := store.db.QueryRow(`
		SELECT consume_reason, consumed FROM intent_snapshots
		WHERE snapshot_id = (SELECT snapshot_id FROM intent_snapshot_head)`).Scan(&grantReason, &grantConsumed); err != nil {
		t.Fatal(err)
	}
	if grantReason != "skipped_unauthorized" || grantConsumed != 0 {
		t.Fatalf("superseded head consume result = %s consumed=%d", grantReason, grantConsumed)
	}
	var evidenceBefore string
	if err := store.db.QueryRow(`SELECT body FROM behavior_proposals`).Scan(&evidenceBefore); err != nil {
		t.Fatal(err)
	}
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	var evidenceAfter string
	if err := store.db.QueryRow(`SELECT body FROM behavior_proposals`).Scan(&evidenceAfter); err != nil {
		t.Fatal(err)
	}
	if evidenceAfter != evidenceBefore {
		t.Fatalf("unauthorized pass merged evidence\nbefore %s\nafter %s", evidenceBefore, evidenceAfter)
	}
	if _, err := store.db.Exec(`UPDATE behavior_grants SET generation = ? WHERE scope_id = 'user-1'`, generation); err != nil {
		t.Fatal(err)
	}
	// Only the older row stays open. The current head was already merged, and
	// clearing it would make the next pass report waiting_not_head for seq 1
	// after the head is applied again.
	if _, err := store.db.Exec(`UPDATE intent_snapshots SET consumed = 1, consume_reason = ? WHERE seq > 1`, OutcomeMerged); err != nil {
		t.Fatal(err)
	}
	var rows int
	var body string
	if err := store.db.QueryRow(`SELECT COUNT(*), body FROM behavior_proposals`).Scan(&rows, &body); err != nil {
		t.Fatal(err)
	}
	if rows != 1 || !strings.Contains(body, "LuckyAgent window focused") {
		t.Fatalf("same intent rows=%d body=%s", rows, body)
	}
	// Merging moves the proposal to the head snapshot, so select it by
	// fingerprint rather than by its first snapshot_seq.
	var sameFingerprint string
	if err := store.db.QueryRow(`SELECT fingerprint FROM behavior_proposals`).Scan(&sameFingerprint); err != nil {
		t.Fatal(err)
	}
	llm.content = other
	if _, err := store.db.Exec(`DELETE FROM behavior_events WHERE batch_id IS NULL`); err != nil {
		t.Fatal(err)
	}
	record("other-1", "LuckyAgent window blurred", now.Add(3*time.Second))
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	// Question is not part of the fingerprint. Same project and goal merge
	// into the open proposal instead of inserting a second row.
	if controller.LastOutcome() != OutcomeMerged {
		t.Fatalf("rewritten question outcome = %s last=%v", controller.LastOutcome(), controller.LastError())
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_proposals`).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("rewritten question rows=%d err=%v", rows, err)
	}
	different := `{
		"project":"desktop","goal":"notice a blur","question":"which window was blurred",
		"confidence":0.9,"evidence":["LuckyAgent window blurred"],
		"acceptance_criteria":["proposal quotes the blur"]
	}`
	llm.content = different
	if _, err := store.db.Exec(`DELETE FROM behavior_events WHERE batch_id IS NULL`); err != nil {
		t.Fatal(err)
	}
	record("other-2", "LuckyAgent window blurred", now.Add(4*time.Second))
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if controller.LastOutcome() != OutcomeCreated {
		t.Fatalf("different intent outcome = %s last=%v", controller.LastOutcome(), controller.LastError())
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_proposals`).Scan(&rows); err != nil || rows != 2 {
		t.Fatalf("different intent rows=%d err=%v", rows, err)
	}
	// The current head and an older row are both unconsumed. Replaying them
	// must merge the head once and leave the older row without a proposal.
	if _, err := store.db.Exec(`UPDATE intent_snapshots SET consumed = 0, consume_reason = ''`); err != nil {
		t.Fatal(err)
	}
	before := body
	if err := store.db.QueryRow(`SELECT body FROM behavior_proposals WHERE fingerprint = ?`, sameFingerprint).Scan(&before); err != nil {
		t.Fatal(err)
	}
	quotesBefore := strings.Count(before, "LuckyAgent window focused")
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	var after string
	if err := store.db.QueryRow(`SELECT body FROM behavior_proposals WHERE fingerprint = ?`, sameFingerprint).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if after != before || strings.Count(after, "LuckyAgent window focused") != quotesBefore {
		t.Fatalf("old head changed the proposal\nbefore %s\nafter %s", before, after)
	}
	// The current head is applied first. Replaying it merges nothing new, so
	// the visible result is merged, not the older row's waiting_not_head.
	if controller.LastOutcome() != OutcomeMerged {
		t.Fatalf("repeat consume outcome = %s", controller.LastOutcome())
	}
	var storedReason string
	var storedConsumed int
	if err := store.db.QueryRow(`SELECT consume_reason, consumed FROM intent_snapshots WHERE seq = 1`).Scan(&storedReason, &storedConsumed); err != nil {
		t.Fatal(err)
	}
	if storedReason != "waiting_not_head" || storedConsumed != 0 {
		t.Fatalf("stored consume result = %s consumed=%d", storedReason, storedConsumed)
	}
	var headReason string
	var headConsumed int
	if err := store.db.QueryRow(`
		SELECT consume_reason, consumed FROM intent_snapshots
		WHERE snapshot_id = (SELECT snapshot_id FROM intent_snapshot_head)`).Scan(&headReason, &headConsumed); err != nil {
		t.Fatal(err)
	}
	if headReason != OutcomeMerged || headConsumed != 1 {
		t.Fatalf("current head consume result = %s consumed=%d", headReason, headConsumed)
	}
}

func TestDecidedSnapshotSurvivesRestartIntoAProposal(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "behavior.db")
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 21, 20, 0, 0, time.UTC)
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	collector := newCollector(t, store)
	generation, err := collector.Authorize(ctx, "user-1", SourceOwnFocus, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := collector.Record(ctx, Observation{
		EventID: "focus-crash", Source: SourceOwnFocus, AppID: "lucky-agent",
		ScopeID: "user-1", Summary: "LuckyAgent window focused",
		GrantGeneration: generation, ObservedAt: now,
	}, now); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	llm := &recordingProvider{content: `{"project":"p","goal":"g","question":"q","confidence":0.5,"evidence":["LuckyAgent window focused"],"acceptance_criteria":["still there"]}`}
	model := &ProviderModel{Provider: llm, Store: store, IntentValid: time.Hour, ObservedUntil: now}
	size, tokens, conc := 1, 1000, 1
	ttl, valid, task := time.Hour, time.Hour, time.Hour
	settings := Settings{
		Enabled: true, BatchSize: &size, EventTTL: &ttl, IntentValid: &valid,
		TaskValidity: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
	}
	controller, err := NewController(store, settings, model, nil, "user-1")
	if err != nil {
		t.Fatal(err)
	}
	controller.now = func() time.Time { return now }
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`UPDATE intent_snapshots SET consumed = 0`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`DELETE FROM behavior_proposals`); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	again, err := NewController(reopened, settings, model, nil, "user-1")
	if err != nil {
		t.Fatal(err)
	}
	again.now = func() time.Time { return now }
	callsBefore := llm.calls
	if err := again.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if llm.calls != callsBefore {
		t.Fatalf("restart called the model again: %d -> %d", callsBefore, llm.calls)
	}
	var proposalID, reason string
	var consumed int
	if err := reopened.db.QueryRow(`SELECT proposal_id FROM behavior_proposals`).Scan(&proposalID); err != nil || proposalID == "" {
		t.Fatalf("restart did not consume the decided snapshot: %v last=%v", err, again.LastError())
	}
	if err := reopened.db.QueryRow(`SELECT consume_reason, consumed FROM intent_snapshots`).Scan(&reason, &consumed); err != nil {
		t.Fatal(err)
	}
	if reason != OutcomeCreated || consumed != 1 {
		t.Fatalf("restart consume result = %s consumed=%d", reason, consumed)
	}
}

func TestStaleProcessingDoesNotPublishTheOldResult(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 21, 40, 0, 0, time.UTC)
	batch := sealN(t, store, "user-1", 1, 1, now)
	if err := store.SetDeviceGrant(ctx, "user-1", "own_focus", "local", 1, true, false, utc(now)); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	model := &blockingModel{entered: entered, release: release, snap: freshSnap("late", now)}
	errCh := make(chan error, 1)
	go func() {
		_, err := store.Publish(ctx, Grant{UploadEnabled: true, Now: func() time.Time { return now }}, model, batch, now)
		errCh <- err
	}()
	<-entered
	if _, err := store.db.Exec(`UPDATE behavior_batches SET claimed_at = ? WHERE batch_id = ?`, utc(now.Add(-3*time.Minute)), batch.BatchID); err != nil {
		t.Fatal(err)
	}
	recovered, err := store.RecoverStaleProcessing(ctx, "user-1", now.Add(-2*time.Minute))
	if err != nil || len(recovered) != 1 {
		t.Fatalf("recovered = %+v err=%v", recovered, err)
	}
	close(release)
	if err := <-errCh; err == nil {
		t.Fatal("old claim published after recovery")
	}
	latest, ok, err := store.LatestSnapshot(ctx, "user-1", now)
	if err != nil || ok {
		t.Fatalf("stale result became head: %+v err=%v", latest, err)
	}
}

func TestOldGenerationIsNotRelabeled(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 22, 0, 0, 0, time.UTC)
	collector := newCollector(t, store)
	first, err := collector.Authorize(ctx, "user-1", SourceOwnFocus, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := collector.Revoke(ctx, "user-1", SourceOwnFocus, now); err != nil {
		t.Fatal(err)
	}
	second, err := collector.Authorize(ctx, "user-1", SourceOwnFocus, now)
	if err != nil || second <= first {
		t.Fatalf("reauthorize = %d err=%v", second, err)
	}
	inserted, err := collector.Record(ctx, Observation{
		EventID: "late", Source: SourceOwnFocus, ScopeID: "user-1",
		Summary: "LuckyAgent window focused", GrantGeneration: first, ObservedAt: now,
	}, now)
	if err != nil || inserted {
		t.Fatalf("old generation was stored as the new one: inserted=%v err=%v", inserted, err)
	}
}

func TestExpiredSnapshotCreatesNoProposal(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 23, 0, 0, 0, time.UTC)
	batch := sealN(t, store, "user-1", 1, 1, now)
	if err := store.SetDeviceGrant(ctx, "user-1", "own_focus", "local", 1, true, false, utc(now)); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	snap := freshSnap("short", now)
	snap.ValidUntil = now.Add(time.Minute)
	snap.Intents[0].AcceptanceCriteria = []string{"done"}
	model := &scriptedModel{next: []IntentSnapshot{snap}}
	published, err := store.Publish(ctx, Grant{UploadEnabled: true, Now: func() time.Time { return now }}, model, batch, now)
	if err != nil || !published {
		t.Fatal(err)
	}
	later := now.Add(2 * time.Minute)
	proposal, ok, err := store.OpportunityAt(ctx, "user-1", batch.Seq, snap.Intents[0], later)
	if err != nil || ok || proposal.Outcome != OutcomeExpired {
		t.Fatalf("expired snapshot created %+v ok=%v err=%v", proposal, ok, err)
	}
	if _, err := store.db.Exec(`UPDATE intent_snapshot_head SET valid_until = ?`, utc(later.Add(time.Minute))); err != nil {
		t.Fatal(err)
	}
	size, tokens, conc := 1, 1000, 1
	ttl, valid, task := time.Hour, time.Hour, time.Hour
	settings := Settings{
		Enabled: true, BatchSize: &size, EventTTL: &ttl, IntentValid: &valid,
		TaskValidity: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
	}
	controller, err := NewController(store, settings, model, nil, "user-1")
	if err != nil {
		t.Fatal(err)
	}
	controller.now = func() time.Time { return later }
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if controller.LastOutcome() != "skipped_expired" {
		t.Fatalf("expired consume outcome = %s", controller.LastOutcome())
	}
	var reason string
	var consumed int
	if err := store.db.QueryRow(`SELECT consume_reason, consumed FROM intent_snapshots`).Scan(&reason, &consumed); err != nil {
		t.Fatal(err)
	}
	if reason != "skipped_expired" || consumed != 0 {
		t.Fatalf("expired consume result = %s consumed=%d", reason, consumed)
	}
}

func TestMergeCrashLeavesTheProposalAndASecondPassDoesNotDuplicateEvidence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "behavior.db")
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	headForProposal(t, store, "user-1", 1)
	first, ok, err := store.OpportunityAt(ctx, "user-1", 1, Intent{
		Project: "desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the crate"}, Evidence: []string{"e1"},
	}, now)
	if err != nil || !ok || first.Outcome != OutcomeCreated {
		t.Fatalf("first = %+v err=%v", first, err)
	}
	merged, ok, err := store.OpportunityAt(ctx, "user-1", 1, Intent{
		Project: "desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the crate"}, Evidence: []string{"e2"},
	}, now)
	if err != nil || !ok || merged.ProposalID != first.ProposalID || merged.Outcome != OutcomeMerged {
		t.Fatalf("merge = %+v err=%v", merged, err)
	}
	// The merge committed. The process died before the snapshot was marked.
	if _, err := store.db.Exec(`UPDATE intent_snapshots SET consumed = 0, consume_reason = ''`); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	again, ok, err := reopened.OpportunityAt(ctx, "user-1", 1, Intent{
		Project: "desk", Goal: "fix the build", Question: "why does cargo test fail",
		AcceptanceCriteria: []string{"name the crate"}, Evidence: []string{"e2"},
	}, now)
	if err != nil || !ok || again.ProposalID != first.ProposalID {
		t.Fatalf("restart merge = %+v err=%v", again, err)
	}
	var rows int
	var body string
	if err := reopened.db.QueryRow(`SELECT COUNT(*), body FROM behavior_proposals`).Scan(&rows, &body); err != nil {
		t.Fatal(err)
	}
	if rows != 1 || strings.Count(body, "\"e1\"") != 1 || strings.Count(body, "\"e2\"") != 1 {
		t.Fatalf("restart duplicated the proposal or the evidence: rows=%d body=%s", rows, body)
	}
}

func TestProcessingRecoversAndRejectionEnds(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 23, 30, 0, 0, time.UTC)
	batch := sealN(t, store, "user-1", 1, 1, now)
	if err := store.SetDeviceGrant(ctx, "user-1", "own_focus", "local", 1, true, false, utc(now)); err != nil {
		t.Fatal(err)
	}
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	model := &scriptedModel{fail: true}
	if _, err := store.Publish(ctx, Grant{UploadEnabled: true, Now: func() time.Time { return now }}, model, batch, now); err == nil {
		t.Fatal("unknown result returned nil")
	}
	reloaded, _, err := store.BatchBySeq(ctx, "user-1", batch.Seq)
	if err != nil || reloaded.State != BatchProcessing {
		t.Fatalf("state after unknown = %s err=%v", reloaded.State, err)
	}
	recovered, err := store.RecoverStaleProcessing(ctx, "user-1", now.Add(time.Minute))
	if err != nil || len(recovered) != 1 {
		t.Fatalf("recover: %+v err=%v", recovered, err)
	}
	reloaded, _, err = store.BatchBySeq(ctx, "user-1", batch.Seq)
	if err != nil || reloaded.State != BatchSealed {
		t.Fatalf("state after recover = %s", reloaded.State)
	}
	model.fail = false
	model.next = nil
	rejecting := rejectingModel{}
	if _, err := store.Publish(ctx, Grant{UploadEnabled: true, Now: func() time.Time { return now }}, rejecting, batch, now); err == nil {
		t.Fatal("rejection returned nil")
	}
	reloaded, _, err = store.BatchBySeq(ctx, "user-1", batch.Seq)
	if err != nil || reloaded.State != BatchRejected {
		t.Fatalf("state after reject = %s err=%v", reloaded.State, err)
	}
}

type rejectingModel struct{}

func (rejectingModel) Recognize(context.Context, BehaviorBatch) (IntentSnapshot, error) {
	return IntentSnapshot{}, ErrModelRejected{Reason: "not an intent"}
}

func TestControllerNoopsWhenModeIsLegacyDryRun(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 5, 0, 0, 0, time.UTC)
	collector := newCollector(t, store)
	gen, err := collector.Authorize(ctx, "user-1", SourceOwnFocus, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := collector.Record(ctx, Observation{
		EventID: "legacy-guard-1", Source: SourceOwnFocus, AppID: "lucky-agent",
		ScopeID: "user-1", Summary: "LuckyAgent window focused", GrantGeneration: gen, ObservedAt: now,
	}, now); err != nil {
		t.Fatal(err)
	}
	llm := &recordingProvider{content: `{"project":"p","goal":"g","question":"q","confidence":0.9,"evidence":["LuckyAgent window focused"],"acceptance_criteria":["done"]}`}
	model := &ProviderModel{Provider: llm, Store: store, IntentValid: time.Hour, ObservedUntil: now}
	size, tokens, conc := 1, 1000, 1
	ttl, valid, task := time.Hour, time.Hour, time.Hour
	controller, err := NewController(store, Settings{
		Enabled: true, BatchSize: &size, EventTTL: &ttl, IntentValid: &valid,
		TaskValidity: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
	}, model, nil, "user-1")
	if err != nil {
		t.Fatal(err)
	}
	controller.now = func() time.Time { return now }
	controller.SetMode(proactive.Mode{Controller: proactive.ControllerLegacyDryRun})
	if err := store.SetUpload(ctx, "user-1", true, utc(now)); err != nil {
		t.Fatal(err)
	}
	if err := controller.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if controller.LastOutcome() != "legacy_controller_active" {
		t.Fatalf("outcome = %q, want legacy_controller_active", controller.LastOutcome())
	}
	if llm.calls != 0 {
		t.Fatalf("legacy mode called model %d times", llm.calls)
	}
	open, err := store.OpenCount(ctx, "user-1", now)
	if err != nil || open != 1 {
		t.Fatalf("legacy mode sealed event: open=%d err=%v", open, err)
	}
}
