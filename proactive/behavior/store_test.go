package behavior

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	store, err := Open(filepath.Join(t.TempDir(), "behavior.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func eventAt(id string, received, expires time.Time) BehaviorEvent {
	return BehaviorEvent{
		EventID: id, DeviceID: "local", Source: "own_focus",
		GrantGeneration: 1, ScopeID: "user-1", Summary: "sanitized " + id,
		ObservedAt: received, ReceivedAt: received, ExpiresAt: expires,
	}
}

func TestDuplicateEventIDDoesNotCreateASecondRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	event := eventAt("e1", now, now.Add(time.Hour))

	inserted, err := store.InsertEvent(ctx, event)
	if err != nil || !inserted {
		t.Fatalf("first insert: inserted=%v err=%v", inserted, err)
	}
	event.Summary = "different summary"
	inserted, err = store.InsertEvent(ctx, event)
	if err != nil || inserted {
		t.Fatalf("duplicate insert: inserted=%v err=%v", inserted, err)
	}
	var rows int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_events`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("rows = %d, want 1", rows)
	}
	var summary string
	if err := store.db.QueryRow(`SELECT summary FROM behavior_events WHERE event_id = 'e1'`).Scan(&summary); err != nil {
		t.Fatal(err)
	}
	if summary != "sanitized e1" {
		t.Fatalf("duplicate overwrote the row: %q", summary)
	}
}

func TestSealRequiresNAndAssignsSeqInOneTransaction(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	for _, id := range []string{"a", "b"} {
		if _, err := store.InsertEvent(ctx, eventAt(id, now, now.Add(time.Hour))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Seal(ctx, "user-1", 3, now); !errors.As(err, new(ErrNotEnoughEvents)) {
		t.Fatalf("seal below N: %v", err)
	}
	var batches int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_batches`).Scan(&batches); err != nil {
		t.Fatal(err)
	}
	if batches != 0 {
		t.Fatalf("failed seal wrote %d batches", batches)
	}

	if _, err := store.InsertEvent(ctx, eventAt("c", now.Add(time.Second), now.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	batch, err := store.Seal(ctx, "user-1", 3, now)
	if err != nil {
		t.Fatal(err)
	}
	if batch.Seq != 1 || batch.State != BatchSealed || len(batch.EventIDs) != 3 {
		t.Fatalf("batch = %+v", batch)
	}
	if _, err := store.InsertEvent(ctx, eventAt("d", now.Add(2*time.Second), now.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	reloaded, ok, err := store.BatchBySeq(ctx, "user-1", 1)
	if err != nil || !ok {
		t.Fatalf("reload: ok=%v err=%v", ok, err)
	}
	for _, id := range reloaded.EventIDs {
		if id == "d" {
			t.Fatal("event inserted after seal joined the sealed batch")
		}
	}
	open, err := store.OpenCount(ctx, "user-1", now)
	if err != nil || open != 1 {
		t.Fatalf("open count = %d, %v; want the post-seal event only", open, err)
	}
}

func TestExpiredEventsAreDroppedBeforeTheCount(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	if _, err := store.InsertEvent(ctx, eventAt("fresh", now, now.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	if _, err := store.InsertEvent(ctx, eventAt("stale", now.Add(-2*time.Hour), now.Add(-time.Minute))); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Seal(ctx, "user-1", 2, now); !errors.As(err, new(ErrNotEnoughEvents)) {
		t.Fatalf("expired event counted toward N: %v", err)
	}
	var left string
	err := store.db.QueryRow(`SELECT event_id FROM behavior_events`).Scan(&left)
	if err != nil {
		t.Fatal(err)
	}
	if left != "fresh" {
		t.Fatalf("remaining event = %s, want fresh; expired event was kept", left)
	}
}

func TestConcurrentSealProducesOneSeq(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		id := string(rune('a' + i))
		if _, err := store.InsertEvent(ctx, eventAt(id, now.Add(time.Duration(i)*time.Second), now.Add(time.Hour))); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := store.Seal(ctx, "user-1", 3, now)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	sealed := 0
	for err := range errs {
		if err == nil {
			sealed++
			continue
		}
		if !errors.As(err, new(ErrNotEnoughEvents)) && !errors.Is(err, sql.ErrTxDone) {
			// A loser may also see a sqlite busy/locked or a constraint failure
			// from the unique event membership. Either way only one seq may exist.
			if !isSingleSealLoser(err) {
				t.Fatalf("unexpected seal error: %v", err)
			}
		}
	}
	var seqs int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_batches`).Scan(&seqs); err != nil {
		t.Fatal(err)
	}
	if seqs != 1 || sealed != 1 {
		t.Fatalf("seqs=%d successful seals=%d, want 1 and 1", seqs, sealed)
	}
}

func TestRestartKeepsSealedBatchAndDropsExpiredOpenEvents(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "behavior.db")
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)

	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range []string{"a", "b", "c"} {
		if _, err := store.InsertEvent(ctx, eventAt(id, now.Add(time.Duration(i)*time.Second), now.Add(time.Hour))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Seal(ctx, "user-1", 3, now); err != nil {
		t.Fatal(err)
	}
	if _, err := store.InsertEvent(ctx, eventAt("soon", now, now.Add(time.Minute))); err != nil {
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
	batch, ok, err := reopened.BatchBySeq(ctx, "user-1", 1)
	if err != nil || !ok || batch.State != BatchSealed || len(batch.EventIDs) != 3 {
		t.Fatalf("sealed batch after restart: ok=%v err=%v batch=%+v", ok, err, batch)
	}
	later := now.Add(2 * time.Minute)
	if _, err := reopened.Seal(ctx, "user-1", 1, later); !errors.As(err, new(ErrNotEnoughEvents)) {
		t.Fatalf("expired open event resealed after restart: %v", err)
	}
	var batches int
	if err := reopened.db.QueryRow(`SELECT COUNT(*) FROM behavior_batches`).Scan(&batches); err != nil {
		t.Fatal(err)
	}
	if batches != 1 {
		t.Fatalf("restart created another batch: %d", batches)
	}
}

func TestRepeatedDeliveryDoesNotIncreaseTheCount(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	event := eventAt("only", now, now.Add(time.Hour))
	for i := 0; i < 5; i++ {
		if _, err := store.InsertEvent(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	open, err := store.OpenCount(ctx, "user-1", now)
	if err != nil || open != 1 {
		t.Fatalf("open = %d, %v; repeats must not count", open, err)
	}
	if _, err := store.Seal(ctx, "user-1", 2, now); !errors.As(err, new(ErrNotEnoughEvents)) {
		t.Fatalf("repeats sealed a batch: %v", err)
	}
}

func TestEventIDIsScopedPerScopeIDAndMigratesLegacySchema(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 5, 0, 0, 0, time.UTC)

	// 1) Fresh DB supports identical event_id in two distinct scopes.
	store := openTestStore(t)
	evA := eventAt("shared-1", now, now.Add(time.Hour))
	evA.ScopeID = "scope-a"
	evA.Summary = "summary for scope-a"
	evB := eventAt("shared-1", now, now.Add(time.Hour))
	evB.ScopeID = "scope-b"
	evB.Summary = "summary for scope-b"

	if ok, err := store.InsertEvent(ctx, evA); err != nil || !ok {
		t.Fatalf("insert scope-a: ok=%v err=%v", ok, err)
	}
	if ok, err := store.InsertEvent(ctx, evB); err != nil || !ok {
		t.Fatalf("insert scope-b with same event_id: ok=%v err=%v", ok, err)
	}
	batchA, err := store.Seal(ctx, "scope-a", 1, now)
	if err != nil {
		t.Fatalf("seal scope-a: %v", err)
	}
	batchB, err := store.Seal(ctx, "scope-b", 1, now)
	if err != nil {
		t.Fatalf("seal scope-b: %v", err)
	}
	sumA, err := store.BatchSummaries(ctx, batchA.BatchID)
	if err != nil || len(sumA) != 1 || sumA[0] != "summary for scope-a" {
		t.Fatalf("scope-a summaries = %v err=%v", sumA, err)
	}
	sumB, err := store.BatchSummaries(ctx, batchB.BatchID)
	if err != nil || len(sumB) != 1 || sumB[0] != "summary for scope-b" {
		t.Fatalf("scope-b summaries = %v err=%v", sumB, err)
	}

	// 2) Legacy DB with global event_id PK migrates cleanly on Open().
	legacyPath := filepath.Join(t.TempDir(), "legacy.db")
	rawDB, err := sql.Open("sqlite3", legacyPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = rawDB.Exec(`
		CREATE TABLE behavior_events (
			event_id TEXT PRIMARY KEY,
			device_id TEXT NOT NULL,
			source TEXT NOT NULL,
			app_id TEXT NOT NULL DEFAULT '',
			grant_generation INTEGER NOT NULL,
			scope_id TEXT NOT NULL,
			summary TEXT NOT NULL,
			observed_at TEXT NOT NULL,
			received_at TEXT NOT NULL,
			expires_at TEXT NOT NULL,
			batch_id TEXT
		);
		CREATE TABLE behavior_batches (
			batch_id TEXT PRIMARY KEY,
			seq INTEGER NOT NULL,
			scope_id TEXT NOT NULL,
			device_id TEXT NOT NULL DEFAULT '',
			source TEXT NOT NULL DEFAULT '',
			state TEXT NOT NULL,
			grant_generation INTEGER NOT NULL DEFAULT 0,
			sealed_at TEXT NOT NULL,
			claimed_at TEXT NOT NULL DEFAULT '',
			attempt INTEGER NOT NULL DEFAULT 0,
			UNIQUE (scope_id, seq)
		);
		CREATE TABLE behavior_batch_events (
			batch_id TEXT NOT NULL,
			event_id TEXT NOT NULL,
			position INTEGER NOT NULL,
			PRIMARY KEY (batch_id, event_id),
			UNIQUE (event_id)
		);
		INSERT INTO behavior_batches (batch_id, seq, scope_id, device_id, source, state, grant_generation, sealed_at)
		VALUES ('b-old', 1, 'scope-a', 'local', 'own_focus', 'sealed', 1, '2026-12-08T05:00:00.000000000Z');
		INSERT INTO behavior_events (event_id, device_id, source, app_id, grant_generation, scope_id, summary, observed_at, received_at, expires_at, batch_id)
		VALUES ('ev-1', 'local', 'own_focus', 'app', 1, 'scope-a', 'old-a', '2026-12-08T05:00:00.000000000Z', '2026-12-08T05:00:00.000000000Z', '2026-12-08T06:00:00.000000000Z', 'b-old');
		INSERT INTO behavior_batch_events (batch_id, event_id, position) VALUES ('b-old', 'ev-1', 0);
	`)
	if err != nil {
		t.Fatal(err)
	}
	_ = rawDB.Close()

	migrated, err := Open(legacyPath)
	if err != nil {
		t.Fatalf("Open migrated DB: %v", err)
	}
	defer migrated.Close()
	evOther := eventAt("ev-1", now, now.Add(time.Hour))
	evOther.ScopeID = "scope-b"
	evOther.Summary = "new-b"
	if ok, err := migrated.InsertEvent(ctx, evOther); err != nil || !ok {
		t.Fatalf("insert same event_id into scope-b after migration: ok=%v err=%v", ok, err)
	}
	if _, err := migrated.Seal(ctx, "scope-b", 1, now); err != nil {
		t.Fatalf("seal scope-b after migration: %v", err)
	}
	oldSums, err := migrated.BatchSummaries(ctx, "b-old")
	if err != nil || len(oldSums) != 1 || oldSums[0] != "old-a" {
		t.Fatalf("migrated batch summaries = %v err=%v", oldSums, err)
	}
}

func TestSealDoesNotStarveOtherDevicesOrSources(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 5, 0, 0, 0, time.UTC)

	// Device A has 1 older open event (< N=2).
	a1 := eventAt("a1", now, now.Add(time.Hour))
	a1.DeviceID = "device-a"
	if _, err := store.InsertEvent(ctx, a1); err != nil {
		t.Fatal(err)
	}
	// Device B has 2 newer open events (== N=2).
	b1 := eventAt("b1", now.Add(time.Second), now.Add(time.Hour))
	b1.DeviceID = "device-b"
	b2 := eventAt("b2", now.Add(2*time.Second), now.Add(time.Hour))
	b2.DeviceID = "device-b"
	if _, err := store.InsertEvent(ctx, b1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.InsertEvent(ctx, b2); err != nil {
		t.Fatal(err)
	}

	batch, err := store.Seal(ctx, "user-1", 2, now.Add(3*time.Second))
	if err != nil {
		t.Fatalf("device-b starved by device-a: %v", err)
	}
	if batch.DeviceID != "device-b" || len(batch.EventIDs) != 2 || batch.EventIDs[0] != "b1" || batch.EventIDs[1] != "b2" {
		t.Fatalf("unexpected sealed batch: %+v", batch)
	}
	// Device A's single event remains open.
	open, err := store.OpenCount(ctx, "user-1", now.Add(3*time.Second))
	if err != nil || open != 1 {
		t.Fatalf("open = %d err=%v, want 1", open, err)
	}

	// Now source "foreground_app" on device-a gets 2 events while "own_focus" on device-a still has 1.
	f1 := eventAt("f1", now.Add(4*time.Second), now.Add(time.Hour))
	f1.DeviceID = "device-a"
	f1.Source = "foreground_app"
	f2 := eventAt("f2", now.Add(5*time.Second), now.Add(time.Hour))
	f2.DeviceID = "device-a"
	f2.Source = "foreground_app"
	if _, err := store.InsertEvent(ctx, f1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.InsertEvent(ctx, f2); err != nil {
		t.Fatal(err)
	}
	srcBatch, err := store.Seal(ctx, "user-1", 2, now.Add(6*time.Second))
	if err != nil {
		t.Fatalf("foreground_app starved by own_focus: %v", err)
	}
	if srcBatch.Source != "foreground_app" || len(srcBatch.EventIDs) != 2 {
		t.Fatalf("unexpected source batch: %+v", srcBatch)
	}
}

func isSingleSealLoser(err error) bool {
	text := err.Error()
	for _, part := range []string{"database is locked", "UNIQUE constraint", "was sealed concurrently", "SQLITE_BUSY"} {
		if strings.Contains(text, part) {
			return true
		}
	}
	return false
}

func TestSealWithPolicyCrossSourceAndTimeWindow(t *testing.T) {
	ctx := context.Background()
	store, err := Open(t.TempDir() + "/behavior.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	t0 := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	col, err := NewCollector(store, &Filter{}, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	genApp, err := col.AuthorizeDevice(ctx, "user-1", SourceForegroundApp, "desk", t0)
	if err != nil {
		t.Fatal(err)
	}
	genTitle, err := col.AuthorizeDevice(ctx, "user-1", SourceWindowTitle, "desk", t0)
	if err != nil {
		t.Fatal(err)
	}

	policy := SealPolicy{
		BatchSize:    5,
		MaxWindow:    5 * time.Minute,
		MinActiveSec: 30,
		CrossSource:  true,
	}
	// Empty buffer must NOT seal even after MaxWindow.
	if _, err := store.SealWithPolicy(ctx, "user-1", policy, t0.Add(10*time.Minute)); !errors.Is(err, ErrNotEnoughEvents{Have: 0, Need: 5}) {
		t.Fatalf("empty buffer expected ErrNotEnoughEvents, got %v", err)
	}

	// Insert 1 foreground_app episode (Zed, 60s) and 1 window_title episode (Obsidian, 30s).
	if ok, err := col.Record(ctx, Observation{
		EventID: "ep-zed", DeviceID: "desk", Source: SourceForegroundApp, AppID: "zed",
		Summary: "Active app zed", ActivityState: ActivityForegroundDwell,
		StartedAt: t0, EndedAt: t0.Add(60 * time.Second), DurationSec: 60,
		ScopeID: "user-1", GrantGeneration: genApp, ObservedAt: t0,
	}, t0); err != nil || !ok {
		t.Fatalf("record zed: ok=%v err=%v", ok, err)
	}
	if ok, err := col.Record(ctx, Observation{
		EventID: "ep-obs", DeviceID: "desk", Source: SourceWindowTitle, AppID: "obsidian", Window: "notes.md",
		Summary: "Active window obsidian: notes.md", ActivityState: ActivityActive,
		StartedAt: t0.Add(2 * time.Minute), EndedAt: t0.Add(150 * time.Second), DurationSec: 30,
		ScopeID: "user-1", GrantGeneration: genTitle, ObservedAt: t0.Add(2 * time.Minute),
	}, t0.Add(2*time.Minute)); err != nil || !ok {
		t.Fatalf("record obsidian: ok=%v err=%v", ok, err)
	}

	// Before MaxWindow: only 2 < 5 events -> should not seal yet.
	if _, err := store.SealWithPolicy(ctx, "user-1", policy, t0.Add(3*time.Minute)); err == nil {
		t.Fatal("expected not to seal before MaxWindow when < BatchSize")
	}

	// After MaxWindow with 90s >= 30s MinActiveSec: seals cross-source batch!
	batch, err := store.SealWithPolicy(ctx, "user-1", policy, t0.Add(6*time.Minute))
	if err != nil {
		t.Fatalf("SealWithPolicy after MaxWindow: %v", err)
	}
	if batch.Source != "mixed" || len(batch.EventIDs) != 2 {
		t.Fatalf("unexpected mixed batch: %+v", batch)
	}
	episodes, err := store.BatchEpisodes(ctx, batch.BatchID)
	if err != nil || len(episodes) != 2 {
		t.Fatalf("BatchEpisodes: len=%d err=%v", len(episodes), err)
	}
	if episodes[0].EvidenceID != "ep-zed" || episodes[0].DurationSec != 60 || episodes[1].EvidenceID != "ep-obs" {
		t.Fatalf("unexpected episode timeline: %+v", episodes)
	}

	// Publish snapshot for the mixed batch and verify revoking ONLY window_title invalidates it.
	if err := store.SetUpload(ctx, "user-1", true, utc(t0.Add(6*time.Minute))); err != nil {
		t.Fatalf("SetUpload: %v", err)
	}
	fakeModel := fakePublishModel{
		snap: IntentSnapshot{
			SnapshotID:    "snap-mixed",
			ObservedUntil: t0.Add(6 * time.Minute),
			ValidUntil:    t0.Add(time.Hour),
			Intents: []Intent{{
				Project: "p", Goal: "g", Question: "q", Confidence: 0.9,
			}},
		},
	}
	published, err := store.Publish(ctx, Grant{Now: func() time.Time { return t0.Add(6 * time.Minute) }}, fakeModel, batch, t0.Add(6*time.Minute))
	if err != nil || !published {
		t.Fatalf("Publish: published=%v err=%v", published, err)
	}
	if ok, err := store.CanResumeSnapshot(ctx, "user-1", batch.Seq, t0.Add(7*time.Minute)); err != nil || !ok {
		t.Fatalf("expected CanResumeSnapshot true before revoke, got ok=%v err=%v", ok, err)
	}
	if _, err := col.RevokeDevice(ctx, "user-1", SourceWindowTitle, "desk", t0.Add(8*time.Minute)); err != nil {
		t.Fatalf("RevokeDevice window_title: %v", err)
	}
	var rev ErrGrantRevoked
	if ok, err := store.CanResumeSnapshot(ctx, "user-1", batch.Seq, t0.Add(8*time.Minute)); ok || !errors.As(err, &rev) {
		t.Fatalf("expected ErrGrantRevoked after revoking contributing source, got ok=%v err=%v", ok, err)
	}
}

type fakePublishModel struct {
	snap IntentSnapshot
}

func (f fakePublishModel) Recognize(_ context.Context, _ BehaviorBatch) (IntentSnapshot, error) {
	return f.snap, nil
}
