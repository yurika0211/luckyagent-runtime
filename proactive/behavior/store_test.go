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
		EventID: id, DeviceID: "dev-1", Source: "foreground-app",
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

func isSingleSealLoser(err error) bool {
	text := err.Error()
	for _, part := range []string{"database is locked", "UNIQUE constraint", "was sealed concurrently", "SQLITE_BUSY"} {
		if strings.Contains(text, part) {
			return true
		}
	}
	return false
}
