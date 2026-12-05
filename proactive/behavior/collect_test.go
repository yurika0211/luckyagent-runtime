package behavior

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

type fixedProbe struct{ report PlatformReport }

func (p fixedProbe) Report(context.Context) (PlatformReport, error) { return p.report, nil }

func newCollector(t *testing.T, store *Store) *Collector {
	t.Helper()
	c, err := NewCollector(store, &Filter{}, fixedProbe{}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestNilFilterIsRejected(t *testing.T) {
	store := openTestStore(t)
	if _, err := NewCollector(store, nil, fixedProbe{}, time.Hour); err == nil {
		t.Fatal("nil filter was accepted")
	}
}

func TestUnauthorizedSourceWritesNothing(t *testing.T) {
	store := openTestStore(t)
	c := newCollector(t, store)
	now := time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC)
	inserted, err := c.Record(context.Background(), Observation{
		EventID: "e", DeviceID: "d", Source: SourceOwnFocus,
		ScopeID: "user-1", Summary: "focused", ObservedAt: now,
	}, now)
	if err != nil || inserted {
		t.Fatalf("unauthorized write: inserted=%v err=%v", inserted, err)
	}
	var rows int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_events`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Fatalf("rows = %d", rows)
	}
}

func TestZeroGenerationIsNotFilledFromTheStoredGrant(t *testing.T) {
	store := openTestStore(t)
	c := newCollector(t, store)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 8, 30, 0, 0, time.UTC)
	generation, err := c.Authorize(ctx, "user-1", SourceOwnFocus, now)
	if err != nil || generation == 0 {
		t.Fatal(err)
	}
	inserted, err := c.Record(ctx, Observation{
		EventID: "missing-gen", DeviceID: "", Source: SourceOwnFocus,
		ScopeID: "user-1", Summary: "focused", GrantGeneration: 0, ObservedAt: now,
	}, now)
	if err != nil || inserted {
		t.Fatalf("zero generation was stored: inserted=%v err=%v", inserted, err)
	}
}

func TestPauseWritesNothing(t *testing.T) {
	store := openTestStore(t)
	c := newCollector(t, store)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC)
	if _, err := c.Authorize(ctx, "user-1", SourceOwnFocus, now); err != nil {
		t.Fatal(err)
	}
	if err := c.Pause(ctx, "user-1", SourceOwnFocus, now); err != nil {
		t.Fatal(err)
	}
	inserted, err := c.Record(ctx, Observation{
		EventID: "e", DeviceID: "d", Source: SourceOwnFocus,
		ScopeID: "user-1", Summary: "focused", ObservedAt: now,
	}, now)
	if err != nil || inserted {
		t.Fatalf("paused write: inserted=%v err=%v", inserted, err)
	}
}

func TestRevokeRejectsNewEventsAndDropsUnconsumed(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	c := newCollector(t, store)
	now := time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC)
	generation, err := c.Authorize(ctx, "user-1", SourceOwnFocus, now)
	if err != nil {
		t.Fatal(err)
	}
	if inserted, err := c.Record(ctx, Observation{
		EventID: "open", DeviceID: "", Source: SourceOwnFocus,
		ScopeID: "user-1", Summary: "focused", GrantGeneration: generation, ObservedAt: now,
	}, now); err != nil || !inserted {
		t.Fatalf("authorized write: inserted=%v err=%v", inserted, err)
	}
	next, err := c.Revoke(ctx, "user-1", SourceOwnFocus, now)
	if err != nil {
		t.Fatal(err)
	}
	if next <= generation {
		t.Fatalf("revoke generation = %d, previous = %d", next, generation)
	}
	var rows int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_events`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Fatalf("unconsumed event survived revoke: %d", rows)
	}
	inserted, err := c.Record(ctx, Observation{
		EventID: "after", DeviceID: "", Source: SourceOwnFocus,
		ScopeID: "user-1", Summary: "still revoked", ObservedAt: now,
	}, now)
	if err != nil || inserted {
		t.Fatalf("record after revoke: inserted=%v err=%v", inserted, err)
	}
}

func TestGrantSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "behavior.db")
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 9, 30, 0, 0, time.UTC)
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	c := newCollector(t, store)
	generation, err := c.Authorize(ctx, "user-1", SourceOwnFocus, now)
	if err != nil {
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
	again := newCollector(t, reopened)
	got, allowed, err := again.store.GrantGeneration(ctx, "user-1", string(SourceOwnFocus))
	if err != nil || !allowed || got != generation {
		t.Fatalf("restart grant = %d allowed=%v err=%v, want %d", got, allowed, err, generation)
	}
	inserted, err := again.Record(ctx, Observation{
		EventID: "after-restart", DeviceID: "", Source: SourceOwnFocus,
		ScopeID: "user-1", Summary: "focused", GrantGeneration: generation, ObservedAt: now,
	}, now)
	if err != nil || !inserted {
		t.Fatalf("restart record: inserted=%v err=%v", inserted, err)
	}
}

func TestWaylandMissingTitleIsUnavailable(t *testing.T) {
	store := openTestStore(t)
	c, err := NewCollector(store, &Filter{}, fixedProbe{report: PlatformReport{
		Session: "wayland",
		Wayland: SourceStatus{Kind: SourceWindowTitle, Available: false, Reason: "compositor does not expose window titles"},
		X11:     SourceStatus{Kind: SourceWindowTitle, Available: false, Reason: "session is wayland"},
	}}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	report, err := c.Wizard(context.Background(), "user-1")
	if err != nil {
		t.Fatal(err)
	}
	if report.Wayland.Available || report.Wayland.Reason == "" {
		t.Fatalf("wayland title looked available: %+v", report.Wayland)
	}
	if report.OwnFocus.Available != true || report.OwnFocus.Authorized {
		t.Fatalf("own focus = %+v", report.OwnFocus)
	}
}

func TestDifferentSourcesDoNotShareAGenerationInOneBatch(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	own := eventAt("own", now, now.Add(time.Hour))
	own.Source = string(SourceOwnFocus)
	own.GrantGeneration = 1
	title := eventAt("title", now.Add(time.Second), now.Add(time.Hour))
	title.Source = string(SourceWindowTitle)
	title.GrantGeneration = 1
	if _, err := store.InsertEvent(ctx, own); err != nil {
		t.Fatal(err)
	}
	if _, err := store.InsertEvent(ctx, title); err != nil {
		t.Fatal(err)
	}
	other := eventAt("other-own", now.Add(2*time.Second), now.Add(time.Hour))
	other.Source = string(SourceOwnFocus)
	other.GrantGeneration = 1
	if _, err := store.InsertEvent(ctx, other); err != nil {
		t.Fatal(err)
	}
	batch, err := store.Seal(ctx, "user-1", 2, now)
	if err != nil {
		t.Fatal(err)
	}
	if batch.Source != string(SourceOwnFocus) || len(batch.EventIDs) != 2 {
		t.Fatalf("own_focus events were mixed or dropped: %+v", batch)
	}
	for _, id := range batch.EventIDs {
		if id == "title" {
			t.Fatal("window title joined the own_focus batch")
		}
	}
	left, err := store.OpenCount(ctx, "user-1", now)
	if err != nil || left != 1 {
		t.Fatalf("title event should stay open, open=%d err=%v", left, err)
	}
}
