package behavior

import (
	"context"
	"testing"
	"time"
)

type fixedProbe struct{ report PlatformReport }

func (p fixedProbe) Report(context.Context) (PlatformReport, error) { return p.report, nil }

func TestUnauthorizedSourceWritesNothing(t *testing.T) {
	store := openTestStore(t)
	c := NewCollector(store, &Filter{}, fixedProbe{}, time.Hour)
	now := time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC)
	inserted, err := c.Record(context.Background(), Observation{
		EventID: "e", DeviceID: "d", Source: SourceOwnFocus, GrantGeneration: 1,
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

func TestPauseWritesNothing(t *testing.T) {
	store := openTestStore(t)
	c := NewCollector(store, &Filter{}, fixedProbe{}, time.Hour)
	generation := c.Authorize(SourceOwnFocus)
	c.Pause(SourceOwnFocus)
	now := time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC)
	inserted, err := c.Record(context.Background(), Observation{
		EventID: "e", DeviceID: "d", Source: SourceOwnFocus, GrantGeneration: generation,
		ScopeID: "user-1", Summary: "focused", ObservedAt: now,
	}, now)
	if err != nil || inserted {
		t.Fatalf("paused write: inserted=%v err=%v", inserted, err)
	}
}

func TestRevokeRejectsTheOldGenerationAndDropsUnconsumed(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	c := NewCollector(store, &Filter{}, fixedProbe{}, time.Hour)
	generation := c.Authorize(SourceOwnFocus)
	now := time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC)
	if inserted, err := c.Record(ctx, Observation{
		EventID: "open", DeviceID: "d", Source: SourceOwnFocus, GrantGeneration: generation,
		ScopeID: "user-1", Summary: "focused", ObservedAt: now,
	}, now); err != nil || !inserted {
		t.Fatalf("authorized write: inserted=%v err=%v", inserted, err)
	}
	next, err := c.Revoke(ctx, SourceOwnFocus)
	if err != nil {
		t.Fatal(err)
	}
	if next == generation {
		t.Fatal("revoke did not raise the generation")
	}
	var rows int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM behavior_events`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Fatalf("unconsumed event survived revoke: %d", rows)
	}
	inserted, err := c.Record(ctx, Observation{
		EventID: "after", DeviceID: "d", Source: SourceOwnFocus, GrantGeneration: generation,
		ScopeID: "user-1", Summary: "still old", ObservedAt: now,
	}, now)
	if err != nil || inserted {
		t.Fatalf("old generation after revoke: inserted=%v err=%v", inserted, err)
	}
}

func TestWaylandMissingTitleIsUnavailable(t *testing.T) {
	store := openTestStore(t)
	c := NewCollector(store, &Filter{}, fixedProbe{report: PlatformReport{
		Session: "wayland",
		Wayland: SourceStatus{Kind: SourceWindowTitle, Available: false, Reason: "compositor does not expose window titles"},
		X11:     SourceStatus{Kind: SourceWindowTitle, Available: false, Reason: "session is wayland"},
	}}, time.Hour)
	report, err := c.Wizard(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Wayland.Available || report.Wayland.Reason == "" {
		t.Fatalf("wayland title looked available: %+v", report.Wayland)
	}
	if report.OwnFocus.Available != true {
		t.Fatal("own focus should stay available")
	}
}

func TestOldGenerationCannotSealIntoANewBatch(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	old := eventAt("old", now, now.Add(time.Hour))
	old.GrantGeneration = 1
	if _, err := store.InsertEvent(ctx, old); err != nil {
		t.Fatal(err)
	}
	next := eventAt("new", now.Add(time.Second), now.Add(time.Hour))
	next.GrantGeneration = 2
	if _, err := store.InsertEvent(ctx, next); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Seal(ctx, "user-1", 2, now); err == nil {
		t.Fatal("mixed grant generations sealed one batch")
	}
}
