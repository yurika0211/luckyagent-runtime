package behavior

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSealWithPolicyHardDeadlineSealsSingleShortEvent(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	t0 := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	col, err := NewCollector(store, &Filter{}, nil, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	gen, err := col.AuthorizeDevice(ctx, "user-1", SourceForegroundApp, "desk", t0)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := col.Record(ctx, Observation{
		EventID: "short-only", DeviceID: "desk", Source: SourceForegroundApp,
		AppID: "zed", Summary: "Active app zed", ActivityState: ActivityForegroundDwell,
		StartedAt: t0, EndedAt: t0.Add(time.Second), DurationSec: 1,
		ScopeID: "user-1", GrantGeneration: gen, ObservedAt: t0,
	}, t0); err != nil || !ok {
		t.Fatalf("record: ok=%v err=%v", ok, err)
	}

	policy := SealPolicy{
		BatchSize: 8, MaxWindow: 5 * time.Minute, MinActiveSec: 30, CrossSource: true,
	}
	if _, err := store.SealWithPolicy(ctx, "user-1", policy, t0.Add(4*time.Minute)); !errors.Is(err, ErrNotEnoughEvents{Have: 1, Need: 8}) {
		t.Fatalf("before deadline: %v", err)
	}
	stats, err := store.OpenStats(ctx, "user-1", t0.Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if stats.Count != 1 || stats.OldestAge != 2*time.Minute {
		t.Fatalf("stats = %+v", stats)
	}
	batch, err := store.SealWithPolicy(ctx, "user-1", policy, t0.Add(5*time.Minute))
	if err != nil {
		t.Fatalf("at deadline: %v", err)
	}
	if len(batch.EventIDs) != 1 || batch.EventIDs[0] != "short-only" {
		t.Fatalf("batch = %+v", batch)
	}
}

func TestSealWithPolicySingleSourceHonorsDeadline(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	t0 := time.Date(2026, 12, 14, 11, 0, 0, 0, time.UTC)
	col, err := NewCollector(store, &Filter{}, nil, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	gen, err := col.AuthorizeDevice(ctx, "user-1", SourceForegroundApp, "desk", t0)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := col.Record(ctx, Observation{
		EventID: "single-source", DeviceID: "desk", Source: SourceForegroundApp,
		AppID: "zed", Summary: "Active app zed", ActivityState: ActivityForegroundDwell,
		StartedAt: t0, EndedAt: t0.Add(2 * time.Second), DurationSec: 2,
		ScopeID: "user-1", GrantGeneration: gen, ObservedAt: t0,
	}, t0); err != nil || !ok {
		t.Fatalf("record: ok=%v err=%v", ok, err)
	}

	policy := SealPolicy{BatchSize: 8, MaxWindow: 5 * time.Minute, CrossSource: false}
	if _, err := store.SealWithPolicy(ctx, "user-1", policy, t0.Add(4*time.Minute)); err == nil {
		t.Fatal("sealed before deadline")
	}
	batch, err := store.SealWithPolicy(ctx, "user-1", policy, t0.Add(5*time.Minute))
	if err != nil {
		t.Fatalf("at deadline: %v", err)
	}
	if len(batch.EventIDs) != 1 || batch.EventIDs[0] != "single-source" {
		t.Fatalf("batch = %+v", batch)
	}
}

func TestNewControllerAppliesDefaultBatchWindow(t *testing.T) {
	size, tokens, conc := 8, 1000, 1
	ttl, valid, task := time.Hour, time.Hour, 24*time.Hour
	settings := Settings{
		Enabled: true, BatchSize: &size, EventTTL: &ttl, IntentValid: &valid,
		TaskValidity: &task, DailyTokenLimit: &tokens, BackgroundMaxConcurrency: &conc,
	}
	controller, err := NewController(openTestStore(t), settings, fakePublishModel{}, nil, "user-1")
	if err != nil {
		t.Fatal(err)
	}
	if controller.settings.MaxBatchWindow == nil || *controller.settings.MaxBatchWindow != DefaultMaxBatchWindow {
		t.Fatalf("max batch window = %v", controller.settings.MaxBatchWindow)
	}
}
