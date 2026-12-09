package proactive

import (
	"context"
	"testing"
	"time"
)

func TestDefaultControllerMatchesDryRun(t *testing.T) {
	var zero Mode
	if zero.Normalized() != ControllerLegacyDryRun {
		t.Fatalf("normalized = %q, want %q", zero.Normalized(), ControllerLegacyDryRun)
	}
	if !zero.LegacyActive() || zero.BehaviorActive() {
		t.Fatalf("zero mode active flags: legacy=%v behavior=%v", zero.LegacyActive(), zero.BehaviorActive())
	}
}

func TestLegacyModeExecutesDryRun(t *testing.T) {
	mode := Mode{}
	exec := NewActionExecutor(ActionPolicy{Enabled: true, DryRun: true, Controller: mode.Normalized()})
	out, err := exec.Execute(context.Background(), Decision{
		Enabled: true,
		DryRun:  true,
		Actions: []DryRunAction{{ID: "a", Action: "warm_memory_context", Allowed: true}},
	})
	if err != nil || len(out) != 1 || out[0].Status != ActionStatusDryRun {
		t.Fatalf("legacy out=%+v err=%v", out, err)
	}
	if err := GuardDualRun(mode, true, false); err != nil {
		t.Fatal(err)
	}
}

func TestBehaviorIntentNoopsLegacyAndDoesNotReplay(t *testing.T) {
	mode := Mode{Controller: ControllerBehaviorIntent}
	if mode.LegacyActive() || !mode.BehaviorActive() {
		t.Fatalf("behavior_intent flags: legacy=%v behavior=%v", mode.LegacyActive(), mode.BehaviorActive())
	}
	fixedNow := time.Date(2026, 12, 8, 5, 0, 0, 0, time.UTC)
	exec := NewActionExecutor(ActionPolicy{Enabled: true, DryRun: false, Controller: ControllerBehaviorIntent})
	exec.Now = func() time.Time { return fixedNow }
	out, err := exec.Execute(context.Background(), Decision{
		Enabled: true,
		Actions: []DryRunAction{
			{ID: "old-1", Action: "warm_memory_context", Allowed: true},
			{ID: "old-2", Action: "prefer_lightweight_tasks", Allowed: true},
		},
	})
	if err != nil {
		t.Fatalf("execute err=%v", err)
	}
	if len(out) != 1 || out[0].ID != "legacy-noop" || out[0].Status != ActionStatusSkipped || out[0].Reason != LegacyNoopReason {
		t.Fatalf("unexpected behavior_intent legacy noop output: %+v", out)
	}
	if !out[0].CreatedAt.Equal(fixedNow) {
		t.Fatalf("created_at = %v, want %v", out[0].CreatedAt, fixedNow)
	}
	if out[0].Metadata["controller"] != ControllerBehaviorIntent {
		t.Fatalf("metadata = %+v", out[0].Metadata)
	}
	if err := GuardDualRun(mode, false, true); err != nil {
		t.Fatal(err)
	}
	if err := GuardDualRun(mode, true, true); err == nil {
		t.Fatal("dual run was accepted")
	}
}
