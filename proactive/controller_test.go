package proactive

import (
	"context"
	"testing"
)

func TestLegacyModeDoesNotConsumeBehaviorBatch(t *testing.T) {
	c := &BehaviorController{Mode: Mode{}}
	if err := c.ConsumeBatch(1); err != nil || c.Seen != 0 {
		t.Fatalf("seen=%d err=%v", c.Seen, err)
	}
	exec := NewActionExecutor(ActionPolicy{Enabled: true, DryRun: true})
	out, err := exec.Execute(context.Background(), Decision{
		Enabled: true,
		DryRun:  true,
		Actions: []DryRunAction{{ID: "a", Action: "warm_memory_context", Allowed: true}},
	})
	if err != nil || len(out) != 1 || out[0].Status != ActionStatusDryRun {
		t.Fatalf("legacy out=%+v err=%v", out, err)
	}
	if err := GuardDualRun(c.Mode, true, false); err != nil {
		t.Fatal(err)
	}
}

func TestBehaviorIntentNoopsLegacyAndDoesNotReplay(t *testing.T) {
	c := &BehaviorController{Mode: Mode{Controller: ControllerBehaviorIntent}}
	if err := c.ConsumeBatch(4); err != nil || c.Seen != 1 {
		t.Fatalf("seen=%d err=%v", c.Seen, err)
	}
	exec := NewActionExecutor(ActionPolicy{Enabled: true, DryRun: false, Controller: ControllerBehaviorIntent})
	out, err := exec.Execute(context.Background(), Decision{
		Enabled: true,
		Actions: []DryRunAction{{ID: "old", Action: "warm_memory_context", Allowed: true}},
	})
	if err != nil || len(out) != 1 || out[0].Reason != LegacyNoopReason {
		t.Fatalf("out=%+v err=%v", out, err)
	}
	if err := GuardDualRun(c.Mode, false, true); err != nil {
		t.Fatal(err)
	}
	if err := GuardDualRun(c.Mode, true, true); err == nil {
		t.Fatal("dual run accepted")
	}
}

func TestDefaultControllerMatchesDryRun(t *testing.T) {
	if (Mode{}).normalized() != ControllerLegacyDryRun {
		t.Fatal((Mode{}).normalized())
	}
}