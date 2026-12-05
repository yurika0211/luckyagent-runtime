package proactive

import "fmt"

const (
	ControllerLegacyDryRun   = "legacy_dry_run"
	ControllerBehaviorIntent = "behavior_intent"
	LegacyNoopReason         = "behavior_intent controller owns proactive execution"
)

// Mode keeps the legacy dry-run path and the behavior-intent path exclusive.
// The zero value is legacy_dry_run, matching the historical default.
type Mode struct {
	Controller string
}

func (m Mode) normalized() string {
	if m.Controller == "" || m.Controller == ControllerLegacyDryRun {
		return ControllerLegacyDryRun
	}
	return m.Controller
}

func (m Mode) LegacyActive() bool {
	return m.normalized() == ControllerLegacyDryRun
}

func (m Mode) BehaviorActive() bool {
	return m.normalized() == ControllerBehaviorIntent
}

// BehaviorController consumes sealed batches only in behavior_intent mode.
type BehaviorController struct {
	Mode   Mode
	Seen   int
	Reason string
}

func (c *BehaviorController) ConsumeBatch(seq int64) error {
	if c == nil || !c.Mode.BehaviorActive() {
		if c != nil {
			c.Reason = "legacy_dry_run does not consume behavior batches"
		}
		return nil
	}
	c.Seen++
	return nil
}

func GuardDualRun(mode Mode, wroteDryRun, publishedIntent bool) error {
	if wroteDryRun && publishedIntent {
		return fmt.Errorf("proactive controller %s published both a dry-run action and an intent snapshot", mode.normalized())
	}
	return nil
}
