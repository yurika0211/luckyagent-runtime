package proactive

import (
	"fmt"
	"strings"
)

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

// Normalized returns the explicit controller mode, defaulting empty values to
// legacy_dry_run.
func (m Mode) Normalized() string {
	switch strings.TrimSpace(m.Controller) {
	case "", ControllerLegacyDryRun:
		return ControllerLegacyDryRun
	case ControllerBehaviorIntent:
		return ControllerBehaviorIntent
	default:
		return strings.TrimSpace(m.Controller)
	}
}

// LegacyActive reports whether the legacy dry-run controller owns execution.
func (m Mode) LegacyActive() bool {
	return m.Normalized() == ControllerLegacyDryRun
}

// BehaviorActive reports whether the behavior_intent controller owns execution.
func (m Mode) BehaviorActive() bool {
	return m.Normalized() == ControllerBehaviorIntent
}

// GuardDualRun enforces that a single runtime process never emits both a
// legacy dry-run action and a behavior intent snapshot.
func GuardDualRun(mode Mode, wroteDryRun, publishedIntent bool) error {
	if wroteDryRun && publishedIntent {
		return fmt.Errorf("proactive controller %s published both a dry-run action and an intent snapshot", mode.Normalized())
	}
	return nil
}
