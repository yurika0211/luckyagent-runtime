// Package behavior stores sanitized behavior events and sealed batches.
// It does not collect events, call an intent model, or register with the
// existing proactive Gate and Executor.
package behavior

import "time"

// Batch states. A batch moves forward only. New events never join a batch
// that has already been sealed.
const (
	BatchSealed     = "sealed"
	BatchProcessing = "processing"
	BatchDecided    = "decided"
	BatchConsumed   = "consumed"
	BatchExpired    = "expired"
	BatchRejected   = "rejected"
)

// Activity states distinguish observed activity vs continuous foreground dwell
// vs unknown state.
const (
	ActivityActive          = "active"
	ActivityForegroundDwell = "foreground_dwell"
	ActivityUnknown         = "unknown"
)

// BehaviorEvent is one authorized, sanitized behavior. The summary is the
// only text stored. Raw window text, secrets, and passwords are not fields.
// Window is only inspected by Filter before persistence and is never written to SQLite.
type BehaviorEvent struct {
	EventID         string
	DeviceID        string
	Source          string
	AppID           string
	Window          string
	GrantGeneration uint64
	ScopeID         string
	Summary         string
	ActivityState   string
	ObservedAt      time.Time
	StartedAt       time.Time
	EndedAt         time.Time
	DurationSec     int64
	ReceivedAt      time.Time
	ExpiresAt       time.Time
}

// ActivityEpisode represents a bounded continuous period of user activity
// within one authorized source and application context.
type ActivityEpisode struct {
	EvidenceID      string    `json:"evidence_id"`
	DeviceID        string    `json:"device_id"`
	Source          string    `json:"source"`
	Application     string    `json:"application"`
	Context         string    `json:"context"`
	ActivityState   string    `json:"activity_state"`
	GrantGeneration uint64    `json:"grant_generation"`
	StartedAt       time.Time `json:"started_at"`
	EndedAt         time.Time `json:"ended_at"`
	DurationSec     int64     `json:"duration_sec"`
}

// ToEpisode converts a stored BehaviorEvent into a structured ActivityEpisode.
func (e BehaviorEvent) ToEpisode() ActivityEpisode {
	started := e.StartedAt
	if started.IsZero() {
		started = e.ObservedAt
	}
	ended := e.EndedAt
	if ended.IsZero() {
		ended = started
		if e.DurationSec > 0 {
			ended = started.Add(time.Duration(e.DurationSec) * time.Second)
		}
	}
	dur := e.DurationSec
	if dur <= 0 && !ended.Before(started) {
		dur = int64(ended.Sub(started).Seconds())
	}
	state := e.ActivityState
	if state == "" {
		state = ActivityActive
	}
	return ActivityEpisode{
		EvidenceID:      e.EventID,
		DeviceID:        e.DeviceID,
		Source:          e.Source,
		Application:     e.AppID,
		Context:         e.Summary,
		ActivityState:   state,
		GrantGeneration: e.GrantGeneration,
		StartedAt:       started.UTC(),
		EndedAt:         ended.UTC(),
		DurationSec:     dur,
	}
}

// BehaviorBatch is a sealed group of exactly N events. Seq is assigned in
// the same transaction that seals the batch.
type BehaviorBatch struct {
	BatchID         string
	Seq             uint64
	ScopeID         string
	DeviceID        string
	Source          string
	State           string
	EventIDs        []string
	GrantGeneration uint64
	SealedAt        time.Time
}

// ErrNotEnoughEvents means the caller asked to seal before N unexpired
// events were available. Nothing is written.
type ErrNotEnoughEvents struct {
	Have int
	Need int
}

func (e ErrNotEnoughEvents) Error() string {
	return "behavior: not enough unexpired events to seal"
}
