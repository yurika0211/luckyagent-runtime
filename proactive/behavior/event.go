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
	ObservedAt      time.Time
	ReceivedAt      time.Time
	ExpiresAt       time.Time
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
