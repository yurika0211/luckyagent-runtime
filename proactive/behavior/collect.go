package behavior

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

// SourceKind is one collector the user can authorize. Unavailable means the
// platform cannot provide it. The collector must not substitute a screenshot,
// a key log, or an unauthorized screen read.
type SourceKind string

const (
	SourceForegroundApp SourceKind = "foreground_app"
	SourceWindowTitle   SourceKind = "window_title"
	SourceOwnFocus      SourceKind = "own_focus"
)

// IsSupportedSource reports whether kind is a known, independently grantable
// behavior source.
func IsSupportedSource(kind SourceKind) bool {
	switch kind {
	case SourceOwnFocus, SourceForegroundApp, SourceWindowTitle:
		return true
	default:
		return false
	}
}

// SourceStatus is what the wizard shows for one source.
type SourceStatus struct {
	Kind       SourceKind
	Available  bool
	Reason     string
	Authorized bool
	Paused     bool
}

// PlatformReport separates X11 and Wayland. An empty title on Wayland is
// Unavailable, not a successful empty observation.
type PlatformReport struct {
	Session  string
	X11      SourceStatus
	Wayland  SourceStatus
	OwnFocus SourceStatus
}

// Probe reads the platform once. Desktop supplies the real probe. Tests supply
// a fixed report.
type Probe interface {
	Report(ctx context.Context) (PlatformReport, error)
}

// Observation is the raw reading before the filter. Summary is the only text
// eligible for storage, and only after Filter.Accept. AppID is the real
// application identity used by the sensitive-app filter. It is not a SourceKind.
type Observation struct {
	EventID         string
	DeviceID        string
	Source          SourceKind
	AppID           string
	Window          string
	Summary         string
	ScopeID         string
	ActivityState   string
	ObservedAt      time.Time
	StartedAt       time.Time
	EndedAt         time.Time
	DurationSec     int64
	GrantGeneration uint64
}

// Collector writes sanitized events only for sources the stored grant still
// allows. The grant row is the only authority across restarts and devices.
// Record and Revoke take the SQLite write lock inside one transaction, so a
// process-local mutex is not the source of truth.
type Collector struct {
	store  *Store
	filter *Filter
	probe  Probe
	ttl    time.Duration
	// mu only serializes in-process pause against a same-generation read.
	// Record and Revoke do not use it; their critical section is the grant row.
	mu sync.Mutex
}

// NewCollector starts with every source off. A nil filter is rejected: the
// production path must not skip the sensitive-content check.
func NewCollector(store *Store, filter *Filter, probe Probe, ttl time.Duration) (*Collector, error) {
	if store == nil {
		return nil, fmt.Errorf("behavior: collector store is required")
	}
	if filter == nil {
		return nil, fmt.Errorf("behavior: collector filter is required")
	}
	return &Collector{store: store, filter: filter, probe: probe, ttl: ttl}, nil
}

// Authorize turns one source on for the local device and returns the new
// stored generation.
func (c *Collector) Authorize(ctx context.Context, scopeID string, kind SourceKind, now time.Time) (uint64, error) {
	return c.AuthorizeDevice(ctx, scopeID, kind, "", now)
}

// AuthorizeDevice turns one source on for one device. An empty device is the
// local device. The returned generation belongs to that device only.
func (c *Collector) AuthorizeDevice(ctx context.Context, scopeID string, kind SourceKind, deviceID string, now time.Time) (uint64, error) {
	return c.store.bumpDeviceGrant(ctx, nil, scopeID, string(kind), deviceID, true, false, utc(now))
}

// Pause stops writes for the source on the local device and keeps its generation.
func (c *Collector) Pause(ctx context.Context, scopeID string, kind SourceKind, now time.Time) error {
	_, ok, err := c.PauseDevice(ctx, scopeID, kind, "", now)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("behavior: cannot pause unauthorized grant for %s/%s", scopeID, kind)
	}
	return nil
}

// PauseDevice stops writes for one device grant and keeps its generation.
// Returns ok=false when the device grant is missing or revoked.
func (c *Collector) PauseDevice(ctx context.Context, scopeID string, kind SourceKind, deviceID string, now time.Time) (uint64, bool, error) {
	return c.store.SetGrantPaused(ctx, scopeID, string(kind), deviceID, true, utc(now))
}

// Resume re-enables writes for a paused local device grant without changing its generation.
func (c *Collector) Resume(ctx context.Context, scopeID string, kind SourceKind, now time.Time) error {
	_, ok, err := c.ResumeDevice(ctx, scopeID, kind, "", now)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("behavior: cannot resume unauthorized grant for %s/%s", scopeID, kind)
	}
	return nil
}

// ResumeDevice re-enables writes for a paused device grant without changing its generation.
// Returns ok=false when the device grant is missing or revoked.
func (c *Collector) ResumeDevice(ctx context.Context, scopeID string, kind SourceKind, deviceID string, now time.Time) (uint64, bool, error) {
	return c.store.SetGrantPaused(ctx, scopeID, string(kind), deviceID, false, utc(now))
}

// Revoke stops the source on one device, raises that device's generation, and
// deletes its unsealed events in the same transaction. An empty device revokes
// the unnamed shared grant. Consumed history stays.
func (c *Collector) Revoke(ctx context.Context, scopeID string, kind SourceKind, now time.Time) (uint64, error) {
	return c.RevokeDevice(ctx, scopeID, kind, "", now)
}

// RevokeDevice is Revoke for one device id.
func (c *Collector) RevokeDevice(ctx context.Context, scopeID string, kind SourceKind, deviceID string, now time.Time) (uint64, error) {
	tx, err := c.store.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	next, err := c.store.bumpDeviceGrant(ctx, tx, scopeID, string(kind), deviceID, false, true, utc(now))
	if err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM behavior_events
		WHERE scope_id = ? AND source = ? AND device_id = ? AND batch_id IS NULL AND grant_generation < ?`,
		scopeID, string(kind), deviceKey(deviceID), next); err != nil {
		return 0, err
	}
	if err := c.store.invalidateForRevokedGrantTx(ctx, tx, scopeID, string(kind), deviceKey(deviceID), next, utc(now)); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return next, nil
}

// Record stores one observation only when that device's stored grant is
// authorized in the same transaction as the insert. The observation does not
// carry a generation.
func (c *Collector) Record(ctx context.Context, obs Observation, now time.Time) (bool, error) {
	if c.ttl <= 0 {
		return false, nil
	}
	if c.filter == nil {
		return false, fmt.Errorf("behavior: filter is required")
	}
	started := obs.StartedAt
	if started.IsZero() {
		started = obs.ObservedAt
	}
	if started.IsZero() {
		started = now
	}
	ended := obs.EndedAt
	if ended.IsZero() {
		ended = started
		if obs.DurationSec > 0 {
			ended = started.Add(time.Duration(obs.DurationSec) * time.Second)
		}
	}
	dur := obs.DurationSec
	if dur <= 0 && !ended.Before(started) {
		dur = int64(ended.Sub(started).Seconds())
	}
	actState := strings.TrimSpace(obs.ActivityState)
	if actState == "" {
		actState = ActivityActive
	}
	event := BehaviorEvent{
		EventID: obs.EventID, DeviceID: deviceKey(obs.DeviceID), Source: string(obs.Source),
		AppID: obs.AppID, Window: obs.Window, ScopeID: obs.ScopeID, Summary: obs.Summary,
		ActivityState:   actState,
		GrantGeneration: obs.GrantGeneration,
		ObservedAt:      obs.ObservedAt, StartedAt: started, EndedAt: ended, DurationSec: dur,
		ReceivedAt: now, ExpiresAt: now.Add(c.ttl),
	}
	if ok, reason := c.filter.Accept(event); !ok {
		return false, DropError{Reason: reason}
	}
	return c.store.InsertAuthorized(ctx, event)
}

// DropError is a filter refusal. The event was not stored.
type DropError struct {
	Reason DropReason
}

func (e DropError) Error() string {
	if e.Reason == "" {
		return "behavior: event dropped"
	}
	return "behavior: event dropped: " + string(e.Reason)
}

// Wizard is the status list. Unauthorized sources stay off. An unavailable
// platform source says why, including a missing Wayland window title.
func (c *Collector) Wizard(ctx context.Context, scopeID string) (PlatformReport, error) {
	var report PlatformReport
	if c.probe != nil {
		var err error
		report, err = c.probe.Report(ctx)
		if err != nil {
			return PlatformReport{}, err
		}
	}
	ownGen, ownOK, err := c.store.deviceGrant(ctx, scopeID, string(SourceOwnFocus), deviceKey(""))
	if err != nil {
		return PlatformReport{}, err
	}
	_, titleOK, err := c.store.GrantGeneration(ctx, scopeID, string(SourceWindowTitle))
	if err != nil {
		return PlatformReport{}, err
	}
	_ = ownGen
	report.X11.Authorized = titleOK && report.Session == "x11" && report.X11.Available
	report.Wayland.Authorized = titleOK && report.Session == "wayland" && report.Wayland.Available
	report.OwnFocus.Kind = SourceOwnFocus
	report.OwnFocus.Available = true
	report.OwnFocus.Authorized = ownOK
	return report, nil
}

func deviceKey(deviceID string) string {
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return "local"
	}
	return deviceID
}
