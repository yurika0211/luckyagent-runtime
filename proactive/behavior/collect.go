package behavior

import (
	"context"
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
// eligible for storage, and only after Filter.Accept.
type Observation struct {
	EventID         string
	DeviceID        string
	Source          SourceKind
	Summary         string
	GrantGeneration uint64
	ScopeID         string
	ObservedAt      time.Time
}

// Collector writes sanitized events only for sources the user turned on and
// has not paused or revoked. It does not call an intent model.
type Collector struct {
	mu         sync.Mutex
	store      *Store
	filter     *Filter
	probe      Probe
	allowed    map[SourceKind]bool
	paused     map[SourceKind]bool
	generation map[SourceKind]uint64
	ttl        time.Duration
}

// NewCollector starts with every source off. ttl is the caller's event
// lifetime. Zero is rejected at Record so an unset TTL cannot persist an event.
func NewCollector(store *Store, filter *Filter, probe Probe, ttl time.Duration) *Collector {
	return &Collector{
		store: store, filter: filter, probe: probe, ttl: ttl,
		allowed: make(map[SourceKind]bool), paused: make(map[SourceKind]bool),
		generation: make(map[SourceKind]uint64),
	}
}

// Authorize turns one source on at the next generation. It does not authorize
// upload, task execution, or recommendation.
func (c *Collector) Authorize(kind SourceKind) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation[kind]++
	c.allowed[kind] = true
	c.paused[kind] = false
	return c.generation[kind]
}

// Pause stops writes for the source and keeps its generation.
func (c *Collector) Pause(kind SourceKind) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.paused[kind] = true
}

// Revoke stops the source, raises its generation, and deletes unconsumed
// events from that source. Consumed history is left in place.
func (c *Collector) Revoke(ctx context.Context, kind SourceKind) (uint64, error) {
	c.mu.Lock()
	c.allowed[kind] = false
	c.paused[kind] = true
	c.generation[kind]++
	generation := c.generation[kind]
	c.mu.Unlock()
	if c.store == nil {
		return generation, nil
	}
	_, err := c.store.db.ExecContext(ctx, `
		DELETE FROM behavior_events WHERE source = ? AND batch_id IS NULL`, string(kind))
	return generation, err
}

// Record stores one observation when the source is authorized, not paused,
// and the current grant generation matches. Otherwise it writes nothing.
func (c *Collector) Record(ctx context.Context, obs Observation, now time.Time) (bool, error) {
	c.mu.Lock()
	allowed := c.allowed[obs.Source]
	paused := c.paused[obs.Source]
	generation := c.generation[obs.Source]
	ttl := c.ttl
	c.mu.Unlock()
	if !allowed || paused || obs.GrantGeneration != generation || ttl <= 0 {
		return false, nil
	}
	event := BehaviorEvent{
		EventID: obs.EventID, DeviceID: obs.DeviceID, Source: string(obs.Source),
		GrantGeneration: obs.GrantGeneration, ScopeID: obs.ScopeID, Summary: obs.Summary,
		ObservedAt: obs.ObservedAt, ReceivedAt: now, ExpiresAt: now.Add(ttl),
	}
	inserted, _, err := c.store.InsertFiltered(ctx, c.filter, event)
	return inserted, err
}

// Wizard is the status list. Unauthorized sources stay off. An unavailable
// platform source says why, including a missing Wayland window title.
func (c *Collector) Wizard(ctx context.Context) (PlatformReport, error) {
	var report PlatformReport
	if c.probe != nil {
		var err error
		report, err = c.probe.Report(ctx)
		if err != nil {
			return PlatformReport{}, err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	report.X11.Authorized = c.allowed[SourceWindowTitle] && report.Session == "x11"
	report.X11.Paused = c.paused[SourceWindowTitle]
	report.Wayland.Authorized = c.allowed[SourceWindowTitle] && report.Session == "wayland"
	report.Wayland.Paused = c.paused[SourceWindowTitle]
	report.OwnFocus.Kind = SourceOwnFocus
	report.OwnFocus.Available = true
	report.OwnFocus.Authorized = c.allowed[SourceOwnFocus]
	report.OwnFocus.Paused = c.paused[SourceOwnFocus]
	return report, nil
}
