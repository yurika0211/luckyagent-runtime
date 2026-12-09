package behavior

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	defaultLocalCaptureInterval = 5 * time.Second
	defaultEpisodeFlushInterval = 10 * time.Second
	defaultMaxEpisodeDuration   = 15 * time.Minute
)

type activeEpisode struct {
	key           string
	eventID       string
	source        SourceKind
	grantGen      uint64
	startedAt     time.Time
	lastSeenAt    time.Time
	lastFlushedAt time.Time
}

// FocusSample describes the user's current foreground application window.
type FocusSample struct {
	AppID  string
	Window string
}

// FocusProvider reads the active window from the host graphical session.
// Implementations must return (FocusSample{}, false, nil) when no graphical
// session is present so headless servers stay silent no-ops.
type FocusProvider interface {
	ActiveWindow(ctx context.Context) (FocusSample, bool, error)
}

// LocalCaptureConfig configures runtime-hosted foreground window sampling.
type LocalCaptureConfig struct {
	ScopeID  string
	DeviceID string
	Source   SourceKind
	Interval time.Duration
}

// LocalFocusCapturer periodically samples active window focus and feeds
// sanitized observations into Collector, gated by Store authorization and pause state.
type LocalFocusCapturer struct {
	collector *Collector
	store     *Store
	provider  FocusProvider
	scopeID   string
	deviceID  string
	source    SourceKind
	interval  time.Duration

	mu      sync.Mutex
	lastKey string
	active  *activeEpisode
}

// NewLocalFocusCapturer constructs a LocalFocusCapturer with safe defaults.
func NewLocalFocusCapturer(
	collector *Collector,
	store *Store,
	provider FocusProvider,
	cfg LocalCaptureConfig,
) *LocalFocusCapturer {
	scopeID := strings.TrimSpace(cfg.ScopeID)
	if scopeID == "" {
		scopeID = "default"
	}
	deviceID := strings.TrimSpace(cfg.DeviceID)
	if deviceID == "" {
		deviceID = "local"
	}
	source := cfg.Source
	if source == "" {
		source = SourceOwnFocus
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = defaultLocalCaptureInterval
	}
	return &LocalFocusCapturer{
		collector: collector,
		store:     store,
		provider:  provider,
		scopeID:   scopeID,
		deviceID:  deviceID,
		source:    source,
		interval:  interval,
	}
}

// Step performs one gated sample -> deduplicate -> record cycle.
// own_focus strictly authorizes LuckyAgent's own window focus only; capturing
// third-party app identities requires SourceForegroundApp, and third-party
// window titles require SourceWindowTitle.
func (c *LocalFocusCapturer) Step(ctx context.Context, now time.Time) (bool, error) {
	if c == nil || c.collector == nil || c.store == nil || c.provider == nil {
		return false, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	ownGen, ownAuth, ownPaused, err := c.store.DeviceGrantState(ctx, c.scopeID, string(SourceOwnFocus), c.deviceID)
	if err != nil {
		return false, err
	}
	appGen, appAuth, appPaused, err := c.store.DeviceGrantState(ctx, c.scopeID, string(SourceForegroundApp), c.deviceID)
	if err != nil {
		return false, err
	}
	titleGen, titleAuth, titlePaused, err := c.store.DeviceGrantState(ctx, c.scopeID, string(SourceWindowTitle), c.deviceID)
	if err != nil {
		return false, err
	}

	allowOwn := ownAuth && !ownPaused && ownGen > 0
	allowApp := appAuth && !appPaused && appGen > 0
	allowTitle := titleAuth && !titlePaused && titleGen > 0
	if !allowOwn && !allowApp && !allowTitle {
		c.finalizeActive(ctx, now)
		c.mu.Lock()
		c.lastKey = ""
		c.mu.Unlock()
		return false, nil
	}

	sample, ok, err := c.provider.ActiveWindow(ctx)
	if err != nil || !ok {
		return false, err
	}

	appID := strings.TrimSpace(sample.AppID)
	window := strings.TrimSpace(sample.Window)
	if appID == "" && window == "" {
		return false, nil
	}

	// Enforce sensitive-app filter before omitting unauthorized AppID fields.
	if appID != "" && c.collector.filter != nil && c.collector.filter.SensitiveApps[strings.ToLower(appID)] {
		c.finalizeActive(ctx, now)
		key := fmt.Sprintf("drop|%s|%s", strings.ToLower(appID), window)
		c.mu.Lock()
		c.lastKey = key
		c.mu.Unlock()
		return false, nil
	}

	var (
		recordSource SourceKind
		recordGen    uint64
		recordAppID  string
		recordWindow string
	)
	if isOwnWindow(appID, window) {
		switch {
		case allowOwn:
			recordSource = SourceOwnFocus
			recordGen = ownGen
			recordAppID = appID
			recordWindow = window
		case allowTitle && window != "":
			recordSource = SourceWindowTitle
			recordGen = titleGen
			if allowApp {
				recordAppID = appID
			}
			recordWindow = window
		case allowApp && appID != "":
			recordSource = SourceForegroundApp
			recordGen = appGen
			recordAppID = appID
		default:
			return false, nil
		}
	} else {
		// Third-party windows must NEVER be captured under own_focus.
		switch {
		case allowTitle && window != "":
			recordSource = SourceWindowTitle
			recordGen = titleGen
			if allowApp {
				recordAppID = appID
			}
			recordWindow = window
		case allowApp && appID != "":
			recordSource = SourceForegroundApp
			recordGen = appGen
			recordAppID = appID
		default:
			return false, nil
		}
	}

	key := fmt.Sprintf("%s|%s|%s|%d", recordSource, recordAppID, recordWindow, recordGen)
	c.mu.Lock()
	unchanged := c.lastKey == key
	cur := c.active
	if unchanged && cur != nil && cur.key == key {
		cur.lastSeenAt = now
		overCap := now.Sub(cur.startedAt) >= defaultMaxEpisodeDuration
		needFlush := !overCap && now.Sub(cur.lastFlushedAt) >= defaultEpisodeFlushInterval
		epCopy := *cur
		c.mu.Unlock()
		if needFlush {
			exp := time.Time{}
			if c.collector.ttl > 0 {
				exp = now.Add(c.collector.ttl)
			}
			extended, extErr := c.store.ExtendEventEpisode(
				ctx, c.scopeID, epCopy.eventID, string(epCopy.source), c.deviceID, epCopy.grantGen,
				now, exp, ActivityForegroundDwell,
			)
			if extErr == nil && extended {
				c.mu.Lock()
				if c.active != nil && c.active.eventID == epCopy.eventID {
					c.active.lastFlushedAt = now
				}
				c.mu.Unlock()
			} else if extErr == nil && !extended {
				// Episode was sealed or grant revoked; allow next bounded episode to start.
				c.mu.Lock()
				if c.active != nil && c.active.eventID == epCopy.eventID {
					c.active = nil
					c.lastKey = ""
				}
				c.mu.Unlock()
			}
		}
		if !overCap {
			return false, nil
		}
	} else if unchanged {
		c.mu.Unlock()
		return false, nil
	} else {
		c.mu.Unlock()
	}

	c.finalizeActive(ctx, now)

	eventID := uuid.NewString()
	summary := formatFocusSummary(recordAppID, recordWindow)
	recorded, err := c.collector.Record(ctx, Observation{
		EventID:         eventID,
		DeviceID:        c.deviceID,
		Source:          recordSource,
		AppID:           recordAppID,
		Window:          recordWindow,
		ScopeID:         c.scopeID,
		Summary:         summary,
		ActivityState:   ActivityActive,
		GrantGeneration: recordGen,
		ObservedAt:      now,
		StartedAt:       now,
		EndedAt:         now,
	}, now)
	if err != nil {
		var drop DropError
		if errors.As(err, &drop) {
			c.mu.Lock()
			c.lastKey = key
			c.active = nil
			c.mu.Unlock()
			return false, nil
		}
		return false, err
	}
	if recorded {
		c.mu.Lock()
		c.lastKey = key
		c.active = &activeEpisode{
			key:           key,
			eventID:       eventID,
			source:        recordSource,
			grantGen:      recordGen,
			startedAt:     now,
			lastSeenAt:    now,
			lastFlushedAt: now,
		}
		c.mu.Unlock()
	}
	return recorded, nil
}

func (c *LocalFocusCapturer) finalizeActive(ctx context.Context, now time.Time) {
	c.mu.Lock()
	cur := c.active
	c.active = nil
	c.mu.Unlock()
	if cur == nil || c.store == nil {
		return
	}
	end := now
	if end.Before(cur.startedAt) {
		end = cur.lastSeenAt
	}
	state := ActivityActive
	if end.Sub(cur.startedAt) >= defaultEpisodeFlushInterval {
		state = ActivityForegroundDwell
	}
	exp := time.Time{}
	if c.collector != nil && c.collector.ttl > 0 {
		exp = end.Add(c.collector.ttl)
	}
	_, _ = c.store.ExtendEventEpisode(
		ctx, c.scopeID, cur.eventID, string(cur.source), c.deviceID, cur.grantGen,
		end, exp, state,
	)
}

func isOwnWindow(appID, window string) bool {
	app := strings.ToLower(strings.TrimSpace(appID))
	if app != "" {
		return app == "luckyagent" || app == "lucky-agent" || app == "luckyagent-desktop" || app == "lh" || strings.HasPrefix(app, "luckyagent")
	}
	win := strings.ToLower(strings.TrimSpace(window))
	return win == "luckyagent" || strings.HasPrefix(win, "luckyagent")
}

// Run polls at the configured interval until ctx is cancelled.
func (c *LocalFocusCapturer) Run(ctx context.Context) {
	if c == nil {
		return
	}
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = c.Step(ctx, time.Now().UTC())
		}
	}
}

func formatFocusSummary(appID, window string) string {
	switch {
	case appID != "" && window != "":
		return fmt.Sprintf("Active window %s: %s", appID, window)
	case appID != "":
		return fmt.Sprintf("Active app %s", appID)
	default:
		return fmt.Sprintf("Active window: %s", window)
	}
}
