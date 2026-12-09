package behavior

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/yurika0211/luckyagent-runtime/proactive/behavior/winhost"
)

const (
	defaultLocalCaptureInterval = 5 * time.Second
	defaultEpisodeFlushInterval = 10 * time.Second
	defaultMaxEpisodeDuration   = 15 * time.Minute
	minMaxDwellSampleGap        = 30 * time.Second
)

// FocusState distinguishes active foreground focus from non-focused, locked/asleep,
// disconnected, or unsupported capture conditions so offline/lock gaps never turn into dwell.
type FocusState string

const (
	FocusStateFocused        FocusState = "focused"
	FocusStateIdleNoWindow   FocusState = "idle_no_window"
	FocusStateLockedOrAsleep FocusState = "locked_or_asleep"
	FocusStateDisconnected   FocusState = "disconnected"
	FocusStateUnsupported    FocusState = "unsupported"
)

// FocusObservation carries the active window sample plus platform state/reason.
type FocusObservation struct {
	Sample FocusSample
	State  FocusState
	Reason string
}

// FocusProviderStatus describes current capturer capability and session connection health.
type FocusProviderStatus struct {
	Provider     string     `json:"provider"`
	Session      string     `json:"session,omitempty"`
	Available    bool       `json:"available"`
	State        FocusState `json:"state"`
	Reason       string     `json:"reason,omitempty"`
	Connected    bool       `json:"connected"`
	Capabilities []string   `json:"capabilities,omitempty"`
}

// StatefulFocusProvider extends FocusProvider with explicit lock/sleep/disconnect state
// and diagnostic readiness status.
type StatefulFocusProvider interface {
	FocusProvider
	ObserveWindow(ctx context.Context) (FocusObservation, error)
	Status() FocusProviderStatus
}

// ConfigurableFocusProvider allows Runtime to sync current grant flags into a
// long-lived OS helper (such as Windows lh-capture.exe) and stop it when revoked/paused.
type ConfigurableFocusProvider interface {
	ConfigureCapture(ctx context.Context, allowOwnFocus, allowForegroundApp, allowWindowTitle bool) error
}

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

	mu             sync.Mutex
	lastKey        string
	active         *activeEpisode
	configuredOnce bool
	lastCfgOwn     bool
	lastCfgApp     bool
	lastCfgTitle   bool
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
	if cfgProvider, ok := c.provider.(ConfigurableFocusProvider); ok {
		c.mu.Lock()
		needCfg := !c.configuredOnce || c.lastCfgOwn != allowOwn || c.lastCfgApp != allowApp || c.lastCfgTitle != allowTitle
		c.mu.Unlock()
		if needCfg {
			if cfgErr := cfgProvider.ConfigureCapture(ctx, allowOwn, allowApp, allowTitle); cfgErr == nil {
				c.mu.Lock()
				c.configuredOnce = true
				c.lastCfgOwn = allowOwn
				c.lastCfgApp = allowApp
				c.lastCfgTitle = allowTitle
				c.mu.Unlock()
			}
		}
	}
	if !allowOwn && !allowApp && !allowTitle {
		c.finalizeActiveAtSeen(ctx)
		c.mu.Lock()
		c.lastKey = ""
		c.mu.Unlock()
		return false, nil
	}

	var (
		obs FocusObservation
		ok  bool
	)
	if stateful, hasStateful := c.provider.(StatefulFocusProvider); hasStateful {
		obs, err = stateful.ObserveWindow(ctx)
		if err != nil || obs.State != FocusStateFocused {
			c.finalizeActiveAtSeen(ctx)
			c.mu.Lock()
			c.lastKey = ""
			c.mu.Unlock()
			return false, err
		}
	} else {
		var sample FocusSample
		sample, ok, err = c.provider.ActiveWindow(ctx)
		if err != nil || !ok {
			c.finalizeActiveAtSeen(ctx)
			c.mu.Lock()
			c.lastKey = ""
			c.mu.Unlock()
			return false, err
		}
		obs = FocusObservation{Sample: sample, State: FocusStateFocused}
	}
	sample := obs.Sample

	appID := strings.TrimSpace(sample.AppID)
	window := strings.TrimSpace(sample.Window)
	if appID == "" && window == "" {
		c.finalizeActiveAtSeen(ctx)
		c.mu.Lock()
		c.lastKey = ""
		c.mu.Unlock()
		return false, nil
	}

	// Enforce sensitive-app filter before omitting unauthorized AppID fields.
	if appID != "" && c.isSensitiveApp(appID) {
		c.finalizeActive(ctx, now)
		norm := winhost.NormalizeWindowsAppID(appID)
		if norm == "" {
			norm = strings.ToLower(appID)
		}
		key := fmt.Sprintf("drop|%s|%s", norm, window)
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
	maxGap := c.maxDwellSampleGap()
	c.mu.Lock()
	unchanged := c.lastKey == key
	cur := c.active
	if unchanged && cur != nil && cur.key == key {
		// A large wall-clock gap between samples indicates OS suspend/sleep or
		// process stall; never credit that gap to the active episode.
		if !cur.lastSeenAt.IsZero() && now.Sub(cur.lastSeenAt) > maxGap {
			c.mu.Unlock()
			c.finalizeActiveAtSeen(ctx)
			c.mu.Lock()
			c.lastKey = ""
			c.mu.Unlock()
			// Start a fresh bounded episode for the resumed activity below.
		} else {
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

func (c *LocalFocusCapturer) maxDwellSampleGap() time.Duration {
	gap := 3 * c.interval
	if gap < minMaxDwellSampleGap {
		gap = minMaxDwellSampleGap
	}
	return gap
}

func (c *LocalFocusCapturer) isSensitiveApp(appID string) bool {
	if c == nil || c.collector == nil || c.collector.filter == nil || len(c.collector.filter.SensitiveApps) == 0 {
		return false
	}
	lower := strings.ToLower(strings.TrimSpace(appID))
	if lower != "" && c.collector.filter.SensitiveApps[lower] {
		return true
	}
	if norm := winhost.NormalizeWindowsAppID(appID); norm != "" && c.collector.filter.SensitiveApps[norm] {
		return true
	}
	return false
}

func (c *LocalFocusCapturer) finalizeActiveAtSeen(ctx context.Context) {
	c.mu.Lock()
	cur := c.active
	c.active = nil
	c.mu.Unlock()
	if cur == nil || c.store == nil {
		return
	}
	c.finalizeEpisodeAt(ctx, cur, cur.lastSeenAt)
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
	if !cur.lastSeenAt.IsZero() && now.Sub(cur.lastSeenAt) > c.maxDwellSampleGap() {
		end = cur.lastSeenAt
	}
	c.finalizeEpisodeAt(ctx, cur, end)
}

func (c *LocalFocusCapturer) finalizeEpisodeAt(ctx context.Context, cur *activeEpisode, end time.Time) {
	if cur == nil || c.store == nil {
		return
	}
	if end.IsZero() || end.Before(cur.startedAt) {
		end = cur.lastSeenAt
	}
	if end.IsZero() || end.Before(cur.startedAt) {
		end = cur.startedAt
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
	return winhost.IsOwnWindow(appID, window)
}

// ProviderStatus returns diagnostic platform capture capabilities and connection state.
func (c *LocalFocusCapturer) ProviderStatus() FocusProviderStatus {
	if c == nil || c.provider == nil {
		return FocusProviderStatus{State: FocusStateUnsupported}
	}
	if stateful, ok := c.provider.(StatefulFocusProvider); ok {
		return stateful.Status()
	}
	return FocusProviderStatus{
		Provider:  "focus_provider",
		Available: true,
		State:     FocusStateIdleNoWindow,
	}
}

// WindowsNotifier returns the attached Windows notification backend when running
// against WindowsHostFocusProvider, or nil on non-WSL platforms.
func (c *LocalFocusCapturer) WindowsNotifier() WindowsNotifier {
	if c == nil || c.provider == nil {
		return nil
	}
	n, _ := c.provider.(WindowsNotifier)
	return n
}

// Run polls at the configured interval until ctx is cancelled, finalizing any
// active episode and closing clean helper processes on exit.
func (c *LocalFocusCapturer) Run(ctx context.Context) {
	if c == nil {
		return
	}
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		c.finalizeActiveAtSeen(shutdownCtx)
		if closer, ok := c.provider.(interface{ Close() error }); ok {
			_ = closer.Close()
		}
	}()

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
