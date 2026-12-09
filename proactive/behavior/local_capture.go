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

const defaultLocalCaptureInterval = 5 * time.Second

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
func (c *LocalFocusCapturer) Step(ctx context.Context, now time.Time) (bool, error) {
	if c == nil || c.collector == nil || c.store == nil || c.provider == nil {
		return false, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	gen, authorized, paused, err := c.store.DeviceGrantState(ctx, c.scopeID, string(c.source), c.deviceID)
	if err != nil {
		return false, err
	}
	if !authorized || paused || gen == 0 {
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

	key := fmt.Sprintf("%s|%s|%d", appID, window, gen)
	c.mu.Lock()
	unchanged := c.lastKey == key
	c.mu.Unlock()
	if unchanged {
		return false, nil
	}

	summary := formatFocusSummary(appID, window)
	recorded, err := c.collector.Record(ctx, Observation{
		EventID:         uuid.NewString(),
		DeviceID:        c.deviceID,
		Source:          c.source,
		AppID:           appID,
		Window:          window,
		ScopeID:         c.scopeID,
		Summary:         summary,
		GrantGeneration: gen,
		ObservedAt:      now,
	}, now)
	if err != nil {
		var drop DropError
		if errors.As(err, &drop) {
			c.mu.Lock()
			c.lastKey = key
			c.mu.Unlock()
			return false, nil
		}
		return false, err
	}
	if recorded {
		c.mu.Lock()
		c.lastKey = key
		c.mu.Unlock()
	}
	return recorded, nil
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
