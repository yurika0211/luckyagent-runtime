package behavior

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
)

// DropReason explains why an event never reached the table. A drop does not
// consume a slot in N.
type DropReason string

const (
	DropSensitiveText      DropReason = "sensitive_text"
	DropSensitiveApp       DropReason = "sensitive_app"
	DropUnauthorized       DropReason = "unauthorized_source"
	DropUnauthorizedWindow DropReason = "unauthorized_window"
)

// FilterStats counts drops. The caller can expose them; they are not events.
type FilterStats struct {
	DroppedSensitiveText      int
	DroppedSensitiveApp       int
	DroppedUnauthorized       int
	DroppedUnauthorizedWindow int
	Accepted                  int
}

// Filter is the program check in front of InsertEvent. A hit drops the whole
// event. It does not store a truncated summary.
type Filter struct {
	mu             sync.Mutex
	SensitiveApps  map[string]bool
	DeniedWindows  map[string]bool
	AllowedSources map[string]bool
	stats          FilterStats
}

var secretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\b(api[_-]?key|secret|password|passwd|token|bearer)\b\s*[:=]\s*\S+`),
	regexp.MustCompile(`(?i)\bbearer\b\s+[A-Za-z0-9._\-]{8,}`),
	regexp.MustCompile(`(?i)\bsk-[A-Za-z0-9_-]{8,}\b`),
	regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`),
	regexp.MustCompile(`\bgh[pousr]_[A-Za-z0-9]{20,}\b`),
	regexp.MustCompile(`(?i)\bxy[0-9]{2}-[A-Za-z0-9_-]{20,}\b`),
}

func matchesSecret(text string) bool {
	for _, pattern := range secretPatterns {
		if pattern.MatchString(text) {
			return true
		}
	}
	return false
}

// RedactContext screens one session line before it can enter a provider
// prompt. A line that still contains a secret after redaction is dropped.
func RedactContext(text string) (string, bool) {
	text = strings.TrimSpace(text)
	if text == "" {
		return "", false
	}
	cleaned := text
	for _, pattern := range secretPatterns {
		cleaned = pattern.ReplaceAllString(cleaned, "[redacted]")
	}
	if matchesSecret(cleaned) || strings.Contains(strings.ToLower(cleaned), "sk-") {
		return "", false
	}
	return cleaned, true
}

// Accept reports whether the event may be stored. The second result is the
// drop reason when it may not.
func (f *Filter) Accept(event BehaviorEvent) (bool, DropReason) {
	if f == nil {
		return false, DropUnauthorized
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	app := strings.ToLower(strings.TrimSpace(event.AppID))
	if app != "" && f.SensitiveApps[app] {
		f.stats.DroppedSensitiveApp++
		return false, DropSensitiveApp
	}
	window := strings.TrimSpace(event.Window)
	if window != "" && (f.DeniedWindows[window] || f.DeniedWindows[strings.ToLower(window)]) {
		f.stats.DroppedUnauthorizedWindow++
		return false, DropUnauthorizedWindow
	}
	if len(f.AllowedSources) > 0 && !f.AllowedSources[event.Source] {
		f.stats.DroppedUnauthorized++
		return false, DropUnauthorized
	}
	if matchesSecret(event.Summary) || (window != "" && matchesSecret(window)) {
		f.stats.DroppedSensitiveText++
		return false, DropSensitiveText
	}
	f.stats.Accepted++
	return true, ""
}

func (f *Filter) Stats() FilterStats {
	if f == nil {
		return FilterStats{}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stats
}

// InsertFiltered writes the event only when Accept allows it. A nil filter
// is an error: production callers cannot skip the check.
func (s *Store) InsertFiltered(ctx context.Context, filter *Filter, event BehaviorEvent) (bool, DropReason, error) {
	if filter == nil {
		return false, "", fmt.Errorf("behavior: filter is required")
	}
	if ok, reason := filter.Accept(event); !ok {
		return false, reason, nil
	}
	inserted, err := s.InsertEvent(ctx, event)
	return inserted, "", err
}
