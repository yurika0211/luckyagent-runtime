package behavior

import (
	"context"
	"regexp"
	"strings"
)

// DropReason explains why an event never reached the table. A drop does not
// consume a slot in N.
type DropReason string

const (
	DropSensitiveText DropReason = "sensitive_text"
	DropSensitiveApp  DropReason = "sensitive_app"
	DropUnauthorized  DropReason = "unauthorized_source"
)

// FilterStats counts drops. The caller can expose them; they are not events.
type FilterStats struct {
	DroppedSensitiveText int
	DroppedSensitiveApp  int
	DroppedUnauthorized  int
	Accepted             int
}

// Filter is the program check in front of InsertEvent. A hit drops the whole
// event. It does not store a truncated summary.
type Filter struct {
	SensitiveApps  map[string]bool
	AllowedSources map[string]bool
	stats          FilterStats
}

var sensitiveText = regexp.MustCompile(`(?i)(api[_-]?key|secret|password|passwd|token|bearer)\s*[:=]\s*\S+`)

// Accept reports whether the event may be stored. The second result is the
// drop reason when it may not.
func (f *Filter) Accept(event BehaviorEvent) (bool, DropReason) {
	if f == nil {
		return true, ""
	}
	if f.SensitiveApps[strings.ToLower(strings.TrimSpace(event.Source))] {
		f.stats.DroppedSensitiveApp++
		return false, DropSensitiveApp
	}
	if len(f.AllowedSources) > 0 && !f.AllowedSources[event.Source] {
		f.stats.DroppedUnauthorized++
		return false, DropUnauthorized
	}
	if sensitiveText.MatchString(event.Summary) {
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
	return f.stats
}

// InsertFiltered writes the event only when Accept allows it. A drop returns
// inserted=false and does not touch the table.
func (s *Store) InsertFiltered(ctx context.Context, filter *Filter, event BehaviorEvent) (bool, DropReason, error) {
	if ok, reason := filter.Accept(event); !ok {
		return false, reason, nil
	}
	inserted, err := s.InsertEvent(ctx, event)
	return inserted, "", err
}
