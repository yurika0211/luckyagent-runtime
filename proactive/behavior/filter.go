package behavior

import (
	"regexp"
	"strings"
)

// Filter decides whether a raw observation may become a BehaviorEvent.
// A hit drops the whole event. It does not persist a truncated summary.
type Filter struct {
	SensitiveApps map[string]bool
	DeniedWindows map[string]bool
}

type RawObservation struct {
	App    string
	Window string
	Title  string
	Text   string
}

type FilterResult struct {
	Drop   bool
	Reason string
}

var secretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\b(api[_-]?key|secret|password|passwd|token|bearer)\b\s*[:=]\s*\S+`),
	regexp.MustCompile(`(?i)\bsk-[A-Za-z0-9]{8,}\b`),
	regexp.MustCompile(`(?i)\bAKIA[0-9A-Z]{16}\b`),
	regexp.MustCompile(`(?i)\bgh[pousr]_[A-Za-z0-9]{20,}\b`),
	regexp.MustCompile(`(?i)\bxy[0-9]{2}-[A-Za-z0-9_-]{20,}\b`),
}

func (f Filter) Apply(obs RawObservation) FilterResult {
	app := strings.ToLower(strings.TrimSpace(obs.App))
	if app != "" && f.SensitiveApps[app] {
		return FilterResult{Drop: true, Reason: "sensitive_app"}
	}
	window := strings.TrimSpace(obs.Window)
	if window != "" && f.DeniedWindows[window] {
		return FilterResult{Drop: true, Reason: "unauthorized_window"}
	}
	blob := obs.Title + "\n" + obs.Text
	for _, pattern := range secretPatterns {
		if pattern.MatchString(blob) {
			return FilterResult{Drop: true, Reason: "secret_pattern"}
		}
	}
	return FilterResult{}
}
