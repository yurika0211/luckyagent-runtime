//go:build linux

package behavior

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"time"
)

type linuxX11FocusProvider struct{}

// NewOSFocusProvider returns an active-window sampler for Linux X11 sessions.
// Without DISPLAY or xprop it degrades cleanly to a silent no-op.
func NewOSFocusProvider() FocusProvider {
	return linuxX11FocusProvider{}
}

func (linuxX11FocusProvider) ActiveWindow(ctx context.Context) (FocusSample, bool, error) {
	if strings.TrimSpace(os.Getenv("DISPLAY")) == "" {
		return FocusSample{}, false, nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
	defer cancel()

	rootOut, err := exec.CommandContext(probeCtx, "xprop", "-root", "_NET_ACTIVE_WINDOW").Output()
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return FocusSample{}, false, nil
		}
		return FocusSample{}, false, nil
	}
	winID := parseXpropActiveWindowID(string(rootOut))
	if winID == "" {
		return FocusSample{}, false, nil
	}

	winOut, err := exec.CommandContext(probeCtx, "xprop", "-id", winID, "WM_CLASS", "_NET_WM_NAME", "WM_NAME").Output()
	if err != nil {
		return FocusSample{}, false, nil
	}
	return parseXpropWindowProps(string(winOut))
}

func parseXpropActiveWindowID(raw string) string {
	idx := strings.LastIndex(raw, "0x")
	if idx < 0 {
		return ""
	}
	id := strings.TrimSpace(raw[idx:])
	if id == "" || id == "0x0" {
		return ""
	}
	return id
}

func parseXpropWindowProps(raw string) (FocusSample, bool, error) {
	var sample FocusSample
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(line, "WM_CLASS("):
			parts := extractQuotedStrings(line)
			if len(parts) > 0 {
				sample.AppID = strings.ToLower(strings.TrimSpace(parts[len(parts)-1]))
			}
		case strings.HasPrefix(line, "_NET_WM_NAME("):
			parts := extractQuotedStrings(line)
			if len(parts) > 0 {
				sample.Window = strings.TrimSpace(parts[0])
			}
		case strings.HasPrefix(line, "WM_NAME(") && sample.Window == "":
			parts := extractQuotedStrings(line)
			if len(parts) > 0 {
				sample.Window = strings.TrimSpace(parts[0])
			}
		}
	}
	if sample.AppID == "" && sample.Window == "" {
		return FocusSample{}, false, nil
	}
	return sample, true, nil
}

func extractQuotedStrings(line string) []string {
	var out []string
	inQuotes := false
	escaped := false
	var cur strings.Builder
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if escaped {
			cur.WriteByte(ch)
			escaped = false
			continue
		}
		if ch == '\\' && inQuotes {
			escaped = true
			continue
		}
		if ch == '"' {
			if inQuotes {
				out = append(out, cur.String())
				cur.Reset()
				inQuotes = false
			} else {
				inQuotes = true
			}
			continue
		}
		if inQuotes {
			cur.WriteByte(ch)
		}
	}
	return out
}
