//go:build linux

package behavior

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/yurika0211/luckyagent-runtime/proactive/behavior/winhost"
)

type linuxX11FocusProvider struct{}

// NewOSFocusProvider returns WindowsHostFocusProvider when running inside WSL2/WSL
// with WSL Interop support, or a Linux X11 active-window sampler otherwise.
func NewOSFocusProvider() FocusProvider {
	return NewOSFocusProviderWithPlatform("")
}

// NewOSFocusProviderWithPlatform resolves the platform capturer using homeDir to
// locate bin/lh-capture.exe when running inside WSL.
func NewOSFocusProviderWithPlatform(homeDir string) FocusProvider {
	if winhost.IsWSL() {
		return NewWindowsHostFocusProvider(homeDir)
	}
	return linuxX11FocusProvider{}
}

func (p linuxX11FocusProvider) ObserveWindow(ctx context.Context) (FocusObservation, error) {
	sample, ok, err := p.ActiveWindow(ctx)
	if err != nil {
		return FocusObservation{State: FocusStateDisconnected, Reason: err.Error()}, err
	}
	if !ok {
		reason := "no_active_window"
		state := FocusStateIdleNoWindow
		if strings.TrimSpace(os.Getenv("DISPLAY")) == "" {
			if strings.TrimSpace(os.Getenv("WAYLAND_DISPLAY")) != "" {
				state = FocusStateUnsupported
				reason = "wayland_without_xwayland_display"
			} else {
				reason = "no_display"
			}
		}
		return FocusObservation{State: state, Reason: reason}, nil
	}
	return FocusObservation{Sample: sample, State: FocusStateFocused}, nil
}

func (linuxX11FocusProvider) Status() FocusProviderStatus {
	display := strings.TrimSpace(os.Getenv("DISPLAY"))
	wayland := strings.TrimSpace(os.Getenv("WAYLAND_DISPLAY"))
	if display == "" {
		reason := "no_display"
		if wayland != "" {
			reason = "wayland_without_xwayland_display"
		}
		return FocusProviderStatus{
			Provider:  "linux_x11",
			Session:   "headless",
			Available: false,
			State:     FocusStateUnsupported,
			Reason:    reason,
		}
	}
	_, err := exec.LookPath("xprop")
	if err != nil {
		return FocusProviderStatus{
			Provider:  "linux_x11",
			Session:   "x11",
			Available: false,
			State:     FocusStateUnsupported,
			Reason:    "xprop_not_found",
		}
	}
	return FocusProviderStatus{
		Provider:     "linux_x11",
		Session:      "x11",
		Available:    true,
		State:        FocusStateIdleNoWindow,
		Connected:    true,
		Capabilities: []string{"foreground_app", "window_title"},
	}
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
