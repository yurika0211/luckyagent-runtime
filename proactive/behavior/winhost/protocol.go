package winhost

import (
	"path/filepath"
	"strings"
)

// Event types and states exchanged over the newline-delimited JSON stdin/stdout
// protocol between the WSL runtime and Windows helper lh-capture.exe.
const (
	OpConfigure = "configure"
	OpPing      = "ping"
	OpNotify    = "notify"
	OpShutdown  = "shutdown"

	EventReady        = "ready"
	EventFocus        = "focus"
	EventState        = "state"
	EventNotifyResult = "notify_result"
	EventPong         = "pong"

	StateFocused        = "focused"
	StateIdleNoWindow   = "idle_no_window"
	StateLockedOrAsleep = "locked_or_asleep"
	StateUnlocked       = "unlocked"
	StateUnavailable    = "unavailable"
	StateDisconnected   = "disconnected"
)

// Command is one JSONL message sent from WSL runtime to lh-capture.exe stdin.
type Command struct {
	Op                 string `json:"op"`
	ID                 string `json:"id,omitempty"`
	AllowOwnFocus      bool   `json:"allow_own_focus,omitempty"`
	AllowForegroundApp bool   `json:"allow_foreground_app,omitempty"`
	AllowWindowTitle   bool   `json:"allow_window_title,omitempty"`
	Title              string `json:"title,omitempty"`
	Body               string `json:"body,omitempty"`
	AppName            string `json:"app_name,omitempty"`
}

// Event is one JSONL message emitted from lh-capture.exe stdout to WSL runtime.
type Event struct {
	Type           string   `json:"type"`
	Session        string   `json:"session,omitempty"`
	State          string   `json:"state,omitempty"`
	Reason         string   `json:"reason,omitempty"`
	AppID          string   `json:"app_id,omitempty"`
	Window         string   `json:"window,omitempty"`
	ProcessName    string   `json:"process_name,omitempty"`
	Capabilities   []string `json:"capabilities,omitempty"`
	ID             string   `json:"id,omitempty"`
	OK             bool     `json:"ok,omitempty"`
	NotificationID uint64   `json:"notification_id,omitempty"`
	Error          string   `json:"error,omitempty"`
	PID            int      `json:"pid,omitempty"`
	Timestamp      string   `json:"timestamp,omitempty"`
}

// NormalizeWindowsAppID converts a Windows executable path or name into a stable
// lowercase application identifier (for example "C:\\Program Files\\Zed\\Zed.exe" -> "zed").
func NormalizeWindowsAppID(exeOrPath string) string {
	trimmed := strings.TrimSpace(exeOrPath)
	if trimmed == "" {
		return ""
	}
	trimmed = strings.ReplaceAll(trimmed, "\\", "/")
	base := filepath.Base(trimmed)
	lower := strings.ToLower(strings.TrimSpace(base))
	lower = strings.TrimSuffix(lower, ".exe")
	return strings.TrimSpace(lower)
}

var defaultSensitiveApps = map[string]bool{
	"keepass":                   true,
	"keepassxc":                 true,
	"org.keepassxc.keepassxc":   true,
	"gnome-keyring":             true,
	"1password":                 true,
	"bitwarden":                 true,
	"lockapp":                   true,
	"logonui":                   true,
	"consent":                   true,
	"credentialuibroker":        true,
	"windowssecurity":           true,
	"sechealthui":               true,
}

// DefaultSensitiveApps returns a fresh map of normalized sensitive app IDs
// across Linux and Windows hosts (password managers, OS lock/credential UI).
func DefaultSensitiveApps() map[string]bool {
	out := make(map[string]bool, len(defaultSensitiveApps))
	for k, v := range defaultSensitiveApps {
		out[k] = v
	}
	return out
}

// IsSensitiveApp reports whether appID (with or without .exe suffix) matches a
// built-in sensitive application such as a password manager, lock screen, or UAC prompt.
func IsSensitiveApp(appID string) bool {
	norm := NormalizeWindowsAppID(appID)
	if norm == "" {
		return false
	}
	return defaultSensitiveApps[norm]
}

// IsLockScreenApp reports whether the resolved foreground process is a Windows
// lock screen / logon desktop process rather than normal user activity.
func IsLockScreenApp(appID string) bool {
	switch NormalizeWindowsAppID(appID) {
	case "lockapp", "logonui":
		return true
	default:
		return false
	}
}

// IsOwnWindow reports whether appID or window belongs to LuckyAgent itself.
func IsOwnWindow(appID, window string) bool {
	app := NormalizeWindowsAppID(appID)
	if app != "" {
		return app == "luckyagent" || app == "lucky-agent" || app == "luckyagent-desktop" || app == "lh" || strings.HasPrefix(app, "luckyagent")
	}
	win := strings.ToLower(strings.TrimSpace(window))
	return win == "luckyagent" || strings.HasPrefix(win, "luckyagent")
}
