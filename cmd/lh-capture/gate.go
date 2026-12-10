package main

import (
	"bufio"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/yurika0211/luckyagent-runtime/proactive/behavior/winhost"
)

// grantGate enforces fail-closed authorization, privacy scrubbing, and
// window-title suppression at the Windows helper boundary before any event
// leaves the Windows process.
type grantGate struct {
	mu                 sync.RWMutex
	allowOwnFocus      bool
	allowForegroundApp bool
	allowWindowTitle   bool
	locked             bool
}

func (g *grantGate) Configure(cmd winhost.Command) {
	g.mu.Lock()
	g.allowOwnFocus = cmd.AllowOwnFocus
	g.allowForegroundApp = cmd.AllowForegroundApp
	g.allowWindowTitle = cmd.AllowWindowTitle
	g.mu.Unlock()
}

func (g *grantGate) SetLocked(locked bool) {
	g.mu.Lock()
	g.locked = locked
	g.mu.Unlock()
}

func (g *grantGate) AnyAuthorized() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.allowOwnFocus || g.allowForegroundApp || g.allowWindowTitle
}

// Evaluate applies authorization and sensitivity rules to one sampled foreground
// window, returning the JSONL Event to emit (if ok is true).
func (g *grantGate) Evaluate(appID, window, processName string, now time.Time) (winhost.Event, bool) {
	ts := now.UTC().Format(time.RFC3339Nano)
	normApp := winhost.NormalizeWindowsAppID(appID)
	trimWin := strings.TrimSpace(window)

	g.mu.RLock()
	allowOwn := g.allowOwnFocus
	allowApp := g.allowForegroundApp
	allowTitle := g.allowWindowTitle
	locked := g.locked
	g.mu.RUnlock()

	if locked || winhost.IsLockScreenApp(normApp) {
		return winhost.Event{
			Type:      winhost.EventState,
			State:     winhost.StateLockedOrAsleep,
			Reason:    "session_locked",
			Timestamp: ts,
		}, true
	}

	if !allowOwn && !allowApp && !allowTitle {
		return winhost.Event{}, false
	}

	if normApp == "" && trimWin == "" {
		return winhost.Event{
			Type:      winhost.EventFocus,
			State:     winhost.StateIdleNoWindow,
			Timestamp: ts,
		}, true
	}

	if winhost.IsSensitiveApp(normApp) {
		// Never expose password managers or credential dialogs across IPC.
		return winhost.Event{}, false
	}

	if winhost.IsOwnWindow(normApp, trimWin) {
		if allowOwn {
			return winhost.Event{
				Type:        winhost.EventFocus,
				State:       winhost.StateFocused,
				AppID:       normApp,
				Window:      trimWin,
				ProcessName: processName,
				Timestamp:   ts,
			}, true
		}
		if !allowApp && !allowTitle {
			return winhost.Event{}, false
		}
	}

	if !allowApp && !allowTitle {
		return winhost.Event{}, false
	}

	outApp := ""
	outWin := ""
	if allowApp {
		outApp = normApp
	}
	if allowTitle {
		outWin = trimWin
	}
	if outApp == "" && outWin == "" {
		return winhost.Event{}, false
	}
	return winhost.Event{
		Type:        winhost.EventFocus,
		State:       winhost.StateFocused,
		AppID:       outApp,
		Window:      outWin,
		ProcessName: processName,
		Timestamp:   ts,
	}, true
}

type helperHandlers struct {
	onConfigure func(winhost.Command)
	onNotify    func(winhost.Command) winhost.Event
	onShutdown  func()
}

// serveJSONLStream handles incoming JSONL commands until shutdown or stdin EOF.
func serveJSONLStream(r io.Reader, emit func(winhost.Event) error, h helperHandlers) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 16*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var cmd winhost.Command
		if err := json.Unmarshal([]byte(line), &cmd); err != nil {
			continue
		}
		switch strings.TrimSpace(cmd.Op) {
		case winhost.OpConfigure:
			if h.onConfigure != nil {
				h.onConfigure(cmd)
			}
		case winhost.OpPing:
			if emit != nil {
				_ = emit(winhost.Event{
					Type:      winhost.EventPong,
					ID:        cmd.ID,
					OK:        true,
					Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
				})
			}
		case winhost.OpNotify:
			if h.onNotify != nil {
				res := h.onNotify(cmd)
				if emit != nil {
					_ = emit(res)
				}
			}
		case winhost.OpShutdown:
			if h.onShutdown != nil {
				h.onShutdown()
			}
			return nil
		}
	}
	if h.onShutdown != nil {
		h.onShutdown()
	}
	return scanner.Err()
}
