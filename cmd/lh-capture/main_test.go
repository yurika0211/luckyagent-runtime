package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/proactive/behavior/winhost"
)

func TestGrantGateDefaultOffAndTitleBoundary(t *testing.T) {
	var gate grantGate
	now := time.Date(2026, 12, 10, 0, 50, 0, 0, time.UTC)

	// Default off: emits nothing for third-party or own window.
	if _, ok := gate.Evaluate(`C:\Zed\Zed.exe`, "main.go", "Zed.exe", now); ok {
		t.Fatal("default unauthorized gate must not emit focus")
	}

	// Only foreground_app granted: strips Window title at Windows boundary!
	gate.Configure(winhost.Command{Op: winhost.OpConfigure, AllowForegroundApp: true})
	ev, ok := gate.Evaluate(`C:\Zed\Zed.exe`, "secret-title.txt", "Zed.exe", now)
	if !ok {
		t.Fatal("expected foreground_app sample to emit")
	}
	if ev.AppID != "zed" || ev.Window != "" {
		t.Fatalf("unexpected event without window_title grant: %+v", ev)
	}

	// Sensitive apps are dropped at helper boundary.
	if _, ok := gate.Evaluate(`C:\Program Files\1Password\1Password.exe`, "Vault", "1Password.exe", now); ok {
		t.Fatal("sensitive app must be dropped at helper boundary")
	}

	// Lock screen emits locked_or_asleep state, never user activity.
	ev, ok = gate.Evaluate(`C:\Windows\SystemApps\LockApp.exe`, "Lock", "LockApp.exe", now)
	if !ok || ev.State != winhost.StateLockedOrAsleep {
		t.Fatalf("lock app must emit locked_or_asleep, got ok=%v ev=%+v", ok, ev)
	}
}

func TestServeJSONLStreamPingNotifyAndEOFShutdown(t *testing.T) {
	in := strings.Join([]string{
		`{"op":"configure","allow_foreground_app":true}`,
		`{"op":"ping","id":"p1"}`,
		`{"op":"notify","id":"n1","title":"提示","body":"发现待处理问题"}`,
	}, "\n") + "\n"

	var mu sync.Mutex
	var events []winhost.Event
	emit := func(ev winhost.Event) error {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
		return nil
	}

	var configured bool
	var shutdownCalled bool
	err := serveJSONLStream(strings.NewReader(in), emit, helperHandlers{
		onConfigure: func(cmd winhost.Command) { configured = cmd.AllowForegroundApp },
		onNotify: func(cmd winhost.Command) winhost.Event {
			return winhost.Event{Type: winhost.EventNotifyResult, ID: cmd.ID, OK: true, NotificationID: 7}
		},
		onShutdown: func() { shutdownCalled = true },
	})
	if err != nil {
		t.Fatalf("serveJSONLStream: %v", err)
	}
	if !configured || !shutdownCalled {
		t.Fatalf("expected configure=%v and EOF shutdown=%v", configured, shutdownCalled)
	}
	if len(events) != 2 || events[0].Type != winhost.EventPong || events[1].NotificationID != 7 {
		t.Fatalf("unexpected emitted events: %+v", events)
	}
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(events[1]); err != nil || !strings.Contains(buf.String(), `"notify_result"`) {
		t.Fatalf("invalid jsonl encoding: %q err=%v", buf.String(), err)
	}
}
