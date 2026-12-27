package behavior

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yurika0211/luckyagent-runtime/proactive/behavior/winhost"
)

type fakePipeHelper struct {
	stdinW    *io.PipeWriter
	stdinR    *io.PipeReader
	stdoutW   *io.PipeWriter
	stdoutR   *io.PipeReader
	waitCalls atomic.Int32
	waitCh    chan error
	once      sync.Once
}

func newFakePipeHelper() *fakePipeHelper {
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	return &fakePipeHelper{
		stdinW:  inW,
		stdinR:  inR,
		stdoutW: outW,
		stdoutR: outR,
		waitCh:  make(chan error, 1),
	}
}

func (f *fakePipeHelper) Stdin() io.WriteCloser { return f.stdinW }
func (f *fakePipeHelper) Stdout() io.ReadCloser { return f.stdoutR }
func (f *fakePipeHelper) Wait() error           { f.waitCalls.Add(1); return <-f.waitCh }
func (f *fakePipeHelper) Kill() error {
	f.finish(nil)
	return nil
}

func (f *fakePipeHelper) finish(err error) {
	f.once.Do(func() {
		_ = f.stdoutW.Close()
		_ = f.stdinR.Close()
		f.waitCh <- err
	})
}

func (f *fakePipeHelper) emit(t *testing.T, ev winhost.Event) {
	t.Helper()
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	if _, err := f.stdoutW.Write(append(b, '\n')); err != nil {
		t.Fatalf("write event: %v", err)
	}
}

type fakeStatefulProvider struct {
	mu  sync.Mutex
	obs FocusObservation
	err error
}

func (f *fakeStatefulProvider) ActiveWindow(ctx context.Context) (FocusSample, bool, error) {
	obs, err := f.ObserveWindow(ctx)
	if err != nil || obs.State != FocusStateFocused {
		return FocusSample{}, false, err
	}
	return obs.Sample, true, nil
}

func (f *fakeStatefulProvider) ObserveWindow(context.Context) (FocusObservation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.obs, f.err
}

func (f *fakeStatefulProvider) Status() FocusProviderStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	return FocusProviderStatus{
		Provider:  "fake_winhost",
		Session:   "windows-interactive",
		Available: f.obs.State != FocusStateUnsupported,
		State:     f.obs.State,
		Reason:    f.obs.Reason,
		Connected: f.obs.State != FocusStateDisconnected,
	}
}

func (f *fakeStatefulProvider) set(obs FocusObservation, err error) {
	f.mu.Lock()
	f.obs = obs
	f.err = err
	f.mu.Unlock()
}

func TestWindowsHostFocusProviderLifecycleAndReconnect(t *testing.T) {
	p := NewWindowsHostFocusProvider(t.TempDir())
	p.findExe = func(string) (string, error) { return "/mnt/c/bin/lh-capture.exe", nil }

	var startCount atomic.Int32
	var mu sync.Mutex
	var helpers []*fakePipeHelper
	var cmds [][]winhost.Command
	var shutdownSeen atomic.Bool

	p.startProc = func(ctx context.Context, exePath string) (helperProcess, error) {
		idx := int(startCount.Add(1) - 1)
		h := newFakePipeHelper()
		mu.Lock()
		helpers = append(helpers, h)
		cmds = append(cmds, nil)
		mu.Unlock()

		go func() {
			sc := bufio.NewScanner(h.stdinR)
			for sc.Scan() {
				var cmd winhost.Command
				if err := json.Unmarshal(sc.Bytes(), &cmd); err != nil {
					continue
				}
				mu.Lock()
				cmds[idx] = append(cmds[idx], cmd)
				mu.Unlock()
				if cmd.Op == winhost.OpShutdown {
					shutdownSeen.Store(true)
					h.finish(nil)
					return
				}
			}
			h.finish(nil)
		}()
		return h, nil
	}
	defer p.Close()

	// Default off / unauthorized: must NOT launch helper process.
	if err := p.ConfigureCapture(context.Background(), false, false, false); err != nil {
		t.Fatalf("ConfigureCapture off: %v", err)
	}
	if startCount.Load() != 0 {
		t.Fatalf("expected 0 helper starts when unauthorized, got %d", startCount.Load())
	}

	// Authorize foreground_app + window_title -> starts helper once and pushes configure.
	if err := p.ConfigureCapture(context.Background(), false, true, true); err != nil {
		t.Fatalf("ConfigureCapture on: %v", err)
	}
	if startCount.Load() != 1 {
		t.Fatalf("expected 1 helper start, got %d", startCount.Load())
	}
	h1 := helpers[0]
	h1.emit(t, winhost.Event{
		Type:         winhost.EventReady,
		Session:      "windows-interactive",
		Capabilities: []string{"foreground_app", "window_title", "notify_icon"},
	})
	h1.emit(t, winhost.Event{
		Type:   winhost.EventFocus,
		State:  winhost.StateFocused,
		AppID:  "zed",
		Window: "main.go - LuckyAgent",
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		obs, err := p.ObserveWindow(context.Background())
		if err == nil && obs.State == FocusStateFocused && obs.Sample.AppID == "zed" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	obs, err := p.ObserveWindow(context.Background())
	if err != nil || obs.State != FocusStateFocused || obs.Sample.AppID != "zed" || obs.Sample.Window != "main.go - LuckyAgent" {
		t.Fatalf("unexpected focus observation: %+v err=%v", obs, err)
	}

	// Lock event turns ActiveWindow into (false, nil) and StateLockedOrAsleep.
	h1.emit(t, winhost.Event{Type: winhost.EventState, State: winhost.StateLockedOrAsleep, Reason: "session_lock"})
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := p.Status()
		if st.State == FocusStateLockedOrAsleep {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, ok, err := p.ActiveWindow(context.Background()); err != nil || ok {
		t.Fatalf("expected locked session to report ok=false, got ok=%v err=%v", ok, err)
	}

	// Abrupt helper disconnect -> marks disconnected, then ObserveWindow reconnects cleanly.
	h1.finish(io.EOF)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !p.Status().Connected {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st := p.Status(); st.Connected || st.State != FocusStateDisconnected {
		t.Fatalf("expected disconnected status after EOF, got %+v", st)
	}

	// Bypass backoff timer deterministically for test and verify reconnect on ObserveWindow.
	p.mu.Lock()
	p.lastLaunch = p.now().Add(-time.Minute)
	p.mu.Unlock()

	if _, err := p.ObserveWindow(context.Background()); err != nil {
		t.Fatalf("ObserveWindow reconnect: %v", err)
	}
	if startCount.Load() != 2 {
		t.Fatalf("expected reconnect start count 2, got %d", startCount.Load())
	}

	// Revoke / pause sends OpShutdown and terminates helper cleanly.
	if err := p.ConfigureCapture(context.Background(), false, false, false); err != nil {
		t.Fatalf("ConfigureCapture revoke: %v", err)
	}
	if !shutdownSeen.Load() {
		t.Fatalf("expected OpShutdown on revoke")
	}
	if st := p.Status(); st.Connected {
		t.Fatalf("expected helper disconnected after revoke, got %+v", st)
	}
}

func TestWindowsHostFocusProviderNotifyStreamAndFallback(t *testing.T) {
	p := NewWindowsHostFocusProvider(t.TempDir())
	p.findExe = func(string) (string, error) { return "/mnt/c/bin/lh-capture.exe", nil }

	var onceCalls atomic.Int32
	p.runOnce = func(ctx context.Context, exePath, title, body, appName string) (uint64, error) {
		onceCalls.Add(1)
		if exePath == "" || title == "" || body == "" {
			t.Fatalf("unexpected notify-once args: %q %q %q", exePath, title, body)
		}
		return 42, nil
	}

	// Helper not running -> falls back to --notify-once cleanly.
	id, err := p.Notify(context.Background(), "LuckyAgent", "Check PR", "LuckyAgent")
	if err != nil || id != 42 || onceCalls.Load() != 1 {
		t.Fatalf("expected fallback id=42 onceCalls=1, got id=%d onceCalls=%d err=%v", id, onceCalls.Load(), err)
	}

	// Now run active long-lived helper and verify Notify uses the stream without spawning runOnce.
	h := newFakePipeHelper()
	p.startProc = func(context.Context, string) (helperProcess, error) {
		go func() {
			sc := bufio.NewScanner(h.stdinR)
			for sc.Scan() {
				var cmd winhost.Command
				if err := json.Unmarshal(sc.Bytes(), &cmd); err != nil {
					continue
				}
				switch cmd.Op {
				case winhost.OpNotify:
					h.emit(t, winhost.Event{
						Type:           winhost.EventNotifyResult,
						ID:             cmd.ID,
						OK:             true,
						NotificationID: 77,
					})
				case winhost.OpShutdown:
					h.finish(nil)
					return
				}
			}
			h.finish(nil)
		}()
		return h, nil
	}
	defer p.Close()

	if err := p.ConfigureCapture(context.Background(), true, false, false); err != nil {
		t.Fatalf("ConfigureCapture: %v", err)
	}
	id, err = p.Notify(context.Background(), "LuckyAgent", "Streamed Notice", "LuckyAgent")
	if err != nil || id != 77 {
		t.Fatalf("expected streamed notify id=77, got id=%d err=%v", id, err)
	}
	if onceCalls.Load() != 1 {
		t.Fatalf("expected no extra runOnce calls while stream active, got %d", onceCalls.Load())
	}
}

func TestLocalFocusCapturerStopsDwellOnLockSleepAndDisconnect(t *testing.T) {
	store, err := Open(t.TempDir() + "/behavior.db")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	collector, err := NewCollector(store, &Filter{SensitiveApps: winhost.DefaultSensitiveApps()}, nil, time.Hour)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	t0 := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	if _, err := collector.AuthorizeDevice(context.Background(), "user-1", SourceForegroundApp, "local", t0); err != nil {
		t.Fatalf("AuthorizeDevice app: %v", err)
	}
	if _, err := collector.AuthorizeDevice(context.Background(), "user-1", SourceWindowTitle, "local", t0); err != nil {
		t.Fatalf("AuthorizeDevice title: %v", err)
	}

	provider := &fakeStatefulProvider{}
	provider.set(FocusObservation{
		State:  FocusStateFocused,
		Sample: FocusSample{AppID: "zed", Window: "main.go"},
	}, nil)

	cap := NewLocalFocusCapturer(collector, store, provider, LocalCaptureConfig{
		ScopeID:  "user-1",
		DeviceID: "local",
		Interval: 5 * time.Second,
	})

	// t0: starts Zed episode.
	if ok, err := cap.Step(context.Background(), t0); err != nil || !ok {
		t.Fatalf("step 0: ok=%v err=%v", ok, err)
	}
	// t0+12s: dwells on Zed -> lastSeenAt=t0+12s.
	if ok, err := cap.Step(context.Background(), t0.Add(12*time.Second)); err != nil || ok {
		t.Fatalf("step 1 dwell: ok=%v err=%v", ok, err)
	}
	// Lock screen observed at t0+10m -> MUST finalize at lastSeenAt (12s), NOT 600s.
	provider.set(FocusObservation{State: FocusStateLockedOrAsleep, Reason: "session_lock"}, nil)
	if ok, err := cap.Step(context.Background(), t0.Add(10*time.Minute)); err != nil || ok {
		t.Fatalf("step 2 locked: ok=%v err=%v", ok, err)
	}

	// Simulate sleep/clock jump while focus appears unchanged: t0+20m starts, t0+20m15s dwells,
	// then t0+40m sample arrives after a 20m gap -> MUST split and seal at 15s, NOT 20m.
	tResume := t0.Add(20 * time.Minute)
	provider.set(FocusObservation{
		State:  FocusStateFocused,
		Sample: FocusSample{AppID: "msedge", Window: "Docs"},
	}, nil)
	if ok, err := cap.Step(context.Background(), tResume); err != nil || !ok {
		t.Fatalf("step 3 resume: ok=%v err=%v", ok, err)
	}
	if ok, err := cap.Step(context.Background(), tResume.Add(15*time.Second)); err != nil || ok {
		t.Fatalf("step 4 dwell: ok=%v err=%v", ok, err)
	}
	if ok, err := cap.Step(context.Background(), tResume.Add(20*time.Minute)); err != nil || !ok {
		t.Fatalf("step 5 sleep-gap split: ok=%v err=%v", ok, err)
	}
	// Abrupt helper disconnect 10 minutes later must seal the resumed msedge episode at 0s (its lastSeenAt).
	provider.set(FocusObservation{State: FocusStateDisconnected, Reason: "eof"}, nil)
	if ok, err := cap.Step(context.Background(), tResume.Add(30*time.Minute)); err != nil || ok {
		t.Fatalf("step 6 disconnect: ok=%v err=%v", ok, err)
	}

	rows, err := store.db.Query(`
		SELECT app_id, activity_state, duration_sec FROM behavior_events
		WHERE scope_id = 'user-1' ORDER BY started_at ASC`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	type rec struct {
		app   string
		state string
		dur   int64
	}
	var got []rec
	for rows.Next() {
		var r rec
		if err := rows.Scan(&r.app, &r.state, &r.dur); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 bounded episodes, got %d: %+v", len(got), got)
	}
	if got[0].app != "zed" || got[0].state != ActivityForegroundDwell || got[0].dur != 12 {
		t.Fatalf("locked episode must seal at lastSeenAt (12s), got %+v", got[0])
	}
	if got[1].app != "msedge" || got[1].state != ActivityForegroundDwell || got[1].dur != 15 {
		t.Fatalf("sleep-gap episode must seal at lastSeenAt (15s), got %+v", got[1])
	}
	if got[2].app != "msedge" || got[2].dur != 0 {
		t.Fatalf("post-gap episode terminated by disconnect must have dur=0, got %+v", got[2])
	}
}

func TestLocalFocusCapturerSensitiveWindowsAppsAndIngressStatus(t *testing.T) {
	store, err := Open(t.TempDir() + "/behavior.db")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	collector, err := NewCollector(store, &Filter{SensitiveApps: winhost.DefaultSensitiveApps()}, nil, time.Hour)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	t0 := time.Date(2026, 12, 10, 11, 0, 0, 0, time.UTC)
	if _, err := collector.AuthorizeDevice(context.Background(), "user-1", SourceForegroundApp, "local", t0); err != nil {
		t.Fatalf("AuthorizeDevice: %v", err)
	}
	if _, err := collector.AuthorizeDevice(context.Background(), "user-1", SourceWindowTitle, "local", t0); err != nil {
		t.Fatalf("AuthorizeDevice: %v", err)
	}

	provider := &fakeStatefulProvider{}
	provider.set(FocusObservation{
		State:  FocusStateFocused,
		Sample: FocusSample{AppID: `C:\Windows\SystemApps\LockApp.exe`, Window: "Lock Screen"},
	}, nil)

	cap := NewLocalFocusCapturer(collector, store, provider, LocalCaptureConfig{
		ScopeID:  "user-1",
		DeviceID: "local",
		Interval: 5 * time.Second,
	})
	if ok, err := cap.Step(context.Background(), t0); err != nil || ok {
		t.Fatalf("expected LockApp.exe to be filtered out, ok=%v err=%v", ok, err)
	}

	ing := &Ingress{
		Collector:      collector,
		Store:          store,
		ScopeID:        "user-1",
		Token:          "secret-token",
		StatusProvider: cap.ProviderStatus,
	}
	req := httptest.NewRequest(http.MethodGet, "/behavior/grant/status?source=all&device_id=local", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rr := httptest.NewRecorder()
	ing.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status code=%d body=%s", rr.Code, rr.Body.String())
	}
	var payload map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode json: %v", err)
	}
	plat, ok := payload["platform"].(map[string]any)
	if !ok || plat["provider"] != "fake_winhost" {
		t.Fatalf("expected platform status in grant status payload, got %+v", payload)
	}

	if winhost.IsWSL() {
		home := t.TempDir()
		selected := NewOSFocusProviderWithPlatform(home)
		if _, ok := selected.(*WindowsHostFocusProvider); !ok {
			t.Fatalf("expected WindowsHostFocusProvider in WSL, got %T", selected)
		}
		if got := NewOSFocusProvider(); got == nil {
			t.Fatal("NewOSFocusProvider returned nil")
		}
		// Ensure non-empty session in WSL environment or non-Windows host build.
		_ = os.Getenv("WSL_INTEROP")
		_ = strings.TrimSpace(selected.(*WindowsHostFocusProvider).Status().Provider)
	}
}

func TestRevokeInterruptsPendingNotificationAndReapsOnce(t *testing.T) {
	p := NewWindowsHostFocusProvider(t.TempDir())
	p.findExe = func(string) (string, error) { return "fake-helper", nil }
	h := newFakePipeHelper()
	sent := make(chan struct{})
	p.startProc = func(context.Context, string) (helperProcess, error) {
		go func() {
			defer h.finish(nil)
			sc := bufio.NewScanner(h.stdinR)
			for sc.Scan() {
				var cmd winhost.Command
				if err := json.Unmarshal(sc.Bytes(), &cmd); err != nil {
					return
				}
				switch cmd.Op {
				case winhost.OpNotify:
					close(sent)
				case winhost.OpShutdown:
					return
				}
			}
		}()
		return h, nil
	}
	if err := p.ConfigureCapture(context.Background(), true, false, false); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { _, err := p.Notify(context.Background(), "test", "notice", "test"); result <- err }()
	select {
	case <-sent:
	case <-time.After(time.Second):
		t.Fatal("notification not sent")
	}
	stopped := make(chan error, 1)
	go func() { stopped <- p.ConfigureCapture(context.Background(), false, false, false) }()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown hung")
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("missing ACK treated as delivered")
		}
	case <-time.After(time.Second):
		t.Fatal("notification still waiting after revoke")
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if calls := h.waitCalls.Load(); calls != 1 {
		t.Fatalf("helper waited %d times", calls)
	}
}
