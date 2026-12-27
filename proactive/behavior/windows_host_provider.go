package behavior

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yurika0211/luckyagent-runtime/proactive/behavior/winhost"
)

// WindowsNotifier delivers a native notification on the Windows host via the
// long-lived lh-capture.exe helper or a one-shot helper invocation.
type WindowsNotifier interface {
	Notify(ctx context.Context, title, body, appName string) (uint64, error)
}

type helperProcess interface {
	Stdin() io.WriteCloser
	Stdout() io.ReadCloser
	Wait() error
	Kill() error
}

type execHelperProcess struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
}

func (p *execHelperProcess) Stdin() io.WriteCloser { return p.stdin }
func (p *execHelperProcess) Stdout() io.ReadCloser { return p.stdout }
func (p *execHelperProcess) Wait() error           { return p.cmd.Wait() }
func (p *execHelperProcess) Kill() error {
	if p.cmd != nil && p.cmd.Process != nil {
		return p.cmd.Process.Kill()
	}
	return nil
}

// WindowsHostFocusProvider runs and communicates with Windows native lh-capture.exe
// over WSL Interop using a single long-lived newline-delimited JSON stdin/stdout session.
type WindowsHostFocusProvider struct {
	homeDir   string
	findExe   func(string) (string, error)
	resolveWS func() string
	startProc func(ctx context.Context, exePath string) (helperProcess, error)
	runOnce   func(ctx context.Context, exePath, title, body, appName string) (uint64, error)
	now       func() time.Time

	mu           sync.Mutex
	proc         helperProcess
	procDone     chan struct{}
	enc          *json.Encoder
	desiredOwn   bool
	desiredApp   bool
	desiredTitle bool
	lastLaunch   time.Time
	retryBackoff time.Duration
	lastErr      string
	latest       FocusObservation
	session      string
	capabilities []string
	pending      map[string]chan winhost.Event
	reqSeq       atomic.Uint64
	closed       bool
}

// NewWindowsHostFocusProvider creates a WSL -> Windows host FocusProvider and notifier.
func NewWindowsHostFocusProvider(homeDir string) *WindowsHostFocusProvider {
	p := &WindowsHostFocusProvider{
		homeDir:   homeDir,
		findExe:   winhost.FindCaptureExe,
		resolveWS: winhost.ResolveWSLInteropSocket,
		now:       func() time.Time { return time.Now().UTC() },
		latest:    FocusObservation{State: FocusStateIdleNoWindow},
		session:   "windows-host-wsl",
		pending:   make(map[string]chan winhost.Event),
	}
	p.startProc = p.defaultStartProcess
	p.runOnce = p.defaultNotifyOnce
	return p
}

func (p *WindowsHostFocusProvider) defaultEnv() []string {
	env := os.Environ()
	if p.resolveWS != nil {
		if sock := strings.TrimSpace(p.resolveWS()); sock != "" {
			filtered := make([]string, 0, len(env)+1)
			for _, kv := range env {
				if !strings.HasPrefix(kv, "WSL_INTEROP=") {
					filtered = append(filtered, kv)
				}
			}
			filtered = append(filtered, "WSL_INTEROP="+sock)
			return filtered
		}
	}
	return env
}

func (p *WindowsHostFocusProvider) defaultStartProcess(ctx context.Context, exePath string) (helperProcess, error) {
	cmd := exec.CommandContext(ctx, exePath)
	cmd.Env = p.defaultEnv()
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, err
	}
	return &execHelperProcess{cmd: cmd, stdin: stdin, stdout: stdout}, nil
}

func (p *WindowsHostFocusProvider) defaultNotifyOnce(ctx context.Context, exePath, title, body, appName string) (uint64, error) {
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(runCtx, exePath, "--notify-once", "--title", title, "--body", body, "--app-name", appName)
	cmd.Env = p.defaultEnv()
	out, err := cmd.CombinedOutput()
	trimmed := strings.TrimSpace(string(out))
	var ev winhost.Event
	if trimmed != "" {
		_ = json.Unmarshal([]byte(trimmed), &ev)
	}
	if err != nil {
		if ev.Error != "" {
			return 0, errors.New(ev.Error)
		}
		return 0, fmt.Errorf("lh-capture --notify-once failed: %w (%s)", err, trimmed)
	}
	if !ev.OK || ev.NotificationID == 0 {
		if ev.Error != "" {
			return 0, errors.New(ev.Error)
		}
		return 0, fmt.Errorf("windows notification not accepted: %q", trimmed)
	}
	return ev.NotificationID, nil
}

// ConfigureCapture pushes the current runtime grant state into lh-capture.exe.
// When all sources are unauthorized/paused, any running capture helper is stopped
// so Windows capture stays strictly inactive until re-authorized.
func (p *WindowsHostFocusProvider) ConfigureCapture(ctx context.Context, allowOwnFocus, allowForegroundApp, allowWindowTitle bool) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.desiredOwn = allowOwnFocus
	p.desiredApp = allowForegroundApp
	p.desiredTitle = allowWindowTitle
	anyAuth := allowOwnFocus || allowForegroundApp || allowWindowTitle
	if !anyAuth {
		stop := p.detachHelperLocked()
		p.latest = FocusObservation{State: FocusStateIdleNoWindow, Reason: "unauthorized_or_paused"}
		p.mu.Unlock()
		stop()
		return nil
	}
	if err := p.ensureRunningLocked(ctx); err != nil {
		p.mu.Unlock()
		return err
	}
	enc := p.enc
	cmd := winhost.Command{
		Op:                 winhost.OpConfigure,
		AllowOwnFocus:      allowOwnFocus,
		AllowForegroundApp: allowForegroundApp,
		AllowWindowTitle:   allowWindowTitle,
	}
	p.mu.Unlock()
	if enc != nil {
		return p.writeCommand(cmd)
	}
	return nil
}

func (p *WindowsHostFocusProvider) ensureRunningLocked(ctx context.Context) error {
	if p.proc != nil {
		return nil
	}
	now := p.now()
	if !p.lastLaunch.IsZero() && p.retryBackoff > 0 && now.Sub(p.lastLaunch) < p.retryBackoff {
		return fmt.Errorf("winhost reconnect backoff active: %s", p.lastErr)
	}
	p.lastLaunch = now

	exePath, err := p.findExe(p.homeDir)
	if err != nil {
		p.lastErr = err.Error()
		p.latest = FocusObservation{State: FocusStateUnsupported, Reason: err.Error()}
		return err
	}
	procCtx := context.Background()
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	proc, err := p.startProc(procCtx, exePath)
	if err != nil {
		p.lastErr = err.Error()
		if p.retryBackoff == 0 {
			p.retryBackoff = time.Second
		} else if p.retryBackoff < 10*time.Second {
			p.retryBackoff *= 2
		}
		p.latest = FocusObservation{State: FocusStateDisconnected, Reason: err.Error()}
		return err
	}
	p.proc = proc
	p.enc = json.NewEncoder(proc.Stdin())
	p.retryBackoff = 0
	p.lastErr = ""
	done := make(chan struct{})
	p.procDone = done
	go func() {
		defer close(done)
		p.readLoop(proc)
	}()
	return nil
}

func (p *WindowsHostFocusProvider) writeCommand(cmd winhost.Command) error {
	p.mu.Lock()
	enc := p.enc
	p.mu.Unlock()
	if enc == nil {
		return errors.New("winhost helper not running")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.enc == nil {
		return errors.New("winhost helper not running")
	}
	return p.enc.Encode(cmd)
}

func (p *WindowsHostFocusProvider) readLoop(proc helperProcess) {
	scanner := bufio.NewScanner(proc.Stdout())
	scanner.Buffer(make([]byte, 0, 16*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ev winhost.Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			continue
		}
		p.handleEvent(proc, ev)
	}
	scanErr := scanner.Err()
	waitErr := proc.Wait()

	p.mu.Lock()
	if p.proc == proc {
		p.proc = nil
		p.procDone = nil
		p.enc = nil
		reason := "helper_disconnected"
		if scanErr != nil {
			reason = scanErr.Error()
		} else if waitErr != nil {
			reason = waitErr.Error()
		}
		p.lastErr = reason
		if p.retryBackoff == 0 {
			p.retryBackoff = time.Second
		}
		p.latest = FocusObservation{State: FocusStateDisconnected, Reason: reason}
		// Unblock any pending notify/ping callers on helper exit.
		for id, ch := range p.pending {
			close(ch)
			delete(p.pending, id)
		}
	}
	p.mu.Unlock()
}

func (p *WindowsHostFocusProvider) handleEvent(proc helperProcess, ev winhost.Event) {
	p.mu.Lock()
	if p.proc != proc {
		p.mu.Unlock()
		return
	}
	switch ev.Type {
	case winhost.EventReady:
		if strings.TrimSpace(ev.Session) != "" {
			p.session = ev.Session + "-wsl"
		}
		if len(ev.Capabilities) > 0 {
			p.capabilities = append([]string(nil), ev.Capabilities...)
		}
		p.lastErr = ""
		// Push active grants immediately after helper startup/reconnect.
		if p.enc != nil && (p.desiredOwn || p.desiredApp || p.desiredTitle) {
			_ = p.enc.Encode(winhost.Command{
				Op:                 winhost.OpConfigure,
				AllowOwnFocus:      p.desiredOwn,
				AllowForegroundApp: p.desiredApp,
				AllowWindowTitle:   p.desiredTitle,
			})
		}
	case winhost.EventFocus:
		switch ev.State {
		case winhost.StateFocused:
			p.latest = FocusObservation{
				Sample: FocusSample{AppID: ev.AppID, Window: ev.Window},
				State:  FocusStateFocused,
			}
		case winhost.StateIdleNoWindow:
			p.latest = FocusObservation{
				State:  FocusStateIdleNoWindow,
				Reason: ev.Reason,
			}
		}
	case winhost.EventState:
		switch ev.State {
		case winhost.StateLockedOrAsleep:
			p.latest = FocusObservation{State: FocusStateLockedOrAsleep, Reason: ev.Reason}
		case winhost.StateUnlocked:
			p.latest = FocusObservation{State: FocusStateIdleNoWindow, Reason: ev.Reason}
		case winhost.StateUnavailable:
			p.latest = FocusObservation{State: FocusStateUnsupported, Reason: ev.Reason}
		}
	case winhost.EventNotifyResult, winhost.EventPong:
		if ch, ok := p.pending[ev.ID]; ok {
			delete(p.pending, ev.ID)
			ch <- ev
		}
	}
	p.mu.Unlock()
}

// ObserveWindow returns the latest Win32 focus/lock observation, reconnecting
// if the helper exited unexpectedly while capture grants remain active.
func (p *WindowsHostFocusProvider) ObserveWindow(ctx context.Context) (FocusObservation, error) {
	p.mu.Lock()
	anyAuth := p.desiredOwn || p.desiredApp || p.desiredTitle
	if anyAuth && p.proc == nil && !p.closed {
		if err := p.ensureRunningLocked(ctx); err != nil {
			obs := p.latest
			p.mu.Unlock()
			return obs, nil
		}
		// Ensure newly spawned process receives current grants right away.
		if p.enc != nil {
			_ = p.enc.Encode(winhost.Command{
				Op:                 winhost.OpConfigure,
				AllowOwnFocus:      p.desiredOwn,
				AllowForegroundApp: p.desiredApp,
				AllowWindowTitle:   p.desiredTitle,
			})
		}
	}
	obs := p.latest
	p.mu.Unlock()
	return obs, nil
}

// ActiveWindow implements FocusProvider for callers checking boolean activity.
func (p *WindowsHostFocusProvider) ActiveWindow(ctx context.Context) (FocusSample, bool, error) {
	obs, err := p.ObserveWindow(ctx)
	if err != nil || obs.State != FocusStateFocused {
		return FocusSample{}, false, err
	}
	return obs.Sample, true, nil
}

// Status reports current Windows host capture readiness, session state, and disconnect/lock reasons.
func (p *WindowsHostFocusProvider) Status() FocusProviderStatus {
	p.mu.Lock()
	defer p.mu.Unlock()
	state := p.latest.State
	if state == "" {
		state = FocusStateIdleNoWindow
	}
	available := true
	if state == FocusStateUnsupported {
		available = false
	} else if _, err := p.findExe(p.homeDir); err != nil {
		available = false
	}
	return FocusProviderStatus{
		Provider:     "windows_host_capture",
		Session:      p.session,
		Available:    available,
		State:        state,
		Reason:       firstNonEmptyBehaviorString(p.latest.Reason, p.lastErr),
		Connected:    p.proc != nil,
		Capabilities: append([]string(nil), p.capabilities...),
	}
}

// Notify delivers a Windows native notification via the active long-lived helper
// when running, or falls back to a one-shot helper call if capture is paused/off.
func (p *WindowsHostFocusProvider) Notify(ctx context.Context, title, body, appName string) (uint64, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return 0, errors.New("winhost helper is closed")
	}
	proc := p.proc
	enc := p.enc
	if proc != nil && enc != nil {
		id := fmt.Sprintf("n-%d", p.reqSeq.Add(1))
		ch := make(chan winhost.Event, 1)
		p.pending[id] = ch
		err := enc.Encode(winhost.Command{
			Op:      winhost.OpNotify,
			ID:      id,
			Title:   title,
			Body:    body,
			AppName: appName,
		})
		if err != nil {
			delete(p.pending, id)
			p.mu.Unlock()
			return 0, err
		}
		p.mu.Unlock()

		waitCtx := ctx
		if waitCtx == nil {
			waitCtx = context.Background()
		}
		select {
		case res, ok := <-ch:
			if !ok {
				return 0, errors.New("winhost helper disconnected before notify ack")
			}
			if !res.OK || res.NotificationID == 0 {
				if res.Error != "" {
					return 0, errors.New(res.Error)
				}
				return 0, errors.New("winhost notification failed")
			}
			return res.NotificationID, nil
		case <-time.After(5 * time.Second):
			p.mu.Lock()
			delete(p.pending, id)
			p.mu.Unlock()
			return 0, errors.New("winhost notification timed out")
		case <-waitCtx.Done():
			p.mu.Lock()
			delete(p.pending, id)
			p.mu.Unlock()
			return 0, waitCtx.Err()
		}
	}
	p.mu.Unlock()

	exePath, err := p.findExe(p.homeDir)
	if err != nil {
		return 0, err
	}
	return p.runOnce(ctx, exePath, title, body, appName)
}

// Detach under mu so a replacement cannot inherit a pending notification.
// The reader owns Wait. Shutdown joins that reader outside the provider lock.
func (p *WindowsHostFocusProvider) detachHelperLocked() func() {
	proc, enc, done := p.proc, p.enc, p.procDone
	p.proc, p.enc, p.procDone = nil, nil, nil
	for id, ch := range p.pending {
		close(ch)
		delete(p.pending, id)
	}
	return func() {
		if enc != nil {
			_ = enc.Encode(winhost.Command{Op: winhost.OpShutdown})
		}
		if proc != nil {
			_ = proc.Stdin().Close()
		}
		if done != nil {
			<-done
		}
	}
}

// Close shuts down the Windows helper process cleanly.
func (p *WindowsHostFocusProvider) Close() error {
	p.mu.Lock()
	p.closed = true
	stop := p.detachHelperLocked()
	p.mu.Unlock()
	stop()
	return nil
}

func firstNonEmptyBehaviorString(values ...string) string {
	for _, v := range values {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
