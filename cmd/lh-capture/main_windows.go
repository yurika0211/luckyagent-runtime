//go:build windows

package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/yurika0211/luckyagent-runtime/proactive/behavior/winhost"
	"golang.org/x/sys/windows"
)

var (
	user32   = windows.NewLazySystemDLL("user32.dll")
	kernel32 = windows.NewLazySystemDLL("kernel32.dll")
	wtsapi32 = windows.NewLazySystemDLL("wtsapi32.dll")
	shell32  = windows.NewLazySystemDLL("shell32.dll")

	procRegisterClassExW              = user32.NewProc("RegisterClassExW")
	procCreateWindowExW               = user32.NewProc("CreateWindowExW")
	procDestroyWindow                 = user32.NewProc("DestroyWindow")
	procDefWindowProcW                = user32.NewProc("DefWindowProcW")
	procGetMessageW                   = user32.NewProc("GetMessageW")
	procTranslateMessage              = user32.NewProc("TranslateMessage")
	procDispatchMessageW              = user32.NewProc("DispatchMessageW")
	procPostMessageW                  = user32.NewProc("PostMessageW")
	procPostQuitMessage               = user32.NewProc("PostQuitMessage")
	procSetWinEventHook               = user32.NewProc("SetWinEventHook")
	procUnhookWinEvent                = user32.NewProc("UnhookWinEvent")
	procGetForegroundWindow           = user32.NewProc("GetForegroundWindow")
	procGetWindowTextW                = user32.NewProc("GetWindowTextW")
	procGetWindowTextLengthW          = user32.NewProc("GetWindowTextLengthW")
	procGetWindowThreadProcessId      = user32.NewProc("GetWindowThreadProcessId")
	procEnumChildWindows              = user32.NewProc("EnumChildWindows")
	procGetClassNameW                 = user32.NewProc("GetClassNameW")
	procLoadIconW                     = user32.NewProc("LoadIconW")
	procSetTimer                      = user32.NewProc("SetTimer")
	procKillTimer                     = user32.NewProc("KillTimer")
	procOpenInputDesktop              = user32.NewProc("OpenInputDesktop")
	procCloseDesktop                  = user32.NewProc("CloseDesktop")
	procGetModuleHandleW              = kernel32.NewProc("GetModuleHandleW")
	procQueryFullProcessImageNameW    = kernel32.NewProc("QueryFullProcessImageNameW")
	procWTSRegisterSessionNotif       = wtsapi32.NewProc("WTSRegisterSessionNotification")
	procWTSUnRegisterSessionNotif     = wtsapi32.NewProc("WTSUnRegisterSessionNotification")
	procShellNotifyIconW              = shell32.NewProc("Shell_NotifyIconW")
)

const (
	wsOverlapped = 0x00000000

	wmDestroy          = 0x0002
	wmClose            = 0x0010
	wmTimer            = 0x0113
	wmPowerBroadcast   = 0x0218
	wmWTSSessionChange = 0x02B1
	wmApp              = 0x8000
	wmFocusSync        = wmApp + 1
	wmConfigureSync    = wmApp + 2
	wmNotifySync       = wmApp + 3
	wmShutdownSync     = wmApp + 4
	wmTrayCallback     = wmApp + 10

	pbtAPMSuspend        = 0x0004
	pbtAPMResumeSuspend  = 0x0007
	pbtAPMResumeAuto     = 0x0012
	wtsConsoleConnect    = 0x1
	wtsConsoleDisconnect = 0x2
	wtsRemoteConnect     = 0x3
	wtsRemoteDisconnect  = 0x4
	wtsSessionLock       = 0x7
	wtsSessionUnlock     = 0x8

	notifyForThisSession = 0

	eventSystemForeground    = 0x0003
	eventSystemDesktopSwitch = 0x0020
	eventObjectNameChange    = 0x800C
	winEventOutOfContext     = 0x0000
	winEventSkipOwnProcess   = 0x0002
	objidWindow              = 0
	childidSelf              = 0

	processQueryLimitedInformation = 0x1000

	nimAdd    = 0x00000000
	nimModify = 0x00000001
	nimDelete = 0x00000002

	nifMessage = 0x00000001
	nifIcon    = 0x00000002
	nifTip     = 0x00000004
	nifInfo    = 0x00000010

	niifInfo         = 0x00000001
	idiInformation   = 32516
	timerPollFocusID = 1
)

type wndClassExW struct {
	CbSize        uint32
	Style         uint32
	LpfnWndProc   uintptr
	CbClsExtra    int32
	CbWndExtra    int32
	HInstance     uintptr
	HIcon         uintptr
	HCursor       uintptr
	HbrBackground uintptr
	LpszMenuName  *uint16
	LpszClassName *uint16
	HIconSm       uintptr
}

type point struct {
	X int32
	Y int32
}

type winMsg struct {
	Hwnd    uintptr
	Message uint32
	WParam  uintptr
	LParam  uintptr
	Time    uint32
	Pt      point
}

type notifyIconDataW struct {
	CbSize            uint32
	Hwnd              uintptr
	UID               uint32
	UFlags            uint32
	UCallbackMessage  uint32
	HIcon             uintptr
	SzTip             [128]uint16
	DwState           uint32
	DwStateMask       uint32
	SzInfo            [256]uint16
	UTimeoutOrVersion uint32
	SzInfoTitle       [64]uint16
	DwInfoFlags       uint32
	GuidItem          [16]byte
	HBalloonIcon      uintptr
}

type notifyWork struct {
	cmd  winhost.Command
	done chan winhost.Event
}

type captureRuntime struct {
	gate       grantGate
	emitMu     sync.Mutex
	enc        *json.Encoder
	hwnd       uintptr
	trayAdded  bool
	notifySeq  atomic.Uint64
	notifyMu   sync.Mutex
	notifyQ    []notifyWork
	lastEmitMu sync.Mutex
	lastEmit   string
}

func (r *captureRuntime) emit(ev winhost.Event) error {
	r.emitMu.Lock()
	defer r.emitMu.Unlock()
	return r.enc.Encode(ev)
}

func (r *captureRuntime) postMessage(msg uint32, wParam, lParam uintptr) {
	if r.hwnd != 0 {
		_, _, _ = procPostMessageW.Call(r.hwnd, uintptr(msg), wParam, lParam)
	}
}

func main() {
	notifyOnce := flag.Bool("notify-once", false, "deliver one Windows native notification and exit")
	title := flag.String("title", "", "notification title")
	body := flag.String("body", "", "notification body")
	appName := flag.String("app-name", "LuckyAgent", "application display name")
	flag.Parse()

	if *notifyOnce {
		rt := &captureRuntime{enc: json.NewEncoder(os.Stdout)}
		res, code := runSingleNotification(rt, *title, *body, *appName)
		_ = rt.emit(res)
		os.Exit(code)
	}

	rt := &captureRuntime{enc: json.NewEncoder(os.Stdout)}
	os.Exit(rt.runLoop())
}

func runSingleNotification(rt *captureRuntime, title, body, appName string) (winhost.Event, int) {
	hwnd, cleanup, err := createHiddenWindow(rt.wndProc)
	if err != nil {
		return winhost.Event{
			Type:  winhost.EventNotifyResult,
			OK:    false,
			Error: err.Error(),
		}, 1
	}
	rt.hwnd = hwnd
	defer cleanup()

	res := rt.showBalloon(winhost.Command{
		Op:      winhost.OpNotify,
		ID:      "once",
		Title:   title,
		Body:    body,
		AppName: appName,
	})
	rt.removeTrayIcon()
	if !res.OK {
		return res, 1
	}
	return res, 0
}

func (r *captureRuntime) runLoop() int {
	hwnd, cleanup, err := createHiddenWindow(r.wndProc)
	if err != nil {
		_ = r.emit(winhost.Event{
			Type:      winhost.EventState,
			State:     winhost.StateUnavailable,
			Reason:    err.Error(),
			Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		})
		return 1
	}
	r.hwnd = hwnd
	defer cleanup()

	_, _, _ = procWTSRegisterSessionNotif.Call(hwnd, notifyForThisSession)
	defer procWTSUnRegisterSessionNotif.Call(hwnd)
	defer r.removeTrayIcon()

	cb := syscall.NewCallback(func(_ uintptr, event uint32, ehWnd uintptr, idObject, idChild int32, _, _ uint32) uintptr {
		if event == eventObjectNameChange {
			if idObject != objidWindow || idChild != childidSelf {
				return 0
			}
			fg, _, _ := procGetForegroundWindow.Call()
			if fg == 0 || ehWnd != fg {
				return 0
			}
		}
		r.postMessage(wmFocusSync, uintptr(event), 0)
		return 0
	})
	hookFg, _, _ := procSetWinEventHook.Call(
		eventSystemForeground, eventSystemForeground, 0, cb, 0, 0,
		winEventOutOfContext|winEventSkipOwnProcess,
	)
	if hookFg != 0 {
		defer procUnhookWinEvent.Call(hookFg)
	}
	hookTitle, _, _ := procSetWinEventHook.Call(
		eventObjectNameChange, eventObjectNameChange, 0, cb, 0, 0,
		winEventOutOfContext|winEventSkipOwnProcess,
	)
	if hookTitle != 0 {
		defer procUnhookWinEvent.Call(hookTitle)
	}
	hookDesktop, _, _ := procSetWinEventHook.Call(
		eventSystemDesktopSwitch, eventSystemDesktopSwitch, 0, cb, 0, 0,
		winEventOutOfContext|winEventSkipOwnProcess,
	)
	if hookDesktop != 0 {
		defer procUnhookWinEvent.Call(hookDesktop)
	}

	// Backup slow check handles missed desktop switches / unlock states cleanly.
	_, _, _ = procSetTimer.Call(hwnd, timerPollFocusID, 5000, 0)
	defer procKillTimer.Call(hwnd, timerPollFocusID)

	_ = r.emit(winhost.Event{
		Type:         winhost.EventReady,
		Session:      "windows-host",
		Capabilities: []string{"foreground_window_hook", "session_lock", "power_suspend", "shell_notify_icon"},
		PID:          os.Getpid(),
		Timestamp:    time.Now().UTC().Format(time.RFC3339Nano),
	})

	go func() {
		_ = serveJSONLStream(os.Stdin, r.emit, helperHandlers{
			onConfigure: func(cmd winhost.Command) {
				r.gate.Configure(cmd)
				r.postMessage(wmConfigureSync, 0, 0)
			},
			onNotify: func(cmd winhost.Command) winhost.Event {
				done := make(chan winhost.Event, 1)
				r.notifyMu.Lock()
				r.notifyQ = append(r.notifyQ, notifyWork{cmd: cmd, done: done})
				r.notifyMu.Unlock()
				r.postMessage(wmNotifySync, 0, 0)
				select {
				case ev := <-done:
					return ev
				case <-time.After(5 * time.Second):
					return winhost.Event{
						Type:  winhost.EventNotifyResult,
						ID:    cmd.ID,
						OK:    false,
						Error: "notification dispatch timed out",
					}
				}
			},
			onShutdown: func() {
				r.postMessage(wmShutdownSync, 0, 0)
			},
		})
	}()

	var msg winMsg
	for {
		ret, _, _ := procGetMessageW.Call(uintptr(unsafe.Pointer(&msg)), 0, 0, 0)
		if int32(ret) <= 0 {
			break
		}
		_, _, _ = procTranslateMessage.Call(uintptr(unsafe.Pointer(&msg)))
		_, _, _ = procDispatchMessageW.Call(uintptr(unsafe.Pointer(&msg)))
	}
	return 0
}

func (r *captureRuntime) wndProc(hwnd uintptr, msg uint32, wParam, lParam uintptr) uintptr {
	switch msg {
	case wmWTSSessionChange:
		switch wParam {
		case wtsSessionLock, wtsConsoleDisconnect, wtsRemoteDisconnect:
			r.gate.SetLocked(true)
			r.emitLockedState("session_locked")
		case wtsSessionUnlock, wtsConsoleConnect, wtsRemoteConnect:
			r.gate.SetLocked(false)
			r.emitCurrentFocus(true)
		}
		return 0
	case wmPowerBroadcast:
		switch wParam {
		case pbtAPMSuspend:
			r.gate.SetLocked(true)
			r.emitLockedState("system_suspend")
		case pbtAPMResumeSuspend, pbtAPMResumeAuto:
			r.gate.SetLocked(false)
			r.emitCurrentFocus(true)
		}
		return 0
	case wmFocusSync, wmTimer:
		r.emitCurrentFocus(false)
		return 0
	case wmConfigureSync:
		// Clear dedup cache on policy/grant updates so re-authorization emits right away.
		r.lastEmitMu.Lock()
		r.lastEmit = ""
		r.lastEmitMu.Unlock()
		r.emitCurrentFocus(true)
		return 0
	case wmNotifySync:
		r.drainNotifyQueue()
		return 0
	case wmShutdownSync, wmClose:
		r.removeTrayIcon()
		_, _, _ = procDestroyWindow.Call(hwnd)
		return 0
	case wmDestroy:
		_, _, _ = procPostQuitMessage.Call(0)
		return 0
	}
	ret, _, _ := procDefWindowProcW.Call(hwnd, uintptr(msg), wParam, lParam)
	return ret
}

func (r *captureRuntime) drainNotifyQueue() {
	r.notifyMu.Lock()
	work := append([]notifyWork(nil), r.notifyQ...)
	r.notifyQ = nil
	r.notifyMu.Unlock()
	for _, item := range work {
		res := r.showBalloon(item.cmd)
		item.done <- res
	}
}

func (r *captureRuntime) emitLockedState(reason string) {
	ev := winhost.Event{
		Type:      winhost.EventState,
		State:     winhost.StateLockedOrAsleep,
		Reason:    reason,
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
	}
	r.lastEmitMu.Lock()
	sig := ev.Type + "|" + ev.State + "|" + ev.Reason
	if sig == r.lastEmit {
		r.lastEmitMu.Unlock()
		return
	}
	r.lastEmit = sig
	r.lastEmitMu.Unlock()
	_ = r.emit(ev)
}

func (r *captureRuntime) emitCurrentFocus(force bool) {
	// Check input desktop availability first so UAC/lock desktop stays locked.
	if !inputDesktopAccessible() {
		r.gate.SetLocked(true)
		r.emitLockedState("input_desktop_locked")
		return
	}
	if !r.gate.AnyAuthorized() {
		return
	}
	appPath, procName, title := readForegroundWindow()
	ev, ok := r.gate.Evaluate(appPath, title, procName, time.Now().UTC())
	if !ok {
		return
	}
	sig := ev.Type + "|" + ev.State + "|" + ev.AppID + "|" + ev.Window
	r.lastEmitMu.Lock()
	if !force && sig == r.lastEmit {
		r.lastEmitMu.Unlock()
		return
	}
	r.lastEmit = sig
	r.lastEmitMu.Unlock()
	_ = r.emit(ev)
}

func (r *captureRuntime) showBalloon(cmd winhost.Command) winhost.Event {
	res := winhost.Event{
		Type: winhost.EventNotifyResult,
		ID:   cmd.ID,
	}
	if r.hwnd == 0 {
		res.Error = "notification window unavailable"
		return res
	}
	appTip := strings.TrimSpace(cmd.AppName)
	if appTip == "" {
		appTip = "LuckyAgent"
	}
	iconHandle, _, _ := procLoadIconW.Call(0, idiInformation)

	if !r.trayAdded {
		var add notifyIconDataW
		add.CbSize = uint32(unsafe.Sizeof(add))
		add.Hwnd = r.hwnd
		add.UID = 1
		add.UFlags = nifMessage | nifIcon | nifTip
		add.UCallbackMessage = wmTrayCallback
		add.HIcon = iconHandle
		copyUTF16(add.SzTip[:], appTip)
		ok, _, callErr := procShellNotifyIconW.Call(nimAdd, uintptr(unsafe.Pointer(&add)))
		if ok == 0 {
			res.Error = fmt.Sprintf("Shell_NotifyIconW NIM_ADD failed: %v", callErr)
			return res
		}
		r.trayAdded = true
	}

	var mod notifyIconDataW
	mod.CbSize = uint32(unsafe.Sizeof(mod))
	mod.Hwnd = r.hwnd
	mod.UID = 1
	mod.UFlags = nifInfo | nifTip
	mod.DwInfoFlags = niifInfo
	copyUTF16(mod.SzTip[:], appTip)
	copyUTF16(mod.SzInfoTitle[:], strings.TrimSpace(cmd.Title))
	copyUTF16(mod.SzInfo[:], strings.TrimSpace(cmd.Body))
	ok, _, callErr := procShellNotifyIconW.Call(nimModify, uintptr(unsafe.Pointer(&mod)))
	if ok == 0 {
		res.Error = fmt.Sprintf("Shell_NotifyIconW NIM_MODIFY failed: %v", callErr)
		return res
	}
	id := r.notifySeq.Add(1)
	res.OK = true
	res.NotificationID = id
	res.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
	return res
}

func (r *captureRuntime) removeTrayIcon() {
	if !r.trayAdded || r.hwnd == 0 {
		return
	}
	var del notifyIconDataW
	del.CbSize = uint32(unsafe.Sizeof(del))
	del.Hwnd = r.hwnd
	del.UID = 1
	_, _, _ = procShellNotifyIconW.Call(nimDelete, uintptr(unsafe.Pointer(&del)))
	r.trayAdded = false
}

func copyUTF16(dst []uint16, s string) {
	if len(dst) == 0 {
		return
	}
	u := windows.StringToUTF16(s)
	n := len(u)
	if n > len(dst) {
		n = len(dst)
	}
	copy(dst[:n], u[:n])
	dst[len(dst)-1] = 0
}

func createHiddenWindow(handler func(uintptr, uint32, uintptr, uintptr) uintptr) (uintptr, func(), error) {
	hInst, _, _ := procGetModuleHandleW.Call(0)
	className, err := windows.UTF16PtrFromString(fmt.Sprintf("LuckyAgentCapture_%d", os.Getpid()))
	if err != nil {
		return 0, nil, err
	}
	wndProcCB := syscall.NewCallback(handler)
	wc := wndClassExW{
		CbSize:        uint32(unsafe.Sizeof(wndClassExW{})),
		LpfnWndProc:   wndProcCB,
		HInstance:     hInst,
		LpszClassName: className,
	}
	atom, _, callErr := procRegisterClassExW.Call(uintptr(unsafe.Pointer(&wc)))
	if atom == 0 {
		return 0, nil, fmt.Errorf("RegisterClassExW failed: %v", callErr)
	}
	titlePtr, _ := windows.UTF16PtrFromString("LuckyAgentCapture")
	hwnd, _, callErr := procCreateWindowExW.Call(
		0,
		uintptr(unsafe.Pointer(className)),
		uintptr(unsafe.Pointer(titlePtr)),
		wsOverlapped,
		0, 0, 0, 0,
		0, 0, hInst, 0,
	)
	if hwnd == 0 {
		return 0, nil, fmt.Errorf("CreateWindowExW failed: %v", callErr)
	}
	return hwnd, func() {
		_, _, _ = procDestroyWindow.Call(hwnd)
	}, nil
}

func inputDesktopAccessible() bool {
	const desktopReadObjects = 0x0001
	hDesk, _, _ := procOpenInputDesktop.Call(0, 0, desktopReadObjects)
	if hDesk == 0 {
		return false
	}
	_, _, _ = procCloseDesktop.Call(hDesk)
	return true
}

func readForegroundWindow() (appPath string, procBase string, title string) {
	hwnd, _, _ := procGetForegroundWindow.Call()
	if hwnd == 0 {
		return "", "", ""
	}
	var pid uint32
	_, _, _ = procGetWindowThreadProcessId.Call(hwnd, uintptr(unsafe.Pointer(&pid)))
	if pid != 0 {
		appPath = processExecutablePath(pid)
		procBase = filepath.Base(strings.ReplaceAll(appPath, "\\", "/"))
		if strings.EqualFold(procBase, "ApplicationFrameHost.exe") {
			if childPid := resolveUWPChildPID(hwnd, pid); childPid != 0 {
				if childPath := processExecutablePath(childPid); childPath != "" {
					appPath = childPath
					procBase = filepath.Base(strings.ReplaceAll(appPath, "\\", "/"))
				}
			}
		}
	}
	title = readWindowText(hwnd)
	return appPath, procBase, title
}

func resolveUWPChildPID(parentHwnd uintptr, hostPID uint32) uint32 {
	var found uint32
	cb := syscall.NewCallback(func(child uintptr, _ uintptr) uintptr {
		var cpid uint32
		_, _, _ = procGetWindowThreadProcessId.Call(child, uintptr(unsafe.Pointer(&cpid)))
		if cpid != 0 && cpid != hostPID {
			cls := readWindowClass(child)
			if cls == "Windows.UI.Core.CoreWindow" || found == 0 {
				found = cpid
				if cls == "Windows.UI.Core.CoreWindow" {
					return 0
				}
			}
		}
		return 1
	})
	_, _, _ = procEnumChildWindows.Call(parentHwnd, cb, 0)
	return found
}

func processExecutablePath(pid uint32) string {
	h, err := windows.OpenProcess(processQueryLimitedInformation, false, pid)
	if err != nil {
		return ""
	}
	defer windows.CloseHandle(h)
	buf := make([]uint16, 1024)
	size := uint32(len(buf))
	ret, _, _ := procQueryFullProcessImageNameW.Call(
		uintptr(h),
		0,
		uintptr(unsafe.Pointer(&buf[0])),
		uintptr(unsafe.Pointer(&size)),
	)
	if ret == 0 || size == 0 {
		return ""
	}
	return windows.UTF16ToString(buf[:size])
}

func readWindowText(hwnd uintptr) string {
	n, _, _ := procGetWindowTextLengthW.Call(hwnd)
	if n == 0 {
		return ""
	}
	if n > 512 {
		n = 512
	}
	buf := make([]uint16, n+1)
	got, _, _ := procGetWindowTextW.Call(hwnd, uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
	if got == 0 {
		return ""
	}
	return strings.TrimSpace(windows.UTF16ToString(buf[:got]))
}

func readWindowClass(hwnd uintptr) string {
	buf := make([]uint16, 128)
	got, _, _ := procGetClassNameW.Call(hwnd, uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
	if got == 0 {
		return ""
	}
	return windows.UTF16ToString(buf[:got])
}
