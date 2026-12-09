package winhost

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestNormalizeWindowsAppIDAndSensitivity(t *testing.T) {
	if got := NormalizeWindowsAppID(`C:\Users\Administrator\AppData\Local\Programs\Zed\Zed.exe`); got != "zed" {
		t.Fatalf("NormalizeWindowsAppID(Zed.exe) = %q, want zed", got)
	}
	if got := NormalizeWindowsAppID("msedge.exe"); got != "msedge" {
		t.Fatalf("NormalizeWindowsAppID(msedge.exe) = %q, want msedge", got)
	}
	if !IsSensitiveApp("1Password.exe") || !IsSensitiveApp("LockApp.exe") || !IsSensitiveApp("KeePassXC.exe") {
		t.Fatal("expected Windows password/lock apps to be flagged sensitive")
	}
	if IsSensitiveApp("Obsidian.exe") {
		t.Fatal("Obsidian should not be sensitive by default")
	}
	if !IsLockScreenApp("LockApp.exe") || !IsLockScreenApp("LogonUI.exe") {
		t.Fatal("LockApp/LogonUI must be classified as lock screen apps")
	}
}

func TestIsWSLDetection(t *testing.T) {
	if isWSL("windows", func(string) string { return "Ubuntu" }, nil) {
		t.Fatal("GOOS=windows must not report IsWSL=true")
	}
	if !isWSL("linux", func(k string) string {
		if k == "WSL_INTEROP" {
			return "/run/WSL/1_interop"
		}
		return ""
	}, nil) {
		t.Fatal("WSL_INTEROP should mark IsWSL=true")
	}
	if !isWSL("linux", func(string) string { return "" }, func() (string, error) {
		return "Linux version 6.18.40.1-microsoft-standard-WSL2", nil
	}) {
		t.Fatal("microsoft proc/version should mark IsWSL=true")
	}
	if isWSL("linux", func(string) string { return "" }, func() (string, error) {
		return "Linux version 6.8.0-generic", nil
	}) {
		t.Fatal("native Linux proc/version must not report IsWSL=true")
	}
}

func TestResolveWSLInteropSocketFallsBackFromStaleEnv(t *testing.T) {
	got := resolveWSLInteropSocket(
		func(k string) string {
			if k == "WSL_INTEROP" {
				return "/run/WSL/589_interop"
			}
			return ""
		},
		func() ([]string, error) {
			return []string{"/run/WSL/110500_interop", "/run/WSL/2_interop"}, nil
		},
		func(sock string) error {
			if sock == "/run/WSL/110500_interop" {
				return nil
			}
			return errors.New("stale")
		},
	)
	if got != "/run/WSL/110500_interop" {
		t.Fatalf("ResolveWSLInteropSocket = %q, want /run/WSL/110500_interop", got)
	}
}

func TestFindCaptureExePreferenceOrder(t *testing.T) {
	tmp := t.TempDir()
	explicit := filepath.Join(tmp, "custom.exe")
	sibling := filepath.Join(tmp, "lh-capture.exe")
	got, err := findCaptureExe(
		func(k string) string {
			if k == "LUCKYAGENT_WINDOWS_CAPTURE_EXE" {
				return explicit
			}
			return ""
		},
		filepath.Join(tmp, "lh"),
		tmp,
		func(p string) bool { return p == explicit || p == sibling },
		nil,
	)
	if err != nil || got != explicit {
		t.Fatalf("explicit lookup = (%q, %v), want %q", got, err, explicit)
	}

	got, err = findCaptureExe(
		func(string) string { return "" },
		filepath.Join(tmp, "lh"),
		tmp,
		func(p string) bool { return p == sibling },
		nil,
	)
	if err != nil || got != sibling {
		t.Fatalf("sibling lookup = (%q, %v), want %q", got, err, sibling)
	}
}
