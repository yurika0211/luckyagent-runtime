package winhost

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"
)

// IsWSL reports whether the current process is running inside Windows Subsystem for Linux.
func IsWSL() bool {
	return isWSL(runtime.GOOS, os.Getenv, func() (string, error) {
		b, err := os.ReadFile("/proc/version")
		if err != nil {
			return "", err
		}
		return string(b), nil
	})
}

func isWSL(goos string, getenv func(string) string, readProcVersion func() (string, error)) bool {
	if goos != "linux" {
		return false
	}
	if getenv != nil {
		if strings.TrimSpace(getenv("WSL_INTEROP")) != "" || strings.TrimSpace(getenv("WSL_DISTRO_NAME")) != "" {
			return true
		}
	}
	if readProcVersion != nil {
		if ver, err := readProcVersion(); err == nil {
			lower := strings.ToLower(ver)
			if strings.Contains(lower, "microsoft") || strings.Contains(lower, "wsl") {
				return true
			}
		}
	}
	return false
}

// ResolveWSLInteropSocket validates WSL_INTEROP or scans /run/WSL/*_interop for
// the newest reachable interop socket so long-lived daemons recover when a shell
// session's original WSL_INTEROP socket has expired.
func ResolveWSLInteropSocket() string {
	return resolveWSLInteropSocket(
		os.Getenv,
		func() ([]string, error) {
			matches, err := filepath.Glob("/run/WSL/*_interop")
			if err != nil {
				return nil, err
			}
			sort.Slice(matches, func(i, j int) bool {
				si, ei := os.Stat(matches[i])
				sj, ej := os.Stat(matches[j])
				if ei == nil && ej == nil && !si.ModTime().Equal(sj.ModTime()) {
					return si.ModTime().After(sj.ModTime())
				}
				return matches[i] > matches[j]
			})
			return matches, nil
		},
		func(sock string) error {
			conn, err := net.DialTimeout("unix", sock, 150*time.Millisecond)
			if err != nil {
				return err
			}
			_ = conn.Close()
			return nil
		},
	)
}

func resolveWSLInteropSocket(
	getenv func(string) string,
	listSockets func() ([]string, error),
	probe func(string) error,
) string {
	if getenv != nil && probe != nil {
		if cur := strings.TrimSpace(getenv("WSL_INTEROP")); cur != "" {
			if probe(cur) == nil {
				return cur
			}
		}
	}
	if listSockets == nil || probe == nil {
		return ""
	}
	candidates, err := listSockets()
	if err != nil {
		return ""
	}
	for _, cand := range candidates {
		cand = strings.TrimSpace(cand)
		if cand == "" {
			continue
		}
		if probe(cand) == nil {
			return cand
		}
	}
	return ""
}

// FindCaptureExe locates lh-capture.exe using explicit override, sibling binary
// path, runtime bin directory, common Windows locations, or PATH.
func FindCaptureExe(homeDir string) (string, error) {
	self, _ := os.Executable()
	return findCaptureExe(os.Getenv, self, homeDir, fileExists, exec.LookPath)
}

func fileExists(path string) bool {
	if strings.TrimSpace(path) == "" {
		return false
	}
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func findCaptureExe(
	getenv func(string) string,
	selfExe string,
	homeDir string,
	exists func(string) bool,
	lookPath func(string) (string, error),
) (string, error) {
	if getenv != nil {
		if explicit := strings.TrimSpace(getenv("LUCKYAGENT_WINDOWS_CAPTURE_EXE")); explicit != "" {
			if exists(explicit) {
				return explicit, nil
			}
			return "", fmt.Errorf("winhost: LUCKYAGENT_WINDOWS_CAPTURE_EXE %q not found", explicit)
		}
	}
	var candidates []string
	if strings.TrimSpace(selfExe) != "" {
		candidates = append(candidates, filepath.Join(filepath.Dir(selfExe), "lh-capture.exe"))
	}
	if strings.TrimSpace(homeDir) != "" {
		candidates = append(candidates,
			filepath.Join(homeDir, "runtime", "bin", "lh-capture.exe"),
			filepath.Join(homeDir, "bin", "lh-capture.exe"),
		)
	}
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		candidates = append(candidates, filepath.Join(home, ".local", "bin", "lh-capture.exe"))
	}
	for _, cand := range candidates {
		if exists(cand) {
			return cand, nil
		}
	}
	if lookPath != nil {
		if p, err := lookPath("lh-capture.exe"); err == nil && strings.TrimSpace(p) != "" {
			return p, nil
		}
	}
	return "", fmt.Errorf("winhost: lh-capture.exe not found (set LUCKYAGENT_WINDOWS_CAPTURE_EXE or install next to lh)")
}
