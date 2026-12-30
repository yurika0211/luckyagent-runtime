package metrics

import (
	"os"

	"golang.org/x/sys/windows"
)

func lockUsage(f *os.File, write bool) error {
	var flags uint32
	if write {
		flags = windows.LOCKFILE_EXCLUSIVE_LOCK
	}
	return windows.LockFileEx(windows.Handle(f.Fd()), flags, 0, 1, 0, &windows.Overlapped{})
}
