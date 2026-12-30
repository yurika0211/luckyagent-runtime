//go:build unix

package metrics

import (
	"os"
	"syscall"
)

func lockUsage(f *os.File, write bool) error {
	mode := syscall.LOCK_SH
	if write {
		mode = syscall.LOCK_EX
	}
	for {
		err := syscall.Flock(int(f.Fd()), mode)
		if err != syscall.EINTR {
			return err
		}
	}
}
