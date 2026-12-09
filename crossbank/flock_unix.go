//go:build unix

package crossbank

import (
	"fmt"
	"os"
	"syscall"
)

// acquireJournalLock takes an exclusive non-blocking flock on the journal file.
// The lock is released automatically by the kernel when the process exits or
// when the file descriptor is closed.
func acquireJournalLock(f *os.File) error {
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("flock journal: %w", err)
	}
	return nil
}

func releaseJournalLock(f *os.File) error {
	if f == nil {
		return nil
	}
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}

// syncDirectory fsyncs a directory so that a newly created journal file's
// directory entry is durable.
func syncDirectory(dir string) error {
	if dir == "" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
