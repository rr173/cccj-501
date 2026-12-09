//go:build !unix

package crossbank

import "os"

// On non-Unix platforms locking and directory fsync are best-effort no-ops;
// the supported evaluation target is Linux.
func acquireJournalLock(f *os.File) error { return nil }

func releaseJournalLock(f *os.File) error { return nil }

func syncDirectory(dir string) error { return nil }
