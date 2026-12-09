package crossbank

import (
	"fmt"
	"path/filepath"

	"github.com/dgraph-io/badger/v4"
)

// Standard on-disk layout created by Open:
//
//	root/
//	  bank-a/   Badger database for side A
//	  bank-b/   Badger database for side B
//	  journal/  crossbank transfer WAL
const (
	DefaultDirA       = "bank-a"
	DefaultDirB       = "bank-b"
	DefaultJournalDir = "journal"
)

// OpenConfig customizes the directories and Badger options used by Open.
type OpenConfig struct {
	// Root is the parent directory containing the two bank directories and
	// the journal directory.
	Root string

	// DirA/DirB/JournalDir override the default subdirectory names/paths.
	// Relative paths are interpreted relative to Root when not absolute.
	DirA       string
	DirB       string
	JournalDir string

	// SyncWrites controls Badger durable commits. The default (true) gives
	// synchronous commits suitable for the crash and latency guarantees.
	SyncWrites *bool
}

// Open opens (or creates) the two Badger banks under root and the transfer
// journal, then runs recovery. The returned Engine owns the Badger databases:
// Close closes the journal and both databases.
func Open(root string, cfg Config) (*Engine, error) {
	return OpenLayout(root, OpenConfig{Root: root}, cfg)
}

// OpenBank is a convenience alias for Open with default configuration.
func OpenBank(root string) (*Engine, error) {
	return Open(root, Config{})
}

// OpenLayout is the full directory-layout opener.
func OpenLayout(root string, oc OpenConfig, ec Config) (*Engine, error) {
	if root == "" {
		return nil, fmt.Errorf("crossbank: root directory is required")
	}
	dirA := resolveUnder(root, oc.DirA, DefaultDirA)
	dirB := resolveUnder(root, oc.DirB, DefaultDirB)
	jdir := resolveUnder(root, oc.JournalDir, DefaultJournalDir)

	syncWrites := true
	if oc.SyncWrites != nil {
		syncWrites = *oc.SyncWrites
	}

	optA := badger.DefaultOptions(dirA).
		WithSyncWrites(syncWrites).
		WithLoggingLevel(badger.ERROR)
	optB := badger.DefaultOptions(dirB).
		WithSyncWrites(syncWrites).
		WithLoggingLevel(badger.ERROR)

	dbA, err := badger.Open(optA)
	if err != nil {
		return nil, fmt.Errorf("open bank A at %q: %w", dirA, err)
	}
	dbB, err := badger.Open(optB)
	if err != nil {
		_ = dbA.Close()
		return nil, fmt.Errorf("open bank B at %q: %w", dirB, err)
	}

	ec.JournalDir = jdir
	ec.JournalPath = ""
	e, err := New(dbA, dbB, ec)
	if err != nil {
		_ = dbA.Close()
		_ = dbB.Close()
		return nil, err
	}
	e.owned = true
	return e, nil
}

// resolveUnder returns override if non-empty (absolute paths used as-is),
// otherwise filepath.Join(root, def).
func resolveUnder(root, override, def string) string {
	if override == "" {
		return filepath.Join(root, def)
	}
	if filepath.IsAbs(override) {
		return override
	}
	return filepath.Join(root, override)
}
