package crossbank

import (
	"fmt"
	"path/filepath"

	"github.com/dgraph-io/badger/v4"
)

// Bank is an alias for Engine, for callers that prefer the domain name.
type Bank = Engine

// NewBank is an alias for New: wrap two already-open Badger databases.
func NewBank(dbA, dbB *badger.DB, cfg Config) (*Engine, error) {
	return New(dbA, dbB, cfg)
}

// OpenDirs opens (or creates) Badger databases at dirA and dirB and the
// transfer journal at journalDir (a separate directory; when empty it defaults
// to a "crossbank-journal" sibling of dirA). The returned engine owns the
// databases: Close closes the journal and both Badger DBs. This is the
// directory-based counterpart of New for callers that do not open the
// databases themselves.
func OpenDirs(dirA, dirB, journalDir string, cfg Config) (*Engine, error) {
	if dirA == "" || dirB == "" {
		return nil, fmt.Errorf("crossbank: both bank directories are required")
	}
	syncWrites := true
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
	if journalDir == "" {
		journalDir = filepath.Join(filepath.Dir(dirA), "crossbank-journal")
	}
	cfg.JournalDir = journalDir
	cfg.JournalPath = ""
	e, err := New(dbA, dbB, cfg)
	if err != nil {
		_ = dbA.Close()
		_ = dbB.Close()
		return nil, err
	}
	e.owned = true
	return e, nil
}
