/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package tenantclear

import (
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"

	"github.com/dgraph-io/badger/v4"
)

// Sentinel errors.
var (
	// ErrNilDB is returned when New is given a nil *badger.DB.
	ErrNilDB = errors.New("tenantclear: nil badger DB")
	// ErrClosed is returned after the Manager has been closed.
	ErrClosed = errors.New("tenantclear: manager closed")
	// ErrInvalidTenant is returned for an invalid clear request.
	ErrInvalidTenant = errors.New("tenantclear: invalid tenant/prefix")
)

// Config configures a Manager wrapping an already-open Badger database.
type Config struct {
	// JournalDir is the directory that holds tenantclear.wal. If neither
	// JournalDir nor JournalPath is set, the journal is placed in a sibling
	// directory of the Badger Dir named "tenantclear-journal".
	JournalDir string
	// JournalPath is the full path of the WAL file; overrides JournalDir.
	JournalPath string
	// Logf, when non-nil, receives recovery and diagnostics messages.
	Logf func(format string, args ...any)
}

// Receipt is the durable result of a ClearTenant/ClearPrefix call.
type Receipt struct {
	// Seq is the journal sequence of the clear record.
	Seq uint64
	// Tenant is the numeric tenant id (zero for ClearPrefix).
	Tenant uint64
	// Prefix is the raw key prefix that was cleared.
	Prefix []byte
}

// Manager coordinates online atomic tenant clears over one open Badger DB.
// A Manager is safe for concurrent use.
type Manager struct {
	db  *badger.DB
	cfg Config
	j   *journal

	closed atomic.Bool
	owned  bool // Open convenience owns and closes the Badger DB
}

// New creates a Manager over the already-open database db and runs journal
// recovery before returning. The caller retains ownership of db and must
// close it; Manager.Close only closes the journal (unless created with Open).
func New(db *badger.DB, cfg Config) (*Manager, error) {
	if db == nil {
		return nil, ErrNilDB
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	if cfg.JournalPath == "" && cfg.JournalDir == "" {
		dir := db.Opts().Dir
		if dir == "" {
			dir = db.Opts().ValueDir
		}
		if dir == "" {
			return nil, errors.New("tenantclear: JournalDir/JournalPath required when Badger directories are unknown")
		}
		cfg.JournalDir = filepath.Join(filepath.Dir(dir), "tenantclear-journal")
	}

	j, records, err := openJournal(cfg.JournalDir, cfg.JournalPath)
	if err != nil {
		return nil, err
	}
	m := &Manager{db: db, cfg: cfg, j: j}
	if err := m.recover(records); err != nil {
		_ = j.close()
		return nil, err
	}
	return m, nil
}

// OpenLayout is the convenience opener: it creates <root>/db as the Badger
// database (synchronous writes, error logging) and <root>/journal as the
// clear journal, then runs recovery. The returned Manager owns the DB;
// Close closes both the journal and the Badger DB.
func Open(root string, cfg Config) (*Manager, error) {
	if root == "" {
		return nil, errors.New("tenantclear: root directory is required")
	}
	dbDir := filepath.Join(root, "db")
	jDir := filepath.Join(root, "journal")

	opt := badger.DefaultOptions(dbDir).
		WithSyncWrites(true).
		WithLoggingLevel(badger.ERROR)
	db, err := badger.Open(opt)
	if err != nil {
		return nil, fmt.Errorf("tenantclear: open badger at %q: %w", dbDir, err)
	}
	cfg.JournalDir = jDir
	cfg.JournalPath = ""
	m, err := New(db, cfg)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	m.owned = true
	return m, nil
}

// DB returns the underlying Badger database. Ordinary transactions on
// unrelated keys go directly through this handle and are never serialized by
// the Manager.
func (m *Manager) DB() *badger.DB { return m.db }

// JournalPath returns the path of the clear journal file.
func (m *Manager) JournalPath() string { return m.j.path_() }

// JournalSeq returns the highest durable journal sequence.
func (m *Manager) JournalSeq() uint64 {
	m.j.mu.Lock()
	defer m.j.mu.Unlock()
	return m.j.seq
}

// JournalRecords returns all complete journal records (copies).
func (m *Manager) JournalRecords() []JournalRecord {
	data, err := readFileAll(m.j.path)
	if err != nil {
		return nil
	}
	recs, _ := scanJournalData(data)
	out := make([]JournalRecord, 0, len(recs))
	for _, r := range recs {
		out = append(out, JournalRecord{
			Seq: r.Seq, Tenant: r.Tenant, Prefix: append([]byte(nil), r.Prefix...),
		})
	}
	return out
}

// Closed reports whether Close has been called.
func (m *Manager) Closed() bool { return m.closed.Load() }

// Close closes the journal. If the Manager was created with Open, it also
// closes the Badger database. Safe to call more than once.
func (m *Manager) Close() error {
	if !m.closed.CompareAndSwap(false, true) {
		return nil
	}
	var errs []error
	if m.j != nil {
		if err := m.j.close(); err != nil {
			errs = append(errs, fmt.Errorf("close journal: %w", err))
		}
	}
	if m.owned && m.db != nil {
		if err := m.db.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close badger: %w", err))
		}
	}
	return errors.Join(errs...)
}

// ClearTenant atomically clears all data of the numeric tenant id using the
// documented 8-byte big-endian prefix. The journal record is fsynced before
// the Badger clear is applied, so a crash at any point leaves either the old
// data fully intact (torn/aborted intent) or the clear recovered to
// completion on reopen.
func (m *Manager) ClearTenant(tenant uint64) (Receipt, error) {
	if m.closed.Load() {
		return Receipt{}, ErrClosed
	}
	prefix := badger.TenantIDPrefix(tenant)
	return m.clear(tenant, prefix)
}

// ClearPrefix atomically clears all keys with the given raw prefix. It is the
// prefix-general form of ClearTenant; prefer ClearTenant for the documented
// tenant layout.
func (m *Manager) ClearPrefix(prefix []byte) (Receipt, error) {
	if m.closed.Load() {
		return Receipt{}, ErrClosed
	}
	if len(prefix) == 0 {
		return Receipt{}, fmt.Errorf("%w: empty prefix", ErrInvalidTenant)
	}
	return m.clear(0, append([]byte(nil), prefix...))
}

func (m *Manager) clear(tenant uint64, prefix []byte) (Receipt, error) {
	rec, err := m.j.append(tenant, prefix)
	if err != nil {
		return Receipt{}, err
	}
	// The journal sequence is carried as the atomic barrier marker so
	// recovery can apply each record at most once.
	marker := make([]byte, 8)
	binary.BigEndian.PutUint64(marker, rec.Seq)
	if err := m.db.DropTenantPrefixWithMarker(prefix, marker); err != nil {
		// The journal record is durable; recovery on next Open reconciles it
		// (unless the barrier marker already proves it applied).
		return Receipt{Seq: rec.Seq, Tenant: rec.Tenant, Prefix: append([]byte(nil), rec.Prefix...)},
			fmt.Errorf("tenantclear: apply clear seq %d: %w", rec.Seq, err)
	}
	return Receipt{Seq: rec.Seq, Tenant: rec.Tenant, Prefix: append([]byte(nil), rec.Prefix...)}, nil
}

// Reclaim runs snapshot-safe compaction and value-log GC to return the space
// freed by clears to the filesystem. See badger.DB.ReclaimSpace for the
// snapshot semantics. Call it again after long-lived read transactions are
// released.
func (m *Manager) Reclaim() error {
	if m.closed.Load() {
		return ErrClosed
	}
	return m.db.ReclaimSpace()
}

// Recover replays every complete journal record, applying any clear that may
// not have been applied before a crash. It runs once during New; this method
// is exposed for tests and explicit reconciliation. Clears are idempotent:
// re-applying a clear whose barrier already exists simply tombstones any
// keys that survived (and writes a fresh barrier version).
func (m *Manager) recover(records []*JournalRecord) error {
	for _, r := range records {
		// Idempotency: the barrier marker committed with the clear carries the
		// journal sequence of the latest applied clear for this prefix. Skip
		// records already applied so recovery never deletes writes that landed
		// after a confirmed clear.
		if raw, ok := m.db.TenantClearMarker(r.Prefix); ok && len(raw) == 8 {
			if appliedSeq := binary.BigEndian.Uint64(raw); appliedSeq >= r.Seq {
				m.cfg.Logf("tenantclear: recovery skip seq=%d tenant=%d (marker=%d already applied)",
					r.Seq, r.Tenant, appliedSeq)
				continue
			}
		}
		m.cfg.Logf("tenantclear: recovery replay seq=%d tenant=%d prefix=%x",
			r.Seq, r.Tenant, r.Prefix)
		marker := make([]byte, 8)
		binary.BigEndian.PutUint64(marker, r.Seq)
		if err := m.db.DropTenantPrefixWithMarker(r.Prefix, marker); err != nil {
			return fmt.Errorf("recovery clear seq %d: %w", r.Seq, err)
		}
	}
	return nil
}

// ClearTenant is a package-level convenience that clears tenant on an
// already-open DB without a journal Manager. It is equivalent to db.DropTenant.
func ClearTenant(db *badger.DB, tenant uint64) error {
	if db == nil {
		return ErrNilDB
	}
	return db.DropTenant(tenant)
}

// Reclaim is a package-level convenience for db.ReclaimSpace.
func Reclaim(db *badger.DB) error {
	if db == nil {
		return ErrNilDB
	}
	return db.ReclaimSpace()
}
