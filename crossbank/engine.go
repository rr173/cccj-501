package crossbank

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// Config configures an Engine wrapping two already-open Badger databases.
type Config struct {
	// JournalDir is the directory that holds the transfer WAL. If neither
	// JournalDir nor JournalPath is set, the journal is placed in a sibling
	// directory of bank A's Badger directory named "crossbank-journal".
	JournalDir string
	// JournalPath is the full path of the WAL file; overrides JournalDir.
	JournalPath string

	// Logf, when non-nil, receives recovery and diagnostics messages.
	Logf func(format string, args ...any)

	// AroundCommit, when non-nil, wraps every durable Badger commit performed
	// by the engine (live transfer side applications and recovery). It is
	// intended for fault injection and latency experiments; production callers
	// leave it nil. The supplied commit function must be called exactly once
	// (or the transaction discarded by the engine).
	AroundCommit func(side Side, accountKey []byte, commit func() error) error
}

// Engine coordinates atomic cross-bank transfers over two open Badger DBs.
// An Engine is safe for concurrent use.
type Engine struct {
	a *badger.DB
	b *badger.DB

	cfg   Config
	j     *journal
	locks accountLocker

	closed atomic.Bool
	owned  bool // Open convenience owns and closes the Badger DBs
}

// New creates an Engine over the two already-open databases dbA and dbB and
// runs journal recovery before returning. The caller retains ownership of
// dbA/dbB and must close them; Engine.Close only closes the journal (unless
// the engine was created with Open).
func New(dbA, dbB *badger.DB, cfg Config) (*Engine, error) {
	if dbA == nil {
		return nil, errors.New("crossbank: bank A *badger.DB is nil")
	}
	if dbB == nil {
		return nil, errors.New("crossbank: bank B *badger.DB is nil")
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	if cfg.JournalPath == "" && cfg.JournalDir == "" {
		dir := dbA.Opts().Dir
		if dir == "" {
			dir = dbA.Opts().ValueDir
		}
		if dir == "" {
			return nil, errors.New("crossbank: JournalDir/JournalPath required when Badger directories are unknown")
		}
		cfg.JournalDir = filepath.Join(filepath.Dir(dir), "crossbank-journal")
	}

	j, records, err := openJournal(cfg.JournalDir, cfg.JournalPath)
	if err != nil {
		return nil, err
	}
	e := &Engine{a: dbA, b: dbB, cfg: cfg, j: j}
	if err := e.recover(records); err != nil {
		_ = j.Close()
		return nil, err
	}
	return e, nil
}

// NewEngine is an alias for New with the same signature.
func NewEngine(dbA, dbB *badger.DB, cfg Config) (*Engine, error) {
	return New(dbA, dbB, cfg)
}

// DB returns the underlying Badger database for side. Ordinary user
// transactions on unrelated keys go directly through this handle and are
// never serialized by the engine's account locks.
func (e *Engine) DB(side Side) *badger.DB {
	if side == SideB {
		return e.b
	}
	return e.a
}

// Banks returns the two underlying Badger databases (A, B).
func (e *Engine) Banks() (a, b *badger.DB) { return e.a, e.b }

// JournalPath returns the path of the transfer WAL.
func (e *Engine) JournalPath() string { return e.j.Path() }

// JournalSeq returns the highest durable transfer sequence.
func (e *Engine) JournalSeq() uint64 { return e.j.Seq() }

// Closed reports whether Close has been called.
func (e *Engine) Closed() bool { return e.closed.Load() }

// Close closes the journal. If the engine was created with Open, it also
// closes both Badger databases. It is safe to call more than once.
func (e *Engine) Close() error {
	if !e.closed.CompareAndSwap(false, true) {
		return nil
	}
	var errs []error
	if e.j != nil {
		if err := e.j.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close journal: %w", err))
		}
	}
	if e.owned {
		if err := e.a.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close bank A: %w", err))
		}
		if err := e.b.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close bank B: %w", err))
		}
	}
	return errors.Join(errs...)
}

func (e *Engine) logf(format string, args ...any) { e.cfg.Logf(format, args...) }

// recover replays every complete journal record, applying any missing side.
// It runs once during New; no transfer can be served until it returns.
func (e *Engine) recover(records []*journalRecord) error {
	for _, r := range records {
		e.logf("crossbank: recovery: transfer %d %s:%q -> %s:%q amount=%d",
			r.Seq, r.FromSide, r.FromKey, r.ToSide, r.ToKey, r.Amount)
		if _, err := e.applySide(r, r.FromSide, r.FromKey, -r.Amount); err != nil {
			return fmt.Errorf("recovery transfer %d debit (%s:%q): %w",
				r.Seq, r.FromSide, r.FromKey, err)
		}
		if _, err := e.applySide(r, r.ToSide, r.ToKey, r.Amount); err != nil {
			return fmt.Errorf("recovery transfer %d credit (%s:%q): %w",
				r.Seq, r.ToSide, r.ToKey, err)
		}
	}
	return nil
}

// applySide ensures that the balance delta and the idempotency marker for
// (record.Seq, side) are durably committed together. It is the single apply
// primitive used by live transfers and recovery, and is safe to re-run:
// when the marker already exists the side is considered applied and the
// current balance is returned without writing.
func (e *Engine) applySide(r *journalRecord, side Side, key []byte, delta int64) (int64, error) {
	db := e.DB(side)
	marker := markerKey(r.Seq, side)

	var lastErr error
	for attempt := 0; attempt < 8; attempt++ {
		var resulting int64
		err := e.runSideTxn(db, side, key, marker, delta, &resulting)
		if err == nil {
			return resulting, nil
		}
		lastErr = err
		if !errors.Is(err, badger.ErrConflict) {
			return 0, err
		}
		// Optimistic conflict with a direct writer to the same key; retry.
		time.Sleep(time.Duration(attempt+1) * time.Millisecond)
	}
	return 0, fmt.Errorf("apply side %s:%q after retries: %w", side, key, lastErr)
}

// runSideTxn executes the idempotent balance mutation in one Badger update
// transaction. The commit passes through the optional AroundCommit hook.
func (e *Engine) runSideTxn(db *badger.DB, side Side, key, marker []byte, delta int64, resulting *int64) error {
	txn := db.NewTransaction(true)
	defer txn.Discard()

	// Idempotency check first: a committed marker means this side is done.
	if item, err := txn.Get(marker); err == nil {
		_ = item
		bal, err := readTxnBalance(txn, key)
		if err != nil {
			return err
		}
		*resulting = bal
		return nil
	} else if !errors.Is(err, badger.ErrKeyNotFound) {
		return err
	}

	bal, err := readTxnBalance(txn, key)
	if err != nil {
		return err
	}
	var nb int64
	if delta < 0 {
		nb, err = debit(bal, -delta)
	} else {
		nb, err = credit(bal, delta)
	}
	if err != nil {
		return err
	}

	if err := txn.Set(key, encodeBalance(nb)); err != nil {
		return err
	}
	// Marker value records the magnitude for diagnostics; presence is the
	// idempotency signal.
	if err := txn.Set(marker, encodeBalance(absInt64(delta))); err != nil {
		return err
	}
	*resulting = nb

	commit := func() error { return txn.Commit() }
	if e.cfg.AroundCommit != nil {
		return e.cfg.AroundCommit(side, key, commit)
	}
	return commit()
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

// readTxnBalance reads and decodes an account balance inside txn. A missing
// account is ErrAccountNotFound.
func readTxnBalance(txn *badger.Txn, key []byte) (int64, error) {
	item, err := txn.Get(key)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return 0, fmt.Errorf("%w: %s", ErrAccountNotFound, string(key))
	}
	if err != nil {
		return 0, err
	}
	var raw []byte
	if err := item.Value(func(v []byte) error {
		raw = append(raw[:0], v...)
		return nil
	}); err != nil {
		return 0, err
	}
	return decodeBalance(raw)
}

// liveBalance reads the current committed balance of an account using a short
// read transaction.
func (e *Engine) liveBalance(side Side, key []byte) (int64, error) {
	var bal int64
	err := e.DB(side).View(func(txn *badger.Txn) error {
		b, err := readTxnBalance(txn, key)
		if err != nil {
			return err
		}
		bal = b
		return nil
	})
	return bal, err
}

// Balance returns the current live balance of an account.
func (e *Engine) Balance(side Side, account []byte) (int64, error) {
	if e.closed.Load() {
		return 0, ErrClosed
	}
	if !side.Valid() {
		return 0, fmt.Errorf("%w: %d", ErrInvalidSide, uint8(side))
	}
	if len(account) == 0 || account[0] == 0x00 {
		return 0, validateAccount(Account{Side: side, Key: account})
	}
	return e.liveBalance(side, account)
}

// SetBalance directly sets an account balance. It is intended for provisioning
// and tests; it does not write a transfer journal record or marker. It accepts
// only non-negative values within int64.
func (e *Engine) SetBalance(side Side, account []byte, balance int64) error {
	if e.closed.Load() {
		return ErrClosed
	}
	if err := validateAccount(Account{Side: side, Key: account}); err != nil {
		return err
	}
	if balance < 0 {
		return fmt.Errorf("crossbank: balance must be non-negative, got %d", balance)
	}
	return e.DB(side).Update(func(txn *badger.Txn) error {
		return txn.Set(account, encodeBalance(balance))
	})
}

// HasMarker reports whether the idempotency marker for transferID on side is
// present. It is a diagnostics/recovery-verification helper.
func (e *Engine) HasMarker(transferID uint64, side Side) (bool, error) {
	if !side.Valid() {
		return false, fmt.Errorf("%w: %d", ErrInvalidSide, uint8(side))
	}
	marker := markerKey(transferID, side)
	var found bool
	err := e.DB(side).View(func(txn *badger.Txn) error {
		_, err := txn.Get(marker)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		return nil
	})
	return found, err
}

// JournalRecord is an exported view of a recovered/durable transfer record.
type JournalRecord struct {
	ID       uint64
	FromSide Side
	FromKey  []byte
	ToSide   Side
	ToKey    []byte
	Amount   int64
}

// JournalRecords returns all complete records currently in the WAL (the same
// set used for recovery). The returned keys are copies.
func (e *Engine) JournalRecords() []JournalRecord {
	// Re-scan the durable file to avoid exposing internals and to reflect the
	// on-disk log after repair.
	data, err := readFileAll(e.j.Path())
	if err != nil {
		return nil
	}
	recs, _ := scanJournalData(data)
	out := make([]JournalRecord, 0, len(recs))
	for _, r := range recs {
		out = append(out, JournalRecord{
			ID: r.Seq, FromSide: r.FromSide, FromKey: append([]byte(nil), r.FromKey...),
			ToSide: r.ToSide, ToKey: append([]byte(nil), r.ToKey...), Amount: r.Amount,
		})
	}
	return out
}
