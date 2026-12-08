package snapdb

import (
	"errors"

	"github.com/dgraph-io/badger/v4"
)

// touchedKey remembers the pre-modification state of a key captured before
// this transaction applied its own write. The Badger transaction can no
// longer return that old value once the pending write exists, so it must be
// recorded eagerly at first touch.
type touchedKey struct {
	// existed is false when the key had no live value at first touch.
	existed bool
	value   []byte
}

// Txn is a transaction on the live, current database. Write transactions
// transparently preserve any values that existing snapshots still need.
type Txn struct {
	db   *DB
	txn  *badger.Txn
	done bool

	// holdsLock reports whether this transaction still owns its commitMu
	// read lock, released once on commit or discard.
	holdsLock bool

	// touched records the old state of every user key this transaction
	// modifies, keyed by user key.
	touched map[string]touchedKey
	// coveredBy holds the snapshot ids that already have a private copy for
	// each touched key, so preservation never writes a (snapshot, key) twice.
	coveredBy map[string]map[uint64]bool
}

// releaseLock unlocks commitMu exactly once.
func (t *Txn) releaseLock() {
	if t.holdsLock {
		t.holdsLock = false
		t.db.commitMu.RUnlock()
	}
}

// ReadTs returns the Badger read timestamp of the underlying transaction.
func (t *Txn) ReadTs() uint64 { return t.txn.ReadTs() }

func (t *Txn) checkWritable() error {
	if t.done {
		return badger.ErrConflict
	}
	return nil
}

// Set writes key/value to the live database, first preserving the previous
// value for every snapshot that needs it.
func (t *Txn) Set(key, value []byte) error {
	if err := t.checkWritable(); err != nil {
		return err
	}
	if isReservedKey(key) {
		return ErrReservedKey
	}
	if err := t.captureAndPreserve(key); err != nil {
		return err
	}
	return t.txn.Set(key, value)
}

// Delete removes key from the live database, first preserving the previous
// value (or recording the live deletion) for every snapshot that needs it.
func (t *Txn) Delete(key []byte) error {
	if err := t.checkWritable(); err != nil {
		return err
	}
	if isReservedKey(key) {
		return ErrReservedKey
	}
	if err := t.captureAndPreserve(key); err != nil {
		return err
	}
	return t.txn.Delete(key)
}

// Get reads the current live value of key.
func (t *Txn) Get(key []byte) ([]byte, error) {
	item, err := t.txn.Get(key)
	if err != nil {
		return nil, mapErr(err)
	}
	if item.IsDeletedOrExpired() {
		return nil, ErrKeyNotFound
	}
	v, err := item.ValueCopy(nil)
	return v, mapErr(err)
}

// Commit commits the underlying Badger transaction. All user writes and all
// preservation writes commit atomically.
func (t *Txn) Commit() error {
	if t.done {
		return nil
	}
	// Reconcile snapshots whose descriptors committed while this transaction
	// was open. They were not visible when the affected keys were first
	// touched; use the eagerly captured old states to preserve them now.
	if err := t.preserveForLateSnapshots(); err != nil {
		t.Discard()
		return err
	}
	t.done = true
	err := mapErr(t.txn.Commit())
	t.releaseLock()
	return err
}

// Discard releases the transaction.
func (t *Txn) Discard() {
	if t.done {
		return
	}
	t.done = true
	t.txn.Discard()
	t.releaseLock()
}

// ErrKeyNotFound mirrors badger.ErrKeyNotFound for callers.
var ErrKeyNotFound = badger.ErrKeyNotFound

func mapErr(err error) error {
	switch {
	case errors.Is(err, badger.ErrKeyNotFound):
		return ErrKeyNotFound
	default:
		return err
	}
}

// captureAndPreserve records the old state of key on first touch (the only
// moment it is still readable) and preserves it for every snapshot already
// visible at this transaction's read timestamp.
func (t *Txn) captureAndPreserve(key []byte) error {
	ks := string(key)
	old, seen := t.touched[ks]
	if !seen {
		// Read before applying this transaction's pending write.
		item, err := t.txn.Get(key)
		switch {
		case errors.Is(err, badger.ErrKeyNotFound):
			old = touchedKey{existed: false}
		case err != nil:
			return err
		default:
			if item.IsDeletedOrExpired() {
				old = touchedKey{existed: false}
			} else {
				v, err := item.ValueCopy(nil)
				if err != nil {
					return err
				}
				old = touchedKey{existed: true, value: v}
			}
		}
		if t.touched == nil {
			t.touched = map[string]touchedKey{}
			t.coveredBy = map[string]map[uint64]bool{}
		}
		t.touched[ks] = old
		t.coveredBy[ks] = map[uint64]bool{}
	}

	snaps := t.db.reg.snapshotsAt(t.txn.ReadTs())
	return t.writePreservation(key, old, snaps)
}

// preserveForLateSnapshots preserves every touched key for snapshots added
// after the key's first touch.
//
// The registry can only contain snapshots whose descriptors committed before
// this transaction commits. Every such snapshot must observe the
// pre-modification value: a snapshot created while this transaction was open
// has a read timestamp at most this transaction's commit timestamp, so it can
// never see the not-yet-committed new value. No timestamp filtering is
// applied here precisely because the in-flight snapshot's read timestamp can
// be greater than this transaction's (earlier acquired) read timestamp.
func (t *Txn) preserveForLateSnapshots() error {
	if len(t.touched) == 0 {
		return nil
	}
	snaps := t.db.reg.allSnapshots()
	if len(snaps) == 0 {
		return nil
	}
	for ks, old := range t.touched {
		if err := t.writePreservation([]byte(ks), old, snaps); err != nil {
			return err
		}
	}
	return nil
}

// writePreservation adds private copies for the given snapshots, skipping
// snapshot ids already covered for this key.
func (t *Txn) writePreservation(key []byte, old touchedKey, snaps []*snapshot) error {
	ks := string(key)
	covered := t.coveredBy[ks]
	for _, s := range snaps {
		if covered[s.meta.ID] {
			continue
		}
		dk := dataKey(s.meta.ID, key)
		// Defense in depth: never overwrite an existing private record.
		if _, err := t.txn.Get(dk); err == nil {
			covered[s.meta.ID] = true
			continue
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		if !old.existed {
			if err := t.txn.SetEntry(&badger.Entry{
				Key: dk, Value: nil, UserMeta: metaTombstone,
			}); err != nil {
				return err
			}
		} else {
			if err := t.txn.SetEntry(&badger.Entry{Key: dk, Value: old.value}); err != nil {
				return err
			}
		}
		covered[s.meta.ID] = true
	}
	return nil
}
