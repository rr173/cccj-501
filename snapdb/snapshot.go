package snapdb

import (
	"encoding/binary"
	"errors"
	"sort"
	"sync"

	"github.com/dgraph-io/badger/v4"
)

// snapshot is an in-memory handle to a named snapshot.
type snapshot struct {
	meta snapshotMeta
}

// SnapshotInfo describes a stored snapshot.
type SnapshotInfo struct {
	Name   string
	ID     uint64
	ReadTs uint64
}

// registry is the in-memory index of committed snapshot descriptors. It is
// loaded once when the database opens and kept in sync by the create, rename
// and delete transactions. The write hot path only takes this read lock and
// never performs storage scans.
type registry struct {
	mu     sync.RWMutex
	byName map[string]*snapshot
	// byID covers deleted snapshots too until their private area is fully
	// reclaimed; entries are removed by DeleteSnapshot / orphan cleanup.
	byID map[uint64]*snapshot
}

func newRegistry() *registry {
	return &registry{byName: map[string]*snapshot{}, byID: map[uint64]*snapshot{}}
}

// loadFromStorage rebuilds the index from persisted descriptors. Called once
// during Open.
func (r *registry) loadFromStorage(txn *badger.Txn) error {
	found := map[string]*snapshot{}
	ids := map[uint64]*snapshot{}
	opts := badger.DefaultIteratorOptions
	opts.Prefix = metaSnapPrefix
	it := txn.NewIterator(opts)
	defer it.Close()
	for it.Rewind(); it.Valid(); it.Next() {
		item := it.Item()
		if err := item.Value(func(v []byte) error {
			m, err := decodeMeta(v)
			if err != nil {
				return err
			}
			s := &snapshot{meta: *m}
			found[m.Name] = s
			ids[m.ID] = s
			return nil
		}); err != nil {
			return err
		}
	}
	r.mu.Lock()
	r.byName = found
	r.byID = ids
	r.mu.Unlock()
	return nil
}

func (r *registry) list() []SnapshotInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]SnapshotInfo, 0, len(r.byName))
	for _, s := range r.byName {
		out = append(out, SnapshotInfo{Name: s.meta.Name, ReadTs: s.meta.ReadTs, ID: s.meta.ID})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (r *registry) get(name string) (*snapshot, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s, ok := r.byName[name]
	return s, ok
}

// snapshotsAt returns descriptors whose read timestamp is at or before ts.
// The returned slice is a private copy and safe to use without the lock.
func (r *registry) snapshotsAt(ts uint64) []*snapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []*snapshot
	for _, s := range r.byName {
		if s.meta.ReadTs <= ts {
			out = append(out, s)
		}
	}
	return out
}

// allSnapshots returns every currently named snapshot. The returned slice is
// a private copy and safe to use without the lock.
func (r *registry) allSnapshots() []*snapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*snapshot, 0, len(r.byName))
	for _, s := range r.byName {
		out = append(out, s)
	}
	return out
}

func (r *registry) put(s *snapshot) {
	r.mu.Lock()
	r.byName[s.meta.Name] = s
	r.byID[s.meta.ID] = s
	r.mu.Unlock()
}

func (r *registry) remove(name string) *snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.byName[name]
	if s == nil {
		return nil
	}
	delete(r.byName, name)
	// Keep byID until the private area is confirmed gone; callers drive that
	// separately because deletion spans a storage transaction.
	return s
}

func (r *registry) rename(oldName, newName string, s *snapshot) {
	r.mu.Lock()
	delete(r.byName, oldName)
	r.byName[newName] = s
	r.mu.Unlock()
}

func (r *registry) liveIDs() map[uint64]bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[uint64]bool, len(r.byID))
	for id := range r.byID {
		out[id] = true
	}
	return out
}

func (r *registry) dropID(id uint64) {
	r.mu.Lock()
	delete(r.byID, id)
	r.mu.Unlock()
}

// CreateSnapshot creates a named read-only snapshot of the currently
// committed database state. Writes whose commit completed before this call
// are included; a concurrent transaction that has not committed yet is
// either fully included (if it commits before the internal descriptor
// transaction) or fully excluded, never split.
//
// Creating a snapshot with an existing name returns ErrSnapshotExists.
func (d *DB) CreateSnapshot(name string) (readTs uint64, err error) {
	if name == "" {
		return 0, errors.New("snapdb: snapshot name must not be empty")
	}
	// Exclusive with all in-flight user write transactions.
	d.commitMu.Lock()
	defer d.commitMu.Unlock()
	var committed *snapshot
	err = d.db.Update(func(txn *badger.Txn) error {
		// Serialized inside a single write transaction: Badger's conflict
		// detection guarantees only one creator for a given name commits.
		if _, err := txn.Get(metaKey(name)); err == nil {
			return ErrSnapshotExists
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		readTs = txn.ReadTs()
		d.ids++
		id := d.ids
		meta := &snapshotMeta{ID: id, ReadTs: readTs, Name: name}
		if err := txn.Set(metaKey(name), encodeMeta(meta)); err != nil {
			return err
		}
		var idBuf [8]byte
		binary.BigEndian.PutUint64(idBuf[:], id)
		if err := txn.Set(metaIDCounter, idBuf[:]); err != nil {
			return err
		}
		committed = &snapshot{meta: *meta}
		return nil
	})
	if err != nil {
		return 0, err
	}
	// Publish to the in-memory index only after the storage transaction has
	// durably committed, keeping memory and disk consistent on failure.
	d.reg.put(committed)
	return readTs, nil
}

// ListSnapshots returns the currently stored snapshots ordered by name.
func (d *DB) ListSnapshots() ([]SnapshotInfo, error) {
	return d.reg.list(), nil
}

// RenameSnapshot atomically changes a snapshot's name. Renaming onto an
// existing name returns ErrSnapshotExists; a missing old name returns
// ErrSnapshotNotFound. The preserved data is keyed by the immutable snapshot
// id, so renaming only moves the descriptor.
func (d *DB) RenameSnapshot(oldName, newName string) error {
	if newName == "" {
		return errors.New("snapdb: snapshot name must not be empty")
	}
	d.commitMu.Lock()
	defer d.commitMu.Unlock()
	var committed *snapshot
	err := d.db.Update(func(txn *badger.Txn) error {
		item, err := txn.Get(metaKey(oldName))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return ErrSnapshotNotFound
		}
		if err != nil {
			return err
		}
		var raw []byte
		if err := item.Value(func(v []byte) error {
			raw = append([]byte{}, v...)
			return nil
		}); err != nil {
			return err
		}
		meta, err := decodeMeta(raw)
		if err != nil {
			return err
		}
		if oldName != newName {
			if _, err := txn.Get(metaKey(newName)); err == nil {
				return ErrSnapshotExists
			} else if !errors.Is(err, badger.ErrKeyNotFound) {
				return err
			}
			if err := txn.Delete(metaKey(oldName)); err != nil {
				return err
			}
		}
		meta.Name = newName
		if err := txn.Set(metaKey(newName), encodeMeta(meta)); err != nil {
			return err
		}
		committed = &snapshot{meta: *meta}
		return nil
	})
	if err != nil {
		return err
	}
	d.reg.rename(oldName, newName, committed)
	return nil
}

// DeleteSnapshot removes a snapshot name. Afterwards the snapshot can no
// longer be opened; read transactions already opened against it keep
// working until discarded because they hold their own Badger snapshot.
func (d *DB) DeleteSnapshot(name string) error {
	d.commitMu.Lock()
	defer d.commitMu.Unlock()
	var removedID uint64
	err := d.db.Update(func(txn *badger.Txn) error {
		item, err := txn.Get(metaKey(name))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return ErrSnapshotNotFound
		}
		if err != nil {
			return err
		}
		var id uint64
		if err := item.Value(func(v []byte) error {
			m, err := decodeMeta(v)
			if err != nil {
				return err
			}
			id = m.ID
			return nil
		}); err != nil {
			return err
		}
		if err := txn.Delete(metaKey(name)); err != nil {
			return err
		}
		// Reclaim the preserved area in the same atomic transaction. If the
		// process dies first, Open's orphan sweep removes whatever remains.
		prefix := snapshotDataPrefix(id)
		opts := badger.DefaultIteratorOptions
		opts.Prefix = prefix
		it := txn.NewIterator(opts)
		var keys [][]byte
		for it.Rewind(); it.Valid(); it.Next() {
			keys = append(keys, append([]byte{}, it.Item().Key()...))
		}
		it.Close()
		for _, k := range keys {
			if err := txn.Delete(k); err != nil {
				return err
			}
		}
		removedID = id
		return nil
	})
	if err != nil {
		return err
	}
	// Update the in-memory index only after the storage transaction commits.
	if d.reg.remove(name) != nil {
		d.reg.dropID(removedID)
	}
	return nil
}

// loadSnapshot fetches one descriptor from the in-memory index.
func (d *DB) loadSnapshot(name string) (*snapshot, error) {
	s, ok := d.reg.get(name)
	if !ok {
		return nil, ErrSnapshotNotFound
	}
	// Return a private copy so callers can never mutate shared state.
	cp := *s
	return &cp, nil
}

// OpenSnapshot opens a read-only view previously created under name. It
// returns ErrSnapshotNotFound after the name has been deleted. Every view
// opened under one name observes the same historical contents.
func (d *DB) OpenSnapshot(name string) (*View, error) {
	s, err := d.loadSnapshot(name)
	if err != nil {
		return nil, err
	}
	txn := d.db.NewTransaction(false)
	return &View{db: d, snap: s, txn: txn}, nil
}

// NewReadTxn starts an ordinary read-only transaction on the current live
// database state.
func (d *DB) NewReadTxn() *Txn {
	return &Txn{db: d, txn: d.db.NewTransaction(false)}
}

// NewWriteTxn starts a read-write transaction on the current live database.
// It holds a read lock on commitMu until it commits or is discarded, so
// snapshot descriptor changes are totally ordered against it.
func (d *DB) NewWriteTxn() *Txn {
	d.commitMu.RLock()
	return &Txn{db: d, txn: d.db.NewTransaction(true), holdsLock: true}
}

// Update runs fn inside a managed read-write transaction and commits if fn
// returns nil.
func (d *DB) Update(fn func(txn *Txn) error) error {
	t := d.NewWriteTxn()
	defer t.Discard()
	if err := fn(t); err != nil {
		return err
	}
	return t.Commit()
}

// View runs fn inside a managed read-only transaction.
func (d *DB) View(fn func(txn *Txn) error) error {
	t := d.NewReadTxn()
	defer t.Discard()
	return fn(t)
}
