package snapdb

import (
	"bytes"

	"github.com/dgraph-io/badger/v4"
)

// View is a read-only handle to one named snapshot. A View owns an
// underlying Badger read transaction and must be discarded when finished.
// Views stay usable after the snapshot name is deleted; the delete only
// prevents new opens.
type View struct {
	db   *DB
	snap *snapshot
	txn  *badger.Txn
}

// Name returns the snapshot name captured at open time.
func (v *View) Name() string { return v.snap.meta.Name }

// ReadTs returns the commit-version cutoff of the snapshot.
func (v *View) ReadTs() uint64 { return v.snap.meta.ReadTs }

// Discard releases the underlying read transaction.
func (v *View) Discard() { v.txn.Discard() }

// Get returns the value key had in the snapshot. Deleted or absent keys
// return ErrKeyNotFound. Later overwrites and deletes never affect the
// result.
func (v *View) Get(key []byte) ([]byte, error) {
	// 1. Private preserved copy wins if present: it holds the exact state at
	// the time of the first modification after the snapshot.
	item, err := v.txn.Get(dataKey(v.snap.meta.ID, key))
	if err == nil {
		if item.UserMeta() == metaTombstone {
			return nil, ErrKeyNotFound
		}
		return item.ValueCopy(nil)
	}
	if err != badger.ErrKeyNotFound {
		return nil, err
	}
	// 2. No copy means the key was never modified after the snapshot. Its
	// live version is therefore still the snapshot version, provided that
	// version committed at or before the snapshot read timestamp.
	item, err = v.txn.Get(key)
	if err == badger.ErrKeyNotFound {
		return nil, ErrKeyNotFound
	}
	if err != nil {
		return nil, err
	}
	if item.Version() > v.snap.meta.ReadTs {
		return nil, ErrKeyNotFound
	}
	if item.IsDeletedOrExpired() {
		return nil, ErrKeyNotFound
	}
	return item.ValueCopy(nil)
}

// IteratorConfig narrows a snapshot scan.
type IteratorConfig struct {
	// Prefix limits the scan to keys with this prefix; nil means the whole
	// key space.
	Prefix []byte
	// Reverse scans in descending key order.
	Reverse bool
}

// prefixUpper returns the smallest byte sequence strictly greater than every
// key having prefix p. It returns nil when no such sequence exists (the
// prefix spans to the end of the key space).
func prefixUpper(p []byte) []byte {
	if len(p) == 0 {
		return nil
	}
	end := make([]byte, len(p))
	copy(end, p)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] != 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

// NewIterator returns an iterator over the snapshot's contents.
func (v *View) NewIterator(cfg IteratorConfig) *ViewIterator {
	// Forward scans can use Badger's native prefix optimization. Reverse
	// scans cannot: Badger rewinds with a timestamp-suffixed Seek that
	// mis-positions prefix-bounded reverse iterators. In reverse we therefore
	// open an unbounded iterator, Seek to the key just past the prefix and
	// filter by prefix ourselves.
	var (
		dataPrefixOpt []byte
		livePrefixOpt []byte
		dataSeek      []byte
		liveSeek      []byte
		filterPrefix  = cfg.Prefix
	)
	dataBasePrefix := snapshotDataPrefix(v.snap.meta.ID)
	if !cfg.Reverse {
		dataPrefixOpt = append(append([]byte{}, dataBasePrefix...), cfg.Prefix...)
		livePrefixOpt = cfg.Prefix
	} else {
		if up := prefixUpper(cfg.Prefix); up != nil {
			dataSeek = append(append([]byte{}, dataBasePrefix...), up...)
			liveSeek = up
		}
	}

	dataIterOpts := badger.DefaultIteratorOptions
	dataIterOpts.Prefix = dataPrefixOpt
	dataIterOpts.Reverse = cfg.Reverse
	dataIterOpts.PrefetchValues = true
	// Each private key holds exactly one logical record (the state at the
	// first post-snapshot modification); default version deduplication is
	// exactly what we want.
	dataIterOpts.AllVersions = false
	dataIter := v.txn.NewIterator(dataIterOpts)

	liveIterOpts := badger.DefaultIteratorOptions
	liveIterOpts.Prefix = livePrefixOpt
	liveIterOpts.Reverse = cfg.Reverse
	liveIterOpts.PrefetchValues = true
	// Default version deduplication yields one record per user key: the
	// newest version visible to this read transaction. readLive then hides
	// it when that version is newer than the snapshot cutoff. Keeping
	// AllVersions on would surface stale versions that break the union
	// merge's one-entry-per-user-key invariant.
	liveIterOpts.AllVersions = false
	liveIter := v.txn.NewIterator(liveIterOpts)

	it := &ViewIterator{
		view:         v,
		dataIter:     dataIter,
		liveIter:     liveIter,
		reverse:      cfg.Reverse,
		filterPrefix: filterPrefix,
		dataSeek:     dataSeek,
		liveSeek:     liveSeek,
	}
	it.position()
	it.advance()
	return it
}

// streamEntry is one positioned record from either underlying iterator.
type streamEntry struct {
	key   []byte
	value []byte
	tomb  bool
	err   error
}

// ViewIterator merges the snapshot's private area with still-live versions
// committed at or before the snapshot timestamp. It presents one logical
// entry per user key, in the requested order.
type ViewIterator struct {
	view     *View
	dataIter *badger.Iterator
	liveIter *badger.Iterator
	reverse  bool

	// filterPrefix limits user keys in reverse mode (forward mode relies on
	// the native iterator Prefix option).
	filterPrefix []byte
	// dataSeek/liveSeek position reverse cursors just past the prefix range;
	// nil means start at the very end of the key space.
	dataSeek []byte
	liveSeek []byte

	curKey   []byte
	curValue []byte
	valid    bool
	err      error
}

// Valid reports whether the iterator points at an entry.
func (it *ViewIterator) Valid() bool { return it.valid }

// Err returns the first non-recoverable error encountered during the scan,
// if any. It must be checked after the iterator becomes invalid.
func (it *ViewIterator) Err() error { return it.err }

// fail records an error and terminates the scan.
func (it *ViewIterator) fail(err error) {
	it.err = err
	it.valid = false
}

// Close releases both underlying iterators.
func (it *ViewIterator) Close() {
	it.dataIter.Close()
	it.liveIter.Close()
	it.valid = false
}

// position places both underlying cursors at their scan start. In reverse
// mode this is a Seek to the key just past the prefix range; otherwise a
// plain Rewind.
func (it *ViewIterator) position() {
	if !it.reverse {
		it.dataIter.Rewind()
		it.liveIter.Rewind()
		return
	}
	if it.dataSeek != nil {
		it.dataIter.Seek(it.dataSeek)
	} else {
		it.dataIter.Rewind()
	}
	if it.liveSeek != nil {
		it.liveIter.Seek(it.liveSeek)
	} else {
		it.liveIter.Rewind()
	}
}

// Rewind restarts the scan.
func (it *ViewIterator) Rewind() {
	it.position()
	it.advance()
}

// Next moves to the next logical entry.
func (it *ViewIterator) Next() {
	if !it.valid {
		return
	}
	it.advance()
}

// readData returns the current private-area entry, or nil when exhausted.
// Entries outside the requested prefix (possible only in reverse mode) are
// skipped internally.
func (it *ViewIterator) readData() *streamEntry {
	for it.dataIter.Valid() {
		item := it.dataIter.Item()
		_, userKey, ok := splitDataKey(item.Key())
		if !ok {
			it.dataIter.Next()
			continue
		}
		if it.filterPrefix != nil && !bytes.HasPrefix(userKey, it.filterPrefix) {
			// Reverse scans walk downward; once the key drops below the
			// prefix the whole remaining stream is out of range.
			return nil
		}
		e := &streamEntry{key: userKey, tomb: item.UserMeta() == metaTombstone}
		if !e.tomb {
			v, err := item.ValueCopy(nil)
			if err != nil {
				return &streamEntry{err: err}
			}
			e.value = v
		}
		return e
	}
	return nil
}

// readLive returns the current live entry visible at the snapshot cutoff, or
// nil when the live stream is exhausted. Newer versions and out-of-prefix
// entries are skipped.
func (it *ViewIterator) readLive() *streamEntry {
	for it.liveIter.Valid() {
		item := it.liveIter.Item()
		// The whole 0x00 namespace (snapshot metadata and preserved-data
		// areas) is internal and must never appear in a user-facing scan.
		if isReservedKey(item.Key()) {
			it.liveIter.Next()
			continue
		}
		if it.filterPrefix != nil && !bytes.HasPrefix(item.Key(), it.filterPrefix) {
			return nil
		}
		if item.Version() > it.view.snap.meta.ReadTs {
			it.liveIter.Next()
			continue
		}
		// Item.Key() already strips the commit timestamp suffix, so it is
		// directly comparable with the user keys from the private area.
		e := &streamEntry{key: item.Key(), tomb: item.IsDeletedOrExpired()}
		if !e.tomb {
			v, err := item.ValueCopy(nil)
			if err != nil {
				return &streamEntry{err: err}
			}
			e.value = v
		}
		return e
	}
	return nil
}

func (it *ViewIterator) cmp(a, b []byte) int {
	c := bytes.Compare(a, b)
	if it.reverse {
		return -c
	}
	return c
}

func (it *ViewIterator) publish(e *streamEntry) {
	it.curKey = append(it.curKey[:0], e.key...)
	it.curValue = append(it.curValue[:0], e.value...)
	it.valid = true
}

// advance performs a sorted-union merge. On equal user keys the private copy
// wins and both streams move past the key.
func (it *ViewIterator) advance() {
	for {
		d := it.readData()
		if d != nil && d.err != nil {
			it.fail(d.err)
			return
		}
		l := it.readLive()
		if l != nil && l.err != nil {
			it.fail(l.err)
			return
		}

		switch {
		case d == nil && l == nil:
			it.valid = false
			return
		case d == nil:
			it.liveIter.Next()
			if l.tomb {
				continue
			}
			it.publish(l)
			return
		case l == nil:
			it.dataIter.Next()
			if d.tomb {
				continue
			}
			it.publish(d)
			return
		}

		switch c := it.cmp(d.key, l.key); {
		case c < 0:
			it.dataIter.Next()
			if d.tomb {
				continue
			}
			it.publish(d)
			return
		case c > 0:
			it.liveIter.Next()
			if l.tomb {
				continue
			}
			it.publish(l)
			return
		default:
			// Same user key in both streams: private copy is authoritative.
			it.dataIter.Next()
			it.liveIter.Next()
			if d.tomb {
				continue
			}
			it.publish(d)
			return
		}
	}
}

// Key returns the user key at the current position.
func (it *ViewIterator) Key() []byte { return it.curKey }

// Value returns the value at the current position.
func (it *ViewIterator) Value() []byte { return it.curValue }
