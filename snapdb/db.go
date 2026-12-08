// See doc.go for the package-level overview.
package snapdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
)

// Reserved key prefixes. The whole 0x00 namespace is internal: user keys
// starting with 0x00 are rejected on write so the metadata and preserved-data
// areas can never collide with user keys.
var (
	reservedByte   = byte(0x00)
	metaPrefix     = []byte("\x00snapdb-meta/")
	dataPrefix     = []byte("\x00snapdb-data/")
	metaSnapPrefix = append(append([]byte{}, metaPrefix...), 's', '/')
	metaIDCounter  = append(append([]byte{}, metaPrefix...), 'i', 'd')
	metaTombstone  = byte(1)
)

// isReservedKey reports whether key belongs to the internal namespace.
func isReservedKey(key []byte) bool {
	return len(key) > 0 && key[0] == reservedByte
}

// Errors returned by this package.
var (
	// ErrSnapshotExists is returned when creating a snapshot whose name is
	// already in use.
	ErrSnapshotExists = errors.New("snapdb: snapshot name already exists")
	// ErrSnapshotNotFound is returned when opening, deleting or renaming a
	// snapshot whose name does not exist.
	ErrSnapshotNotFound = errors.New("snapdb: snapshot not found")
	// ErrReservedKey is returned for user writes that collide with the
	// internal metadata namespace.
	ErrReservedKey = errors.New("snapdb: key uses reserved prefix")
)

// Config configures the embedded Badger database. The zero value selects the
// package defaults: synchronous WAL writes, no compression, Badger's default
// value threshold.
type Config struct {
	// SyncWrites makes every commit durable before it returns. A nil pointer
	// (the zero value) selects the package default of true; set it to a false
	// pointer explicitly to trade crash durability for write throughput.
	SyncWrites *bool
	// ValueThreshold is the Badger value threshold; values strictly smaller
	// than it are inlined into the LSM tree. 0 leaves Badger's default.
	ValueThreshold int64
	// Compression optionally enables Badger table compression. The zero
	// value disables compression.
	Compression options.CompressionType
}

// snapshotMeta is the persisted descriptor of one named snapshot.
type snapshotMeta struct {
	ID     uint64
	ReadTs uint64
	Name   string
}

func encodeMeta(m *snapshotMeta) []byte {
	buf := make([]byte, 16)
	binary.BigEndian.PutUint64(buf[0:8], m.ID)
	binary.BigEndian.PutUint64(buf[8:16], m.ReadTs)
	buf = append(buf, []byte(m.Name)...)
	return buf
}

func decodeMeta(buf []byte) (*snapshotMeta, error) {
	if len(buf) < 16 {
		return nil, fmt.Errorf("snapdb: corrupt snapshot metadata (%d bytes)", len(buf))
	}
	return &snapshotMeta{
		ID:     binary.BigEndian.Uint64(buf[0:8]),
		ReadTs: binary.BigEndian.Uint64(buf[8:16]),
		Name:   string(buf[16:]),
	}, nil
}

func metaKey(name string) []byte {
	out := make([]byte, 0, len(metaSnapPrefix)+len(name))
	out = append(out, metaSnapPrefix...)
	out = append(out, name...)
	return out
}

// dataKey maps a user key to its preserved copy for snapshot id.
func dataKey(id uint64, userKey []byte) []byte {
	out := make([]byte, 0, len(dataPrefix)+8+len(userKey))
	out = append(out, dataPrefix...)
	var idBuf [8]byte
	binary.BigEndian.PutUint64(idBuf[:], id)
	out = append(out, idBuf[:]...)
	out = append(out, userKey...)
	return out
}

func splitDataKey(full []byte) (id uint64, userKey []byte, ok bool) {
	// Strict full-prefix check: a user key merely starting with the textual
	// prefix (e.g. "\x00snapdb-data/x") must not be mistaken for a private
	// record, whose layout is dataPrefix + 8-byte id + user key.
	if len(full) < len(dataPrefix)+8 || !bytes.HasPrefix(full, dataPrefix) {
		return 0, nil, false
	}
	id = binary.BigEndian.Uint64(full[len(dataPrefix):])
	userKey = full[len(dataPrefix)+8:]
	return id, userKey, true
}

// snapshotDataPrefix returns the private-area key prefix for one snapshot id.
func snapshotDataPrefix(id uint64) []byte {
	out := make([]byte, 0, len(dataPrefix)+8)
	out = append(out, dataPrefix...)
	var idBuf [8]byte
	binary.BigEndian.PutUint64(idBuf[:], id)
	out = append(out, idBuf[:]...)
	return out
}

// DB is a Badger database supporting named read-only snapshots.
type DB struct {
	db *badger.DB

	// reg is the in-memory snapshot descriptor index, loaded once at Open.
	reg *registry

	// commitMu orders user write transactions relative to snapshot descriptor
	// transactions. Every user write transaction holds the read lock for its
	// whole lifetime; snapshot create/rename/delete hold the write lock. This
	// makes "snapshot created" and "write committed" a total order, closing
	// the window where a snapshot descriptor and a concurrent write could
	// commit with no happens-before relationship between them.
	commitMu sync.RWMutex

	// ids hands out monotonically increasing snapshot ids.
	ids uint64
}

// Open opens (or creates) a snapshot database at dir.
func Open(dir string, cfg Config) (*DB, error) {
	opts := badger.DefaultOptions(dir)
	// Ordinary non-TTL key/value transactions are the target workload.
	opts = opts.WithBlockCacheSize(64 << 20)
	// Default to durable commits unless the caller opts out.
	syncWrites := true
	if cfg.SyncWrites != nil {
		syncWrites = *cfg.SyncWrites
	}
	opts = opts.WithSyncWrites(syncWrites)
	if cfg.ValueThreshold > 0 {
		opts = opts.WithValueThreshold(cfg.ValueThreshold)
	}
	if cfg.Compression != 0 {
		opts = opts.WithCompression(cfg.Compression)
	}
	// Keep only one live version per user key; snapshots rely on their own
	// preserved namespace rather than old MVCC versions.
	opts = opts.WithNumVersionsToKeep(1)
	opts = opts.WithLoggingLevel(badger.ERROR)
	bdb, err := badger.Open(opts)
	if err != nil {
		return nil, err
	}
	d := &DB{db: bdb, reg: newRegistry()}
	if err := d.loadIDCounter(); err != nil {
		_ = bdb.Close()
		return nil, err
	}
	if err := d.db.View(func(txn *badger.Txn) error {
		return d.reg.loadFromStorage(txn)
	}); err != nil {
		_ = bdb.Close()
		return nil, err
	}
	if err := d.cleanupOrphanData(); err != nil {
		_ = bdb.Close()
		return nil, err
	}
	return d, nil
}

// Badger exposes the embedded database for operations such as Flatten.
func (d *DB) Badger() *badger.DB { return d.db }

// Close flushes and closes the database.
func (d *DB) Close() error { return d.db.Close() }

func (d *DB) loadIDCounter() error {
	return d.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(metaIDCounter)
		if errors.Is(err, badger.ErrKeyNotFound) {
			d.ids = 0
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(v []byte) error {
			if len(v) != 8 {
				return fmt.Errorf("snapdb: corrupt id counter (%d bytes)", len(v))
			}
			d.ids = binary.BigEndian.Uint64(v)
			return nil
		})
	})
}

// cleanupOrphanData removes preserved-data areas whose snapshot id is absent
// from the in-memory index. This only happens when a process died mid
// snapshot creation or mid deletion; all the involved writes are ordinary
// committed entries and reclaimed here.
func (d *DB) cleanupOrphanData() error {
	live := d.reg.liveIDs()

	// Bound each deletion transaction so cleanup stays incremental on large
	// orphaned areas.
	const batch = 4096
	for {
		var keys [][]byte
		err := d.db.View(func(txn *badger.Txn) error {
			opts := badger.DefaultIteratorOptions
			opts.Prefix = dataPrefix
			opts.AllVersions = false
			it := txn.NewIterator(opts)
			defer it.Close()
			for it.Rewind(); it.Valid() && len(keys) < batch; it.Next() {
				id, _, ok := splitDataKey(it.Item().Key())
				if !ok || !live[id] {
					keys = append(keys, append([]byte{}, it.Item().Key()...))
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			return nil
		}
		if err := d.db.Update(func(txn *badger.Txn) error {
			for _, k := range keys {
				if err := txn.Delete(k); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
}
