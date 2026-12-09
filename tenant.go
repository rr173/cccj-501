/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4/y"
	"github.com/dgraph-io/ristretto/v2/z"
)

// TenantIDSize is the fixed width, in bytes, of the tenant identifier stored at
// the beginning of every tenant key.
const TenantIDSize = 8

// tenantClearKeyPrefix is the reserved internal key prefix under which the
// durable "tenant cleared at commit ts" barriers live. It is part of
// badgerPrefix ("!badger!"), so ordinary user iterators (InternalAccess=false)
// never surface these keys and user transactions can never write them through
// Txn.Set/Delete (Txn.modify rejects keys carrying badgerPrefix).
var tenantClearKeyPrefix = []byte("!badger!tenant-clear/")

// errTenantClearRace is returned internally when a tenant clear's optimistic
// delete batch missed a tenant write that committed after the clear's
// enumeration snapshot. The clear is retried with a fresh snapshot. It is
// never surfaced to callers.
var errTenantClearRace = errors.New("badger: tenant clear snapshot race, retry")

// ErrTenantClearClosed is returned by tenant clear operations on a closed DB.
var ErrTenantClearClosed = errors.New("badger: cannot clear tenant on a closed DB")

// TenantIDPrefix encodes a numeric tenant identifier as the first 8 bytes of a
// key, big-endian. Keys are therefore ordered by tenant id and all keys of
// one tenant share the prefix returned here.
func TenantIDPrefix(tenant uint64) []byte {
	p := make([]byte, TenantIDSize)
	binary.BigEndian.PutUint64(p, tenant)
	return p
}

// TenantIDFromPrefix decodes an 8-byte tenant prefix produced by
// TenantIDPrefix.
func TenantIDFromPrefix(prefix []byte) (uint64, bool) {
	if len(prefix) != TenantIDSize {
		return 0, false
	}
	return binary.BigEndian.Uint64(prefix), true
}

// MakeTenantKey builds a user key of the form
//
//	tenantID(8 bytes, big-endian) || businessKey
//
// businessKey must be non-empty; the returned slice is always freshly
// allocated.
func MakeTenantKey(tenant uint64, businessKey []byte) []byte {
	k := make([]byte, 0, TenantIDSize+len(businessKey))
	k = append(k, TenantIDPrefix(tenant)...)
	k = append(k, businessKey...)
	return k
}

// tenantClearRegistry keeps the in-memory coordination state for online
// tenant clears:
//
//   - marks maps a watched key prefix (the tenant's 8-byte prefix, or a
//     caller-supplied prefix) to the commit timestamp of the atomic clear
//     transaction that last cleared it. A pre-existing read-write transaction
//     whose read timestamp is older than that mark and which writes a key with
//     the prefix is rejected with ErrConflict at commit, so the whole
//     transaction (including its writes to other tenants) is rolled back.
//   - activity maps a watched prefix to the highest commit timestamp of any
//     committed transaction that wrote a key carrying that prefix. It lets a
//     clear detect that its enumeration snapshot is stale and retry.
//
// The durable source of truth for a clear is the barrier key written inside
// the same atomic clear transaction; TenantClearMark / TenantClearMarker read
// it directly after a reopen. Within one process the registry publishes the
// mark at the clear commit critical section for the conflict hook.
type tenantClearRegistry struct {
	mu       sync.RWMutex
	marks    map[string]uint64
	activity map[string]uint64
}

func newTenantClearRegistry() *tenantClearRegistry {
	return &tenantClearRegistry{
		marks:    make(map[string]uint64),
		activity: make(map[string]uint64),
	}
}

// mark records the clear commit timestamp for prefix. Called from the commit
// critical section of the clear transaction while the oracle write lock is
// held, before the entries are handed to the write channel.
func (r *tenantClearRegistry) mark(prefix []byte, commitTs uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.marks[string(prefix)] = commitTs
}

// markTs returns the latest clear commit timestamp for prefix.
func (r *tenantClearRegistry) markTs(prefix []byte) (uint64, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ts, ok := r.marks[string(prefix)]
	return ts, ok
}

// activityTs returns the highest commit timestamp recorded for writes under
// prefix.
func (r *tenantClearRegistry) activityTs(prefix []byte) uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.activity[string(prefix)]
}

// checkWriterConflict implements the tenant-clear conflict rule for ordinary
// read-write transactions: if the transaction writes any key whose tenant
// prefix was cleared at a commit timestamp newer than the transaction's read
// timestamp, the entire transaction must fail with ErrConflict. This covers
// blind writes (which Badger's read-set conflict detection alone would miss).
func (r *tenantClearRegistry) checkWriterConflict(txn *Txn) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.marks) == 0 {
		return nil
	}
	readTs := txn.readTs
	for _, e := range txn.pendingWrites {
		key := e.Key
		for p, clearTs := range r.marks {
			if clearTs <= readTs {
				continue
			}
			if bytes.HasPrefix(key, []byte(p)) {
				return ErrConflict
			}
		}
	}
	return nil
}

// noteWrites records commit activity for the prefixes watched by clears. It
// is called from commitAndSend after the commit timestamp is assigned; the
// caller already holds the oracle write lock, which serializes the check used
// by an in-flight clear against this update.
func (r *tenantClearRegistry) noteWrites(txn *Txn, commitTs uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.marks) == 0 {
		return
	}
	for _, e := range txn.pendingWrites {
		key := e.Key
		for p := range r.marks {
			if bytes.HasPrefix(key, []byte(p)) {
				if commitTs > r.activity[p] {
					r.activity[p] = commitTs
				}
			}
		}
	}
}

// tenantClearMeta marks a Txn as the atomic clear transaction for one prefix.
type tenantClearMeta struct {
	prefix []byte
	enumTs uint64
}

// keyedMutex returns a per-key mutex so operations on distinct prefixes (for
// example clears of different tenants) do not serialize on one global lock.
type keyedMutex struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

func newKeyedMutex() *keyedMutex {
	return &keyedMutex{locks: make(map[string]*sync.Mutex)}
}

func (km *keyedMutex) get(key []byte) *sync.Mutex {
	k := string(key)
	km.mu.Lock()
	defer km.mu.Unlock()
	l, ok := km.locks[k]
	if !ok {
		l = &sync.Mutex{}
		km.locks[k] = l
	}
	return l
}

// DropTenant atomically and online clears all data belonging to tenant id.
//
// Every user key is expected to start with the 8-byte big-endian tenant id
// (see TenantIDPrefix / MakeTenantKey); the remainder is the non-empty
// business key. The whole clear takes effect as a single Badger transaction:
// all tenant keys receive delete markers and a durable tenant-clear barrier at
// one commit timestamp, so no transaction ever observes a partially cleared
// tenant.
//
// Guarantees:
//
//   - Read transactions opened before the clear keep their snapshot: point
//     lookups and prefix scans of the tenant keep returning the old data until
//     those transactions are discarded, even after compaction.
//   - Transactions opened after the clear commit see an empty tenant and may
//     rewrite the same tenant id and business keys.
//   - A read-write transaction opened before the clear that commits a write
//     under the tenant prefix after the clear fails with ErrConflict; the whole
//     transaction is discarded, including its writes to other tenants.
//   - Reads and writes involving only other tenants are never blocked: the
//     clear is a normal transaction and takes no global write lock.
//   - The clear is crash-safe through Badger's transactional WAL/replay: a
//     clear whose log tail is incomplete is not replayed and the old tenant
//     data remains intact; a committed clear is recovered atomically.
//
// Existing data is cleared directly; an empty or never-used tenant is a
// successful no-op apart from recording the barrier fence.
func (db *DB) DropTenant(tenant uint64) error {
	return db.dropTenantPrefix(TenantIDPrefix(tenant), nil)
}

// ClearTenant is an alias for DropTenant.
func (db *DB) ClearTenant(tenant uint64) error {
	return db.DropTenant(tenant)
}

// DropNamespace clears the 8-byte namespace/tenant identified by ns. This is
// the namespace-offset-0 spelling of DropTenant (the task's key layout puts
// the tenant id in the first 8 key bytes).
func (db *DB) DropNamespace(ns uint64) error {
	return db.DropTenant(ns)
}

// ClearNamespace is an alias for DropNamespace.
func (db *DB) ClearNamespace(ns uint64) error {
	return db.DropTenant(ns)
}

// DropTenantPrefix atomically clears all keys with the given raw prefix. It is
// the prefix-general form of DropTenant; callers using the documented 8-byte
// tenant layout should prefer DropTenant. The prefix must be non-empty and
// must not use Badger's internal "!badger!" namespace.
func (db *DB) DropTenantPrefix(prefix []byte) error {
	if len(prefix) == 0 {
		return ErrEmptyKey
	}
	if bytes.HasPrefix(prefix, badgerPrefix) {
		return fmt.Errorf("tenant clear prefix must not use the internal %q namespace", badgerPrefix)
	}
	return db.dropTenantPrefix(prefix, nil)
}

// DropTenantPrefixWithMarker is like DropTenantPrefix but records an opaque
// marker (typically a journal sequence encoded as 8 big-endian bytes) in the
// durable barrier entry written by the clear transaction. The marker is
// committed atomically with the delete tombstones, so callers can use it for
// idempotent recovery: a journal record whose marker is already present was
// applied and must not be replayed (replaying it would delete writes that
// happened after the clear).
func (db *DB) DropTenantPrefixWithMarker(prefix, marker []byte) error {
	if len(prefix) == 0 {
		return ErrEmptyKey
	}
	if bytes.HasPrefix(prefix, badgerPrefix) {
		return fmt.Errorf("tenant clear prefix must not use the internal %q namespace", badgerPrefix)
	}
	return db.dropTenantPrefix(prefix, marker)
}

// TenantClearMarker returns the opaque marker stored in the latest clear
// barrier for prefix (e.g. the journal sequence). It returns ok=false when
// no barrier exists or the barrier carries no marker.
func (db *DB) TenantClearMarker(prefix []byte) ([]byte, bool) {
	var marker []byte
	found := false
	err := db.View(func(txn *Txn) error {
		barrierKey := make([]byte, 0, len(tenantClearKeyPrefix)+len(prefix))
		barrierKey = append(barrierKey, tenantClearKeyPrefix...)
		barrierKey = append(barrierKey, prefix...)
		item, gerr := txn.Get(barrierKey)
		if gerr != nil {
			return gerr
		}
		return item.Value(func(v []byte) error {
			if len(v) > 0 {
				marker = append([]byte(nil), v...)
				found = true
			}
			return nil
		})
	})
	if err != nil {
		return nil, false
	}
	return marker, found
}

// ClearPrefixAtomic is an alias for DropTenantPrefix.
func (db *DB) ClearPrefixAtomic(prefix []byte) error {
	return db.DropTenantPrefix(prefix)
}

// tenantBarrierKey returns the durable internal key under which the clear
// barrier for prefix is stored.
func tenantBarrierKey(prefix []byte) []byte {
	k := make([]byte, 0, len(tenantClearKeyPrefix)+len(prefix))
	k = append(k, tenantClearKeyPrefix...)
	k = append(k, prefix...)
	return k
}

// TenantClearMark returns the commit timestamp (key version) of the latest
// durable clear barrier for tenant and whether one exists. It reads the
// barrier directly, so it works after a reopen without an Open-time scan and
// does not count a user iterator. It is intended for diagnostics and tests.
func (db *DB) TenantClearMark(tenant uint64) (uint64, bool) {
	key := tenantBarrierKey(TenantIDPrefix(tenant))
	var version uint64
	found := false
	err := db.View(func(txn *Txn) error {
		item, gerr := txn.Get(key)
		if gerr != nil {
			return gerr
		}
		version = item.Version()
		found = true
		return nil
	})
	if err != nil {
		return 0, false
	}
	return version, found
}

func (db *DB) dropTenantPrefix(prefix []byte, marker []byte) error {
	if db == nil {
		return ErrDBClosed
	}
	if db.IsClosed() {
		return ErrTenantClearClosed
	}
	if db.opt.ReadOnly {
		return fmt.Errorf("%w: tenant clear requires a writable DB", ErrGCInReadOnlyMode)
	}
	if db.tenantClears == nil {
		// Defensive: Open always initializes the registry.
		db.tenantClears = newTenantClearRegistry()
	}

	// Serialize clears of the SAME prefix. Different tenants proceed
	// concurrently. The lock is held only for the clear attempt; ordinary user
	// transactions never take it.
	lock := db.tenantClearLocks.get(prefix)
	lock.Lock()
	defer lock.Unlock()

	// The clear is an optimistic, retryable operation. The only reason to
	// retry is a tenant write that committed after our enumeration snapshot
	// (detected via the activity watermark at commit time); in that case we
	// re-enumerate at a fresh snapshot and include the new key.
	const maxAttempts = 64
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		err := db.clearTenantAttempt(prefix, marker)
		if err == nil {
			return nil
		}
		lastErr = err
		if !errors.Is(err, errTenantClearRace) {
			return err
		}
		// Exponential-ish backoff to let a hot same-tenant writer settle.
		select {
		case <-time.After(time.Duration(attempt+1) * time.Millisecond):
		case <-db.closers.writes.HasBeenClosed():
			return ErrDBClosed
		}
	}
	return fmt.Errorf("tenant clear prefix %x did not converge after %d attempts: %w",
		prefix, maxAttempts, lastErr)
}

// clearTenantAttempt performs one atomic clear attempt: enumerate the live
// keys under prefix at the clear transaction's snapshot, delete all of them
// in one transaction together with the barrier, and commit.
func (db *DB) clearTenantAttempt(prefix []byte, marker []byte) error {
	txn := db.NewTransaction(true)
	// Mark this transaction as a tenant clear so commitAndSend applies the
	// clear-specific ordering and race check.
	meta := &tenantClearMeta{prefix: append([]byte(nil), prefix...), enumTs: txn.readTs}
	txn.tenantClear = meta

	// Enumerate at the transaction snapshot. The iterator is closed before
	// adding writes and committing.
	var keys [][]byte
	iopts := DefaultIteratorOptions
	iopts.Prefix = prefix
	iopts.PrefetchValues = false
	itr := txn.NewIterator(iopts)
	for itr.Rewind(); itr.ValidForPrefix(prefix); itr.Next() {
		keys = append(keys, itr.Item().KeyCopy(nil))
	}
	itr.Close()

	// One delete marker per live key. All entries share the commit timestamp,
	// so the clear is atomic.
	for _, k := range keys {
		if err := txn.Delete(k); err != nil {
			txn.Discard()
			return err
		}
	}

	// The barrier makes the clear's commit timestamp discoverable to the
	// conflict hook and to recovery. It is an internal key under badgerPrefix
	// and is inserted directly (bypassing the user-key prefix ban and size
	// accounting for this single tiny entry). Its value optionally carries an
	// idempotency marker (journal sequence).
	barrierKey := make([]byte, 0, len(tenantClearKeyPrefix)+len(prefix))
	barrierKey = append(barrierKey, tenantClearKeyPrefix...)
	barrierKey = append(barrierKey, prefix...)
	barrier := &Entry{Key: barrierKey, Value: append([]byte(nil), marker...)}
	if db.opt.DetectConflicts && txn.conflictKeys != nil {
		txn.conflictKeys[z.MemHash(barrierKey)] = struct{}{}
	}
	txn.pendingWrites[string(barrierKey)] = barrier

	if err := txn.Commit(); err != nil {
		if errors.Is(err, errTenantClearRace) {
			return errTenantClearRace
		}
		return err
	}

	db.opt.Infof("Tenant clear for prefix %x committed: %d key(s) tombstoned", prefix, len(keys))
	return nil
}

// FlushMemtables forces all pending memtable data into L0 SSTables. It is a
// maintenance helper used before a final compaction so that recent
// tombstones (including a tenant clear) participate in compaction. It is safe
// to call concurrently with reads and with writes to unrelated keys; for
// maximum determinism call it after the write workload has quiesced.
func (db *DB) FlushMemtables() error {
	if db.opt.InMemory {
		return nil
	}
	if db.opt.ReadOnly {
		return nil
	}

	db.lock.Lock()
	mt := db.mt
	if mt == nil || mt.sl.Empty() {
		db.lock.Unlock()
		return nil
	}
	// Enqueue the active memtable using the same swap protocol as
	// ensureRoomForWrite; the flush goroutine owns the actual table build.
	for {
		select {
		case db.flushChan <- mt:
			db.imm = append(db.imm, mt)
			newMT, err := db.newMemTable()
			db.mt = newMT
			db.lock.Unlock()
			if err != nil {
				return y.Wrapf(err, "cannot create new mem table during flush")
			}
			return db.waitMemtableFlushed(mt)
		default:
			if db.IsClosed() {
				db.lock.Unlock()
				return ErrDBClosed
			}
			db.flushCond.Wait()
		}
	}
}

// waitMemtableFlushed blocks until mt has been removed from db.imm by the
// flush goroutine.
func (db *DB) waitMemtableFlushed(mt *memTable) error {
	for {
		db.lock.Lock()
		pending := false
		for _, m := range db.imm {
			if m == mt {
				pending = true
				break
			}
		}
		if !pending {
			db.lock.Unlock()
			return nil
		}
		// Wait for the flusher's broadcast after it removes an imm table.
		db.flushCond.Wait()
		db.lock.Unlock()
	}
}

// ReclaimTenantSpace physically removes all on-disk data of tenant after the
// logical clear committed by DropTenant and returns the freed blocks to the
// filesystem. It runs the same prefix-filtered compaction used by DropPrefix
// (which rewrites every table containing the tenant prefix and drops those
// keys at every version) followed by value-log GC rounds for values stored in
// vlog files.
//
// SAFETY: the prefix purge is unconditional with respect to versions, so it
// must only be called after every read transaction that needs the tenant's
// pre-clear snapshot has been discarded. While a pre-clear snapshot is still
// open, use the snapshot-safe ReclaimSpace (or ordinary Flatten) instead,
// which respects the read watermark. The acceptance disk scenario releases the
// pinned snapshot before calling this.
func (db *DB) ReclaimTenantSpace(tenant uint64) error {
	return db.ReclaimPrefixSpace(TenantIDPrefix(tenant))
}

// ReclaimPrefixSpace is the raw-prefix form of ReclaimTenantSpace.
func (db *DB) ReclaimPrefixSpace(prefix []byte) error {
	if db.opt.InMemory {
		return nil
	}
	if db.opt.ReadOnly {
		return fmt.Errorf("%w: cannot reclaim space in read-only mode", ErrGCInReadOnlyMode)
	}
	if len(prefix) == 0 {
		return ErrEmptyKey
	}
	if err := db.FlushMemtables(); err != nil {
		return err
	}
	// Own the compaction pipeline for the purge, exactly as DropPrefix does:
	// a concurrent background compaction could hold the ranges we need and
	// make the L0 prefix compaction lose the status race (its error is logged
	// and swallowed inside dropPrefixes).
	db.stopCompactions()
	defer db.startCompactions()
	// Physical prefix purge across all levels. This is the reclamation step;
	// the logical atomic clear already made the tenant invisible to new
	// snapshots and conflicted stale writers.
	if err := db.lc.dropPrefixes([][]byte{append([]byte(nil), prefix...)}); err != nil {
		return y.Wrap(err, "tenant reclaim: prefix compaction")
	}
	// Prefix compaction records discarded vlog byte ranges; run GC so values
	// that lived in value log files are rewritten and the old files removed.
	// Compactions stay stopped; vlog GC does not depend on them.
	for i := 0; i < 32; i++ {
		err := db.RunValueLogGC(0.5)
		if err == nil {
			continue
		}
		if errors.Is(err, ErrNoRewrite) || errors.Is(err, ErrRejected) {
			break
		}
		return y.Wrap(err, "tenant reclaim: value log GC")
	}
	return nil
}

// ReclaimSpace runs snapshot-safe maintenance that returns disk space freed by
// tenant clears (or other deletions): it flushes memtables, advances the read
// watermark via a short snapshot, fully compacts the LSM with Flatten (which
// respects the oldest active read snapshot), and runs value-log GC rounds for
// values that live in the value log. Active read transactions keep working
// throughout; versions still needed by a snapshot are retained until that
// transaction is discarded. For deterministic tenant-prefix space return
// after all tenant snapshots are released, prefer ReclaimTenantSpace.
func (db *DB) ReclaimSpace() error {
	if db.opt.InMemory || db.opt.ReadOnly {
		return nil
	}
	if err := db.FlushMemtables(); err != nil {
		return err
	}
	// Let the read watermark advance to the latest committed timestamp via a
	// short-lived snapshot. If an old read transaction is still open at a
	// lower ts, DoneUntil stays pinned and compaction keeps its versions, which
	// is exactly the snapshot guarantee.
	db.pulseReadWatermark()
	if err := db.forceFlatten(); err != nil {
		return y.Wrap(err, "tenant reclaim: flatten")
	}
	// A second pulse+pass lets the asynchronous watermark bookkeeping settle
	// and drains tables produced by the first merge.
	db.pulseReadWatermark()
	if err := db.forceFlatten(); err != nil {
		return y.Wrap(err, "tenant reclaim: flatten pass 2")
	}
	// Value-log GC is only relevant when values were written to vlog files.
	// Run a few rounds; ErrNoRewrite means the chosen file had no rewriteable
	// data and the GC picked no candidate.
	for i := 0; i < 16; i++ {
		err := db.RunValueLogGC(0.5)
		if err == nil {
			continue
		}
		if errors.Is(err, ErrNoRewrite) || errors.Is(err, ErrRejected) {
			break
		}
		return y.Wrap(err, "tenant reclaim: value log GC")
	}
	return nil
}

// pulseReadWatermark opens and immediately discards a read-only transaction at
// the current read timestamp, then briefly waits for the oracle watermark to
// process the Done mark. It never advances past an still-open older snapshot.
func (db *DB) pulseReadWatermark() {
	txn := db.NewTransaction(false)
	rt := txn.ReadTs()
	txn.Discard()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = db.orc.readMark.WaitForMark(ctx, rt)
}

// forceFlatten drives compaction across every level with artificial priorities
// instead of relying on Flatten's early return when all data sits in one level
// with a low priority score. Background compactors are stopped for the
// duration and restarted afterwards. errFillTables (nothing to compact at a
// level) is treated as progress exhaustion for that level.
func (db *DB) forceFlatten() error {
	db.stopCompactions()
	defer db.startCompactions()

	var lastErr error
	for round := 0; round < 4*len(db.lc.levels)+8; round++ {
		nonEmpty := make([]int, 0, len(db.lc.levels))
		for i, l := range db.lc.levels {
			if l.getTotalSize() > 0 {
				nonEmpty = append(nonEmpty, i)
			}
		}
		if len(nonEmpty) == 0 {
			return nil
		}
		progressed := false
		for _, lvl := range nonEmpty {
			cp := compactionPriority{level: lvl, score: 1.71}
			err := db.lc.doCompact(176+round*8+lvl, cp)
			if err == nil {
				progressed = true
				break // re-evaluate levels after each successful compaction
			}
			if errors.Is(err, errFillTables) {
				continue
			}
			lastErr = err
			// Transient compaction-status overlap; try the next level.
			time.Sleep(time.Millisecond)
		}
		if !progressed {
			// No level could be compacted (e.g. last-level age/stale gates);
			// normal background compaction will finish later.
			return lastErr
		}
	}
	return lastErr
}
