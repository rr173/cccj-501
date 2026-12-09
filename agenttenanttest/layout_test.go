package agenttenanttest_test

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
)

// TestAgentTCVlogLayoutReclaim exercises the layout where 4 KiB values are
// stored in value log files (ValueThreshold=0), including shared vlog files
// between tenants. The prefix purge plus value-log GC must return the
// departed tenant's bytes while keeping the retained tenant fully readable.
func TestAgentTCVlogLayoutReclaim(t *testing.T) {
	dir := t.TempDir()
	opt := badger.DefaultOptions(dir).
		WithValueThreshold(0). // force all values into the value log
		WithCompression(options.None).
		WithSyncWrites(false).
		WithLoggingLevel(badger.ERROR)
	db, err := badger.Open(opt)
	require.NoError(t, err)

	const tenantA, tenantB uint64 = 1, 2
	const n = 2048
	r := rand.New(rand.NewSource(4242))
	valsB := make(map[string][]byte, n)
	seedTenant := func(id uint64, keep bool) {
		wb := db.NewWriteBatch()
		for i := 0; i < n; i++ {
			biz := fmt.Sprintf("biz-%05d", i)
			v := make([]byte, 4096)
			_, _ = r.Read(v)
			if keep {
				valsB[biz] = append([]byte(nil), v...)
			}
			require.NoError(t, wb.Set(atKey(id, biz), v))
		}
		require.NoError(t, wb.Flush())
	}
	seedTenant(tenantA, false)
	seedTenant(tenantB, true)
	require.NoError(t, db.Sync())
	require.NoError(t, db.FlushMemtables())
	require.NoError(t, db.Flatten(4))

	snap := db.NewTransaction(false)
	require.Equal(t, n, atPrefixCount(t, snap, badger.TenantIDPrefix(tenantA)))
	require.NoError(t, db.DropTenant(tenantA))
	require.NoError(t, db.FlushMemtables())
	require.NoError(t, db.Flatten(4))
	require.Equal(t, n, atPrefixCount(t, snap, badger.TenantIDPrefix(tenantA)))
	snap.Discard()

	// Deterministic prefix purge + vlog GC after the snapshot is released.
	require.NoError(t, db.ReclaimTenantSpace(tenantA))

	// Re-enter 16 keys of tenant A.
	wb := db.NewWriteBatch()
	reentered := make(map[string][]byte, 16)
	for i := 0; i < 16; i++ {
		biz := fmt.Sprintf("biz-%05d", i)
		v := []byte(fmt.Sprintf("reenter-vlog-%02d", i))
		reentered[biz] = v
		require.NoError(t, wb.Set(atKey(tenantA, biz), v))
	}
	require.NoError(t, wb.Flush())
	require.NoError(t, db.Close())

	alloc := dirAllocatedBytes(t, dir)
	t.Logf("vlog-layout departed DB allocated: %.2f MiB", float64(alloc)/(1<<20))
	// Two tenants originally occupied ~16 MiB of vlog data; after purging A
	// and GC the directory should be well under the original footprint.
	require.Less(t, alloc, int64(20<<20), "vlog space was not reclaimed: %d bytes", alloc)

	db2, err := badger.Open(opt)
	require.NoError(t, err)
	defer db2.Close()
	require.NoError(t, db2.View(func(txn *badger.Txn) error {
		require.Equal(t, n, atPrefixCount(t, txn, badger.TenantIDPrefix(tenantB)))
		for biz, want := range valsB {
			item, gerr := txn.Get(atKey(tenantB, biz))
			require.NoError(t, gerr)
			require.NoError(t, item.Value(func(v []byte) error {
				require.Equal(t, want, append([]byte(nil), v...))
				return nil
			}))
		}
		require.Equal(t, 16, atPrefixCount(t, txn, badger.TenantIDPrefix(tenantA)))
		for i := 0; i < n; i++ {
			biz := fmt.Sprintf("biz-%05d", i)
			item, gerr := txn.Get(atKey(tenantA, biz))
			if i < 16 {
				require.NoError(t, gerr)
				require.NoError(t, item.Value(func(v []byte) error {
					require.Equal(t, reentered[biz], append([]byte(nil), v...))
					return nil
				}))
			} else {
				require.ErrorIs(t, gerr, badger.ErrKeyNotFound)
			}
		}
		return nil
	}))
}

// TestAgentTCNamespaceOffsetZero verifies the feature with the repository's
// NamespaceOffset=0 mode (the 8 tenant bytes are exactly the namespace),
// including the whole-transaction conflict rule.
func TestAgentTCNamespaceOffsetZero(t *testing.T) {
	dir := t.TempDir()
	opt := badger.DefaultOptions(dir).WithNamespaceOffset(0)
	db, err := badger.Open(opt)
	require.NoError(t, err)
	defer db.Close()

	const t1, t2 uint64 = 1, 2
	atSeed(t, db, t1, "biz", 16, "ns")
	atSeed(t, db, t2, "keep", 16, "ns")

	// A read snapshot and a stale writer both opened before the clear. The
	// writer touches tenant 1 AND tenant 2; its whole txn must fail.
	snap := db.NewTransaction(false)
	w := db.NewTransaction(true)
	require.NoError(t, w.Set(atKey(t1, "biz00000"), []byte("stale-t1")))
	require.NoError(t, w.Set(atKey(t2, "keep00000"), []byte("stale-t2")))

	require.NoError(t, db.DropTenant(t1))
	require.Equal(t, 16, atPrefixCount(t, snap, badger.TenantIDPrefix(t1)))
	snap.Discard()

	require.ErrorIs(t, w.Commit(), badger.ErrConflict)

	atAssertTenantEmpty(t, db, t1)
	// The stale writer's tenant-2 change was rolled back with the whole txn.
	require.NoError(t, db.View(func(txn *badger.Txn) error {
		require.Equal(t, atSeedValue("ns", t2, 0),
			atMustGet(t, txn, atKey(t2, "keep00000")))
		return nil
	}))
	atAssertTenantVisible(t, db, t2, "keep", 16, func(i int) []byte {
		return atSeedValue("ns", t2, i)
	})

	// Post-clear rewrite under the same offset-0 layout works.
	require.NoError(t, db.Update(func(txn *badger.Txn) error {
		return txn.Set(atKey(t1, "biz00000"), []byte("reenter-ns0"))
	}))
	require.NoError(t, db.View(func(txn *badger.Txn) error {
		require.Equal(t, "reenter-ns0", string(atMustGet(t, txn, atKey(t1, "biz00000"))))
		return nil
	}))
}
