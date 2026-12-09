package agenttenanttest_test

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
)

// Exact acceptance workload from the task: two tenants each holding 128 MiB
// of data made of 32768 incompressible 4 KiB values. One tenant departs and
// 16 of its original business keys are re-entered under the same id; the other
// tenant is kept in full. A pre-departure read transaction is held across
// maintenance. After release and completion of maintenance and a clean close,
// the departing database must occupy at least 96 MiB fewer actual allocated
// blocks than an otherwise identical control database that omits the
// departure.
const (
	diskKeysPerTenant       = 32768
	diskValueSize           = 4 * 1024
	diskReenterKeys         = 16
	diskMinSavings    int64 = 96 << 20
)

func diskOptions(dir string) badger.Options {
	return badger.DefaultOptions(dir).
		// 4 KiB values are smaller than the 1 MiB threshold, so they are stored
		// inline in SST blocks; compression disabled so random values do not
		// shrink (the workload is explicitly incompressible).
		WithValueThreshold(1 << 20).
		WithCompression(options.None).
		WithSyncWrites(false).
		WithLoggingLevel(badger.ERROR)
}

func diskRandomValue(r *rand.Rand) []byte {
	v := make([]byte, diskValueSize)
	_, err := r.Read(v)
	if err != nil {
		panic(err)
	}
	return v
}

// seedDiskTenant writes n incompressible values for tenant and returns the
// business-key -> value map (only retained tenants need it for verification).
func seedDiskTenant(t *testing.T, db *badger.DB, tenant uint64, seed int64, keepValues bool) map[string][]byte {
	t.Helper()
	r := rand.New(rand.NewSource(seed))
	var kept map[string][]byte
	if keepValues {
		kept = make(map[string][]byte, diskKeysPerTenant)
	}
	wb := db.NewWriteBatch()
	for i := 0; i < diskKeysPerTenant; i++ {
		biz := fmt.Sprintf("biz-%05d", i)
		v := diskRandomValue(r)
		if keepValues {
			kept[biz] = append([]byte(nil), v...)
		}
		require.NoError(t, wb.Set(atKey(tenant, biz), v))
	}
	require.NoError(t, wb.Flush())
	return kept
}

// runDiskScenario builds the representative database. depart=false runs the
// control ("omit the departure, all other operations identical"). It returns
// the allocated block count and the retained tenant's expected values plus the
// 16 re-entered values.
func runDiskScenario(t *testing.T, dir string, depart bool) (int64, map[string][]byte, map[string][]byte) {
	t.Helper()
	db, err := badger.Open(diskOptions(dir))
	require.NoError(t, err)

	const tenantA, tenantB uint64 = 1, 2

	// Tenant B is retained in full; remember its values for reopen checks.
	valsB := seedDiskTenant(t, db, tenantB, 20240101, true)
	// Tenant A holds the departing 128 MiB.
	seedDiskTenant(t, db, tenantA, 20240102, false)

	// Put the seeded data into consolidated SSTs for a deterministic baseline.
	require.NoError(t, db.Sync())
	require.NoError(t, db.FlushMemtables())
	require.NoError(t, db.Flatten(4))

	// Pin a read snapshot from before the departure. It has not necessarily
	// read tenant A yet; that is the required snapshot guarantee.
	snap := db.NewTransaction(false)
	require.Equal(t, diskKeysPerTenant, atPrefixCount(t, snap, badger.TenantIDPrefix(tenantA)))
	require.Equal(t, diskKeysPerTenant, atPrefixCount(t, snap, badger.TenantIDPrefix(tenantB)))

	if depart {
		require.NoError(t, db.DropTenant(tenantA))
	}

	// Maintenance while the pre-departure snapshot is held must not break its
	// reads of either tenant.
	require.NoError(t, db.FlushMemtables())
	require.NoError(t, db.Flatten(4))
	require.Equal(t, diskKeysPerTenant, atPrefixCount(t, snap, badger.TenantIDPrefix(tenantA)),
		"pinned snapshot must keep seeing tenant A during maintenance")
	require.Equal(t, diskKeysPerTenant, atPrefixCount(t, snap, badger.TenantIDPrefix(tenantB)))
	// Spot-check several tenant-A values through the pinned snapshot using the
	// deterministic seed sequence regenerated in order.
	if depart {
		r := rand.New(rand.NewSource(20240102))
		want := make([][]byte, diskKeysPerTenant)
		for i := 0; i < diskKeysPerTenant; i++ {
			want[i] = diskRandomValue(r)
		}
		for _, i := range []int{0, 1, 4096, 16384, 32767} {
			got := atMustGet(t, snap, atKey(tenantA, fmt.Sprintf("biz-%05d", i)))
			require.Equal(t, want[i], got, "pinned snapshot value mismatch at %d", i)
		}
	}
	snap.Discard()

	// Release the snapshot and complete maintenance. For the departing
	// tenant this is the deterministic prefix purge + vlog GC that returns
	// the 128 MiB to the filesystem; the control runs ordinary snapshot-safe
	// maintenance (the same calls minus the departure purge).
	if depart {
		require.NoError(t, db.ReclaimTenantSpace(tenantA))
	} else {
		require.NoError(t, db.ReclaimSpace())
	}

	// Re-enter (or, in the control, overwrite) the same 16 original business
	// keys of tenant A with fresh incompressible values. Both scenarios run
	// the identical writes.
	reentered := make(map[string][]byte, diskReenterKeys)
	rngR := rand.New(rand.NewSource(20240103))
	wb := db.NewWriteBatch()
	for i := 0; i < diskReenterKeys; i++ {
		biz := fmt.Sprintf("biz-%05d", i)
		v := diskRandomValue(rngR)
		reentered[biz] = append([]byte(nil), v...)
		require.NoError(t, wb.Set(atKey(tenantA, biz), v))
	}
	require.NoError(t, wb.Flush())

	require.NoError(t, db.Sync())
	require.NoError(t, db.Close())

	return dirAllocatedBytes(t, dir), valsB, reentered
}

func TestAgentTCDiskSpaceReclamation(t *testing.T) {
	if testing.Short() {
		t.Skip("disk reclamation test builds ~512 MiB of data and runs compactions")
	}

	departDir := t.TempDir()
	controlDir := t.TempDir()

	sizeDepart, valsB, reenteredA := runDiskScenario(t, departDir, true)
	t.Logf("departed DB allocated blocks: %.2f MiB", float64(sizeDepart)/(1<<20))

	// Reopen the departed database and verify the retained tenant and the
	// 16 re-entered values are complete while the other old keys are gone.
	db, err := badger.Open(diskOptions(departDir))
	require.NoError(t, err)
	require.NoError(t, db.View(func(txn *badger.Txn) error {
		// Retained whole tenant B.
		require.Equal(t, diskKeysPerTenant, atPrefixCount(t, txn, badger.TenantIDPrefix(2)))
		for biz, want := range valsB {
			item, gerr := txn.Get(atKey(2, biz))
			require.NoError(t, gerr, "retained tenant key %s unreadable", biz)
			require.NoError(t, item.Value(func(v []byte) error {
				require.Equal(t, want, append([]byte(nil), v...), "retained value mismatch for %s", biz)
				return nil
			}))
		}
		// Departed tenant A now has exactly the 16 re-entered keys.
		require.Equal(t, diskReenterKeys, atPrefixCount(t, txn, badger.TenantIDPrefix(1)))
		for i := 0; i < diskKeysPerTenant; i++ {
			biz := fmt.Sprintf("biz-%05d", i)
			_, gerr := txn.Get(atKey(1, biz))
			if i < diskReenterKeys {
				require.NoError(t, gerr, "re-entered key %s missing", biz)
				item, ierr := txn.Get(atKey(1, biz))
				require.NoError(t, ierr)
				require.NoError(t, item.Value(func(v []byte) error {
					require.Equal(t, reenteredA[biz], append([]byte(nil), v...))
					return nil
				}))
			} else {
				require.ErrorIs(t, gerr, badger.ErrKeyNotFound, "old departed key %s still present", biz)
			}
		}
		return nil
	}))
	require.NoError(t, db.Close())

	// Control database: identical operations without the departure.
	sizeControl, _, _ := runDiskScenario(t, controlDir, false)
	t.Logf("control   DB allocated blocks: %.2f MiB", float64(sizeControl)/(1<<20))

	savings := sizeControl - sizeDepart
	t.Logf("space saved by departure: %.2f MiB (required >= %.0f MiB)",
		float64(savings)/(1<<20), float64(diskMinSavings)/(1<<20))
	require.GreaterOrEqual(t, savings, diskMinSavings,
		"departure must return at least 96 MiB of allocated disk; saved %d bytes", savings)
}
