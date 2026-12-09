package agenttenanttest_test

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4"
)

// Tenant key layout under test: 8-byte big-endian tenant id + non-empty
// business key.
func atKey(tenant uint64, biz string) []byte {
	return badger.MakeTenantKey(tenant, []byte(biz))
}

func atSeedValue(prefix string, tenant uint64, i int) []byte {
	return []byte(fmt.Sprintf("%s-t%d-%05d", prefix, tenant, i))
}

func atSeed(t *testing.T, db *badger.DB, tenant uint64, bizPrefix string, n int, valPrefix string) {
	t.Helper()
	for i := 0; i < n; i++ {
		k := atKey(tenant, fmt.Sprintf("%s%05d", bizPrefix, i))
		v := atSeedValue(valPrefix, tenant, i)
		require.NoError(t, db.Update(func(txn *badger.Txn) error {
			return txn.Set(k, v)
		}))
	}
}

func atPrefixCount(t *testing.T, txn *badger.Txn, prefix []byte) int {
	t.Helper()
	iopts := badger.DefaultIteratorOptions
	iopts.Prefix = prefix
	iopts.PrefetchValues = false
	itr := txn.NewIterator(iopts)
	defer itr.Close()
	n := 0
	for itr.Rewind(); itr.ValidForPrefix(prefix); itr.Next() {
		n++
	}
	return n
}

func atMustGet(t *testing.T, txn *badger.Txn, key []byte) []byte {
	t.Helper()
	item, err := txn.Get(key)
	require.NoError(t, err)
	var v []byte
	require.NoError(t, item.Value(func(val []byte) error {
		v = append(v, val...)
		return nil
	}))
	return v
}

func atAssertTenantVisible(t *testing.T, db *badger.DB, tenant uint64, bizPrefix string, n int, wantVal func(i int) []byte) {
	t.Helper()
	require.NoError(t, db.View(func(txn *badger.Txn) error {
		require.Equal(t, n, atPrefixCount(t, txn, badger.TenantIDPrefix(tenant)))
		for i := 0; i < n; i++ {
			k := atKey(tenant, fmt.Sprintf("%s%05d", bizPrefix, i))
			item, err := txn.Get(k)
			require.NoError(t, err, "missing key %s", k)
			require.NoError(t, item.Value(func(v []byte) error {
				require.Equal(t, wantVal(i), append([]byte(nil), v...))
				return nil
			}))
		}
		return nil
	}))
}

func atAssertTenantEmpty(t *testing.T, db *badger.DB, tenant uint64) {
	t.Helper()
	require.NoError(t, db.View(func(txn *badger.Txn) error {
		require.Equal(t, 0, atPrefixCount(t, txn, badger.TenantIDPrefix(tenant)))
		for _, biz := range []string{"biz00000", "biz00001", "biz00099"} {
			_, err := txn.Get(atKey(tenant, biz))
			require.ErrorIs(t, err, badger.ErrKeyNotFound)
		}
		return nil
	}))
}

// dirAllocatedBytes sums the actual allocated disk blocks (st_blocks*512) of
// every regular file under dir, matching the requirement's "actual allocated
// disk space".
func dirAllocatedBytes(t *testing.T, dir string) int64 {
	t.Helper()
	var total int64
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if st, ok := info.Sys().(*syscall.Stat_t); ok {
			total += st.Blocks * 512
		} else {
			total += info.Size()
		}
		return nil
	})
	require.NoError(t, err)
	return total
}
