package agenttenanttest_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/tenantclear"
)

// TestAgentTCSemanticsAtomicSnapshot is the core acceptance matrix run
// against the in-core DB.DropTenant API.
func TestAgentTCSemanticsAtomicSnapshot(t *testing.T) {
	dir := t.TempDir()
	opt := badger.DefaultOptions(dir)
	opt.Compression = 0
	db, err := badger.Open(opt)
	require.NoError(t, err)
	defer db.Close()

	const t1, t2 uint64 = 1, 2
	const n1, n2 = 20, 12
	atSeed(t, db, t1, "biz", n1, "old")
	atSeed(t, db, t2, "keep", n2, "keep")

	oldSnap := db.NewTransaction(false)
	defer oldSnap.Discard()
	require.Equal(t, atSeedValue("keep", t2, 0), atMustGet(t, oldSnap, atKey(t2, "keep00000")))

	require.NoError(t, db.DropTenant(t1))

	for i := 0; i < n1; i++ {
		got := atMustGet(t, oldSnap, atKey(t1, fmt.Sprintf("biz%05d", i)))
		require.Equal(t, atSeedValue("old", t1, i), got)
	}
	require.Equal(t, n1, atPrefixCount(t, oldSnap, badger.TenantIDPrefix(t1)))
	require.Equal(t, n2, atPrefixCount(t, oldSnap, badger.TenantIDPrefix(t2)))

	atAssertTenantEmpty(t, db, t1)
	atAssertTenantVisible(t, db, t2, "keep", n2, func(i int) []byte {
		return atSeedValue("keep", t2, i)
	})

	for i := 0; i < 5; i++ {
		k := atKey(t1, fmt.Sprintf("biz%05d", i))
		require.NoError(t, db.Update(func(txn *badger.Txn) error {
			return txn.Set(k, []byte(fmt.Sprintf("new-t1-%05d", i)))
		}))
	}
	atAssertTenantVisible(t, db, t1, "biz", 5, func(i int) []byte {
		return []byte(fmt.Sprintf("new-t1-%05d", i))
	})
	got := atMustGet(t, oldSnap, atKey(t1, "biz00000"))
	require.Equal(t, atSeedValue("old", t1, 0), got)
}

func TestAgentTCStaleWriterConflictWholeTxn(t *testing.T) {
	dir := t.TempDir()
	db, err := badger.Open(badger.DefaultOptions(dir))
	require.NoError(t, err)
	defer db.Close()

	const t1, t2 uint64 = 7, 9
	atSeed(t, db, t1, "biz", 6, "old")
	atSeed(t, db, t2, "keep", 4, "keep")

	w := db.NewTransaction(true)
	require.NoError(t, w.Set(atKey(t1, "biz00000"), []byte("w-overwrite")))
	require.NoError(t, w.Set(atKey(t1, "biz99999"), []byte("w-brand-new")))
	require.NoError(t, w.Set(atKey(t2, "keep00000"), []byte("w-other-tenant")))

	require.NoError(t, db.ClearTenant(t1)) // alias under test too
	require.ErrorIs(t, w.Commit(), badger.ErrConflict)

	require.NoError(t, db.View(func(txn *badger.Txn) error {
		v := atMustGet(t, txn, atKey(t2, "keep00000"))
		require.Equal(t, atSeedValue("keep", t2, 0), v)
		_, err := txn.Get(atKey(t2, "keep00001"))
		require.NoError(t, err)
		return nil
	}))
	atAssertTenantEmpty(t, db, t1)

	w2 := db.NewTransaction(true)
	require.NoError(t, w2.Set(atKey(t2, "keep00002"), []byte("only-other")))
	require.NoError(t, w2.Commit())

	require.NoError(t, db.Update(func(txn *badger.Txn) error {
		return txn.Set(atKey(t1, "biz00000"), []byte("reenter"))
	}))
	require.NoError(t, db.View(func(txn *badger.Txn) error {
		require.Equal(t, "reenter", string(atMustGet(t, txn, atKey(t1, "biz00000"))))
		return nil
	}))
}

func TestAgentTCConcurrentOtherTenants(t *testing.T) {
	dir := t.TempDir()
	opt := badger.DefaultOptions(dir)
	db, err := badger.Open(opt)
	require.NoError(t, err)
	defer db.Close()

	const victim uint64 = 11
	atSeed(t, db, victim, "victim", 64, "v")

	var wg sync.WaitGroup
	stop := make(chan struct{})
	var mu sync.Mutex
	var writeErr error
	recordErr := func(e error) {
		if e == nil {
			return
		}
		mu.Lock()
		if writeErr == nil {
			writeErr = e
		}
		mu.Unlock()
	}

	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			id := uint64(100 + g)
			i := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				k := badger.MakeTenantKey(id, []byte(fmt.Sprintf("g%d-k%06d", g, i)))
				e := db.Update(func(txn *badger.Txn) error {
					return txn.Set(k, []byte(fmt.Sprintf("val-%d-%d", g, i)))
				})
				if e != nil && !errors.Is(e, badger.ErrConflict) {
					recordErr(e)
					return
				}
				i++
			}
		}(g)
	}

	time.Sleep(50 * time.Millisecond)
	var clearWg sync.WaitGroup
	for c := 0; c < 2; c++ {
		clearWg.Add(1)
		go func() {
			defer clearWg.Done()
			recordErr(db.DropTenant(victim))
		}()
	}
	clearWg.Wait()
	time.Sleep(100 * time.Millisecond)
	close(stop)
	wg.Wait()
	require.NoError(t, writeErr)
	atAssertTenantEmpty(t, db, victim)
}

func TestAgentTCPersistenceAndRestart(t *testing.T) {
	dir := t.TempDir()
	opt := badger.DefaultOptions(dir)
	db, err := badger.Open(opt)
	require.NoError(t, err)
	atSeed(t, db, 1, "biz", 10, "a")
	atSeed(t, db, 2, "keep", 10, "b")
	require.NoError(t, db.DropTenant(1))
	require.NoError(t, db.Close())

	db, err = badger.Open(opt)
	require.NoError(t, err)
	atAssertTenantEmpty(t, db, 1)
	atAssertTenantVisible(t, db, 2, "keep", 10, func(i int) []byte { return atSeedValue("b", 2, i) })
	mark, ok := db.TenantClearMark(1)
	require.True(t, ok)
	require.Greater(t, mark, uint64(0))
	require.NoError(t, db.Close())

	db, err = badger.Open(opt)
	require.NoError(t, err)
	require.NoError(t, db.Update(func(txn *badger.Txn) error {
		return txn.Set(atKey(1, "biz00000"), []byte("after-restart"))
	}))
	require.NoError(t, db.Close())

	db, err = badger.Open(opt)
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.View(func(txn *badger.Txn) error {
		require.Equal(t, "after-restart", string(atMustGet(t, txn, atKey(1, "biz00000"))))
		_, err := txn.Get(atKey(1, "biz00001"))
		require.ErrorIs(t, err, badger.ErrKeyNotFound)
		return nil
	}))
}

// TestAgentTCManagerJournalLifecycle exercises the tenantclear wrapper:
// journal records, idempotent recovery via New, and package-level helpers.
func TestAgentTCManagerJournalLifecycle(t *testing.T) {
	root := t.TempDir()
	m, err := tenantclear.Open(root, tenantclear.Config{Logf: t.Logf})
	require.NoError(t, err)

	db := m.DB()
	atSeed(t, db, 1, "biz", 8, "a")
	atSeed(t, db, 2, "keep", 8, "b")

	rec, err := m.ClearTenant(1)
	require.NoError(t, err)
	require.Greater(t, rec.Seq, uint64(0))
	require.Equal(t, uint64(1), rec.Tenant)
	require.Equal(t, badger.TenantIDPrefix(1), rec.Prefix)
	atAssertTenantEmpty(t, db, 1)
	atAssertTenantVisible(t, db, 2, "keep", 8, func(i int) []byte { return atSeedValue("b", 2, i) })

	recs := m.JournalRecords()
	require.Len(t, recs, 1)
	require.Equal(t, rec.Seq, recs[0].Seq)

	// Package-level convenience on the same DB.
	require.NoError(t, tenantclear.ClearTenant(db, 2))
	atAssertTenantEmpty(t, db, 2)

	require.NoError(t, m.Close())

	// Reopen: journal recovery replays the Manager-recorded clear (seq 1,
	// tenant 1). The package-level clear of tenant 2 used the core API directly
	// and is durable through Badger's own transaction log.
	m2, err := tenantclear.Open(root, tenantclear.Config{Logf: t.Logf})
	require.NoError(t, err)
	defer m2.Close()
	atAssertTenantEmpty(t, m2.DB(), 1)
	atAssertTenantEmpty(t, m2.DB(), 2)
	require.Len(t, m2.JournalRecords(), 1)
	require.Equal(t, uint64(1), m2.JournalRecords()[0].Tenant)
}
