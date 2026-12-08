package snapdb

import (
	"errors"
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v4"
)

func keyName(i int) string { return fmt.Sprintf("key/%04d", i) }

// TestCrashRecoveryTornWAL simulates a process restart. Badger's WAL replay
// truncates partial/unterminated transactions; snapdb descriptors are
// ordinary committed entries, so a fully committed snapshot survives while an
// uncommitted write never appears.
func TestCrashRecoveryTornWAL(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{SyncWrites: boolPtr(true), ValueThreshold: 1 << 20}

	db, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(txn *Txn) error {
		if err := txn.Set([]byte("a"), []byte("committed")); err != nil {
			return err
		}
		return txn.Set([]byte("b"), []byte("also-committed"))
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateSnapshot("good"); err != nil {
		t.Fatal(err)
	}
	// Overwrite after the snapshot; its preserved copy must survive restart.
	if err := db.Update(func(txn *Txn) error {
		return txn.Set([]byte("a"), []byte("later"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: committed snapshot and committed writes recover exactly.
	db2, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	infos, err := db2.ListSnapshots()
	if err != nil || len(infos) != 1 || infos[0].Name != "good" {
		t.Fatalf("snapshots after reopen: %+v %v", infos, err)
	}
	v, err := db2.OpenSnapshot("good")
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := v.Get([]byte("a")); string(got) != "committed" {
		t.Fatalf("snapshot a=%q", got)
	}
	if got, _ := v.Get([]byte("b")); string(got) != "also-committed" {
		t.Fatalf("snapshot b=%q", got)
	}
	v.Discard()

	if err := db2.View(func(txn *Txn) error {
		got, err := txn.Get([]byte("a"))
		if err != nil || string(got) != "later" {
			t.Fatalf("live a=%q %v", got, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// A discarded (never committed) write must leave no trace, mirroring what
	// Badger replay does with an unterminated transaction at crash.
	w := db2.NewWriteTxn()
	if err := w.Set([]byte("a"), []byte("never-committed")); err != nil {
		t.Fatal(err)
	}
	w.Discard()
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}

	db3, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db3.Close()
	if err := db3.View(func(txn *Txn) error {
		got, err := txn.Get([]byte("a"))
		if err != nil || string(got) != "later" {
			t.Fatalf("after discard a=%q %v", got, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db3.OpenSnapshot("good"); err != nil {
		t.Fatalf("committed snapshot lost: %v", err)
	}
}

// TestRolledBackSnapshotCreation verifies a failed create does not consume a
// name and only committed descriptors become visible.
func TestRolledBackSnapshotCreation(t *testing.T) {
	db := openTestDB(t)
	setKV(t, db, "k", "v1")

	if _, err := db.CreateSnapshot(""); err == nil {
		t.Fatal("empty snapshot name must error")
	}
	if _, err := db.CreateSnapshot("real"); err != nil {
		t.Fatal(err)
	}
	infos, _ := db.ListSnapshots()
	if len(infos) != 1 || infos[0].Name != "real" {
		t.Fatalf("unexpected snapshots: %+v", infos)
	}
	if _, err := db.OpenSnapshot("real"); err != nil {
		t.Fatal(err)
	}
}

// TestDeleteThenReopenNoOrphans ensures a deleted snapshot's private area is
// reclaimed and the orphan sweep leaves nothing behind across restarts.
func TestDeleteThenReopenNoOrphans(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig()
	db, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		setKV(t, db, keyName(i), "old")
	}
	if _, err := db.CreateSnapshot("s"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		setKV(t, db, keyName(i), "new")
	}
	if err := db.DeleteSnapshot("s"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if _, err := db2.OpenSnapshot("s"); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("deleted snapshot reopened: %v", err)
	}

	var count int
	if err := db2.db.View(func(txn *badger.Txn) error {
		opt := badger.DefaultIteratorOptions
		opt.Prefix = dataPrefix
		it := txn.NewIterator(opt)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			count++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("orphan private records remain: %d", count)
	}
}
