package snapdb

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"

	"github.com/dgraph-io/badger/v4"
)

func testConfig() Config {
	return Config{SyncWrites: boolPtr(true), ValueThreshold: 1 << 20}
}

func openTestDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(t.TempDir(), testConfig())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func setKV(t *testing.T, db *DB, k, v string) {
	t.Helper()
	if err := db.Update(func(txn *Txn) error { return txn.Set([]byte(k), []byte(v)) }); err != nil {
		t.Fatalf("set %s: %v", k, err)
	}
}

func getView(t *testing.T, v *View, k string) (string, bool) {
	t.Helper()
	val, err := v.Get([]byte(k))
	if errors.Is(err, ErrKeyNotFound) {
		return "", false
	}
	if err != nil {
		t.Fatalf("view get %s: %v", k, err)
	}
	return string(val), true
}

func TestSnapshotPointReadsAndIsolation(t *testing.T) {
	db := openTestDB(t)
	setKV(t, db, "a", "v1")
	setKV(t, db, "b", "v1")

	if _, err := db.CreateSnapshot("s1"); err != nil {
		t.Fatal(err)
	}
	// Same name must be rejected.
	if _, err := db.CreateSnapshot("s1"); !errors.Is(err, ErrSnapshotExists) {
		t.Fatalf("expected ErrSnapshotExists, got %v", err)
	}

	view, err := db.OpenSnapshot("s1")
	if err != nil {
		t.Fatal(err)
	}
	defer view.Discard()

	setKV(t, db, "a", "v2")
	if err := db.Update(func(txn *Txn) error { return txn.Delete([]byte("b")) }); err != nil {
		t.Fatal(err)
	}
	setKV(t, db, "c", "v1")

	if v, ok := getView(t, view, "a"); !ok || v != "v1" {
		t.Fatalf("a: got (%q,%v), want v1", v, ok)
	}
	if v, ok := getView(t, view, "b"); !ok || v != "v1" {
		t.Fatalf("b: got (%q,%v), want v1", v, ok)
	}
	if _, ok := getView(t, view, "c"); ok {
		t.Fatal("c must be absent from snapshot")
	}

	// Reopening under the same name yields the same history.
	view2, err := db.OpenSnapshot("s1")
	if err != nil {
		t.Fatal(err)
	}
	defer view2.Discard()
	if v, ok := getView(t, view2, "a"); !ok || v != "v1" {
		t.Fatalf("reopen a: got (%q,%v)", v, ok)
	}

	// Current DB sees the new state.
	if err := db.View(func(txn *Txn) error {
		v, err := txn.Get([]byte("a"))
		if err != nil || string(v) != "v2" {
			t.Fatalf("live a: %q %v", v, err)
		}
		if _, err := txn.Get([]byte("b")); !errors.Is(err, ErrKeyNotFound) {
			t.Fatalf("live b should be deleted, got %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotPrefixIteration(t *testing.T) {
	db := openTestDB(t)
	keys := []string{"p/1", "p/2", "q/1"}
	for i, k := range keys {
		setKV(t, db, k, fmt.Sprintf("v%d", i))
	}
	if _, err := db.CreateSnapshot("snap"); err != nil {
		t.Fatal(err)
	}
	// Mutate after snapshot: overwrite p/1, delete p/2, add p/3.
	setKV(t, db, "p/1", "new")
	if err := db.Update(func(txn *Txn) error { return txn.Delete([]byte("p/2")) }); err != nil {
		t.Fatal(err)
	}
	setKV(t, db, "p/3", "x")
	setKV(t, db, "p2", "y") // same prefix "p" boundary check

	v, err := db.OpenSnapshot("snap")
	if err != nil {
		t.Fatal(err)
	}
	defer v.Discard()

	collect := func(prefix string) []string {
		it := v.NewIterator(IteratorConfig{Prefix: []byte(prefix)})
		defer it.Close()
		var got []string
		for ; it.Valid(); it.Next() {
			got = append(got, string(it.Key())+"="+string(it.Value()))
		}
		return got
	}

	got := collect("p/")
	want := []string{"p/1=v0", "p/2=v1"}
	if !sort.StringsAreSorted(got) || !equalStrings(got, want) {
		t.Fatalf("prefix p/: got %v want %v", got, want)
	}
	got = collect("")
	wantAll := []string{"p/1=v0", "p/2=v1", "q/1=v2"}
	if !equalStrings(got, wantAll) {
		t.Fatalf("full scan: got %v want %v", got, wantAll)
	}

	// Reverse iteration.
	it := v.NewIterator(IteratorConfig{Prefix: []byte("p/"), Reverse: true})
	defer it.Close()
	var rev []string
	for ; it.Valid(); it.Next() {
		rev = append(rev, string(it.Key()))
	}
	wantRev := []string{"p/2", "p/1"}
	if !equalStrings(rev, wantRev) {
		t.Fatalf("reverse: got %v want %v", rev, wantRev)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestDeleteAndRecreateSnapshot(t *testing.T) {
	db := openTestDB(t)
	setKV(t, db, "k", "old")
	if _, err := db.CreateSnapshot("s"); err != nil {
		t.Fatal(err)
	}
	setKV(t, db, "k", "new")

	view, err := db.OpenSnapshot("s")
	if err != nil {
		t.Fatal(err)
	}
	// Delete the name while the view is open.
	if err := db.DeleteSnapshot("s"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.OpenSnapshot("s"); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("expected not found after delete, got %v", err)
	}
	// The open view still completes.
	if val, ok := getView(t, view, "k"); !ok || val != "old" {
		t.Fatalf("open view after delete: %q %v", val, ok)
	}
	view.Discard()

	// The name can be reused and now captures current state.
	if _, err := db.CreateSnapshot("s"); err != nil {
		t.Fatalf("recreate: %v", err)
	}
	v2, err := db.OpenSnapshot("s")
	if err != nil {
		t.Fatal(err)
	}
	defer v2.Discard()
	if val, ok := getView(t, v2, "k"); !ok || val != "new" {
		t.Fatalf("recreated snapshot: %q %v", val, ok)
	}

	// Deleting a missing name errors.
	if err := db.DeleteSnapshot("s"); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteSnapshot("s"); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("double delete: %v", err)
	}
}

func TestMultipleSnapshotsCoexist(t *testing.T) {
	db := openTestDB(t)
	setKV(t, db, "k", "v0")
	if _, err := db.CreateSnapshot("early"); err != nil {
		t.Fatal(err)
	}
	setKV(t, db, "k", "v1")
	setKV(t, db, "other", "o1")
	if _, err := db.CreateSnapshot("mid"); err != nil {
		t.Fatal(err)
	}
	setKV(t, db, "k", "v2")
	if err := db.Update(func(txn *Txn) error { return txn.Delete([]byte("other")) }); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateSnapshot("late"); err != nil {
		t.Fatal(err)
	}

	infos, err := db.ListSnapshots()
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) != 3 || infos[0].Name != "early" || infos[1].Name != "late" || infos[2].Name != "mid" {
		t.Fatalf("list: %+v", infos)
	}

	expect := map[string]map[string]string{
		"early": {"k": "v0"},
		"mid":   {"k": "v1", "other": "o1"},
		"late":  {"k": "v2"},
	}
	for name, want := range expect {
		v, err := db.OpenSnapshot(name)
		if err != nil {
			t.Fatal(err)
		}
		it := v.NewIterator(IteratorConfig{})
		got := map[string]string{}
		for ; it.Valid(); it.Next() {
			got[string(it.Key())] = string(it.Value())
		}
		it.Close()
		v.Discard()
		if len(got) != len(want) {
			t.Fatalf("%s: got %v want %v", name, got, want)
		}
		for k, val := range want {
			if got[k] != val {
				t.Fatalf("%s key %s: got %q want %q", name, k, got[k], val)
			}
		}
	}
}

func TestRenameSnapshot(t *testing.T) {
	db := openTestDB(t)
	setKV(t, db, "k", "v")
	if _, err := db.CreateSnapshot("a"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateSnapshot("b"); err != nil {
		t.Fatal(err)
	}
	if err := db.RenameSnapshot("a", "b"); !errors.Is(err, ErrSnapshotExists) {
		t.Fatalf("rename collision: %v", err)
	}
	if err := db.RenameSnapshot("missing", "c"); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("rename missing: %v", err)
	}
	if err := db.RenameSnapshot("a", "c"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.OpenSnapshot("a"); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("old name still opens: %v", err)
	}
	v, err := db.OpenSnapshot("c")
	if err != nil {
		t.Fatal(err)
	}
	defer v.Discard()
	if val, ok := getView(t, v, "k"); !ok || val != "v" {
		t.Fatalf("renamed view: %q %v", val, ok)
	}
}

func TestSnapshotPersistsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig()
	db, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(txn *Txn) error {
		if err := txn.Set([]byte("keep"), []byte("1")); err != nil {
			return err
		}
		return txn.Set([]byte("gone"), []byte("2"))
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateSnapshot("s"); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(txn *Txn) error {
		if err := txn.Set([]byte("keep"), []byte("11")); err != nil {
			return err
		}
		return txn.Delete([]byte("gone"))
	}); err != nil {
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
	infos, err := db2.ListSnapshots()
	if err != nil || len(infos) != 1 || infos[0].Name != "s" {
		t.Fatalf("list after reopen: %+v %v", infos, err)
	}
	v, err := db2.OpenSnapshot("s")
	if err != nil {
		t.Fatal(err)
	}
	defer v.Discard()
	if val, ok := getView(t, v, "keep"); !ok || val != "1" {
		t.Fatalf("keep: %q %v", val, ok)
	}
	if val, ok := getView(t, v, "gone"); !ok || val != "2" {
		t.Fatalf("gone: %q %v", val, ok)
	}
}

// TestConcurrentTxnAtomicity proves one transaction's changes never split
// across the snapshot boundary.
func TestConcurrentTxnAtomicity(t *testing.T) {
	db := openTestDB(t)
	for i := 0; i < 200; i++ {
		setKV(t, db, fmt.Sprintf("base/%d", i), "0")
	}

	const rounds = 60
	var wg sync.WaitGroup
	stop := make(chan struct{})
	// Writers each replace the whole logical batch inside one transaction.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for r := 0; r < rounds; r++ {
			v := []byte(fmt.Sprintf("r%d", r))
			err := db.Update(func(txn *Txn) error {
				for i := 0; i < 50; i++ {
					if err := txn.Set([]byte(fmt.Sprintf("base/%d", i)), v); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Errorf("write round %d: %v", r, err)
				return
			}
		}
		close(stop)
	}()

	var snapWg sync.WaitGroup
	snapWg.Add(1)
	go func() {
		defer snapWg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			name := fmt.Sprintf("s%d", i)
			ts, err := db.CreateSnapshot(name)
			if err != nil {
				if errors.Is(err, ErrSnapshotExists) {
					continue
				}
				t.Errorf("snapshot: %v", err)
				return
			}
			_ = ts
		}
	}()
	wg.Wait()
	snapWg.Wait()

	infos, err := db.ListSnapshots()
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) == 0 {
		t.Fatal("no snapshots created")
	}
	for _, info := range infos {
		v, err := db.OpenSnapshot(info.Name)
		if err != nil {
			t.Fatalf("open %s: %v", info.Name, err)
		}
		// All 50 batch keys must share one revision (or all be the initial 0).
		seen := map[string]bool{}
		for i := 0; i < 50; i++ {
			val, err := v.Get([]byte(fmt.Sprintf("base/%d", i)))
			if err != nil {
				t.Fatalf("%s get: %v", info.Name, err)
			}
			seen[string(val)] = true
		}
		if len(seen) != 1 {
			t.Fatalf("snapshot %s split transaction: %v", info.Name, seen)
		}
		v.Discard()
	}
}

func TestReservedKeyRejected(t *testing.T) {
	db := openTestDB(t)
	err := db.Update(func(txn *Txn) error { return txn.Set(metaPrefix, []byte("x")) })
	if !errors.Is(err, ErrReservedKey) {
		t.Fatalf("got %v", err)
	}
}

func TestSanityBytesPrefix(t *testing.T) {
	// Guard the namespace assumptions the merge logic relies on.
	if !bytes.HasPrefix(dataKey(7, []byte("k")), dataPrefix) {
		t.Fatal("data key prefix")
	}
	id, uk, ok := splitDataKey(dataKey(42, []byte("user/key")))
	if !ok || id != 42 || string(uk) != "user/key" {
		t.Fatalf("split: %d %q %v", id, uk, ok)
	}
	_ = badger.ErrKeyNotFound
}
