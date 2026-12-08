package snapdb

import (
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

const (
	stableKeys   = 8192
	hotKeys      = 32
	overwrites   = 16384
	valueSize    = 4 * 1024
	diskBudget   = 8 << 20 // 8 MiB
	compactLevel = 4
)

func incompressibleValue() []byte {
	b := make([]byte, valueSize)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return b
}

// dirSize sums the actual allocated disk blocks (st_blocks * 512) of every
// regular file in dir, matching the requirement's "actual disk blocks".
func dirSize(t *testing.T, dir string) int64 {
	t.Helper()
	var total int64
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		sys, ok := info.Sys().(*sysStat_t)
		if !ok {
			// Fallback to logical size when block stats are unavailable.
			total += info.Size()
			return nil
		}
		total += blockBytes(sys)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return total
}

// runDiskWorkload builds the representative directory against cfg and returns
// the on-disk size after stopping writes, flattening and a clean close.
func runDiskWorkload(t *testing.T, dir string, withSnapshots bool, cfg Config) int64 {
	t.Helper()
	db, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}

	// 8192 stable keys plus 32 hot keys of incompressible 4 KiB values.
	for i := 0; i < stableKeys; i++ {
		if err := db.Update(func(txn *Txn) error {
			return txn.Set([]byte(fmt.Sprintf("stable/%05d", i)), incompressibleValue())
		}); err != nil {
			t.Fatal(err)
		}
	}
	hotVals := make([][]byte, hotKeys)
	for i := range hotVals {
		hotVals[i] = incompressibleValue()
		if err := db.Update(func(txn *Txn) error {
			return txn.Set([]byte(fmt.Sprintf("hot/%02d", i)), hotVals[i])
		}); err != nil {
			t.Fatal(err)
		}
	}

	if withSnapshots {
		// Snapshot before overwrites start.
		if _, err := db.CreateSnapshot("before"); err != nil {
			t.Fatal(err)
		}
	}

	midpoint := overwrites / 2
	for n := 0; n < overwrites; n++ {
		h := n % hotKeys
		// Each overwrite gets a fresh incompressible value.
		if err := db.Update(func(txn *Txn) error {
			return txn.Set([]byte(fmt.Sprintf("hot/%02d", h)), incompressibleValue())
		}); err != nil {
			t.Fatal(err)
		}
		if withSnapshots && n == midpoint-1 {
			// Second snapshot halfway through the overwrite history.
			if _, err := db.CreateSnapshot("midway"); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Stop writes, let everything flush, run a full-range flatten, close.
	if err := db.Badger().Sync(); err != nil {
		t.Fatal(err)
	}
	if err := db.Badger().Flatten(compactLevel); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return dirSize(t, dir)
}

// TestSnapshotDiskOverheadBudget mirrors the acceptance workload: with values
// inlined and compression disabled, two long-lived snapshots may add at most
// 8 MiB of actual disk blocks over an identical snapshot-free database.
func TestSnapshotDiskOverheadBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("disk budget test is long-running")
	}
	cfg := Config{
		SyncWrites:     boolPtr(false), // exercise steady-state compaction, not fsync cost
		ValueThreshold: 1 << 20,
		Compression:    0, // disabled
	}

	dirWith := t.TempDir()
	dirWithout := t.TempDir()

	sizeWith := runDiskWorkload(t, dirWith, true, cfg)
	sizeWithout := runDiskWorkload(t, dirWithout, false, cfg)

	overhead := sizeWith - sizeWithout
	t.Logf("disk blocks: with=%d without=%d overhead=%d budget=%d",
		sizeWith, sizeWithout, overhead, diskBudget)
	if overhead > diskBudget {
		t.Fatalf("snapshot overhead %d bytes exceeds budget %d bytes", overhead, diskBudget)
	}
	if overhead < 0 {
		// Allow harmless layout variance; only the upper bound is required.
		t.Logf("overhead negative (%d); layout variance only", overhead)
	}
}

// TestSnapshotValuesAfterReopen verifies the two acceptance snapshots still
// return correct historical values after the full compaction and reopen.
func TestSnapshotValuesAfterReopen(t *testing.T) {
	if testing.Short() {
		t.Skip("disk budget test is long-running")
	}
	dir := t.TempDir()
	cfg := Config{SyncWrites: boolPtr(false), ValueThreshold: 1 << 20}

	db, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	// Smaller, deterministic version of the workload for value correctness.
	beforeVals := map[string][]byte{}
	for i := 0; i < 64; i++ {
		k := fmt.Sprintf("k/%02d", i)
		v := incompressibleValue()
		beforeVals[k] = v
		if err := db.Update(func(txn *Txn) error { return txn.Set([]byte(k), v) }); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.CreateSnapshot("before"); err != nil {
		t.Fatal(err)
	}
	midVals := map[string][]byte{}
	for i := 0; i < 64; i++ {
		k := fmt.Sprintf("k/%02d", i)
		v := incompressibleValue()
		midVals[k] = v
		if err := db.Update(func(txn *Txn) error { return txn.Set([]byte(k), v) }); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.CreateSnapshot("midway"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 128; i++ {
		k := fmt.Sprintf("k/%02d", i%64)
		if err := db.Update(func(txn *Txn) error { return txn.Set([]byte(k), incompressibleValue()) }); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Badger().Flatten(compactLevel); err != nil {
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

	check := func(name string, want map[string][]byte) {
		v, err := db2.OpenSnapshot(name)
		if err != nil {
			t.Fatal(err)
		}
		defer v.Discard()
		for k, wv := range want {
			got, err := v.Get([]byte(k))
			if err != nil {
				t.Fatalf("%s %s: %v", name, k, err)
			}
			if string(got) != string(wv) {
				t.Fatalf("%s %s value mismatch", name, k)
			}
		}
	}
	check("before", beforeVals)
	check("midway", midVals)
}
