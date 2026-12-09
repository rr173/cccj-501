package crossbanktest_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/crossbank"
)

// TestXBTornJournalTail simulates a process exit with a half-written frame at
// the WAL tail. Reopening must repair (truncate) the tail, keep every complete
// transfer intact, and leave no trace of the half-written transfer.
func TestXBTornJournalTail(t *testing.T) {
	root := t.TempDir()
	e, err := crossbank.Open(root, crossbank.Config{Logf: t.Logf})
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	if err := e.SetBalance(crossbank.SideA, []byte("alice"), 1000); err != nil {
		t.Fatal(err)
	}
	if err := e.SetBalance(crossbank.SideB, []byte("bob"), 0); err != nil {
		t.Fatal(err)
	}
	for _, amt := range []int64{10, 20, 30} {
		if _, err := e.Transfer("alice", "bob", amt); err != nil {
			t.Fatalf("transfer %d: %v", amt, err)
		}
	}
	if err := e.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	walPath := filepath.Join(root, "journal", "crossbank.wal")
	st, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	goodSize := st.Size()

	// Append a partial frame: valid magic + declared length 100, but only
	// three payload bytes and no CRC. This is the "half write at WAL tail".
	torn := []byte{'C', 'B', 'J', '1', 0, 0, 0, 100, 'x', 'y', 'z'}
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(torn); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: recovery must truncate the torn frame and replay the three good.
	e2, err := crossbank.Open(root, crossbank.Config{Logf: t.Logf})
	if err != nil {
		t.Fatalf("reopen after torn tail: %v", err)
	}
	defer e2.Close()

	xbAssertBalance(t, e2, crossbank.SideA, "alice", 940) // 1000-10-20-30
	xbAssertBalance(t, e2, crossbank.SideB, "bob", 60)    // 10+20+30

	st2, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if st2.Size() != goodSize {
		t.Fatalf("wal not repaired: size=%d want %d (torn tail not truncated)", st2.Size(), goodSize)
	}
	if recs := e2.JournalRecords(); len(recs) != 3 {
		t.Fatalf("journal records after repair = %d want 3: %+v", len(recs), recs)
	}

	// New transfers append after the repaired end and survive another reopen.
	if _, err := e2.Transfer("alice", "bob", 5); err != nil {
		t.Fatalf("transfer after repair: %v", err)
	}
	xbAssertBalance(t, e2, crossbank.SideA, "alice", 935)
	xbAssertBalance(t, e2, crossbank.SideB, "bob", 65)
	if err := e2.Close(); err != nil {
		t.Fatal(err)
	}
	e3, err := crossbank.Open(root, crossbank.Config{})
	if err != nil {
		t.Fatalf("third open: %v", err)
	}
	defer e3.Close()
	xbAssertBalance(t, e3, crossbank.SideA, "alice", 935)
	xbAssertBalance(t, e3, crossbank.SideB, "bob", 65)
	if recs := e3.JournalRecords(); len(recs) != 4 {
		t.Fatalf("records after final reopen = %d want 4", len(recs))
	}
}

// TestXBRedoPartialApply verifies recovery completes a transfer whose journal
// record is durable but whose credit side never committed (simulated commit
// failure / kill between the two side applies). Re-running recovery is
// idempotent.
func TestXBRedoPartialApply(t *testing.T) {
	root := t.TempDir()
	dbA := xbOpenBadger(t, filepath.Join(root, "bank-a"))
	dbB := xbOpenBadger(t, filepath.Join(root, "bank-b"))
	jdir := filepath.Join(root, "journal")

	var failCredit atomic.Bool
	injected := errors.New("injected credit disk failure")
	hook := func(side crossbank.Side, key []byte, commit func() error) error {
		if side == crossbank.SideB && failCredit.CompareAndSwap(false, true) {
			// Simulate the credit commit failing before it reaches disk: do
			// not call commit; the transaction is discarded by the engine.
			return injected
		}
		return commit()
	}
	e, err := crossbank.New(dbA, dbB, crossbank.Config{
		JournalDir:   jdir,
		AroundCommit: hook,
		Logf:         t.Logf,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.SetBalance(crossbank.SideA, []byte("alice"), 100); err != nil {
		t.Fatal(err)
	}
	if err := e.SetBalance(crossbank.SideB, []byte("bob"), 0); err != nil {
		t.Fatal(err)
	}

	_, err = e.Transfer("alice", "bob", 30)
	if err == nil || !strings.Contains(err.Error(), "injected credit disk failure") {
		t.Fatalf("expected injected credit failure, got %v", err)
	}
	// Debit side committed; credit side did not.
	xbAssertBalance(t, e, crossbank.SideA, "alice", 70)
	xbAssertBalance(t, e, crossbank.SideB, "bob", 0)

	recs := e.JournalRecords()
	if len(recs) != 1 {
		t.Fatalf("journal records = %d want 1", len(recs))
	}
	id := recs[0].ID
	if ma, err := e.HasMarker(id, crossbank.SideA); err != nil || !ma {
		t.Fatalf("debit marker = %v %v, want true", ma, err)
	}
	if mb, err := e.HasMarker(id, crossbank.SideB); err != nil || mb {
		t.Fatalf("credit marker = %v %v, want false", mb, err)
	}
	if err := e.Close(); err != nil { // closes journal only; DB handles stay open
		t.Fatal(err)
	}

	// Reopen the engine over the same two DB handles: recovery must redo the
	// missing credit exactly once.
	e2, err := crossbank.New(dbA, dbB, crossbank.Config{JournalDir: jdir, Logf: t.Logf})
	if err != nil {
		t.Fatalf("recovery open: %v", err)
	}
	xbAssertBalance(t, e2, crossbank.SideA, "alice", 70)
	xbAssertBalance(t, e2, crossbank.SideB, "bob", 30)
	if mb, err := e2.HasMarker(id, crossbank.SideB); err != nil || !mb {
		t.Fatalf("credit marker after recovery = %v %v", mb, err)
	}
	if ma, _ := e2.HasMarker(id, crossbank.SideA); !ma {
		t.Fatal("debit marker lost")
	}
	if err := e2.Close(); err != nil {
		t.Fatal(err)
	}

	// Another reopen must not double-apply.
	e3, err := crossbank.New(dbA, dbB, crossbank.Config{JournalDir: jdir})
	if err != nil {
		t.Fatal(err)
	}
	defer e3.Close()
	xbAssertBalance(t, e3, crossbank.SideA, "alice", 70)
	xbAssertBalance(t, e3, crossbank.SideB, "bob", 30)

	// Total is conserved across the partial failure and recovery.
	total := xbMustBalance(t, e3, crossbank.SideA, "alice") + xbMustBalance(t, e3, crossbank.SideB, "bob")
	if total != 100 {
		t.Fatalf("total = %d want 100", total)
	}
}

// TestXBOpenLayoutPersistsAcrossRestart exercises the directory-based opener
// and a clean restart with no fault injection.
func TestXBOpenLayoutPersistsAcrossRestart(t *testing.T) {
	root := t.TempDir()
	e, err := crossbank.Open(root, crossbank.Config{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := e.SetBalance(crossbank.SideA, []byte(fmt.Sprintf("a%d", i)), 100); err != nil {
			t.Fatal(err)
		}
		if err := e.SetBalance(crossbank.SideB, []byte(fmt.Sprintf("b%d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 5; i++ {
		if _, err := e.Transfer(fmt.Sprintf("a%d", i), fmt.Sprintf("b%d", i), int64(i+1)); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e2, err := crossbank.Open(root, crossbank.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	var moved int64
	for i := 0; i < 5; i++ {
		want := int64(i + 1)
		xbAssertBalance(t, e2, crossbank.SideA, fmt.Sprintf("a%d", i), 100-want)
		xbAssertBalance(t, e2, crossbank.SideB, fmt.Sprintf("b%d", i), want)
		moved += want
	}
	if moved != 15 {
		t.Fatalf("moved sum = %d want 15", moved)
	}
	if len(e2.JournalRecords()) != 5 {
		t.Fatalf("journal records = %d want 5", len(e2.JournalRecords()))
	}
}

// Compile-time guard that badger is used by this test file's helpers.
var _ = badger.ErrKeyNotFound
