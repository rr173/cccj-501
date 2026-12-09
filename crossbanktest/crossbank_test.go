package crossbanktest_test

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/crossbank"
)

// ---------------------------------------------------------------------------
// Test helpers (all identifiers prefixed xb to avoid collisions with any
// externally dropped test files in the same package directory).
// ---------------------------------------------------------------------------

func xbBadgerOpts(dir string) badger.Options {
	return badger.DefaultOptions(dir).
		WithSyncWrites(true).
		WithLoggingLevel(badger.ERROR)
}

func xbOpenBadger(t *testing.T, dir string) *badger.DB {
	t.Helper()
	db, err := badger.Open(xbBadgerOpts(dir))
	if err != nil {
		t.Fatalf("open badger %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// xbNewPair opens two Badger DBs under root/<a,b> and an engine with a
// journal under root/journal, returning the engine and both handles.
func xbNewPair(t *testing.T, root string, cfg crossbank.Config) (*crossbank.Engine, *badger.DB, *badger.DB) {
	t.Helper()
	dbA := xbOpenBadger(t, filepath.Join(root, "bank-a"))
	dbB := xbOpenBadger(t, filepath.Join(root, "bank-b"))
	if cfg.JournalDir == "" && cfg.JournalPath == "" {
		cfg.JournalDir = filepath.Join(root, "journal")
	}
	e, err := crossbank.New(dbA, dbB, cfg)
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	t.Cleanup(func() { _ = e.Close() })
	return e, dbA, dbB
}

func xbMustBalance(t *testing.T, e *crossbank.Engine, side crossbank.Side, key string) int64 {
	t.Helper()
	b, err := e.Balance(side, []byte(key))
	if err != nil {
		t.Fatalf("balance %s/%q: %v", side, key, err)
	}
	return b
}

func xbAssertBalance(t *testing.T, e *crossbank.Engine, side crossbank.Side, key string, want int64) {
	t.Helper()
	if got := xbMustBalance(t, e, side, key); got != want {
		t.Fatalf("balance %s/%q = %d, want %d", side, key, got, want)
	}
}

func xbTotal(t *testing.T, e *crossbank.Engine, accounts ...crossbank.Account) int64 {
	t.Helper()
	var total int64
	for _, a := range accounts {
		b, err := e.Balance(a.Side, a.Key)
		if err != nil {
			t.Fatalf("total read %v: %v", a, err)
		}
		total += b
	}
	return total
}

// ---------------------------------------------------------------------------
// Basic happy path and receipt
// ---------------------------------------------------------------------------

func TestXBTransferHappyPath(t *testing.T) {
	root := t.TempDir()
	e, _, _ := xbNewPair(t, root, crossbank.Config{})

	if err := e.SetBalance(crossbank.SideA, []byte("alice"), 100); err != nil {
		t.Fatal(err)
	}
	if err := e.SetBalance(crossbank.SideB, []byte("bob"), 0); err != nil {
		t.Fatal(err)
	}

	rec, err := e.Transfer("alice", "bob", 30)
	if err != nil {
		t.Fatalf("transfer: %v", err)
	}
	if rec.ID == 0 || rec.Amount != 30 {
		t.Fatalf("bad receipt: %+v", rec)
	}
	if rec.FromBalance != 70 || rec.ToBalance != 30 {
		t.Fatalf("receipt balances = %d/%d, want 70/30", rec.FromBalance, rec.ToBalance)
	}
	xbAssertBalance(t, e, crossbank.SideA, "alice", 70)
	xbAssertBalance(t, e, crossbank.SideB, "bob", 30)

	// A second transfer gets a fresh monotonic ID.
	rec2, err := e.TransferBytes([]byte("alice"), []byte("bob"), 5)
	if err != nil {
		t.Fatal(err)
	}
	if rec2.ID <= rec.ID {
		t.Fatalf("IDs not monotonic: %d then %d", rec.ID, rec2.ID)
	}
	xbAssertBalance(t, e, crossbank.SideA, "alice", 65)
	xbAssertBalance(t, e, crossbank.SideB, "bob", 35)

	// Reverse routing B→A works through the explicit request API.
	if err := e.SetBalance(crossbank.SideB, []byte("carol"), 50); err != nil {
		t.Fatal(err)
	}
	if err := e.SetBalance(crossbank.SideA, []byte("dave"), 0); err != nil {
		t.Fatal(err)
	}
	rec3, err := e.TransferAccounts(crossbank.B("carol"), crossbank.A("dave"), 20)
	if err != nil {
		t.Fatalf("reverse transfer: %v", err)
	}
	if rec3.From.Side != crossbank.SideB || rec3.To.Side != crossbank.SideA {
		t.Fatalf("routing wrong: %+v", rec3)
	}
	xbAssertBalance(t, e, crossbank.SideB, "carol", 30)
	xbAssertBalance(t, e, crossbank.SideA, "dave", 20)
}

// ---------------------------------------------------------------------------
// Rejection matrix: every rejection leaves both sides untouched.
// ---------------------------------------------------------------------------

func TestXBTransferRejectionsAtomic(t *testing.T) {
	root := t.TempDir()
	e, _, dbB := xbNewPair(t, root, crossbank.Config{})

	mustSet := func(side crossbank.Side, key string, bal int64) {
		t.Helper()
		if err := e.SetBalance(side, []byte(key), bal); err != nil {
			t.Fatal(err)
		}
	}
	mustSet(crossbank.SideA, "rich", 100)
	mustSet(crossbank.SideB, "poor", 0)
	mustSet(crossbank.SideB, "maxed", 1<<63-1) // math.MaxInt64

	beforeA := xbMustBalance(t, e, crossbank.SideA, "rich")
	beforeBPoor := xbMustBalance(t, e, crossbank.SideB, "poor")
	beforeBMax := xbMustBalance(t, e, crossbank.SideB, "maxed")

	cases := []struct {
		name   string
		req    crossbank.TransferRequest
		target error
	}{
		{"zero amount", crossbank.TransferRequest{From: crossbank.A("rich"), To: crossbank.B("poor"), Amount: 0}, crossbank.ErrInvalidAmount},
		{"negative amount", crossbank.TransferRequest{From: crossbank.A("rich"), To: crossbank.B("poor"), Amount: -7}, crossbank.ErrInvalidAmount},
		{"missing source", crossbank.TransferRequest{From: crossbank.A("ghost"), To: crossbank.B("poor"), Amount: 1}, crossbank.ErrAccountNotFound},
		{"missing destination", crossbank.TransferRequest{From: crossbank.A("rich"), To: crossbank.B("ghost"), Amount: 1}, crossbank.ErrAccountNotFound},
		{"insufficient", crossbank.TransferRequest{From: crossbank.A("rich"), To: crossbank.B("poor"), Amount: 101}, crossbank.ErrInsufficientFunds},
		{"insufficient exact+1", crossbank.TransferRequest{From: crossbank.A("rich"), To: crossbank.B("poor"), Amount: 100 + 1}, crossbank.ErrInsufficientFunds},
		{"credit overflow", crossbank.TransferRequest{From: crossbank.A("rich"), To: crossbank.B("maxed"), Amount: 1}, crossbank.ErrOverflow},
		{"empty from key", crossbank.TransferRequest{From: crossbank.Account{Side: crossbank.SideA, Key: nil}, To: crossbank.B("poor"), Amount: 1}, crossbank.ErrEmptyAccount},
		{"reserved key", crossbank.TransferRequest{From: crossbank.A("\x00evil"), To: crossbank.B("poor"), Amount: 1}, crossbank.ErrReservedAccount},
		{"same side", crossbank.TransferRequest{From: crossbank.A("rich"), To: crossbank.A("other"), Amount: 1}, crossbank.ErrSameSide},
		{"bad side", crossbank.TransferRequest{From: crossbank.Account{Side: 9, Key: []byte("x")}, To: crossbank.B("poor"), Amount: 1}, crossbank.ErrInvalidSide},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := e.TransferRequest(tc.req)
			if !errors.Is(err, tc.target) {
				t.Fatalf("err = %v, want errors.Is %v", err, tc.target)
			}
			// No balance may move on either side.
			if got := xbMustBalance(t, e, crossbank.SideA, "rich"); got != beforeA {
				t.Fatalf("rich changed: %d -> %d", beforeA, got)
			}
			if got := xbMustBalance(t, e, crossbank.SideB, "poor"); got != beforeBPoor {
				t.Fatalf("poor changed: %d -> %d", beforeBPoor, got)
			}
			if got := xbMustBalance(t, e, crossbank.SideB, "maxed"); got != beforeBMax {
				t.Fatalf("maxed changed: %d -> %d", beforeBMax, got)
			}
		})
	}

	// Exactly-at-limit transfers are valid: debit exactly the balance and
	// credit up to MaxInt64 without overflow.
	if _, err := e.Transfer("rich", "poor", 100); err != nil {
		t.Fatalf("exact debit should succeed: %v", err)
	}
	xbAssertBalance(t, e, crossbank.SideA, "rich", 0)
	xbAssertBalance(t, e, crossbank.SideB, "poor", 100)

	// Credit that lands exactly on MaxInt64 is allowed.
	if err := e.SetBalance(crossbank.SideA, []byte("funder"), 10); err != nil {
		t.Fatal(err)
	}
	if err := e.SetBalance(crossbank.SideB, []byte("boundary"), 1<<63-2); err != nil {
		t.Fatal(err)
	}
	if _, err := e.TransferAccounts(crossbank.A("funder"), crossbank.B("boundary"), 1); err != nil {
		t.Fatalf("credit to exactly MaxInt64 should succeed: %v", err)
	}
	xbAssertBalance(t, e, crossbank.SideB, "boundary", 1<<63-1)

	// Direct Badger handles remain usable for unrelated writes.
	if err := dbB.Update(func(txn *badger.Txn) error {
		return txn.Set([]byte("unrelated"), []byte("yes"))
	}); err != nil {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------------------
// Cross-view snapshot isolation
// ---------------------------------------------------------------------------

func TestXBCrossViewBeforeAndAfterTransfer(t *testing.T) {
	root := t.TempDir()
	e, _, _ := xbNewPair(t, root, crossbank.Config{})
	if err := e.SetBalance(crossbank.SideA, []byte("alice"), 100); err != nil {
		t.Fatal(err)
	}
	if err := e.SetBalance(crossbank.SideB, []byte("bob"), 5); err != nil {
		t.Fatal(err)
	}

	// View opened before the transfer must pin the old state on both sides.
	oldView, err := e.View()
	if err != nil {
		t.Fatal(err)
	}
	defer oldView.Discard()
	if b, err := oldView.Balance(crossbank.SideA, []byte("alice")); err != nil || b != 100 {
		t.Fatalf("old view alice = %d, %v", b, err)
	}
	if b, err := oldView.Balance(crossbank.SideB, []byte("bob")); err != nil || b != 5 {
		t.Fatalf("old view bob = %d, %v", b, err)
	}

	if _, err := e.Transfer("alice", "bob", 40); err != nil {
		t.Fatal(err)
	}

	// The long-lived pre-transfer view still reads the old balances.
	if b, err := oldView.Balance(crossbank.SideA, []byte("alice")); err != nil || b != 100 {
		t.Fatalf("pinned old view alice changed: %d %v", b, err)
	}
	if b, err := oldView.Balance(crossbank.SideB, []byte("bob")); err != nil || b != 5 {
		t.Fatalf("pinned old view bob changed: %d %v", b, err)
	}

	// A view opened after the successful transfer sees both effects.
	newView, err := e.View()
	if err != nil {
		t.Fatal(err)
	}
	defer newView.Discard()
	if b, err := newView.Balance(crossbank.SideA, []byte("alice")); err != nil || b != 60 {
		t.Fatalf("new view alice = %d, %v", b, err)
	}
	if b, err := newView.Balance(crossbank.SideB, []byte("bob")); err != nil || b != 45 {
		t.Fatalf("new view bob = %d, %v", b, err)
	}

	// Raw Get on the view works too.
	v, err := newView.Get(crossbank.SideA, []byte("alice"))
	if err != nil || string(v) != "60" {
		t.Fatalf("view get alice = %q %v", v, err)
	}
}

func TestXBOldViewSurvivesCompaction(t *testing.T) {
	root := t.TempDir()
	e, dbA, dbB := xbNewPair(t, root, crossbank.Config{})
	const n = 40
	for i := 0; i < n; i++ {
		if err := e.SetBalance(crossbank.SideA, []byte(fmt.Sprintf("a%02d", i)), 1000); err != nil {
			t.Fatal(err)
		}
		if err := e.SetBalance(crossbank.SideB, []byte(fmt.Sprintf("b%02d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	view, err := e.View()
	if err != nil {
		t.Fatal(err)
	}
	defer view.Discard()

	// Heavy transfers + repeated full compaction while the view is open.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 300; i++ {
			ai := i % n
			bi := (i * 7) % n
			if _, err := e.Transfer(fmt.Sprintf("a%02d", ai), fmt.Sprintf("b%02d", bi), 1); err != nil {
				t.Errorf("transfer %d: %v", i, err)
				return
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 12; i++ {
			_ = dbA.Flatten(2)
			_ = dbB.Flatten(2)
			time.Sleep(20 * time.Millisecond)
		}
	}()
	wg.Wait()

	// The pinned view must still see every account at its pre-transfer value.
	for i := 0; i < n; i++ {
		if b, err := view.Balance(crossbank.SideA, []byte(fmt.Sprintf("a%02d", i))); err != nil || b != 1000 {
			t.Fatalf("old view a%02d = %d %v", i, b, err)
		}
		if b, err := view.Balance(crossbank.SideB, []byte(fmt.Sprintf("b%02d", i))); err != nil || b != 0 {
			t.Fatalf("old view b%02d = %d %v", i, b, err)
		}
	}

	// Live state conserves the total and stays non-negative.
	var total int64
	for i := 0; i < n; i++ {
		ba := xbMustBalance(t, e, crossbank.SideA, fmt.Sprintf("a%02d", i))
		bb := xbMustBalance(t, e, crossbank.SideB, fmt.Sprintf("b%02d", i))
		if ba < 0 || bb < 0 {
			t.Fatalf("negative balance a%d=%d b%d=%d", i, ba, i, bb)
		}
		total += ba + bb
	}
	if want := int64(n) * 1000; total != want {
		t.Fatalf("total after interleaved compaction = %d want %d", total, want)
	}
}

// ---------------------------------------------------------------------------
// Concurrency: shared accounts must not double-spend; total is invariant.
// ---------------------------------------------------------------------------

func TestXBConcurrentSharedAccountNoDoubleSpend(t *testing.T) {
	root := t.TempDir()
	e, _, _ := xbNewPair(t, root, crossbank.Config{})

	const fund = int64(1_000_000)
	const goroutines = 32
	const perG = 25
	const amount = 1

	if err := e.SetBalance(crossbank.SideA, []byte("pool"), fund); err != nil {
		t.Fatal(err)
	}
	// Destination accounts shared by all goroutines too.
	if err := e.SetBalance(crossbank.SideB, []byte("sink"), 0); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	var failures atomic.Int64
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				// Every transfer touches the same source and sink accounts.
				if _, err := e.Transfer("pool", "sink", amount); err != nil {
					failures.Add(1)
					t.Errorf("concurrent transfer: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if failures.Load() != 0 {
		t.Fatalf("%d transfers failed", failures.Load())
	}

	wantMoved := int64(goroutines * perG * amount)
	xbAssertBalance(t, e, crossbank.SideA, "pool", fund-wantMoved)
	xbAssertBalance(t, e, crossbank.SideB, "sink", wantMoved)
}

func TestXBConcurrentDisjointAccountsAndViews(t *testing.T) {
	root := t.TempDir()
	e, dbA, dbB := xbNewPair(t, root, crossbank.Config{})

	const n = 16
	const rounds = 40
	for i := 0; i < n; i++ {
		if err := e.SetBalance(crossbank.SideA, []byte(fmt.Sprintf("a%02d", i)), 10000); err != nil {
			t.Fatal(err)
		}
		if err := e.SetBalance(crossbank.SideB, []byte(fmt.Sprintf("b%02d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	// Transfer workload: each round moves 1 from a_i to b_{(i+1)%n}.
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				i := (g + r) % n
				if _, err := e.Transfer(fmt.Sprintf("a%02d", i), fmt.Sprintf("b%02d", (i+1)%n), 1); err != nil {
					t.Errorf("transfer g%d r%d: %v", g, r, err)
					return
				}
			}
		}(g)
	}
	// Bounded background activity: readers and compaction/writers run until
	// the timer closes stop, then wg.Wait returns.
	stop := make(chan struct{})
	go func() {
		time.Sleep(2500 * time.Millisecond)
		close(stop)
	}()
	// Concurrent readers opening short-lived cross views.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			v, err := e.View()
			if err != nil {
				t.Errorf("view: %v", err)
				return
			}
			for i := 0; i < n; i++ {
				if _, err := v.Balance(crossbank.SideA, []byte(fmt.Sprintf("a%02d", i))); err != nil {
					t.Errorf("view a%02d: %v", i, err)
				}
				if _, err := v.Balance(crossbank.SideB, []byte(fmt.Sprintf("b%02d", i))); err != nil {
					t.Errorf("view b%02d: %v", i, err)
				}
			}
			v.Discard()
			time.Sleep(time.Millisecond)
		}
	}()
	// Concurrent compaction and unrelated key writes.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			_ = dbA.Flatten(2)
			_ = dbB.Flatten(2)
			_ = dbA.Update(func(txn *badger.Txn) error {
				return txn.Set([]byte(fmt.Sprintf("unrelated-a/%d", i)), []byte("v"))
			})
			_ = dbB.Update(func(txn *badger.Txn) error {
				return txn.Set([]byte(fmt.Sprintf("unrelated-b/%d", i)), []byte("v"))
			})
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()
	wg.Wait()

	var total int64
	for i := 0; i < n; i++ {
		total += xbMustBalance(t, e, crossbank.SideA, fmt.Sprintf("a%02d", i))
		total += xbMustBalance(t, e, crossbank.SideB, fmt.Sprintf("b%02d", i))
	}
	if want := int64(n) * 10000; total != want {
		t.Fatalf("conservation broken: total=%d want=%d", total, want)
	}
}

// ---------------------------------------------------------------------------
// Ordinary transactions on unrelated keys stay independent.
// ---------------------------------------------------------------------------

func TestXBIndependentUserTransactions(t *testing.T) {
	root := t.TempDir()
	e, dbA, dbB := xbNewPair(t, root, crossbank.Config{})
	if err := e.SetBalance(crossbank.SideA, []byte("acct"), 100); err != nil {
		t.Fatal(err)
	}
	if err := e.SetBalance(crossbank.SideB, []byte("acct"), 0); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for side, db := range map[crossbank.Side]*badger.DB{crossbank.SideA: dbA, crossbank.SideB: dbB} {
		wg.Add(1)
		go func(side crossbank.Side, db *badger.DB) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				k := []byte(fmt.Sprintf("user-key-%s-%04d", side, i))
				if err := db.Update(func(txn *badger.Txn) error {
					return txn.Set(k, []byte(fmt.Sprintf("val-%d", i)))
				}); err != nil {
					t.Errorf("independent write %s %d: %v", side, i, err)
					return
				}
			}
		}(side, db)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			if _, err := e.Transfer("acct", "acct", 1); err != nil {
				// A and B both have "acct"; moving 1 A->B 50 times needs 50.
				t.Errorf("transfer %d: %v", i, err)
				return
			}
		}
	}()
	wg.Wait()

	xbAssertBalance(t, e, crossbank.SideA, "acct", 50)
	xbAssertBalance(t, e, crossbank.SideB, "acct", 50)
	// Unrelated keys are all present with their values.
	for _, side := range []crossbank.Side{crossbank.SideA, crossbank.SideB} {
		db := e.DB(side)
		for i := 0; i < 200; i++ {
			k := fmt.Sprintf("user-key-%s-%04d", side, i)
			var got []byte
			err := db.View(func(txn *badger.Txn) error {
				item, err := txn.Get([]byte(k))
				if err != nil {
					return err
				}
				got, err = item.ValueCopy(nil)
				return err
			})
			if err != nil || string(got) != fmt.Sprintf("val-%d", i) {
				t.Fatalf("unrelated key %s: %q %v", k, got, err)
			}
		}
	}
}
