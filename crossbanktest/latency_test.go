package crossbanktest_test

import (
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/crossbank"
)

// TestXBLatencyHealthySideKeepsWriting models the acceptance scenario: one bank's
// durable commit stalls for five seconds inside an in-flight transfer while
// the other bank receives ten synchronous unrelated-key writes per second. The
// healthy bank must keep committing; in particular every consecutive two
// seconds of the stall must contain at least one successful commit.
//
// The stall is injected through the engine's commit hook (a five-second wait
// on the slow side's commit path); the load generator writes directly to the
// healthy *badger.DB, exactly as independent application transactions would.
// The engine holds only per-account stripes and never a cross-bank global
// lock, so the healthy writes are not coupled to the stalled transfer.
func TestXBLatencyHealthySideKeepsWriting(t *testing.T) {
	for _, slowSide := range []crossbank.Side{crossbank.SideA, crossbank.SideB} {
		slowSide := slowSide
		t.Run(fmt.Sprintf("slow_%s", slowSide), func(t *testing.T) {
			if testing.Short() {
				t.Skip("latency scenario takes ~7s")
			}
			root := t.TempDir()
			dbA := xbOpenBadger(t, filepath.Join(root, "bank-a"))
			dbB := xbOpenBadger(t, filepath.Join(root, "bank-b"))

			stallEntered := make(chan struct{})
			var stallStarted atomic.Bool
			const stallDuration = 5 * time.Second
			hook := func(side crossbank.Side, key []byte, commit func() error) error {
				if side == slowSide && stallStarted.CompareAndSwap(false, true) {
					close(stallEntered)
					time.Sleep(stallDuration) // simulate the persistent write wait
				}
				return commit()
			}
			e, err := crossbank.New(dbA, dbB, crossbank.Config{
				JournalDir:   filepath.Join(root, "journal"),
				AroundCommit: hook,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = e.Close() })

			if err := e.SetBalance(crossbank.SideA, []byte("src"), 1_000_000); err != nil {
				t.Fatal(err)
			}
			if err := e.SetBalance(crossbank.SideB, []byte("dst"), 0); err != nil {
				t.Fatal(err)
			}

			// One transfer across the two banks; its slow-side commit stalls.
			done := make(chan *crossbank.Receipt, 1)
			errCh := make(chan error, 1)
			go func() {
				r, derr := e.TransferAccounts(crossbank.A("src"), crossbank.B("dst"), 1)
				if derr != nil {
					errCh <- derr
					return
				}
				done <- r
			}()

			select {
			case <-stallEntered:
			case <-time.After(10 * time.Second):
				t.Fatal("stall hook never entered")
			}
			stallStart := time.Now()

			// Healthy side: 10 synchronous writes/second to unrelated keys.
			healthy := dbB
			if slowSide == crossbank.SideB {
				healthy = dbA
			}
			loadCtx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
			defer cancel()
			stats := crossbank.RunSyncLoad(loadCtx, healthy, "unrelated/load/", 10, 0)

			// The transfer must eventually complete after the 5s wait.
			select {
			case terr := <-errCh:
				t.Fatalf("transfer failed during latency scenario: %v", terr)
			case <-done:
			case <-time.After(20 * time.Second):
				t.Fatal("transfer did not complete after stall")
			}

			xbAssertBalance(t, e, crossbank.SideA, "src", 999_999)
			xbAssertBalance(t, e, crossbank.SideB, "dst", 1)

			if stats.Failed.Load() != 0 {
				t.Fatalf("healthy-side load had %d failed writes", stats.Failed.Load())
			}
			successes := stats.Success.Load()
			if successes < 55 {
				t.Fatalf("healthy-side successful writes = %d, want ~60 (10/s over 6s)", successes)
			}

			// Evaluate the "any consecutive 2s window has a success" property
			// over the actual five-second stall interval.
			times := stats.SuccessTimes()
			var inWindow []time.Time
			windowEnd := stallStart.Add(stallDuration)
			for _, ts := range times {
				if !ts.Before(stallStart.Add(-250*time.Millisecond)) && !ts.After(windowEnd.Add(250*time.Millisecond)) {
					inWindow = append(inWindow, ts)
				}
			}
			if len(inWindow) < 40 {
				t.Fatalf("only %d successful writes observed during stall window", len(inWindow))
			}
			maxGap := crossbank.MaxSuccessGap(inWindow)
			t.Logf("slow=%s successes=%d in-window=%d max inter-success gap=%v",
				slowSide, successes, len(inWindow), maxGap)
			if maxGap > 2*time.Second {
				t.Fatalf("max gap between healthy commits %v exceeds 2s requirement", maxGap)
			}
			// Boundary coverage: the first and last part of the stall must
			// also be covered within two seconds.
			if first := inWindow[0].Sub(stallStart); first > 2*time.Second {
				t.Fatalf("first healthy success %v after stall start exceeds 2s", first)
			}
			if last := windowEnd.Sub(inWindow[len(inWindow)-1]); last > 2*time.Second {
				t.Fatalf("last healthy success %v before stall end leaves a >2s hole", last)
			}
		})
	}
}

// TestXBHealthyWriteLatencyUnderStall checks individual synchronous writes on
// the healthy bank stay fast while the peer is stalled, rather than merely
// eventually succeeding.
func TestXBHealthyWriteLatencyUnderStall(t *testing.T) {
	root := t.TempDir()
	dbA := xbOpenBadger(t, filepath.Join(root, "bank-a"))
	dbB := xbOpenBadger(t, filepath.Join(root, "bank-b"))

	entered := make(chan struct{})
	var once atomic.Bool
	e, err := crossbank.New(dbA, dbB, crossbank.Config{
		JournalDir: filepath.Join(root, "journal"),
		AroundCommit: func(side crossbank.Side, key []byte, commit func() error) error {
			if side == crossbank.SideA && once.CompareAndSwap(false, true) {
				close(entered)
				time.Sleep(5 * time.Second)
			}
			return commit()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	if err := e.SetBalance(crossbank.SideA, []byte("s"), 100); err != nil {
		t.Fatal(err)
	}
	if err := e.SetBalance(crossbank.SideB, []byte("d"), 0); err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = e.Transfer("s", "d", 1) }()
	<-entered

	var worst time.Duration
	for i := 0; i < 20; i++ {
		start := time.Now()
		k := []byte(fmt.Sprintf("lat-%03d", i))
		if err := dbB.Update(func(txn *badger.Txn) error {
			return txn.Set(k, []byte("v"))
		}); err != nil {
			t.Fatalf("healthy write %d: %v", i, err)
		}
		if d := time.Since(start); d > worst {
			worst = d
		}
	}
	t.Logf("worst healthy synchronous write latency during 5s peer stall: %v", worst)
	if worst > time.Second {
		t.Fatalf("healthy write latency %v too high; engine coupling suspected", worst)
	}
}
