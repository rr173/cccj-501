package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4/crossbank"
)

// cmdLatency runs the acceptance latency scenario entirely inside one process:
// one cross-bank transfer whose slow-side commit path waits for -stall, while
// the healthy bank receives -rate synchronous unrelated-key writes per
// second. It verifies that every consecutive two-second window of the stall
// contains at least one successful healthy commit.
func cmdLatency(args []string) error {
	fs := flag.NewFlagSet("latency", flag.ContinueOnError)
	root := fs.String("root", "", "root directory of the crossbank layout")
	slowSideS := fs.String("slow-side", "a", "bank whose commit path stalls (a|b)")
	stall := fs.Duration("stall", 5*time.Second, "injected write wait on the slow side")
	rate := fs.Int("rate", 10, "synchronous writes per second to the healthy bank")
	duration := fs.Duration("duration", 6*time.Second, "load duration")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *root == "" {
		return fmt.Errorf("-root is required")
	}
	slowSide, err := parseSide(*slowSideS)
	if err != nil {
		return err
	}

	stallEntered := make(chan struct{})
	var started atomic.Bool
	cfg := crossbank.Config{
		AroundCommit: func(side crossbank.Side, _ []byte, commit func() error) error {
			if side == slowSide && started.CompareAndSwap(false, true) {
				close(stallEntered)
				time.Sleep(*stall)
			}
			return commit()
		},
	}
	e, err := openEngineCfg(*root, cfg)
	if err != nil {
		return err
	}
	defer e.Close()

	// Provision dedicated scenario accounts.
	if err := e.SetBalance(crossbank.SideA, []byte("lat-src"), 1_000_000); err != nil {
		return err
	}
	if err := e.SetBalance(crossbank.SideB, []byte("lat-dst"), 0); err != nil {
		return err
	}

	txErr := make(chan error, 1)
	go func() {
		_, terr := e.TransferAccounts(crossbank.A("lat-src"), crossbank.B("lat-dst"), 1)
		txErr <- terr
	}()

	select {
	case <-stallEntered:
	case <-time.After(15 * time.Second):
		return fmt.Errorf("stall hook never entered")
	}
	stallStart := time.Now()

	healthy := e.DB(crossbank.SideB)
	if slowSide == crossbank.SideB {
		healthy = e.DB(crossbank.SideA)
	}
	ctx, cancel := context.WithTimeout(context.Background(), *duration+2*time.Second)
	defer cancel()
	stats := crossbank.RunSyncLoad(ctx, healthy, "unrelated/load/", *rate, *duration)

	select {
	case terr := <-txErr:
		if terr != nil {
			return fmt.Errorf("stalled transfer failed: %w", terr)
		}
	case <-time.After(20 * time.Second):
		return fmt.Errorf("transfer did not complete after stall")
	}

	if stats.Failed.Load() != 0 {
		return fmt.Errorf("healthy load had %d failed writes", stats.Failed.Load())
	}

	times := stats.SuccessTimes()
	windowEnd := stallStart.Add(*stall)
	var inWindow []time.Time
	for _, ts := range times {
		if !ts.Before(stallStart.Add(-250*time.Millisecond)) && !ts.After(windowEnd.Add(250*time.Millisecond)) {
			inWindow = append(inWindow, ts)
		}
	}
	maxGap := crossbank.MaxSuccessGap(inWindow)
	fmt.Printf("latency scenario: slow=%s stall=%s rate=%d success=%d in_stall_window=%d max_gap=%v\n",
		slowSide, *stall, *rate, stats.Success.Load(), len(inWindow), maxGap.Round(time.Millisecond))

	var failed bool
	if len(inWindow) < int(*stall/time.Second)*(*rate)/2 {
		fmt.Fprintf(os.Stderr, "FAIL: too few successful writes during stall window: %d\n", len(inWindow))
		failed = true
	}
	if maxGap > 2*time.Second {
		fmt.Fprintf(os.Stderr, "FAIL: max healthy commit gap %v exceeds 2s\n", maxGap)
		failed = true
	}
	if failed {
		return fmt.Errorf("latency isolation requirement not met")
	}
	fmt.Println("PASS: every consecutive 2s of the stall had a successful healthy-side commit")
	return nil
}
