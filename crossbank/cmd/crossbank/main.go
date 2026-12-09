// Command crossbank is a command-line driver and scenario harness for the
// cross-bank atomic transfer engine. It operates on the standard layout
// created by crossbank.Open:
//
//	<root>/bank-a, <root>/bank-b  (the two Badger directories)
//	<root>/journal                 (the cross-transfer WAL)
//
// Subcommands:
//
//	init       create the layout and provision accounts
//	set        set one account balance (provisioning)
//	get        read one account balance
//	transfer   perform one atomic cross-bank transfer
//	list       list account balances in one bank
//	load       run synchronous unrelated-key writes at a fixed rate
//	worker     run a transfer loop (designed to be SIGKILLed for crash tests)
//	recover    open the layout, run WAL recovery and print journal state
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/crossbank"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]
	var err error
	switch cmd {
	case "init":
		err = cmdInit(args)
	case "set":
		err = cmdSet(args)
	case "get":
		err = cmdGet(args)
	case "transfer":
		err = cmdTransfer(args)
	case "list":
		err = cmdList(args)
	case "load":
		err = cmdLoad(args)
	case "latency":
		err = cmdLatency(args)
	case "worker":
		err = cmdWorker(args)
	case "recover":
		err = cmdRecover(args)
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", cmd)
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "crossbank %s: %v\n", cmd, err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage: crossbank <command> [flags]

Commands:
  init      -root DIR [-a-accounts N] [-b-accounts N] [-initial N]
  set       -root DIR -side a|b -key K -balance N
  get       -root DIR -side a|b -key K
  transfer  -root DIR [-from-side a|b] -from K [-to-side a|b] -to K -amount N
  list      -root DIR -side a|b [-prefix P]
  load      -root DIR -side a|b [-prefix P] [-rate 10] [-duration 7s]
  latency   -root DIR [-slow-side a|b] [-stall 5s] [-rate 10] [-duration 6s]
  worker    -root DIR [-accounts N] [-ack FILE]
  recover   -root DIR
`)
}

func openEngine(root string) (*crossbank.Engine, error) {
	return crossbank.Open(root, crossbank.Config{})
}

func openEngineCfg(root string, cfg crossbank.Config) (*crossbank.Engine, error) {
	return crossbank.Open(root, cfg)
}

func parseSide(s string) (crossbank.Side, error) {
	switch strings.ToLower(s) {
	case "a":
		return crossbank.SideA, nil
	case "b":
		return crossbank.SideB, nil
	default:
		return 0, fmt.Errorf("side must be a or b, got %q", s)
	}
}

func cmdInit(args []string) error {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	root := fs.String("root", "", "root directory")
	aN := fs.Int("a-accounts", 6, "number of accounts a0..aN-1 in bank A")
	bN := fs.Int("b-accounts", 6, "number of accounts b0..bN-1 in bank B")
	initial := fs.Int64("initial", 1_000_000_000, "initial balance for A accounts; B accounts start at 0")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *root == "" {
		return fmt.Errorf("-root is required")
	}
	if err := os.MkdirAll(*root, 0o755); err != nil {
		return err
	}
	e, err := openEngine(*root)
	if err != nil {
		return err
	}
	defer e.Close()
	for i := 0; i < *aN; i++ {
		k := []byte(fmt.Sprintf("a%d", i))
		if _, err := e.Balance(crossbank.SideA, k); err != nil {
			if err := e.SetBalance(crossbank.SideA, k, *initial); err != nil {
				return err
			}
		}
	}
	for i := 0; i < *bN; i++ {
		k := []byte(fmt.Sprintf("b%d", i))
		if _, err := e.Balance(crossbank.SideB, k); err != nil {
			if err := e.SetBalance(crossbank.SideB, k, 0); err != nil {
				return err
			}
		}
	}
	fmt.Printf("initialized %s (A accounts=%d initial=%d, B accounts=%d)\n",
		*root, *aN, *initial, *bN)
	return nil
}

func cmdSet(args []string) error {
	fs := flag.NewFlagSet("set", flag.ContinueOnError)
	root := fs.String("root", "", "")
	sideS := fs.String("side", "a", "")
	key := fs.String("key", "", "")
	bal := fs.Int64("balance", 0, "")
	if err := fs.Parse(args); err != nil {
		return err
	}
	side, err := parseSide(*sideS)
	if err != nil {
		return err
	}
	if *root == "" || *key == "" {
		return fmt.Errorf("-root and -key are required")
	}
	e, err := openEngine(*root)
	if err != nil {
		return err
	}
	defer e.Close()
	if err := e.SetBalance(side, []byte(*key), *bal); err != nil {
		return err
	}
	fmt.Printf("set %s:%s = %d\n", side, *key, *bal)
	return nil
}

func cmdGet(args []string) error {
	fs := flag.NewFlagSet("get", flag.ContinueOnError)
	root := fs.String("root", "", "")
	sideS := fs.String("side", "a", "")
	key := fs.String("key", "", "")
	if err := fs.Parse(args); err != nil {
		return err
	}
	side, err := parseSide(*sideS)
	if err != nil {
		return err
	}
	e, err := openEngine(*root)
	if err != nil {
		return err
	}
	defer e.Close()
	b, err := e.Balance(side, []byte(*key))
	if err != nil {
		return err
	}
	fmt.Println(b)
	return nil
}

func cmdTransfer(args []string) error {
	fs := flag.NewFlagSet("transfer", flag.ContinueOnError)
	root := fs.String("root", "", "")
	fromSideS := fs.String("from-side", "a", "")
	from := fs.String("from", "", "")
	toSideS := fs.String("to-side", "b", "")
	to := fs.String("to", "", "")
	amount := fs.Int64("amount", 0, "")
	asJSON := fs.Bool("json", false, "print receipt as JSON")
	stallSideS := fs.String("stall-side", "", "if set (a|b), inject a one-shot write wait on this bank's commit path")
	stallDur := fs.Duration("stall", 0, "duration of the injected write wait (e.g. 5s)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *root == "" || *from == "" || *to == "" {
		return fmt.Errorf("-root, -from and -to are required")
	}
	fromSide, err := parseSide(*fromSideS)
	if err != nil {
		return err
	}
	toSide, err := parseSide(*toSideS)
	if err != nil {
		return err
	}
	cfg := crossbank.Config{}
	if *stallSideS != "" || *stallDur > 0 {
		stallSide, perr := parseSide(*stallSideS)
		if perr != nil {
			return perr
		}
		if *stallDur <= 0 {
			return fmt.Errorf("-stall must be a positive duration when -stall-side is set")
		}
		var stalled atomic.Bool
		cfg.AroundCommit = func(side crossbank.Side, _ []byte, commit func() error) error {
			if side == stallSide && stalled.CompareAndSwap(false, true) {
				fmt.Fprintf(os.Stderr, "crossbank: injecting %s write wait on bank %s\n", *stallDur, side)
				time.Sleep(*stallDur)
			}
			return commit()
		}
	}
	e, err := openEngineCfg(*root, cfg)
	if err != nil {
		return err
	}
	defer e.Close()
	rec, err := e.TransferAccounts(
		crossbank.Account{Side: fromSide, Key: []byte(*from)},
		crossbank.Account{Side: toSide, Key: []byte(*to)},
		*amount,
	)
	if err != nil {
		return err
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		return enc.Encode(map[string]any{
			"id": rec.ID, "amount": rec.Amount,
			"from_side": rec.From.Side.String(), "from": string(rec.From.Key), "from_balance": rec.FromBalance,
			"to_side": rec.To.Side.String(), "to": string(rec.To.Key), "to_balance": rec.ToBalance,
		})
	}
	fmt.Printf("transfer id=%d %s:%s -> %s:%s amount=%d balances=%d/%d\n",
		rec.ID, rec.From.Side, rec.From.Key, rec.To.Side, rec.To.Key,
		rec.Amount, rec.FromBalance, rec.ToBalance)
	return nil
}

func cmdList(args []string) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	root := fs.String("root", "", "")
	sideS := fs.String("side", "a", "")
	prefix := fs.String("prefix", "", "")
	if err := fs.Parse(args); err != nil {
		return err
	}
	side, err := parseSide(*sideS)
	if err != nil {
		return err
	}
	e, err := openEngine(*root)
	if err != nil {
		return err
	}
	defer e.Close()
	db := e.DB(side)
	return db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte(*prefix)
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			k := it.Item().Key()
			if len(k) > 0 && k[0] == 0x00 {
				continue // engine internal markers/namespace
			}
			v, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			fmt.Printf("%s\t%s\n", string(k), string(v))
		}
		return nil
	})
}

func cmdLoad(args []string) error {
	fs := flag.NewFlagSet("load", flag.ContinueOnError)
	root := fs.String("root", "", "")
	sideS := fs.String("side", "b", "bank receiving the load")
	prefix := fs.String("prefix", "unrelated/load/", "key prefix for unrelated writes")
	rate := fs.Int("rate", 10, "synchronous writes per second")
	dur := fs.Duration("duration", 7*time.Second, "how long to run")
	if err := fs.Parse(args); err != nil {
		return err
	}
	side, err := parseSide(*sideS)
	if err != nil {
		return err
	}
	e, err := openEngine(*root)
	if err != nil {
		return err
	}
	defer e.Close()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	start := time.Now()
	stats := crossbank.RunSyncLoad(ctx, e.DB(side), *prefix, *rate, *dur)
	elapsed := time.Since(start)
	fmt.Printf("load side=%s rate=%d duration=%s attempts=%d success=%d failed=%d elapsed=%s max_gap=%v\n",
		side, *rate, *dur, stats.Attempts.Load(), stats.Success.Load(), stats.Failed.Load(),
		elapsed.Round(time.Millisecond), crossbank.MaxSuccessGap(stats.SuccessTimes()).Round(time.Millisecond))
	if stats.Failed.Load() != 0 {
		return fmt.Errorf("%d writes failed", stats.Failed.Load())
	}
	return nil
}

func cmdWorker(args []string) error {
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)
	root := fs.String("root", "", "")
	nAccounts := fs.Int("accounts", 6, "number of aN/bN accounts to use/seed")
	ackPath := fs.String("ack", "", "append one JSON line per acknowledged transfer to this file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *root == "" {
		return fmt.Errorf("-root is required")
	}
	e, err := openEngine(*root)
	if err != nil {
		return err
	}
	defer e.Close()

	var ack *os.File
	if *ackPath != "" {
		if err := os.MkdirAll(filepath.Dir(*ackPath), 0o755); err != nil {
			return err
		}
		ack, err = os.OpenFile(*ackPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		defer ack.Close()
	}

	// Seed missing accounts so a fresh root works without `init`.
	for i := 0; i < *nAccounts; i++ {
		ak := []byte(fmt.Sprintf("a%d", i))
		if _, err := e.Balance(crossbank.SideA, ak); err != nil {
			if err := e.SetBalance(crossbank.SideA, ak, 1_000_000_000); err != nil {
				return err
			}
		}
		bk := []byte(fmt.Sprintf("b%d", i))
		if _, err := e.Balance(crossbank.SideB, bk); err != nil {
			if err := e.SetBalance(crossbank.SideB, bk, 0); err != nil {
				return err
			}
		}
	}

	rng := newRand()
	for i := 0; ; i++ {
		ai := rng.Intn(*nAccounts)
		bi := rng.Intn(*nAccounts)
		amount := int64(rng.Intn(900) + 1)
		rec, err := e.Transfer(fmt.Sprintf("a%d", ai), fmt.Sprintf("b%d", bi), amount)
		if err != nil {
			fmt.Fprintf(os.Stderr, "worker transfer: %v\n", err)
			time.Sleep(5 * time.Millisecond)
			continue
		}
		if ack != nil {
			line, _ := json.Marshal(map[string]any{
				"id": rec.ID, "from": fmt.Sprintf("a%d", ai), "to": fmt.Sprintf("b%d", bi),
				"amount": amount,
			})
			if _, err := ack.Write(append(line, '\n')); err != nil {
				return err
			}
			_ = ack.Sync()
		}
		if i%11 == 0 {
			time.Sleep(200 * time.Microsecond)
		}
	}
}

func cmdRecover(args []string) error {
	fs := flag.NewFlagSet("recover", flag.ContinueOnError)
	root := fs.String("root", "", "")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *root == "" {
		return fmt.Errorf("-root is required")
	}
	e, err := openEngine(*root)
	if err != nil {
		return err
	}
	defer e.Close()
	recs := e.JournalRecords()
	fmt.Printf("recovery complete: journal=%s records=%d seq=%d\n",
		e.JournalPath(), len(recs), e.JournalSeq())
	for _, r := range recs {
		fmt.Printf("  id=%d %s:%s -> %s:%s amount=%d\n",
			r.ID, r.FromSide, r.FromKey, r.ToSide, r.ToKey, r.Amount)
	}
	return nil
}

// newRand is isolated so the CLI does not depend on global rand seed state.
func newRand() *randWrapper { return &randWrapper{} }

type randWrapper struct{ n uint64 }

func (r *randWrapper) Intn(n int) int {
	if n <= 1 {
		return 0
	}
	// xorshift-ish deterministic-ish source seeded from time; good enough for
	// a workload generator.
	if r.n == 0 {
		r.n = uint64(time.Now().UnixNano()) | 1
	}
	r.n ^= r.n << 13
	r.n ^= r.n >> 7
	r.n ^= r.n << 17
	return int(r.n % uint64(n))
}
