package crossbanktest_test

import (
	"bufio"
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4/crossbank"
)

// xbCrashWorkerMode is the env flag that turns the re-executed test binary
// into the crash-workload process.
const xbCrashWorkerMode = "XB_CRASH_WORKER"

// TestMain routes a re-executed test binary into the crash worker. Under a
// normal `go test` invocation it runs the test suite.
func TestMain(m *testing.M) {
	if os.Getenv(xbCrashWorkerMode) == "1" {
		os.Exit(xbRunCrashWorker())
	}
	os.Exit(m.Run())
}

// xbRunCrashWorker is the child-process workload: open the two banks, seed
// accounts, then run A→B transfers in a tight loop and durably append every
// acknowledged receipt to the ack log. The parent SIGKILLs this process at an
// arbitrary point, including mid-transfer and mid-WAL-write.
func xbRunCrashWorker() int {
	root := os.Getenv("XB_CRASH_ROOT")
	ackPath := os.Getenv("XB_CRASH_ACK")
	const nAccounts = 6
	const initial = int64(1_000_000_000)

	e, err := crossbank.Open(root, crossbank.Config{})
	if err != nil {
		fmt.Fprintf(os.Stderr, "worker open: %v\n", err)
		return 2
	}
	for i := 0; i < nAccounts; i++ {
		if err := e.SetBalance(crossbank.SideA, []byte(fmt.Sprintf("a%d", i)), initial); err != nil {
			fmt.Fprintf(os.Stderr, "seed a%d: %v\n", i, err)
			return 2
		}
		if err := e.SetBalance(crossbank.SideB, []byte(fmt.Sprintf("b%d", i)), 0); err != nil {
			fmt.Fprintf(os.Stderr, "seed b%d: %v\n", i, err)
			return 2
		}
	}
	ack, err := os.OpenFile(ackPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "ack open: %v\n", err)
		return 2
	}
	defer ack.Close()

	rng := rand.New(rand.NewSource(0xC0FFEE))
	for i := 0; ; i++ {
		ai := rng.Intn(nAccounts)
		bi := rng.Intn(nAccounts)
		amount := int64(rng.Intn(900) + 1)
		rec, err := e.Transfer(fmt.Sprintf("a%d", ai), fmt.Sprintf("b%d", bi), amount)
		if err != nil {
			fmt.Fprintf(os.Stderr, "worker transfer: %v\n", err)
			time.Sleep(5 * time.Millisecond)
			continue
		}
		line := fmt.Sprintf("%d\ta%d\tb%d\t%d\n", rec.ID, ai, bi, amount)
		if _, err := ack.WriteString(line); err != nil {
			fmt.Fprintf(os.Stderr, "ack write: %v\n", err)
			return 3
		}
		_ = ack.Sync()
		if i%11 == 0 {
			time.Sleep(200 * time.Microsecond)
		}
	}
}

func xbCountAckLines(t *testing.T, path string) int {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		t.Fatalf("open ack: %v", err)
	}
	defer f.Close()
	n := 0
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) != "" {
			n++
		}
	}
	return n
}

func xbReadAckIDs(t *testing.T, path string) []uint64 {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open ack: %v", err)
	}
	defer f.Close()
	var ids []uint64
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Split(sc.Text(), "\t")
		if len(fields) == 0 || fields[0] == "" {
			continue
		}
		id, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			t.Fatalf("bad ack line %q: %v", sc.Text(), err)
		}
		ids = append(ids, id)
	}
	return ids
}

// TestXBSIGKILLCrashRecovery is the end-to-end crash test: a worker process
// is killed with SIGKILL while transferring; after reopening, every complete
// journal transfer is fully recovered, acknowledged transfers are intact, no
// balance is negative and the cross-bank total is conserved.
func TestXBSIGKILLCrashRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("crash test spawns a subprocess")
	}
	root := t.TempDir()
	ackPath := filepath.Join(root, "ack.log")

	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(),
		xbCrashWorkerMode+"=1",
		"XB_CRASH_ROOT="+root,
		"XB_CRASH_ACK="+ackPath,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start worker: %v", err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	})

	// Wait until the worker has acknowledged a healthy batch, then kill at a
	// random point (the loop is tight, so the kill frequently lands inside a
	// transfer or WAL append).
	deadline := time.Now().Add(45 * time.Second)
	for xbCountAckLines(t, ackPath) < 40 {
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
			t.Fatalf("worker did not produce 40 acks; stderr:\n%s", stderr.String())
		}
		time.Sleep(15 * time.Millisecond)
	}
	// Small random-looking extra delay broadens the kill window coverage.
	time.Sleep(25 * time.Millisecond)
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("kill worker: %v", err)
	}
	_, _ = cmd.Process.Wait()

	// Reopen everything; Open runs journal repair + recovery.
	e, err := crossbank.Open(root, crossbank.Config{Logf: t.Logf})
	if err != nil {
		t.Fatalf("reopen after SIGKILL: %v\nworker stderr:\n%s", err, stderr.String())
	}
	defer e.Close()

	const nAccounts = 6
	const initial = int64(1_000_000_000)
	var total int64
	for i := 0; i < nAccounts; i++ {
		ba, err := e.Balance(crossbank.SideA, []byte(fmt.Sprintf("a%d", i)))
		if err != nil {
			t.Fatalf("read a%d after recovery: %v", i, err)
		}
		bb, err := e.Balance(crossbank.SideB, []byte(fmt.Sprintf("b%d", i)))
		if err != nil {
			t.Fatalf("read b%d after recovery: %v", i, err)
		}
		if ba < 0 || bb < 0 {
			t.Fatalf("negative balance after recovery: a%d=%d b%d=%d", i, ba, i, bb)
		}
		total += ba + bb
	}
	if want := int64(nAccounts) * initial; total != want {
		t.Fatalf("cross-bank total after crash recovery = %d, want %d (conservation broken)", total, want)
	}

	// Every complete journal record must have both side markers after recovery.
	recs := e.JournalRecords()
	if len(recs) == 0 {
		t.Fatal("no journal records recovered")
	}
	t.Logf("recovered %d complete journal records after SIGKILL", len(recs))
	for _, r := range recs {
		ma, err := e.HasMarker(r.ID, r.FromSide)
		if err != nil {
			t.Fatalf("marker from %d: %v", r.ID, err)
		}
		mb, err := e.HasMarker(r.ID, r.ToSide)
		if err != nil {
			t.Fatalf("marker to %d: %v", r.ID, err)
		}
		if !ma || !mb {
			t.Fatalf("transfer %d not fully recovered: markers from=%v to=%v", r.ID, ma, mb)
		}
	}

	// Every transfer the worker acknowledged must be present and complete.
	for _, id := range xbReadAckIDs(t, ackPath) {
		ma, _ := e.HasMarker(id, crossbank.SideA)
		mb, _ := e.HasMarker(id, crossbank.SideB)
		if !ma || !mb {
			t.Fatalf("acknowledged transfer %d missing markers a=%v b=%v", id, ma, mb)
		}
	}

	// The recovered engine serves new transfers and keeps the invariant.
	r, err := e.Transfer("a0", "b0", 123)
	if err != nil {
		t.Fatalf("post-recovery transfer: %v", err)
	}
	if r.ID == 0 {
		t.Fatal("empty receipt after recovery")
	}
	var after int64
	for i := 0; i < nAccounts; i++ {
		ba, _ := e.Balance(crossbank.SideA, []byte(fmt.Sprintf("a%d", i)))
		bb, _ := e.Balance(crossbank.SideB, []byte(fmt.Sprintf("b%d", i)))
		after += ba + bb
	}
	if after != total {
		t.Fatalf("new transfer changed total: %d -> %d", total, after)
	}
}
