package agenttenanttest_test

import (
	"bufio"
	"bytes"
	"fmt"
	"hash/crc32"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/tenantclear"
)

const agentCrashWorkerEnv = "AGENT_TC_CRASH_WORKER"

// TestMain routes a re-executed test binary into the crash-workload process.
func TestMain(m *testing.M) {
	if os.Getenv(agentCrashWorkerEnv) == "1" {
		os.Exit(agentCrashWorker())
	}
	os.Exit(m.Run())
}

// agentCrashWorker is the child-process workload: open the Manager (journal +
// Badger under root), seed a retained tenant and a victim tenant, then loop
// writing the retained tenant, clearing the victim through the journal-backed
// Manager, and re-entering 16 keys. Every acknowledged event is appended and
// fsynced to the ack log. The parent SIGKILLs this process at an arbitrary
// point.
func agentCrashWorker() int {
	root := os.Getenv("AGENT_TC_CRASH_ROOT")
	ackPath := os.Getenv("AGENT_TC_CRASH_ACK")

	m, err := tenantclear.Open(root, tenantclear.Config{
		Logf: func(format string, args ...any) {
			fmt.Fprintf(os.Stderr, "worker: "+format+"\n", args...)
		},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "worker open: %v\n", err)
		return 2
	}
	defer m.Close()

	ack, err := os.OpenFile(ackPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "ack open: %v\n", err)
		return 2
	}
	defer ack.Close()
	ackLine := func(format string, args ...any) {
		fmt.Fprintf(ack, format+"\n", args...)
		_ = ack.Sync()
	}

	db := m.DB()
	const keepT, victimT uint64 = 2, 1
	const nKeep, nOld = 2000, 2000

	seedBatch := func(tenant uint64, bizFmt string, n int, seed, valSize int64) {
		r := rand.New(rand.NewSource(seed))
		wb := db.NewWriteBatch()
		for i := 0; i < n; i++ {
			v := make([]byte, valSize)
			_, _ = r.Read(v)
			k := badger.MakeTenantKey(tenant, []byte(fmt.Sprintf(bizFmt, i)))
			if err := wb.Set(k, v); err != nil {
				fmt.Fprintf(os.Stderr, "seed set: %v\n", err)
				return
			}
		}
		if err := wb.Flush(); err != nil {
			fmt.Fprintf(os.Stderr, "seed flush: %v\n", err)
		}
	}
	seedBatch(keepT, "keep-%05d", nKeep, 11, 512)
	seedBatch(victimT, "old-%05d", nOld, 22, 512)
	ackLine("S\t%d\t%d\t%d\t%d", keepT, nKeep, 11, 512)

	rng := rand.New(rand.NewSource(999))
	for cycle := 0; ; cycle++ {
		// Confirmed writes to the retained tenant.
		for j := 0; j < 25; j++ {
			idx := cycle*25 + j
			biz := fmt.Sprintf("kw-%06d", idx)
			v := make([]byte, 256)
			_, _ = rng.Read(v)
			if err := db.Update(func(txn *badger.Txn) error {
				return txn.Set(badger.MakeTenantKey(keepT, []byte(biz)), v)
			}); err != nil {
				fmt.Fprintf(os.Stderr, "keep write: %v\n", err)
				time.Sleep(5 * time.Millisecond)
				continue
			}
			ackLine("W\t%s\t%08x", biz, crc32.ChecksumIEEE(v))
		}

		// Journal-backed atomic clear of the victim.
		rec, err := m.ClearTenant(victimT)
		if err != nil {
			fmt.Fprintf(os.Stderr, "clear: %v\n", err)
			time.Sleep(5 * time.Millisecond)
			continue
		}
		ackLine("C\t%d\t%d", rec.Seq, victimT)

		// Re-enter the 16 original business keys.
		for j := 0; j < 16; j++ {
			biz := fmt.Sprintf("new-%02d", j)
			v := make([]byte, 1024)
			_, _ = rng.Read(v)
			if err := db.Update(func(txn *badger.Txn) error {
				return txn.Set(badger.MakeTenantKey(victimT, []byte(biz)), v)
			}); err != nil {
				fmt.Fprintf(os.Stderr, "reenter: %v\n", err)
				continue
			}
			ackLine("R\t%s\t%08x", biz, crc32.ChecksumIEEE(v))
		}
		if cycle%5 == 0 {
			time.Sleep(200 * time.Microsecond)
		}
	}
}

type ackEvent struct {
	kind   string
	seq    uint64
	tenant uint64
	key    string
	crc    uint32
	n      int
	seed   int64
	size   int64
}

func readAckEvents(t *testing.T, path string) []ackEvent {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	var evs []ackEvent
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		fields := strings.Split(sc.Text(), "\t")
		if len(fields) == 0 || fields[0] == "" {
			continue
		}
		ev := ackEvent{kind: fields[0]}
		switch fields[0] {
		case "C":
			ev.seq, _ = strconv.ParseUint(fields[1], 10, 64)
			ev.tenant, _ = strconv.ParseUint(fields[2], 10, 64)
		case "W", "R":
			ev.key = fields[1]
			v, _ := strconv.ParseUint(fields[2], 16, 32)
			ev.crc = uint32(v)
		case "S":
			ev.tenant, _ = strconv.ParseUint(fields[1], 10, 64)
			ev.n, _ = strconv.Atoi(fields[2])
			ev.seed, _ = strconv.ParseInt(fields[3], 10, 64)
			ev.size, _ = strconv.ParseInt(fields[4], 10, 64)
		}
		evs = append(evs, ev)
	}
	return evs
}

func countAckKind(t *testing.T, path, kind string) int {
	t.Helper()
	n := 0
	for _, ev := range readAckEvents(t, path) {
		if ev.kind == kind {
			n++
		}
	}
	return n
}

// TestAgentTCSIGKILLCrashRecovery kills the worker mid-workload and verifies
// that after reopen every complete clear is recovered atomically (no
// half-cleared tenant), every acknowledged write to the retained tenant is
// durable, and the service works again.
func TestAgentTCSIGKILLCrashRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("crash test spawns a SIGKILLed subprocess")
	}
	root := t.TempDir()
	ackPath := filepath.Join(root, "ack.log")

	bin, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(),
		agentCrashWorkerEnv+"=1",
		"AGENT_TC_CRASH_ROOT="+root,
		"AGENT_TC_CRASH_ACK="+ackPath,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	})

	deadline := time.Now().Add(120 * time.Second)
	for countAckKind(t, ackPath, "C") < 20 {
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
			t.Fatalf("worker did not acknowledge 20 clears; stderr:\n%s", stderr.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(30 * time.Millisecond) // broaden the kill window
	require.NoError(t, cmd.Process.Kill())
	_, _ = cmd.Process.Wait()

	events := readAckEvents(t, ackPath)
	var nClear, nAckWrites, nAckReenters int
	for _, ev := range events {
		switch ev.kind {
		case "C":
			nClear++
		case "W":
			nAckWrites++
		case "R":
			nAckReenters++
		}
	}
	t.Logf("ack events: clears=%d retained-writes=%d reenters=%d", nClear, nAckWrites, nAckReenters)
	require.Greater(t, nClear, 0)

	// Reopen through the Manager: journal repair + recovery replays every
	// complete clear record.
	m, err := tenantclear.Open(root, tenantclear.Config{Logf: t.Logf})
	require.NoError(t, err, "reopen after SIGKILL: %v\nworker stderr:\n%s", err, stderr.String())
	defer m.Close()
	db := m.DB()

	// The retained tenant's seeded batch is fully intact.
	var seedEv *ackEvent
	for i := range events {
		if events[i].kind == "S" {
			seedEv = &events[i]
			break
		}
	}
	require.NotNil(t, seedEv)
	r := rand.New(rand.NewSource(seedEv.seed))
	require.NoError(t, db.View(func(txn *badger.Txn) error {
		for i := 0; i < seedEv.n; i++ {
			want := make([]byte, seedEv.size)
			_, _ = r.Read(want)
			got := atMustGet(t, txn, badger.MakeTenantKey(seedEv.tenant,
				[]byte(fmt.Sprintf("keep-%05d", i))))
			require.Equal(t, want, got, "seeded retained key %d mismatch after crash", i)
		}
		return nil
	}))

	// Every acknowledged retained-tenant write survived with identical bytes.
	require.NoError(t, db.View(func(txn *badger.Txn) error {
		for _, ev := range events {
			if ev.kind != "W" {
				continue
			}
			item, gerr := txn.Get(badger.MakeTenantKey(2, []byte(ev.key)))
			require.NoError(t, gerr, "acknowledged retained write %s lost", ev.key)
			require.NoError(t, item.Value(func(v []byte) error {
				require.Equal(t, ev.crc, crc32.ChecksumIEEE(v), "CRC mismatch for %s", ev.key)
				return nil
			}))
		}
		return nil
	}))

	// The victim after recovery must be internally consistent: no old seed
	// key may survive (the clear was atomic), and the only possible keys are
	// the 16 sequential re-entry keys. Because the worker writes those keys one
	// transaction at a time in order, a SIGKILL leaves a contiguous prefix
	// new-00..new-(m-1) (the in-flight write is atomic per key; a kill inside
	// the clear itself is handled by Badger's transactional WAL and the
	// journal marker protocol). Marker-aware recovery skips the already
	// applied clears, so the final committed prefix is preserved.
	require.NoError(t, db.View(func(txn *badger.Txn) error {
		itr := txn.NewIterator(badger.IteratorOptions{
			Prefix:         badger.TenantIDPrefix(1),
			PrefetchValues: false,
		})
		defer itr.Close()
		var gotIdx []int
		for itr.Rewind(); itr.ValidForPrefix(badger.TenantIDPrefix(1)); itr.Next() {
			biz := string(itr.Item().Key()[8:])
			require.True(t, strings.HasPrefix(biz, "new-"),
				"old/partial tenant key survived recovery: %q", biz)
			idx, perr := strconv.Atoi(strings.TrimPrefix(biz, "new-"))
			require.NoError(t, perr)
			require.Less(t, idx, 16)
			gotIdx = append(gotIdx, idx)
		}
		sort.Ints(gotIdx)
		for i, idx := range gotIdx {
			require.Equal(t, i, idx, "re-entry keys must form a contiguous prefix, got %v", gotIdx)
		}
		require.LessOrEqual(t, len(gotIdx), 16)
		return nil
	}))

	// Controlled post-crash cycle: a confirmed clear followed by new writes
	// must survive another clean reopen, and marker-aware recovery must not
	// replay old clear records over the new data.
	rec, err := m.ClearTenant(1)
	require.NoError(t, err)
	require.Greater(t, rec.Seq, uint64(0))
	persistVals := make(map[string][]byte, 16)
	require.NoError(t, db.Update(func(txn *badger.Txn) error {
		for j := 0; j < 16; j++ {
			biz := fmt.Sprintf("persist-%02d", j)
			v := []byte(fmt.Sprintf("persisted-value-%02d", j))
			persistVals[biz] = v
			if err := txn.Set(badger.MakeTenantKey(1, []byte(biz)), v); err != nil {
				return err
			}
		}
		return txn.Set(badger.MakeTenantKey(1, []byte("post-recovery")), []byte("alive"))
	}))
	require.NoError(t, m.Close()) // closes journal and the owned Badger DB

	m2, err := tenantclear.Open(root, tenantclear.Config{Logf: t.Logf})
	require.NoError(t, err)
	defer m2.Close()
	require.NoError(t, m2.DB().View(func(txn *badger.Txn) error {
		for biz, want := range persistVals {
			got := atMustGet(t, txn, badger.MakeTenantKey(1, []byte(biz)))
			require.Equal(t, want, got, "post-clear write %s lost across reopen", biz)
		}
		require.Equal(t, "alive", string(atMustGet(t, txn,
			badger.MakeTenantKey(1, []byte("post-recovery")))))
		// The retained tenant's whole seed batch (plus acked kw writes) is
		// still present.
		require.GreaterOrEqual(t, atPrefixCount(t, txn, badger.TenantIDPrefix(2)), seedEv.n)
		return nil
	}))
}
