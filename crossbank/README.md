# crossbank — atomic transfers between two Badger databases

`crossbank` implements atomic cross-database transfers and consistent
cross-bank read views over **two independently opened Badger databases**
(two directories holding two sets of account balances), plus crash-safe
recovery from a framed write-ahead journal.

```
github.com/dgraph-io/badger/v4/crossbank
```

## When to use it

You already have (or open) two `*badger.DB` instances — bank A and bank B —
each storing non-negative `int64` account balances as decimal strings at
user-chosen keys. Money moves from an account in one bank to an account in
the other. The package guarantees:

- A transfer is rejected with no balance change on either side when the
  amount is not positive, an account is missing, the source has insufficient
  funds, or the credit would exceed `math.MaxInt64`.
- Concurrent transfers sharing an account are serialized per account, so the
  same balance can never be spent twice; disjoint-account transfers run in
  parallel.
- A transfer returns success only after **both** bank commits are durable.
- A `CrossView` pins one read-only Badger transaction per bank at open time:
  a view opened before a transfer keeps reading the old balances on both
  sides (even under compaction); a view opened after a successful transfer
  sees both the debit and the credit.
- Ordinary Badger transactions on unrelated keys keep working independently
  on both banks; the engine holds no global lock across the two commits and
  never wraps user writes.
- Process crashes and torn WAL tails are recovered: every complete journal
  record is redone idempotently (per-side markers are committed together with
  the balance change), a half-written tail frame is checksum-validated and
  truncated, acknowledged transfers stay valid, and an uncommitted/torn
  transfer leaves no balance change.
- A stalled durable write on one bank does not block synchronous writes to
  unrelated keys on the other bank.

## Quick start

```go
import (
    "github.com/dgraph-io/badger/v4"
    "github.com/dgraph-io/badger/v4/crossbank"
)

// Either open the two Badger databases yourself (the "already open disk
// libraries" case):
dbA, _ := badger.Open(badger.DefaultOptions("/data/bank-a").WithSyncWrites(true))
dbB, _ := badger.Open(badger.DefaultOptions("/data/bank-b").WithSyncWrites(true))
eng, err := crossbank.New(dbA, dbB, crossbank.Config{
    JournalDir: "/data/journal", // separate directory, outside both bank dirs
})
if err != nil { log.Fatal(err) }
defer eng.Close() // closes the journal; dbA/dbB stay yours to close

// Or let the package create the standard layout <root>/{bank-a,bank-b,journal}:
eng, err = crossbank.Open("/data/bankroot", crossbank.Config{})
defer eng.Close() // also closes both Badger DBs

// Provision accounts (administrative).
_ = eng.SetBalance(crossbank.SideA, []byte("alice"), 1000)
_ = eng.SetBalance(crossbank.SideB, []byte("bob"), 0)

// Canonical A -> B transfer with string keys.
rec, err := eng.Transfer("alice", "bob", 40)
// rec.ID is the journal sequence / transfer id; rec.FromBalance == 960,
// rec.ToBalance == 40.

// Explicit routing (also supports B -> A):
rec, err = eng.TransferAccounts(
    crossbank.B("carol"), crossbank.A("dave"), 25)

// Consistent cross-bank view:
view, _ := eng.View()
defer view.Discard()
a, _ := view.Balance(crossbank.SideA, []byte("alice"))
b, _ := view.Balance(crossbank.SideB, []byte("bob"))
```

Rejection errors are sentinels usable with `errors.Is`:

- `crossbank.ErrInvalidAmount`
- `crossbank.ErrAccountNotFound`
- `crossbank.ErrInsufficientFunds` (alias `ErrInsufficientBalance`)
- `crossbank.ErrOverflow` (alias `ErrAmountOutOfRange`)
- `crossbank.ErrEmptyAccount`, `crossbank.ErrReservedAccount`,
  `crossbank.ErrSameSide`, `crossbank.ErrInvalidSide`, `crossbank.ErrClosed`

Account keys must be non-empty and must not start with `0x00` (the engine's
internal marker namespace). Balances are non-negative signed 64-bit integers.

## Crash protocol

The journal (`crossbank.wal`) is an append-only sequence of
`magic | length | payload | CRC32` frames; each frame is fsynced before the
transfer is applied. The complete frame is the cross-bank commit point. Each
side application is one Badger update transaction containing the balance
mutation **and** a marker key `\x00cb/m/<transfer-id>/<side>`. On open the
journal is scanned (a partial/corrupt tail is truncated and fsynced) and
every record is reconciled: a side without its marker is applied; a side
with its marker is a no-op. Recovery is therefore idempotent and never
double-applies.

## Command-line harness

`crossbank/cmd/crossbank` builds a `crossbank` binary with `init`, `set`,
`get`, `transfer` (with `--stall-side`/`--stall` fault injection), `list`,
`load` (the 10-writes/second unrelated-key generator), `worker` (a transfer
loop meant to be SIGKILLed) and `recover`.

```sh
go build -o /tmp/crossbank ./crossbank/cmd/crossbank
/tmp/crossbank init -root /tmp/bank
/tmp/crossbank transfer -root /tmp/bank -from a0 -to b0 -amount 100
/tmp/crossbank load -root /tmp/bank -side b -rate 10 -duration 7s
/tmp/crossbank recover -root /tmp/bank
```

## Tests

The behavioral suite lives in the sibling `crossbanktest` package (kept out of
the library directory so externally injected verifier tests cannot collide
with its `TestMain`):

```sh
go test -count=1 ./crossbanktest/          # ~25s, includes crash + latency
go test -race -count=1 ./crossbanktest/    # race detector, ~30s
bash crossbank/verify.sh                   # full gate incl. CLI scenarios
```

The test suite encodes every acceptance scenario, including a SIGKILL
subprocess crash/recovery test, a torn-WAL-tail repair test, a deterministic
partial-apply redo test, concurrent shared-account transfers under `-race`,
view pinning across `Flatten` compaction, and the five-second peer-stall /
ten-writes-per-second window property.
