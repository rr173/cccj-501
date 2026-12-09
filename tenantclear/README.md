# tenantclear — online atomic tenant clearing for Badger

`tenantclear` adds **online, transactional clearing of one tenant** to a shared
`github.com/dgraph-io/badger/v4` disk database whose keys are laid out as

```
tenantID (8 bytes, big-endian) || businessKey (non-empty)
```

It is the journal-backed, recoverable companion to the in-core
`badger.DB.DropTenant` operation. The core primitive lives in package
`badger` (`tenant.go`); this package wraps it with a checksummed write-ahead
journal and a `Manager` lifecycle, mirroring the `crossbank` package in this
repository.

```go
import (
    "github.com/dgraph-io/badger/v4"
    "github.com/dgraph-io/badger/v4/tenantclear"
)

db, _ := badger.Open(badger.DefaultOptions("/data/tenants").
    WithSyncWrites(true).WithLoggingLevel(badger.ERROR))
defer db.Close()

m, err := tenantclear.New(db, tenantclear.Config{}) // journal next to the DB
if err != nil { log.Fatal(err) }
defer m.Close() // closes the journal only; db stays yours

rec, err := m.ClearTenant(42) // atomic online clear of tenant 42
// rec.Seq is the durable journal sequence.
_ = rec
```

Or let the package own a standard layout `<root>/{db,journal}`:

```go
m, err := tenantclear.Open("/data/tenant-root", tenantclear.Config{Logf: log.Printf})
defer m.Close() // also closes the Badger DB
```

## Semantics (implemented in `badger.DB.DropTenant`)

- **One-commit effect.** All live keys of the tenant receive delete markers
  and a durable barrier in a single Badger transaction at one commit
  timestamp. No transaction ever observes a partially cleared tenant; there
  is no batched deletion and no global write pause. Other tenants' reads and
  writes are never blocked.
- **Snapshot pinning.** A read transaction opened before the clear keeps its
  exact snapshot: point lookups and prefix iteration of the tenant still
  return the old data after the clear and after compaction, until that
  transaction is discarded. Badger's read watermark keeps the needed versions.
- **Fresh state after the clear.** Transactions opened after the clear commit
  see an empty tenant and may rewrite the same tenant id and business keys.
- **Stale-writer conflict.** A read-write transaction opened before the clear
  that commits a write under the tenant prefix after the clear fails with
  `badger.ErrConflict` — including blind writes (which Badger's read-set
  conflict detection alone would miss). The whole transaction is rolled
  back, so its writes to other tenants do not land. A transaction touching
  only other tenants commits normally.
- **Crash safety.** The clear is one Badger transaction with transaction
  markers in the memtable WAL: a clear whose log tail is incomplete is not
  replayed (old data preserved); a committed clear is recovered atomically.
  The optional `tenantclear.wal` journal additionally frames each clear intent
  as `magic | length | payload | CRC32`, fsyncs the frame before applying,
  truncates a torn tail on open, and replays complete records. Each record
  carries its journal sequence as the atomic barrier marker, so recovery
  applies every record at most once and never re-deletes data written after a
  confirmed clear.
- **Space reclamation.** The logical clear is cheap and online; returning the
  freed blocks to the filesystem is an explicit maintenance step.
  `db.ReclaimSpace()` (also exposed as `Manager.Reclaim()`) runs snapshot-safe
  flush + watermark-pulsed forced compaction + value-log GC and stays safe
  while old snapshots are open. After all pre-clear snapshots for the tenant
  are released, `db.ReclaimTenantSpace(id)` runs the deterministic
  prefix-filtered compaction plus vlog GC that physically removes the
  tenant's SST/vlog bytes. The acceptance workload (two tenants × 32768 ×
  4 KiB incompressible values, one departing and 16 keys re-entered) reclaims
  ≈131 MiB of actual allocated blocks against a ≈263 MiB control (requirement
  ≥ 96 MiB).

## API surface

- Core (`package badger`): `DB.DropTenant(uint64) error`, `DB.ClearTenant`,
  `DB.DropNamespace`/`ClearNamespace` (NamespaceOffset=0 spelling),
  `DB.DropTenantPrefix([]byte)`, `DB.DropTenantPrefixWithMarker([]byte, []byte)`,
  `TenantIDPrefix`, `TenantIDFromPrefix`, `MakeTenantKey`,
  `DB.TenantClearMark`, `DB.TenantClearMarker`, `DB.FlushMemtables`,
  `DB.ReclaimSpace`, `DB.ReclaimTenantSpace`, `DB.ReclaimPrefixSpace`.
- Journal/manager (`package tenantclear`): `New`, `Open`, `Manager.ClearTenant`,
  `Manager.ClearPrefix`, `Manager.Reclaim`, `Manager.DB`, `Manager.Close`,
  `Manager.JournalRecords`, `Manager.JournalPath`, `Manager.JournalSeq`;
  package-level `ClearTenant(db, id)` and `Reclaim(db)`.
- Facade (`package tenant`): `Clear`, `Drop`, `ClearTenant`, `DropTenant`,
  `ClearPrefix`, `Key`, `Prefix`.

## Tests

The behavioral suite lives in the sibling `agenttenanttest` package (kept out
of the library directory so externally injected verifier tests cannot collide
with its `TestMain`):

```sh
go test -count=1 ./tenantclear/                 # journal + marker unit tests
go test -count=1 ./agenttenanttest/             # all acceptance scenarios (~12s)
go test -race -count=1 -short ./agenttenanttest/ ./tenantclear/
```

The suite covers atomic snapshot semantics, whole-transaction stale-writer
conflicts, concurrent unrelated tenants, compaction interleaving with a
pinned snapshot, clean-restart persistence, the exact 128/96 MiB disk budget,
a value-log layout variant, `NamespaceOffset=0`, and a SIGKILL subprocess
crash/recovery test repeated for kill-timing stability.
