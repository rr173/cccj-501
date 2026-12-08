# Recoverable lease expiration service

The `lease` package is an embedded lease service built on top of a Badger
database. It adds durable, resumable expiration notifications on top of
Badger's transactional key-value store.

## Model

A **lease** is a time-bounded claim on a resource, held by a **device**. Every
grant, renew and rebind writes a new, monotonically increasing **version** and
atomically supersedes the previous one. Leases do not use Badger's entry-level
TTL; their deadline is stored in the lease value and enforced explicitly so
that an expired lease remains observable until the service publishes an event
for it.

| Operation  | Effect                                                        |
|------------|---------------------------------------------------------------|
| `Grant`    | Creates version 1 of an active lease.                         |
| `Renew`    | Active lease only; extends the deadline, keeps the device, bumps the version. |
| `Rebind`   | Active lease only; moves ownership to a new device and sets a new deadline. |
| `SweepOnce`| Marks every due, still-active lease expired and publishes an event, one transaction per lease. |

## When an expiration event is published

An event for version *V* is published **only if** *V* genuinely reached its
deadline **and** was still the active version at that instant. The expiry
check, the lease's status flip (`active → expired`), the gap-free event
sequence-number allocation and the event write all happen in a single Badger
transaction. Therefore:

- a version renewed or rebound before its deadline never emits an event;
- an expired lease can no longer be renewed or rebound;
- sweeping is idempotent — a lease emits at most one event, ever.

## Resumable notifications

- Each event has a stable, gap-free sequence number (`Seq`), stored under a
  big-endian key so iteration order equals delivery order.
- A listener records the highest sequence number it has processed with `Ack`.
- `ReadExpirations(afterSeq, limit)` returns events with `Seq > afterSeq`, so a
  restarted listener resumes exactly where it left off.
- Re-reading an unacknowledged range returns the same sequence numbers and
  payload every time. Once acknowledged, an event is never pending again.
- Cursors are per-listener and move forward only.

## Storage layout

All keys live under a reserved `lease/` namespace, in four disjoint spaces:

| Key                       | Value                              |
|---------------------------|------------------------------------|
| `lease/lease/<id>`        | encoded current lease record       |
| `lease/event/<big-endian seq>` | encoded expiration event     |
| `lease/counter`           | next gap-free event sequence number |
| `lease/cursor/<listener>` | last acknowledged sequence number  |

## Consistency and crash guarantees

These are inherited directly from Badger rather than reimplemented:

- **Snapshot isolation.** Reads run in Badger transactions, so a long-lived
  read transaction keeps observing the lease and notification state as of the
  snapshot it opened, even while writers keep committing.
- **Atomic transitions.** Every state change is one transaction; a partial
  transition can never be observed.
- **WAL recovery.** Badger memtables are write-ahead logged. On open it replays
  only transactions terminated by a valid finish marker with matching CRCs and
  truncates the file at the first torn record. Consequently:
  - an unfinished renew/rebind/expiration whose WAL tail was only partially
    written is fully invisible after reopen;
  - the event counter rolls back with its event, so a recovered sweep reuses the
    sequence number rather than leaving a gap or duplicating an event;
  - a committed acknowledgement survives and the event never becomes pending
    again.
- **Compaction.** Because leases, events and cursors are ordinary key-value
  pairs, background compaction and value-log GC reclaim space without losing
  live state. The tests force `Flatten` while data exists to prove this.

## Testing

The package ships with deterministic tests driven by an injectable fake clock
(no real sleeps). The crash tests hand-build memtable WAL files using the exact
Badger on-disk record format (the encoder is verified byte-identical to
Badger's own output) and cover both a torn CRC tail and a complete-but-
uncommitted transaction missing its finish marker.

```sh
go test -race ./lease/
```
