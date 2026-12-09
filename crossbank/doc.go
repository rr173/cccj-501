// Package crossbank implements atomic transfers and consistent cross-bank
// read views over two independently opened Badger databases.
//
// # Problem
//
// A deployment keeps two independent Badger directories ("bank A" and
// "bank B") holding two sets of account balances. A transfer debits one
// account in one bank and credits an account in the other. Each Badger
// transaction is atomic inside its own database, but the two databases have
// no shared transaction, so committing the two sides separately can leave a
// transfer half-applied after a crash, and a reader can observe the two sides
// at different points in time.
//
// # Protocol
//
// Every transfer is driven through an Engine that wraps the two already-open
// *badger.DB handles:
//
//  1. The request is validated (positive amount, existing accounts, no
//     overdraft, no int64 overflow) under a per-account lock stripe. Rejected
//     requests never touch either database or the journal.
//  2. A single framed, checksummed record describing the transfer is appended
//     to a dedicated write-ahead journal (its own directory, separate from
//     both Badger directories) and fsynced. This complete record is the
//     cross-bank commit point. A torn tail frame from a crashed write is
//     detected by length/CRC and truncated on open; such a record never
//     reached the commit point and no balance change is ever made for it
//     (balance application starts only after the frame is durable).
//  3. The debit is applied to the source bank in one Badger update
//     transaction that writes the new balance together with an idempotency
//     marker keyed by the journal sequence.
//  4. The credit is applied to the destination bank the same way.
//
// On Open (and therefore on every process restart) the journal is replayed:
// every complete transfer record is reconciled against the per-side markers
// and any missing side is applied. Because the balance mutation and its marker
// commit atomically inside Badger, recovery is idempotent: a side already
// applied is never mutated twice. A transfer whose journal frame is complete
// is therefore always recovered as a fully committed cross-bank transfer;
// acknowledged transfers (which return only after both sides committed) are
// always durable and complete.
//
// # Concurrency and availability
//
// Mutual exclusion is per account identity (a striped lock ordered by stripe
// index), so transfers over disjoint accounts run concurrently and transfers
// sharing an account are serialized, which prevents double spending. The
// engine never takes a process-global lock across the two database commits and
// never wraps user transactions: ordinary Badger transactions on unrelated
// keys proceed independently on both banks, including while one bank's durable
// writes stall.
//
// # Read views
//
// CrossView pins one long-lived read-only Badger transaction on each bank at
// creation. Badger's MVCC timestamps (and its read watermark, which keeps
// versions needed by open readers during compaction) guarantee that a view
// opened before a transfer keeps reading the old balances on both sides, while
// a view opened after a successful Transfer observes both the debit and the
// credit.
//
// User account keys must be non-empty and must not begin with 0x00; the
// 0x00 namespace is reserved for the engine's idempotency markers.
package crossbank
