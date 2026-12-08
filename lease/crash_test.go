/*
 * SPDX-FileCopyrightText: © 2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package lease

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4"
)

// openFixtureDB opens a database whose directory already contains a hand-built
// memtable WAL, forcing Badger down its crash-recovery replay path.
func openFixtureDB(t *testing.T, dir string, clock *fakeClock) (*badger.DB, *Service) {
	t.Helper()
	db, err := badger.Open(badger.DefaultOptions(dir).
		WithSyncWrites(true).
		WithLoggingLevel(badger.ERROR))
	require.NoError(t, err)
	return db, Open(db, Options{Clock: clock})
}

// leaseEntry builds a WAL record writing an encoded lease record for id.
func leaseEntry(id []byte, rec leaseRecord) walEntry {
	return walEntry{
		key:   leaseKey(id),
		value: rec.encode(),
	}
}

// eventEntry builds a WAL record writing an encoded expiration event at seq.
func eventEntry(ev eventRecord) walEntry {
	return walEntry{
		key:   eventKey(ev.seq),
		value: ev.encode(),
	}
}

func counterEntry(next uint64) walEntry {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], next)
	return walEntry{key: keyCounter, value: buf[:]}
}

func cursorEntry(listener []byte, seq uint64) walEntry {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], seq)
	return walEntry{key: cursorKey(listener), value: buf[:]}
}

// TestReplayAcceptsWellFormedFixture is a control test: a WAL of complete,
// committed transactions is replayed faithfully, proving the hand-built
// fixtures match Badger's real format before any corruption is introduced.
func TestReplayAcceptsWellFormedFixture(t *testing.T) {
	clock := newFakeClock()
	dir := t.TempDir()

	deadline := uint64(clock.Now().Add(time.Minute).Unix())
	b := newWALBuilder()
	// Transaction 1: grant an active lease.
	b.AppendTxn(walTxn{
		commitTs: 1,
		entries: []walEntry{
			leaseEntry([]byte("res"), leaseRecord{
				version: 1, expires: deadline, status: statusActive, device: []byte("dev-1"),
			}),
		},
	})
	_, err := b.WriteTo(dir)
	require.NoError(t, err)

	db, s := openFixtureDB(t, dir, clock)
	defer s.Close()
	defer func() { require.NoError(t, db.Close()) }()

	got, err := s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.Equal(t, uint64(1), got.Version)
	require.Equal(t, []byte("dev-1"), got.Device)
	require.False(t, got.Expired)
}

// TestPartialWALTailDropsUnfinishedRenew places a fully committed grant in the
// WAL followed by a renewal transaction whose tail was never fully written. On
// reopen the partial renewal is truncated away and the lease remains at its
// original version; no expiration event leaks from the unfinished write.
func TestPartialWALTailDropsUnfinishedRenew(t *testing.T) {
	clock := newFakeClock()
	dir := t.TempDir()

	firstDeadline := uint64(clock.Now().Add(time.Minute).Unix())
	renewedDeadline := uint64(clock.Now().Add(10 * time.Minute).Unix())

	b := newWALBuilder()
	// Committed transaction: the original grant.
	b.AppendTxn(walTxn{
		commitTs: 1,
		entries: []walEntry{
			leaseEntry([]byte("res"), leaseRecord{
				version: 1, expires: firstDeadline, status: statusActive, device: []byte("dev-1"),
			}),
		},
	})
	// Torn transaction: the renewal, with no finish marker and a truncated CRC.
	b.AppendRaw(partialTxnBytes(walTxn{
		commitTs: 2,
		entries: []walEntry{
			leaseEntry([]byte("res"), leaseRecord{
				version: 2, expires: renewedDeadline, status: statusActive, device: []byte("dev-1"),
			}),
		},
	}))
	_, err := b.WriteTo(dir)
	require.NoError(t, err)

	db, s := openFixtureDB(t, dir, clock)
	defer s.Close()
	defer func() { require.NoError(t, db.Close()) }()

	got, err := s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.Equal(t, uint64(1), got.Version, "torn renewal must be invisible")
	require.Equal(t, firstDeadline, uint64(got.ExpiresAt.Unix()))
	require.Equal(t, []byte("dev-1"), got.Device)
	require.False(t, got.Expired)

	events, err := s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Empty(t, events)

	// The lease is still genuinely usable: a clean renew now commits and bumps
	// the version, proving replay left the database in a consistent state.
	require.NoError(t, s.Renew([]byte("res"), clock.Now().Add(5*time.Minute)))
	got, err = s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.Equal(t, uint64(2), got.Version)
}

// TestPartialWALTailDropsUnfinishedExpiration tears an entire sweep
// transaction (counter increment + event + status flip). On reopen none of it
// is visible, and a later clean sweep publishes exactly one event reusing
// sequence number 1 because the counter rollback was atomic too.
func TestPartialWALTailDropsUnfinishedExpiration(t *testing.T) {
	clock := newFakeClock()
	dir := t.TempDir()

	deadline := uint64(clock.Now().Add(time.Minute).Unix())
	ev := eventRecord{
		seq: 1, version: 1, expiredAt: deadline,
		leaseID: []byte("res"), device: []byte("dev-1"),
	}

	b := newWALBuilder()
	// Committed grant.
	b.AppendTxn(walTxn{
		commitTs: 1,
		entries: []walEntry{
			leaseEntry([]byte("res"), leaseRecord{
				version: 1, expires: deadline, status: statusActive, device: []byte("dev-1"),
			}),
		},
	})
	// Torn sweep: counter, event and expired status, none of it committed.
	b.AppendRaw(partialTxnBytes(walTxn{
		commitTs: 2,
		entries: []walEntry{
			counterEntry(2),
			eventEntry(ev),
			leaseEntry([]byte("res"), leaseRecord{
				version: 1, expires: deadline, status: statusExpired, device: []byte("dev-1"),
			}),
		},
	}))
	_, err := b.WriteTo(dir)
	require.NoError(t, err)

	// Advance the clock past the deadline before reopening so the clean sweep
	// below is immediately due.
	clock.advance(2 * time.Minute)
	db, s := openFixtureDB(t, dir, clock)
	defer s.Close()
	defer func() { require.NoError(t, db.Close()) }()

	got, err := s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.False(t, got.Expired, "torn expiration must not mark the lease expired")
	events, err := s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Empty(t, events, "torn expiration must not publish an event")

	// A clean sweep now fires the event exactly once with the recycled seq 1.
	n, err := s.SweepOnce()
	require.NoError(t, err)
	require.Equal(t, 1, n)
	events, err = s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, uint64(1), events[0].Seq)
	require.Equal(t, uint64(1), events[0].Version)
	require.Equal(t, []byte("res"), events[0].LeaseID)

	// Idempotent: no duplicate on a second sweep.
	n, err = s.SweepOnce()
	require.NoError(t, err)
	require.Zero(t, n)
	events, err = s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Len(t, events, 1)
}

// TestUncommittedTxnWithoutFinishMarkerDropped models a crash where every data
// record reached the WAL intact (valid CRCs) but the transaction finish marker
// did not. Replay must still discard the whole transaction, so the partial
// expiration is invisible and the later clean sweep fires exactly one event.
func TestUncommittedTxnWithoutFinishMarkerDropped(t *testing.T) {
	clock := newFakeClock()
	dir := t.TempDir()

	deadline := uint64(clock.Now().Add(time.Minute).Unix())
	ev := eventRecord{
		seq: 1, version: 1, expiredAt: deadline,
		leaseID: []byte("res"), device: []byte("dev-1"),
	}

	b := newWALBuilder()
	b.AppendTxn(walTxn{
		commitTs: 1,
		entries: []walEntry{
			leaseEntry([]byte("res"), leaseRecord{
				version: 1, expires: deadline, status: statusActive, device: []byte("dev-1"),
			}),
		},
	})
	// All CRCs valid, but the sweep's finish marker is absent.
	b.AppendRaw(uncommittedTxnBytes(walTxn{
		commitTs: 2,
		entries: []walEntry{
			counterEntry(2),
			eventEntry(ev),
			leaseEntry([]byte("res"), leaseRecord{
				version: 1, expires: deadline, status: statusExpired, device: []byte("dev-1"),
			}),
		},
	}))
	_, err := b.WriteTo(dir)
	require.NoError(t, err)

	clock.advance(2 * time.Minute)
	db, s := openFixtureDB(t, dir, clock)
	defer s.Close()
	defer func() { require.NoError(t, db.Close()) }()

	got, err := s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.False(t, got.Expired)
	events, err := s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Empty(t, events)

	n, err := s.SweepOnce()
	require.NoError(t, err)
	require.Equal(t, 1, n)
	events, err = s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, uint64(1), events[0].Seq)
}

// TestAckSurvivesTornWAL proves a committed acknowledgement is durable while a
// later torn transaction disappears: the listener's pending set never
// re-includes an already-acked event.
func TestAckSurvivesTornWAL(t *testing.T) {
	clock := newFakeClock()
	dir := t.TempDir()

	deadline := uint64(clock.Now().Add(time.Minute).Unix())
	mkEvent := func(seq uint64, id string) eventRecord {
		return eventRecord{
			seq: seq, version: 1, expiredAt: deadline,
			leaseID: []byte(id), device: []byte("d"),
		}
	}
	expiredLease := func(id string) walEntry {
		return leaseEntry([]byte(id), leaseRecord{
			version: 1, expires: deadline, status: statusExpired, device: []byte("d"),
		})
	}

	b := newWALBuilder()
	// Committed sweep transaction producing three gap-free events.
	b.AppendTxn(walTxn{
		commitTs: 1,
		entries: []walEntry{
			counterEntry(4),
			eventEntry(mkEvent(1, "a")),
			eventEntry(mkEvent(2, "b")),
			eventEntry(mkEvent(3, "c")),
			expiredLease("a"), expiredLease("b"), expiredLease("c"),
		},
	})
	// Committed acknowledgement through event 2.
	b.AppendTxn(walTxn{
		commitTs: 2,
		entries:  []walEntry{cursorEntry([]byte("w"), 2)},
	})
	// Torn unrelated grant that must never surface.
	b.AppendRaw(partialTxnBytes(walTxn{
		commitTs: 3,
		entries: []walEntry{
			leaseEntry([]byte("late"), leaseRecord{
				version: 1, expires: deadline, status: statusActive, device: []byte("d"),
			}),
		},
	}))
	_, err := b.WriteTo(dir)
	require.NoError(t, err)

	db, s := openFixtureDB(t, dir, clock)
	defer s.Close()
	defer func() { require.NoError(t, db.Close()) }()

	cp, err := s.Checkpoint([]byte("w"))
	require.NoError(t, err)
	require.Equal(t, uint64(2), cp, "committed ack must survive the crash")

	pending, err := s.ReadExpirations(cp, 100)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, uint64(3), pending[0].Seq)

	// All events remain intact and gap-free.
	all, err := s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Len(t, all, 3)

	// The torn grant is absent.
	_, err = s.Lookup([]byte("late"))
	require.ErrorIs(t, err, ErrLeaseNotFound)
}
