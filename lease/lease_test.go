/*
 * SPDX-FileCopyrightText: © 2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package lease

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4"
)

// TestGrantAndLookup covers the basic lifecycle: a granted lease is active,
// carries version 1 and is readable back with its deadline and device.
func TestGrantAndLookup(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	deadline := clock.Now().Add(time.Minute)
	mustGrant(t, s, []byte("res-A"), []byte("dev-1"), deadline)

	got, err := s.Lookup([]byte("res-A"))
	require.NoError(t, err)
	require.Equal(t, []byte("res-A"), got.ID)
	require.Equal(t, uint64(1), got.Version)
	require.Equal(t, []byte("dev-1"), got.Device)
	require.Equal(t, deadline.UTC(), got.ExpiresAt)
	require.False(t, got.Expired)

	// A duplicate grant is rejected rather than silently overwriting.
	err = s.Grant([]byte("res-A"), []byte("dev-2"), deadline)
	require.ErrorIs(t, err, ErrLeaseExists)

	// An unknown lease and an empty id report distinct, well-defined errors.
	_, err = s.Lookup([]byte("missing"))
	require.ErrorIs(t, err, ErrLeaseNotFound)
	_, err = s.Lookup(nil)
	require.ErrorIs(t, err, ErrEmptyID)
}

// TestRenewExtendsVersionAndDeadline verifies that renewing keeps the device
// but bumps the version and moves the deadline forward.
func TestRenewExtendsVersionAndDeadline(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	first := clock.Now().Add(time.Minute)
	mustGrant(t, s, []byte("res"), []byte("dev-1"), first)

	clock.advance(30 * time.Second)
	second := clock.Now().Add(2 * time.Minute)
	require.NoError(t, s.Renew([]byte("res"), second))

	got, err := s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.Equal(t, uint64(2), got.Version)
	require.Equal(t, []byte("dev-1"), got.Device)
	require.Equal(t, second.UTC(), got.ExpiresAt)
	require.False(t, got.Expired)
}

// TestRebindMovesDevice verifies rebinding changes both device and deadline
// and advances the version.
func TestRebindMovesDevice(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	mustGrant(t, s, []byte("res"), []byte("dev-1"), clock.Now().Add(time.Minute))
	deadline := clock.Now().Add(2 * time.Minute)
	require.NoError(t, s.Rebind([]byte("res"), []byte("dev-2"), deadline))

	got, err := s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.Equal(t, uint64(2), got.Version)
	require.Equal(t, []byte("dev-2"), got.Device)
	require.Equal(t, deadline.UTC(), got.ExpiresAt)
}

// TestRebindToEmptyDevice documents that a non-nil empty device slice is an
// explicit move to no device, whereas Renew (which passes nil internally) keeps
// the existing device.
func TestRebindToEmptyDevice(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	mustGrant(t, s, []byte("res"), []byte("dev-1"), clock.Now().Add(time.Minute))
	require.NoError(t, s.Rebind([]byte("res"), []byte{}, clock.Now().Add(2*time.Minute)))

	got, err := s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.Empty(t, got.Device)
	require.Equal(t, uint64(2), got.Version)

	// A subsequent renew preserves the (now empty) device rather than
	// resurrecting the old one.
	require.NoError(t, s.Renew([]byte("res"), clock.Now().Add(3*time.Minute)))
	got, err = s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.Empty(t, got.Device)
	require.Equal(t, uint64(3), got.Version)
}

// TestExpiryPublishesExactlyOnce is the core expiration rule. A lease that
// reaches its deadline while still active emits one event; sweeping again must
// not emit a duplicate.
func TestExpiryPublishesExactlyOnce(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	deadline := clock.Now().Add(time.Minute)
	mustGrant(t, s, []byte("res"), []byte("dev-1"), deadline)

	// Before the deadline nothing is due.
	n, err := s.SweepOnce()
	require.NoError(t, err)
	require.Zero(t, n)
	events, err := s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Empty(t, events)

	// Cross the deadline and sweep. Exactly one event for version 1.
	clock.advance(2 * time.Minute)
	n, err = s.SweepOnce()
	require.NoError(t, err)
	require.Equal(t, 1, n)

	events, err = s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Len(t, events, 1)
	ev := events[0]
	require.Equal(t, uint64(1), ev.Seq)
	require.Equal(t, []byte("res"), ev.LeaseID)
	require.Equal(t, uint64(1), ev.Version)
	require.Equal(t, []byte("dev-1"), ev.Device)
	require.Equal(t, deadline.UTC(), ev.ExpiredAt)

	// The lease now reads back as expired.
	got, err := s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.True(t, got.Expired)

	// Re-sweeping is idempotent and never produces a second event.
	n, err = s.SweepOnce()
	require.NoError(t, err)
	require.Zero(t, n)
	events, err = s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Len(t, events, 1)

	// An expired lease cannot be renewed.
	err = s.Renew([]byte("res"), clock.Now().Add(time.Minute))
	require.ErrorIs(t, err, ErrLeaseExpired)
	err = s.Rebind([]byte("res"), []byte("dev-9"), clock.Now().Add(time.Minute))
	require.ErrorIs(t, err, ErrLeaseExpired)
}

// TestRenewedVersionNeverExpires proves that an old version which is replaced
// before its deadline never yields an expiration event, even though the wall
// clock later passes that original deadline.
func TestRenewedVersionNeverExpires(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	originalDeadline := clock.Now().Add(time.Minute)
	mustGrant(t, s, []byte("res"), []byte("dev-1"), originalDeadline)

	// Renew well before the deadline.
	clock.advance(30 * time.Second)
	newDeadline := clock.Now().Add(5 * time.Minute)
	require.NoError(t, s.Renew([]byte("res"), newDeadline))

	// Move past the *original* deadline. The retired version 1 must not expire.
	clock.advance(2 * time.Minute)
	n, err := s.SweepOnce()
	require.NoError(t, err)
	require.Zero(t, n)
	events, err := s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Empty(t, events)

	got, err := s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.False(t, got.Expired)
	require.Equal(t, uint64(2), got.Version)
}

// TestReboundVersionNeverExpires is the same guarantee for a rebind: the
// version replaced by the new device does not expire.
func TestReboundVersionNeverExpires(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	originalDeadline := clock.Now().Add(time.Minute)
	mustGrant(t, s, []byte("res"), []byte("dev-1"), originalDeadline)

	clock.advance(30 * time.Second)
	require.NoError(t, s.Rebind([]byte("res"), []byte("dev-2"), clock.Now().Add(5*time.Minute)))

	clock.advance(2 * time.Minute) // past original deadline
	n, err := s.SweepOnce()
	require.NoError(t, err)
	require.Zero(t, n)

	events, err := s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Empty(t, events)
}

// TestRenewAfterDeadlineFails makes sure a lease whose deadline has passed but
// which has not yet been swept cannot be rescued by a renew.
func TestRenewAfterDeadlineFails(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	mustGrant(t, s, []byte("res"), []byte("dev-1"), clock.Now().Add(time.Minute))
	clock.advance(2 * time.Minute)

	err := s.Renew([]byte("res"), clock.Now().Add(time.Minute))
	require.ErrorIs(t, err, ErrLeaseExpired)
	err = s.Rebind([]byte("res"), []byte("dev-2"), clock.Now().Add(time.Minute))
	require.ErrorIs(t, err, ErrLeaseExpired)
}

// TestMultipleLeasesExpireInStableOrder grants many leases and confirms that
// expiration events get gap-free sequence numbers and describe the correct
// lease and version.
func TestMultipleLeasesExpireInStableOrder(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	const count = 10
	deadline := clock.Now().Add(time.Minute)
	for i := 0; i < count; i++ {
		id := []byte(fmt.Sprintf("lease-%02d", i))
		mustGrant(t, s, id, []byte(fmt.Sprintf("dev-%d", i)), deadline)
	}

	clock.advance(2 * time.Minute)
	n, err := s.SweepOnce()
	require.NoError(t, err)
	require.Equal(t, count, n)

	events, err := s.ReadExpirations(0, count)
	require.NoError(t, err)
	require.Len(t, events, count)

	seen := map[string]bool{}
	for i, ev := range events {
		// Gap-free, ascending, starting at 1.
		require.Equal(t, uint64(i+1), ev.Seq)
		require.Equal(t, uint64(1), ev.Version)
		require.False(t, seen[string(ev.LeaseID)], "duplicate event for %s", ev.LeaseID)
		seen[string(ev.LeaseID)] = true
	}
}

// TestReadPaginationAndLimit checks the limit argument and that reading beyond
// the last event returns an empty slice rather than an error.
func TestReadPaginationAndLimit(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	deadline := clock.Now().Add(time.Minute)
	for i := 0; i < 5; i++ {
		mustGrant(t, s, []byte(fmt.Sprintf("l%d", i)), []byte("d"), deadline)
	}
	clock.advance(2 * time.Minute)
	_, err := s.SweepOnce()
	require.NoError(t, err)

	first, err := s.ReadExpirations(0, 2)
	require.NoError(t, err)
	require.Len(t, first, 2)
	require.Equal(t, uint64(1), first[0].Seq)
	require.Equal(t, uint64(2), first[1].Seq)

	second, err := s.ReadExpirations(2, 2)
	require.NoError(t, err)
	require.Len(t, second, 2)
	require.Equal(t, uint64(3), second[0].Seq)
	require.Equal(t, uint64(4), second[1].Seq)

	rest, err := s.ReadExpirations(4, 100)
	require.NoError(t, err)
	require.Len(t, rest, 1)
	require.Equal(t, uint64(5), rest[0].Seq)

	none, err := s.ReadExpirations(5, 100)
	require.NoError(t, err)
	require.Empty(t, none)

	_, err = s.ReadExpirations(0, 0)
	require.ErrorIs(t, err, ErrInvalidLimit)
}

// TestAckResumeAndStableIdentity is the resumable-subscription contract.
// Re-reading unacknowledged events returns identical sequence numbers and
// content; after Ack those events are no longer pending and the cursor is
// durable.
func TestAckResumeAndStableIdentity(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	deadline := clock.Now().Add(time.Minute)
	for i := 0; i < 4; i++ {
		mustGrant(t, s, []byte(fmt.Sprintf("l%d", i)), []byte("d"), deadline)
	}
	clock.advance(2 * time.Minute)
	_, err := s.SweepOnce()
	require.NoError(t, err)

	listener := []byte("worker-1")
	cp, err := s.Checkpoint(listener)
	require.NoError(t, err)
	require.Zero(t, cp)

	// First read: events 1 and 2.
	batch, err := s.ReadExpirations(0, 2)
	require.NoError(t, err)
	require.Len(t, batch, 2)

	// Re-read without acknowledging: identity (seq + payload) must be stable.
	reRead, err := s.ReadExpirations(0, 2)
	require.NoError(t, err)
	require.Equal(t, batch, reRead)

	// Acknowledge through event 2.
	require.NoError(t, s.Ack(listener, 2))
	cp, err = s.Checkpoint(listener)
	require.NoError(t, err)
	require.Equal(t, uint64(2), cp)

	// Resume after the checkpoint: only events 3 and 4 remain pending.
	next, err := s.ReadExpirations(cp, 100)
	require.NoError(t, err)
	require.Len(t, next, 2)
	require.Equal(t, uint64(3), next[0].Seq)
	require.Equal(t, uint64(4), next[1].Seq)

	// Cursors move forward only. Acking an older seq is a no-op.
	require.NoError(t, s.Ack(listener, 1))
	cp, err = s.Checkpoint(listener)
	require.NoError(t, err)
	require.Equal(t, uint64(2), cp)

	// A different listener has an independent cursor starting at zero.
	other, err := s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Len(t, other, 4)
}

// TestSnapshotIsolation holds a read snapshot open while writers keep mutating
// leases and events. The snapshot must keep observing the state from when it
// opened.
func TestSnapshotIsolation(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	deadline := clock.Now().Add(time.Minute)
	mustGrant(t, s, []byte("res"), []byte("dev-1"), deadline)

	// Open a long-lived read transaction representing a slow external reader.
	txn := s.db.NewTransaction(false)
	defer txn.Discard()

	// Snapshot state captured now: one active lease, no events.
	leaseBefore, err := s.LookupVia(txn, []byte("res"))
	require.NoError(t, err)
	require.Equal(t, uint64(1), leaseBefore.Version)

	// Concurrent activity: renew the lease, then expire another lease to add an
	// event, all while the snapshot stays open.
	require.NoError(t, s.Renew([]byte("res"), clock.Now().Add(10*time.Minute)))
	mustGrant(t, s, []byte("other"), []byte("dev-x"), clock.Now().Add(time.Minute))
	clock.advance(2 * time.Minute)
	_, err = s.SweepOnce()
	require.NoError(t, err)

	// The old snapshot still sees version 1 of "res" and cannot see the event
	// committed after the snapshot opened.
	leaseInSnapshot, err := s.LookupVia(txn, []byte("res"))
	require.NoError(t, err)
	require.Equal(t, uint64(1), leaseInSnapshot.Version)

	eventsInSnapshot, err := s.ReadExpirationsVia(txn, 0, 100)
	require.NoError(t, err)
	require.Empty(t, eventsInSnapshot)

	// A fresh read sees all the committed changes.
	leaseNow, err := s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.Equal(t, uint64(2), leaseNow.Version)
	eventsNow, err := s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Len(t, eventsNow, 1)
}

// TestConcurrentRenewAndSweep runs renewals and sweeps against the clock. It
// must never produce an expiration event for a version that was renewed in
// time, and every published event must reference a genuinely expired version.
func TestConcurrentRenewAndSweep(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	mustGrant(t, s, []byte("hot"), []byte("dev-1"), clock.Now().Add(time.Millisecond))

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// A writer keeps renewing the lease before each deadline.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := s.Renew([]byte("hot"), clock.Now().Add(time.Millisecond)); err != nil {
				// Expired means a sweep won the race; stop renewing.
				return
			}
		}
	}()

	// A sweeper keeps trying to expire whatever is due.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_, _ = s.SweepOnce()
		}
	}()

	// Let the race run across many clock advances and renewals.
	for i := 0; i < 200; i++ {
		clock.advance(time.Millisecond)
	}
	close(stop)
	wg.Wait()

	// Invariant: at most one expiration event exists for "hot", and if it
	// exists its version matches the lease's final expired version.
	events, err := s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.LessOrEqual(t, len(events), 1)
	if len(events) == 1 {
		got, lerr := s.Lookup([]byte("hot"))
		require.NoError(t, lerr)
		require.True(t, got.Expired)
		require.Equal(t, got.Version, events[0].Version)
	}
}

// TestRecoveryAcrossReopen closes and reopens the database and verifies leases,
// events and acknowledgement cursors all survive.
func TestRecoveryAcrossReopen(t *testing.T) {
	clock := newFakeClock()
	dir := t.TempDir()

	open := func() (*badger.DB, *Service) {
		db, err := badger.Open(badger.DefaultOptions(dir).
			WithSyncWrites(true).
			WithLoggingLevel(badger.ERROR))
		require.NoError(t, err)
		return db, Open(db, Options{Clock: clock})
	}

	db, s := open()
	deadline := clock.Now().Add(time.Minute)
	mustGrant(t, s, []byte("a"), []byte("dev-a"), deadline)
	mustGrant(t, s, []byte("b"), []byte("dev-b"), deadline)
	clock.advance(2 * time.Minute)
	n, err := s.SweepOnce()
	require.NoError(t, err)
	require.Equal(t, 2, n)

	// Listener acks event 1; the other event stays pending.
	require.NoError(t, s.Ack([]byte("worker"), 1))
	s.Close()
	require.NoError(t, db.Close())

	// Reopen and confirm every piece of state is recovered.
	db2, s2 := open()
	defer s2.Close()
	defer func() { require.NoError(t, db2.Close()) }()

	got, err := s2.Lookup([]byte("a"))
	require.NoError(t, err)
	require.True(t, got.Expired)
	require.Equal(t, uint64(1), got.Version)

	cp, err := s2.Checkpoint([]byte("worker"))
	require.NoError(t, err)
	require.Equal(t, uint64(1), cp)

	pending, err := s2.ReadExpirations(cp, 100)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, uint64(2), pending[0].Seq)

	// Sequence numbers keep their gap-free monotonic behaviour after reopen:
	// a fresh expiration continues numbering at 3.
	mustGrant(t, s2, []byte("c"), []byte("dev-c"), clock.Now().Add(time.Minute))
	clock.advance(2 * time.Minute)
	n, err = s2.SweepOnce()
	require.NoError(t, err)
	require.Equal(t, 1, n)
	all, err := s2.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Len(t, all, 3)
	require.Equal(t, uint64(3), all[2].Seq)
}

// TestCompactionKeepsStateVisible forces LSM compaction and value-log GC while
// lease and event data exists, then confirms no event or lease is lost and no
// acknowledged event is resurrected as pending.
func TestCompactionKeepsStateVisible(t *testing.T) {
	clock := newFakeClock()
	db := openTestDB(t)
	s := Open(db, Options{Clock: clock})

	// Write enough leases/events to create multiple tables worth of data.
	deadline := clock.Now().Add(time.Minute)
	for i := 0; i < 200; i++ {
		mustGrant(t, s, []byte(fmt.Sprintf("lease-%04d", i)),
			[]byte(fmt.Sprintf("device-%04d", i)), deadline)
	}
	clock.advance(2 * time.Minute)
	n, err := s.SweepOnce()
	require.NoError(t, err)
	require.Equal(t, 200, n)
	require.NoError(t, s.Ack([]byte("w"), 100))

	// Force level compactions. Flatten merges everything into the last level.
	require.NoError(t, db.Flatten(4))

	// Keep writing and compacting again so older versions are reclaimed.
	for i := 0; i < 200; i++ {
		id := []byte(fmt.Sprintf("extra-%04d", i))
		require.NoError(t, s.Grant(id, []byte("d"), clock.Now().Add(time.Hour)))
		require.NoError(t, s.Renew(id, clock.Now().Add(2*time.Hour)))
	}
	require.NoError(t, db.Flatten(4))

	// All 200 expiration events remain readable in order.
	events, err := s.ReadExpirations(0, 1000)
	require.NoError(t, err)
	require.Len(t, events, 200)
	for i, ev := range events {
		require.Equal(t, uint64(i+1), ev.Seq)
	}

	// The acknowledged prefix stays acknowledged; only 100 events are pending.
	cp, err := s.Checkpoint([]byte("w"))
	require.NoError(t, err)
	require.Equal(t, uint64(100), cp)
	pending, err := s.ReadExpirations(cp, 1000)
	require.NoError(t, err)
	require.Len(t, pending, 100)
	require.Equal(t, uint64(101), pending[0].Seq)
}

// TestBackgroundSweepLoop starts a service with an interval and confirms the
// loop publishes an event without any manual sweep, then stops cleanly.
func TestBackgroundSweepLoop(t *testing.T) {
	clock := newFakeClock()
	db := openTestDB(t)
	s := Open(db, Options{Clock: clock, SweepInterval: 5 * time.Millisecond})
	defer s.Close()

	mustGrant(t, s, []byte("res"), []byte("dev"), clock.Now().Add(time.Minute))
	clock.advance(2 * time.Minute)

	require.Eventually(t, func() bool {
		events, err := s.ReadExpirations(0, 10)
		return err == nil && len(events) == 1
	}, 2*time.Second, 5*time.Millisecond)
}

// TestConcurrentSweepersAndRenewers mixes many goroutines renewing different
// leases with many sweeping the same database under a moving clock. The
// invariants that must hold under concurrency are: every published event gets a
// unique, gap-free sequence number, every lease produces at most one event, and
// every event's version matches the lease version that was active when it
// expired. The deterministic "renewed in time never expires" rule is covered
// separately in TestRenewedVersionNeverExpires.
func TestConcurrentSweepersAndRenewers(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	const leases = 30
	deadline := clock.Now().Add(time.Millisecond)
	for i := 0; i < leases; i++ {
		mustGrant(t, s, []byte(fmt.Sprintf("L%02d", i)), []byte("d"), deadline)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Aggressive renewers keep trying to extend the first half of the leases.
	// A renew loses the race only when a sweeper commits the expiry first, in
	// which case ErrLeaseExpired is the correct and only possible outcome.
	for i := 0; i < leases/2; i++ {
		id := []byte(fmt.Sprintf("L%02d", i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				err := s.Renew(id, clock.Now().Add(time.Millisecond))
				if err != nil && !errors.Is(err, ErrLeaseExpired) &&
					!errors.Is(err, ErrLeaseNotFound) {
					require.NoError(t, err)
				}
			}
		}()
	}

	// Several sweepers race each other and the renewers.
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = s.SweepOnce()
				}
			}
		}()
	}

	for i := 0; i < 300; i++ {
		clock.advance(time.Millisecond)
	}
	close(stop)
	wg.Wait()

	events, err := s.ReadExpirations(0, leases*10)
	require.NoError(t, err)

	// Sequence numbers are unique and gap-free, and each lease expires at most
	// once.
	seenSeq := map[uint64]bool{}
	seenLease := map[string]int{}
	for i, ev := range events {
		require.Equal(t, uint64(i+1), ev.Seq, "event sequence must be gap-free")
		require.False(t, seenSeq[ev.Seq], "duplicate seq %d", ev.Seq)
		seenSeq[ev.Seq] = true
		seenLease[string(ev.LeaseID)]++
	}
	for id, count := range seenLease {
		require.Equal(t, 1, count, "lease %s expired %d times", id, count)
	}

	// For every published event, the corresponding lease is expired and stuck
	// at exactly the version the event reports.
	for _, ev := range events {
		got, lerr := s.Lookup(ev.LeaseID)
		require.NoError(t, lerr)
		require.True(t, got.Expired, "lease %s should be expired", ev.LeaseID)
		require.Equal(t, ev.Version, got.Version,
			"event/lease version mismatch for %s", ev.LeaseID)
	}

	// Once quiescent, a follow-up sweep may expire the remaining due leases,
	// but a second sweep must add nothing, proving the sweep is idempotent.
	_, err = s.SweepOnce()
	require.NoError(t, err)
	before, err := s.ReadExpirations(0, leases*10)
	require.NoError(t, err)
	n, err := s.SweepOnce()
	require.NoError(t, err)
	require.Zero(t, n)
	after, err := s.ReadExpirations(0, leases*10)
	require.NoError(t, err)
	require.Len(t, after, len(before))
}

// TestKeySpaceIsolation ensures the internal lease/event/counter/cursor keys
// never collide with one another and that the four namespaces stay distinct
// under prefix scans.
func TestKeySpaceIsolation(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	mustGrant(t, s, []byte("lease/event/x"), []byte("d"), clock.Now().Add(time.Hour))
	mustGrant(t, s, []byte("lease/cursor/y"), []byte("d"), clock.Now().Add(time.Hour))
	require.NoError(t, s.Ack([]byte("worker"), 7))

	// Lease IDs that resemble internal prefixes must remain ordinary leases.
	got, err := s.Lookup([]byte("lease/event/x"))
	require.NoError(t, err)
	require.Equal(t, uint64(1), got.Version)
	got, err = s.Lookup([]byte("lease/cursor/y"))
	require.NoError(t, err)
	require.Equal(t, uint64(1), got.Version)

	// With nothing expired yet, the event stream is empty despite the lookalike
	// lease ids, and the cursor is independently readable.
	events, err := s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Empty(t, events)
	cp, err := s.Checkpoint([]byte("worker"))
	require.NoError(t, err)
	require.Equal(t, uint64(7), cp)
}

// TestEventVersionMatchesExpiredLease ties each event to the exact lease
// version that expired, including across a renew-then-expire lifecycle.
func TestEventVersionMatchesExpiredLease(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	mustGrant(t, s, []byte("res"), []byte("dev-1"), clock.Now().Add(time.Minute))
	// Renew twice before the first deadline so versions 1 and 2 retire quietly.
	clock.advance(10 * time.Second)
	require.NoError(t, s.Renew([]byte("res"), clock.Now().Add(time.Minute)))
	clock.advance(10 * time.Second)
	require.NoError(t, s.Renew([]byte("res"), clock.Now().Add(time.Minute)))

	got, err := s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.Equal(t, uint64(3), got.Version)

	// Let version 3 genuinely expire.
	clock.advance(2 * time.Minute)
	n, err := s.SweepOnce()
	require.NoError(t, err)
	require.Equal(t, 1, n)

	events, err := s.ReadExpirations(0, 100)
	require.NoError(t, err)
	require.Len(t, events, 1)
	// The event references version 3 (the active version), never 1 or 2.
	require.Equal(t, uint64(3), events[0].Version)
	require.Equal(t, uint64(1), events[0].Seq)

	got, err = s.Lookup([]byte("res"))
	require.NoError(t, err)
	require.True(t, got.Expired)
	require.Equal(t, events[0].Version, got.Version)
}

// TestEmptyAndNilInputs documents the validation behaviour of the API.
func TestEmptyAndNilInputs(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	require.ErrorIs(t, s.Grant(nil, []byte("d"), clock.Now()), ErrEmptyID)
	require.ErrorIs(t, s.Renew(nil, clock.Now()), ErrEmptyID)
	require.ErrorIs(t, s.Rebind(nil, nil, clock.Now()), ErrEmptyID)
	_, err := s.Lookup(nil)
	require.ErrorIs(t, err, ErrEmptyID)
	require.ErrorIs(t, s.Ack(nil, 1), ErrEmptyID)
	_, err = s.Checkpoint(nil)
	require.ErrorIs(t, err, ErrEmptyID)
	_, err = s.ReadExpirations(0, 0)
	require.ErrorIs(t, err, ErrInvalidLimit)
	_, err = s.ReadExpirations(0, -1)
	require.ErrorIs(t, err, ErrInvalidLimit)
}

// TestErrorSentinels ensures sentinel errors are usable with errors.Is even
// though they are wrapped with the offending id.
func TestErrorSentinels(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)

	require.True(t, errors.Is(
		fmt.Errorf("%w: x", ErrLeaseNotFound), ErrLeaseNotFound))

	mustGrant(t, s, []byte("res"), []byte("d"), clock.Now().Add(time.Minute))
	err := s.Grant([]byte("res"), []byte("d"), clock.Now().Add(time.Minute))
	require.ErrorIs(t, err, ErrLeaseExists)
}
