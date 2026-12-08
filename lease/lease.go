/*
 * SPDX-FileCopyrightText: © 2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

// Package lease implements an embedded, recoverable lease service on top of a
// Badger database.
//
// A lease is a time-bounded ownership claim on a resource. It is held by a
// device until its deadline. A lease holder may [Service.Renew] the lease to
// extend the deadline, or [Service.Rebind] it to move it onto another device.
// Both operations create a new, monotonically increasing version of the lease
// and retire the previous version before it ever expires.
//
// When a lease is neither renewed nor rebound before its deadline, the service
// publishes an expiration event. An event is published for a version only if
// that version genuinely reached its deadline and was still the active version
// at that instant. A version that was renewed or replaced in time never
// produces an event.
//
// Expiration events are durable, recoverable and resumable. Each event carries
// a stable, gap-free sequence number. External listeners persist the sequence
// number of the last event they have processed ([Service.Ack]) and, after a
// restart or a reconnection, read again from exactly that point
// ([Service.ReadExpirations]). Re-reading an event that has not yet been
// acknowledged returns the same identity every time. Once acknowledged, an
// event is never delivered as pending again.
//
// All state lives in the underlying Badger database, so every state transition
// is a single Badger transaction. The service therefore inherits Badger's
// snapshot isolation: a read transaction keeps observing the lease and
// notification state as it was when the snapshot was opened, even while other
// goroutines keep writing. It also inherits Badger's crash recovery: an
// unfinished renew, rebind or expiration that only reached part of the WAL is
// truncated on reopen and becomes fully invisible, while every committed and
// acknowledged event survives without being resurrected as pending.
package lease

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/ristretto/v2/z"
)

// Key prefixes reserve the lease service's namespace inside the shared Badger
// key space. They are mutually distinct and none is a prefix of another, so the
// four key spaces never overlap.
var (
	// prefixLease holds the current record of every lease, keyed by lease ID.
	prefixLease = []byte("lease/lease/")
	// prefixEvent holds expiration events, keyed by their big-endian sequence
	// number so that an iterator yields them in delivery order.
	prefixEvent = []byte("lease/event/")
	// keyCounter stores the next gap-free event sequence number.
	keyCounter = []byte("lease/counter")
	// keyCursorPrefix stores per-listener acknowledgement cursors.
	keyCursorPrefix = []byte("lease/cursor/")
)

// Record status. Only an active lease can be renewed, rebound or expire.
const (
	statusActive  byte = 1
	statusExpired byte = 2
)

// Sentinel errors returned by the service.
var (
	// ErrLeaseNotFound is returned when no lease exists for the given ID.
	ErrLeaseNotFound = errors.New("lease: lease not found")

	// ErrLeaseExpired is returned when an operation requires an active lease
	// but the lease has already expired and an expiration event was or will be
	// published.
	ErrLeaseExpired = errors.New("lease: lease has expired")

	// ErrLeaseExists is returned by [Service.Grant] when a lease with the same
	// id already exists. An active lease must be renewed or rebound instead.
	ErrLeaseExists = errors.New("lease: lease already exists")

	// ErrEmptyID is returned when a lease ID or listener name is empty.
	ErrEmptyID = errors.New("lease: identifier must not be empty")

	// ErrInvalidLimit is returned when a read batch limit is zero.
	ErrInvalidLimit = errors.New("lease: limit must be greater than zero")
)

// Clock returns the current time. It is an interface so tests can drive
// expiration deterministically without sleeping. Production callers leave it
// nil and the service uses the wall clock.
type Clock interface {
	Now() time.Time
}

// wallClock implements Clock using the system clock.
type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

// Lease is the current state of a lease as observed by a reader.
type Lease struct {
	// ID is the stable identifier of the lease. It never changes across
	// renewals and rebinds.
	ID []byte
	// Version is incremented on every successful grant, renew and rebind.
	Version uint64
	// Device is the current owner of the lease.
	Device []byte
	// ExpiresAt is the absolute deadline of the current version.
	ExpiresAt time.Time
	// Expired reports whether the lease has reached its deadline and an
	// expiration event has been published.
	Expired bool
}

// ExpirationEvent describes the expiration of one lease version.
type ExpirationEvent struct {
	// Seq is the stable, gap-free sequence number of the event. It is unique
	// for the lifetime of the database and is reused on every re-read until the
	// event is acknowledged.
	Seq uint64
	// LeaseID is the lease whose active version expired.
	LeaseID []byte
	// Version is the lease version that expired.
	Version uint64
	// Device was the owner of the lease when it expired.
	Device []byte
	// ExpiredAt is the deadline that the version reached.
	ExpiredAt time.Time
}

// Options configures a [Service].
type Options struct {
	// Clock supplies the current time. Defaults to the wall clock.
	Clock Clock
	// SweepInterval controls the background loop that finds leases whose
	// deadline has passed and publishes their expiration events. Zero disables
	// the background loop; callers then drive expiration manually through
	// [Service.SweepOnce].
	SweepInterval time.Duration
}

// Service manages leases and their expiration events inside one Badger
// database. It is safe for concurrent use.
type Service struct {
	db     *badger.DB
	clock  Clock
	logger badger.Logger

	closer *z.Closer
}

// Open wraps an already opened Badger database in a lease service. The service
// does not take ownership of db: the caller remains responsible for closing it
// after [Service.Close].
//
// When opts.SweepInterval is non-zero a background goroutine is started which
// periodically runs [Service.SweepOnce].
func Open(db *badger.DB, opts Options) *Service {
	clock := opts.Clock
	if clock == nil {
		clock = wallClock{}
	}
	s := &Service{
		db:     db,
		clock:  clock,
		logger: db.Opts().Logger,
		closer: z.NewCloser(1),
	}
	if opts.SweepInterval > 0 {
		go s.sweepLoop(opts.SweepInterval)
	} else {
		// Nothing will call Done; balance the closer immediately so Close does
		// not block waiting for a goroutine that was never started.
		s.closer.Done()
	}
	return s
}

// Close stops the background sweeper. It does not close the underlying
// database. It is safe to call multiple times.
func (s *Service) Close() {
	s.closer.SignalAndWait()
}

// now returns the current time as seconds since the Unix epoch, the unit in
// which lease deadlines are stored.
func (s *Service) now() uint64 {
	return uint64(s.clock.Now().Unix())
}

// sweepLoop periodically sweeps until the service is closed. A ticker aligned
// to the configured interval bounds how late an expiration is noticed.
func (s *Service) sweepLoop(interval time.Duration) {
	defer s.closer.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.closer.HasBeenClosed():
			return
		case <-ticker.C:
			if _, err := s.SweepOnce(); err != nil && s.logger != nil {
				s.logger.Errorf("lease: background sweep failed: %v", err)
			}
		}
	}
}

// leaseRecord is the value stored under prefixLease + ID.
//
// Layout, all integers big-endian:
//
//	magic   [2]byte  = "LR"
//	version uint64
//	expires uint64   // Unix seconds
//	status  byte
//	device  []byte   // remainder
type leaseRecord struct {
	version uint64
	expires uint64
	status  byte
	device  []byte
}

var leaseMagic = [2]byte{'L', 'R'}

func (r leaseRecord) encode() []byte {
	out := make([]byte, 2+8+8+1+len(r.device))
	copy(out[0:2], leaseMagic[:])
	binary.BigEndian.PutUint64(out[2:10], r.version)
	binary.BigEndian.PutUint64(out[10:18], r.expires)
	out[18] = r.status
	copy(out[19:], r.device)
	return out
}

func decodeLeaseRecord(raw []byte) (leaseRecord, error) {
	if len(raw) < 19 || raw[0] != leaseMagic[0] || raw[1] != leaseMagic[1] {
		return leaseRecord{}, errors.New("lease: corrupt lease record")
	}
	return leaseRecord{
		version: binary.BigEndian.Uint64(raw[2:10]),
		expires: binary.BigEndian.Uint64(raw[10:18]),
		status:  raw[18],
		device:  append([]byte(nil), raw[19:]...),
	}, nil
}

// eventRecord is the value stored under prefixEvent + big-endian(seq).
//
// Layout, all integers big-endian:
//
//	magic     [2]byte  = "LE"
//	version   uint64
//	expiredAt uint64   // Unix seconds
//	idLen     uint32
//	leaseID   [idLen]byte
//	device    []byte   // remainder
type eventRecord struct {
	seq       uint64
	version   uint64
	expiredAt uint64
	leaseID   []byte
	device    []byte
}

var eventMagic = [2]byte{'L', 'E'}

func (e eventRecord) encode() []byte {
	out := make([]byte, 2+8+8+4+len(e.leaseID)+len(e.device))
	copy(out[0:2], eventMagic[:])
	binary.BigEndian.PutUint64(out[2:10], e.version)
	binary.BigEndian.PutUint64(out[10:18], e.expiredAt)
	binary.BigEndian.PutUint32(out[18:22], uint32(len(e.leaseID)))
	off := 22
	off += copy(out[off:], e.leaseID)
	copy(out[off:], e.device)
	return out
}

func decodeEventRecord(seq uint64, raw []byte) (eventRecord, error) {
	if len(raw) < 22 || raw[0] != eventMagic[0] || raw[1] != eventMagic[1] {
		return eventRecord{}, errors.New("lease: corrupt expiration event")
	}
	idLen := binary.BigEndian.Uint32(raw[18:22])
	if int(22+idLen) > len(raw) {
		return eventRecord{}, errors.New("lease: corrupt expiration event length")
	}
	return eventRecord{
		seq:       seq,
		version:   binary.BigEndian.Uint64(raw[2:10]),
		expiredAt: binary.BigEndian.Uint64(raw[10:18]),
		leaseID:   append([]byte(nil), raw[22:22+idLen]...),
		device:    append([]byte(nil), raw[22+idLen:]...),
	}, nil
}

func leaseKey(id []byte) []byte {
	out := make([]byte, 0, len(prefixLease)+len(id))
	out = append(out, prefixLease...)
	return append(out, id...)
}

// eventKey builds the storage key for an event. The sequence number is encoded
// big-endian so the natural key order matches event order.
func eventKey(seq uint64) []byte {
	out := make([]byte, len(prefixEvent)+8)
	copy(out, prefixEvent)
	binary.BigEndian.PutUint64(out[len(prefixEvent):], seq)
	return out
}

func parseEventSeq(key []byte) (uint64, error) {
	if len(key) != len(prefixEvent)+8 {
		return 0, errors.New("lease: corrupt event key")
	}
	return binary.BigEndian.Uint64(key[len(prefixEvent):]), nil
}

func cursorKey(listener []byte) []byte {
	out := make([]byte, 0, len(keyCursorPrefix)+len(listener))
	out = append(out, keyCursorPrefix...)
	return append(out, listener...)
}

// withRetry runs fn inside serializable Badger update transactions, retrying
// with the supplied backoff whenever Badger reports an optimistic conflict.
// Any other error, including one returned by fn, is propagated unchanged.
func withRetry(db *badger.DB, backoff time.Duration, fn func(txn *badger.Txn) error) error {
	for {
		err := db.Update(fn)
		if !errors.Is(err, badger.ErrConflict) {
			return err
		}
		time.Sleep(backoff)
	}
}

// retryInterval is the small pause between conflicting transaction attempts.
const retryInterval = time.Millisecond

// Grant creates a new active lease for id, held by device and expiring at
// deadline. Granting an id that already has a lease fails with
// [ErrLeaseExists]: an active lease must be renewed or rebound instead, and an
// expired lease keeps its tombstone so that its expiration event stays
// unambiguous.
func (s *Service) Grant(id, device []byte, deadline time.Time) error {
	if len(id) == 0 {
		return ErrEmptyID
	}
	return withRetry(s.db, retryInterval, func(txn *badger.Txn) error {
		key := leaseKey(id)
		item, err := txn.Get(key)
		if err == nil {
			// A lease (active or expired) already occupies this id. Read it to
			// surface any storage corruption, then reject the duplicate grant.
			raw, gerr := item.ValueCopy(nil)
			if gerr != nil {
				return gerr
			}
			if _, derr := decodeLeaseRecord(raw); derr != nil {
				return derr
			}
			return fmt.Errorf("%w: %q", ErrLeaseExists, id)
		}
		if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		rec := leaseRecord{
			version: 1,
			expires: uint64(deadline.Unix()),
			status:  statusActive,
			device:  append([]byte(nil), device...),
		}
		return txn.Set(key, rec.encode())
	})
}

// loadActiveLease reads the current record for id inside txn, translating
// Badger's "key not found" into [ErrLeaseNotFound]. The returned record is a
// decoded copy and may be mutated freely.
func loadActiveLease(txn *badger.Txn, id []byte) (leaseRecord, error) {
	item, err := txn.Get(leaseKey(id))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return leaseRecord{}, fmt.Errorf("%w: %q", ErrLeaseNotFound, id)
	}
	if err != nil {
		return leaseRecord{}, err
	}
	raw, err := item.ValueCopy(nil)
	if err != nil {
		return leaseRecord{}, err
	}
	return decodeLeaseRecord(raw)
}

// mutate applies a renew-or-rebind transition. The lease must currently be
// active and its deadline must not have passed. A new record is written with
// version+1, the new deadline and the new device, so the old version is
// superseded atomically and can never be observed as an expired active
// version. When device is nil the current device is preserved (a renew); a
// non-nil device replaces it (a rebind).
func (s *Service) mutate(id, device []byte, deadline time.Time) error {
	if len(id) == 0 {
		return ErrEmptyID
	}
	now := s.now()
	return withRetry(s.db, retryInterval, func(txn *badger.Txn) error {
		rec, err := loadActiveLease(txn, id)
		if err != nil {
			return err
		}
		if rec.status != statusActive {
			return fmt.Errorf("%w: %q", ErrLeaseExpired, id)
		}
		// The wall-clock check makes renewing an already-due lease fail even
		// before the sweeper has marked it expired.
		if rec.expires <= now {
			return fmt.Errorf("%w: %q", ErrLeaseExpired, id)
		}
		nextDevice := rec.device
		if device != nil {
			nextDevice = append([]byte(nil), device...)
		}
		next := leaseRecord{
			version: rec.version + 1,
			expires: uint64(deadline.Unix()),
			status:  statusActive,
			device:  nextDevice,
		}
		return txn.Set(leaseKey(id), next.encode())
	})
}

// Renew extends the active lease id with a new deadline without changing its
// device. It fails with [ErrLeaseExpired] if the lease has already expired or
// been replaced.
func (s *Service) Renew(id []byte, deadline time.Time) error {
	return s.mutate(id, nil, deadline)
}

// Rebind moves the active lease id onto device and sets a new deadline. It
// fails with [ErrLeaseExpired] if the lease has already expired.
func (s *Service) Rebind(id, device []byte, deadline time.Time) error {
	return s.mutate(id, device, deadline)
}

// Lookup returns the current state of the lease id.
func (s *Service) Lookup(id []byte) (Lease, error) {
	if len(id) == 0 {
		return Lease{}, ErrEmptyID
	}
	var out Lease
	err := s.db.View(func(txn *badger.Txn) error {
		var err error
		out, err = s.lookupTxn(txn, id)
		return err
	})
	return out, err
}

// lookupTxn reads a lease through an existing transaction. Sharing the read
// logic between [Service.Lookup] and the snapshot tests guarantees they
// observe data through the same decoding path.
func (s *Service) lookupTxn(txn *badger.Txn, id []byte) (Lease, error) {
	rec, err := loadActiveLease(txn, id)
	if err != nil {
		return Lease{}, err
	}
	return Lease{
		ID:        append([]byte(nil), id...),
		Version:   rec.version,
		Device:    rec.device,
		ExpiresAt: time.Unix(int64(rec.expires), 0).UTC(),
		Expired:   rec.status == statusExpired,
	}, nil
}

// LookupVia reads a lease through a caller-provided read transaction. It is
// intended for callers that need several reads to share one snapshot; the
// transaction is not discarded by this method.
func (s *Service) LookupVia(txn *badger.Txn, id []byte) (Lease, error) {
	if len(id) == 0 {
		return Lease{}, ErrEmptyID
	}
	return s.lookupTxn(txn, id)
}

// nextEventSeq reads and advances the gap-free event counter inside txn. The
// counter and the event written with the returned number commit in the same
// transaction, so a sequence number is never persisted without its event and
// never reused.
func nextEventSeq(txn *badger.Txn) (uint64, error) {
	var seq uint64
	item, err := txn.Get(keyCounter)
	switch {
	case errors.Is(err, badger.ErrKeyNotFound):
		seq = 1
	case err != nil:
		return 0, err
	default:
		raw, gerr := item.ValueCopy(nil)
		if gerr != nil {
			return 0, gerr
		}
		if len(raw) != 8 {
			return 0, errors.New("lease: corrupt event counter")
		}
		// The stored value is the next sequence number to hand out.
		seq = binary.BigEndian.Uint64(raw)
		if seq == 0 { // Guard against an encoded zero after a manual reset.
			seq = 1
		}
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], seq+1)
	if err := txn.Set(keyCounter, buf[:]); err != nil {
		return 0, err
	}
	return seq, nil
}

// SweepOnce finds every active lease whose deadline has passed and, in one
// transaction per lease, marks it expired and publishes its expiration event.
// It returns the number of events published.
//
// The read of the lease, the expiry check, the status flip and the event write
// are one atomic transaction. Consequently an event exists for a version only
// if that version was still active and genuinely due at commit time; a renew
// or rebind that commits first simply makes the check observe the newer
// version and no event is produced for the old one.
func (s *Service) SweepOnce() (int, error) {
	now := s.now()
	var due [][]byte
	// Collect candidates under a snapshot. The mutating transactions re-read
	// each candidate, so a lease renewed between the scan and the write is
	// re-evaluated against its fresh version.
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = prefixLease
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			id := append([]byte(nil), item.Key()[len(prefixLease):]...)
			due = append(due, id)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}

	published := 0
	for _, id := range due {
		didExpire, err := s.expireOne(id, now)
		if err != nil {
			return published, err
		}
		if didExpire {
			published++
		}
	}
	return published, nil
}

// expireOne expires a single lease if it is still active and due. The boolean
// reports whether an event was published. It is idempotent: running it again on
// an already expired or a renewed lease publishes nothing.
func (s *Service) expireOne(id []byte, now uint64) (bool, error) {
	var didExpire bool
	err := withRetry(s.db, retryInterval, func(txn *badger.Txn) error {
		didExpire = false
		rec, err := loadActiveLease(txn, id)
		if err != nil {
			return err
		}
		// Already swept, or renewed/rebound to a newer active version. Either
		// way there is nothing to publish in this transaction.
		if rec.status != statusActive || rec.expires > now {
			return nil
		}
		seq, err := nextEventSeq(txn)
		if err != nil {
			return err
		}
		ev := eventRecord{
			seq:       seq,
			version:   rec.version,
			expiredAt: rec.expires,
			leaseID:   append([]byte(nil), id...),
			device:    rec.device,
		}
		if err := txn.Set(eventKey(seq), ev.encode()); err != nil {
			return err
		}
		rec.status = statusExpired
		if err := txn.Set(leaseKey(id), rec.encode()); err != nil {
			return err
		}
		didExpire = true
		return nil
	})
	return didExpire, err
}

// ReadExpirations returns up to limit expiration events with sequence numbers
// greater than afterSeq. Events are returned in ascending sequence order.
//
// Pass the cursor previously obtained from [Service.Ack] (or zero on the first
// read) to resume from the last acknowledged event. Because the events and
// their sequence numbers are stored durably, re-reading the same range before
// acknowledging returns events with identical sequence numbers and content.
func (s *Service) ReadExpirations(afterSeq uint64, limit int) ([]ExpirationEvent, error) {
	if limit <= 0 {
		return nil, ErrInvalidLimit
	}
	out := make([]ExpirationEvent, 0, limit)
	err := s.db.View(func(txn *badger.Txn) error {
		var err error
		out, err = s.readExpirationsTxn(txn, afterSeq, limit)
		return err
	})
	return out, err
}

// ReadExpirationsVia reads expiration events through a caller-provided read
// transaction, so the read shares the transaction's snapshot. The transaction
// is not discarded by this method.
func (s *Service) ReadExpirationsVia(txn *badger.Txn, afterSeq uint64,
	limit int,
) ([]ExpirationEvent, error) {
	if limit <= 0 {
		return nil, ErrInvalidLimit
	}
	return s.readExpirationsTxn(txn, afterSeq, limit)
}

// readExpirationsTxn contains the shared scan logic.
func (s *Service) readExpirationsTxn(txn *badger.Txn, afterSeq uint64,
	limit int,
) ([]ExpirationEvent, error) {
	out := make([]ExpirationEvent, 0, limit)
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefixEvent
	opts.PrefetchValues = true
	it := txn.NewIterator(opts)
	defer it.Close()
	// Seek to the first key strictly greater than eventKey(afterSeq). The
	// event keys are ordered by big-endian sequence number.
	start := eventKey(afterSeq)
	for it.Seek(start); it.Valid() && len(out) < limit; it.Next() {
		item := it.Item()
		seq, err := parseEventSeq(item.Key())
		if err != nil {
			return nil, err
		}
		if seq <= afterSeq {
			// Seek lands on or after start; with gap-free keys this only
			// happens when afterSeq itself still exists, so skip it.
			continue
		}
		raw, err := item.ValueCopy(nil)
		if err != nil {
			return nil, err
		}
		rec, err := decodeEventRecord(seq, raw)
		if err != nil {
			return nil, err
		}
		out = append(out, ExpirationEvent{
			Seq:       rec.seq,
			LeaseID:   rec.leaseID,
			Version:   rec.version,
			Device:    rec.device,
			ExpiredAt: time.Unix(int64(rec.expiredAt), 0).UTC(),
		})
	}
	return out, nil
}

// Ack records that listener has processed every event up to and including seq.
// Subsequent [Service.ReadExpirations] calls for that listener start after seq.
// Acknowledging is itself a committed transaction, so once it returns the event
// never resurfaces as pending, including after a crash and reopen.
//
// Cursors only move forward: acknowledging a smaller sequence number than the
// one already stored is ignored.
func (s *Service) Ack(listener []byte, seq uint64) error {
	if len(listener) == 0 {
		return ErrEmptyID
	}
	return withRetry(s.db, retryInterval, func(txn *badger.Txn) error {
		key := cursorKey(listener)
		if item, err := txn.Get(key); err == nil {
			raw, gerr := item.ValueCopy(nil)
			if gerr != nil {
				return gerr
			}
			if len(raw) == 8 && binary.BigEndian.Uint64(raw) >= seq {
				return nil // Cursor already at or beyond seq.
			}
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], seq)
		return txn.Set(key, buf[:])
	})
}

// Checkpoint returns the sequence number last acknowledged by listener, or zero
// if the listener has never acknowledged an event.
func (s *Service) Checkpoint(listener []byte) (uint64, error) {
	if len(listener) == 0 {
		return 0, ErrEmptyID
	}
	var checkpoint uint64
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(cursorKey(listener))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		raw, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		if len(raw) == 8 {
			checkpoint = binary.BigEndian.Uint64(raw)
		}
		return nil
	})
	return checkpoint, err
}
