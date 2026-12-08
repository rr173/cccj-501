/*
 * SPDX-FileCopyrightText: © 2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package lease_test

import (
	"fmt"
	"os"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/lease"
)

// Example shows the full lifecycle: grant, renew, expire and resumable
// consumption of expiration events.
func Example() {
	dir, err := os.MkdirTemp("", "lease-example")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	db, err := badger.Open(badger.DefaultOptions(dir).WithLogger(nil))
	if err != nil {
		panic(err)
	}
	defer func() { _ = db.Close() }()

	svc := lease.Open(db, lease.Options{})
	defer svc.Close()

	listener := []byte("billing")

	// Grant a lease held by device-1 for one minute.
	deadline := time.Now().Add(time.Minute)
	if err := svc.Grant([]byte("session-42"), []byte("device-1"), deadline); err != nil {
		panic(err)
	}

	// Keep it alive and move it to another device before it expires.
	if err := svc.Rebind([]byte("session-42"), []byte("device-2"), time.Now().Add(time.Minute)); err != nil {
		panic(err)
	}

	// Read any events already due (none yet, because the lease was rebound in
	// time). The first argument is the last acknowledged sequence number.
	cp, err := svc.Checkpoint(listener)
	if err != nil {
		panic(err)
	}
	if _, err := svc.ReadExpirations(cp, 100); err != nil {
		panic(err)
	}

	// Later, a sweep publishes an event for any lease whose active version
	// genuinely reached its deadline.
	if _, err := svc.SweepOnce(); err != nil {
		panic(err)
	}
	events, err := svc.ReadExpirations(cp, 100)
	if err != nil {
		panic(err)
	}
	for _, ev := range events {
		fmt.Printf("lease %s version %d held by %s expired\n",
			ev.LeaseID, ev.Version, ev.Device)
		// Persist the checkpoint so a restart resumes after this event.
		if err := svc.Ack(listener, ev.Seq); err != nil {
			panic(err)
		}
	}

	fmt.Println("done")
	// Output: done
}
