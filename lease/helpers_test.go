/*
 * SPDX-FileCopyrightText: © 2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package lease

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4"
)

// fakeClock is a manually advanced Clock. All deadlines are expressed against
// it so tests can force expiration deterministically without real sleeps.
type fakeClock struct {
	mu  sync.RWMutex
	now time.Time
}

func newFakeClock() *fakeClock {
	// Start far from the Unix epoch so no deadline accidentally collides with
	// the zero time.
	return &fakeClock{now: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

// advance moves the clock forward by d.
func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// openTestDB creates an isolated Badger database under a fresh directory. The
// caller closes both the service (if any) and the database.
func openTestDB(t *testing.T) *badger.DB {
	t.Helper()
	dir := t.TempDir()
	opt := badger.DefaultOptions(dir).
		WithSyncWrites(true).
		WithLoggingLevel(badger.ERROR)
	db, err := badger.Open(opt)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

// newTestService opens a service backed by a fresh DB and driven by clock.
func newTestService(t *testing.T, clock *fakeClock) *Service {
	t.Helper()
	db := openTestDB(t)
	return Open(db, Options{Clock: clock})
}

// mustGrant grants a lease and fails the test on error.
func mustGrant(t *testing.T, s *Service, id, device []byte, deadline time.Time) {
	t.Helper()
	require.NoError(t, s.Grant(id, device, deadline))
}
