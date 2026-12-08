/*
 * SPDX-FileCopyrightText: © 2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package lease

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestDecodeGuards verifies the binary decoders reject malformed payloads
// instead of panicking or silently accepting them. These branches defend
// against on-disk corruption in the underlying Badger values.
func TestDecodeGuards(t *testing.T) {
	t.Run("lease record", func(t *testing.T) {
		// Too short.
		_, err := decodeLeaseRecord([]byte("LR"))
		require.Error(t, err)
		// Wrong magic.
		bad := make([]byte, 19)
		bad[0], bad[1] = 'X', 'X'
		_, err = decodeLeaseRecord(bad)
		require.Error(t, err)
		// A valid record round-trips.
		want := leaseRecord{
			version: 7, expires: 12345, status: statusActive, device: []byte("dev"),
		}
		got, err := decodeLeaseRecord(want.encode())
		require.NoError(t, err)
		require.Equal(t, want, got)
	})

	t.Run("event record", func(t *testing.T) {
		// Too short for the fixed header.
		_, err := decodeEventRecord(1, []byte("LE"))
		require.Error(t, err)
		// Wrong magic.
		bad := make([]byte, 22)
		bad[0], bad[1] = 'X', 'X'
		_, err = decodeEventRecord(1, bad)
		require.Error(t, err)
		// Declared id length runs past the buffer.
		trunc := make([]byte, 22)
		trunc[0], trunc[1] = 'L', 'E'
		trunc[18], trunc[19], trunc[20], trunc[21] = 0, 0, 0, 50
		_, err = decodeEventRecord(1, trunc)
		require.Error(t, err)
		// A valid record round-trips and preserves the supplied sequence.
		want := eventRecord{
			seq: 9, version: 3, expiredAt: 999,
			leaseID: []byte("res"), device: []byte("dev"),
		}
		got, err := decodeEventRecord(9, want.encode())
		require.NoError(t, err)
		require.Equal(t, want, got)
	})

	t.Run("event key", func(t *testing.T) {
		good := eventKey(42)
		seq, err := parseEventSeq(good)
		require.NoError(t, err)
		require.Equal(t, uint64(42), seq)
		_, err = parseEventSeq([]byte("too-short"))
		require.Error(t, err)
	})
}

// TestAckRejectsEmptyListener and the empty-id guards are also reachable
// through the public API and confirm validation before any storage access.
func TestAckRejectsEmptyListener(t *testing.T) {
	clock := newFakeClock()
	s := newTestService(t, clock)
	require.ErrorIs(t, s.Ack(nil, 1), ErrEmptyID)
	_, err := s.Checkpoint([]byte(""))
	require.ErrorIs(t, err, ErrEmptyID)
}
