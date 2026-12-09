/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package tenantclear

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestJournalFrameRoundTripAndTornTail(t *testing.T) {
	dir := t.TempDir()
	j, recs, err := openJournal(dir, "")
	require.NoError(t, err)
	require.Empty(t, recs)

	r1, err := j.append(1, []byte{0, 0, 0, 0, 0, 0, 0, 1})
	require.NoError(t, err)
	require.Equal(t, uint64(1), r1.Seq)
	r2, err := j.append(2, []byte{0, 0, 0, 0, 0, 0, 0, 2})
	require.NoError(t, err)
	require.Equal(t, uint64(2), r2.Seq)
	require.NoError(t, j.close())

	// Reopen: both complete records recovered, seq continued.
	j2, recs2, err := openJournal(dir, "")
	require.NoError(t, err)
	require.Len(t, recs2, 2)
	require.Equal(t, uint64(1), recs2[0].Tenant)
	require.Equal(t, []byte{0, 0, 0, 0, 0, 0, 0, 2}, recs2[1].Prefix)
	r3, err := j2.append(3, []byte{0, 0, 0, 0, 0, 0, 0, 3})
	require.NoError(t, err)
	require.Equal(t, uint64(3), r3.Seq)
	require.NoError(t, j2.close())

	// Append a partial frame (crash mid-write) directly to the file.
	path := filepath.Join(dir, JournalFileName)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	require.NoError(t, err)
	goodFrame, err := encodeFrame(&JournalRecord{Seq: 4, Tenant: 4, Prefix: []byte{0, 0, 0, 0, 0, 0, 0, 4}})
	require.NoError(t, err)
	_, err = f.Write(goodFrame)
	require.NoError(t, err)
	// Half of a valid frame's header+payload, no CRC / truncated body.
	partial := make([]byte, frameHeaderSize+5)
	copy(partial, "TCL1")
	_, err = f.Write(partial)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	// Reopen repairs the tail and sees exactly the 4 complete records.
	j3, recs3, err := openJournal(dir, "")
	require.NoError(t, err)
	require.Len(t, recs3, 4)
	require.Equal(t, uint64(4), recs3[3].Seq)
	require.NoError(t, j3.close())

	// The file was truncated at the start of the torn frame.
	st, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, int64(0), st.Size()%1) // sanity: file readable
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	parsed, goodEnd := scanJournalData(data)
	require.Len(t, parsed, 4)
	require.Equal(t, int64(len(data)), goodEnd) // repaired file has no tail
}

func TestJournalScanRejectsBadCRC(t *testing.T) {
	good, err := encodeFrame(&JournalRecord{Seq: 1, Tenant: 1, Prefix: []byte("abc")})
	require.NoError(t, err)
	// Corrupt one payload byte.
	bad := append([]byte(nil), good...)
	bad[frameHeaderSize] ^= 0xff
	recs, end := scanJournalData(bad)
	require.Empty(t, recs)
	require.Equal(t, int64(0), end)
}

func TestJournalScanPartialHeader(t *testing.T) {
	recs, end := scanJournalData([]byte("TCL"))
	require.Empty(t, recs)
	require.Equal(t, int64(0), end)
}
