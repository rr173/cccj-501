/*
 * SPDX-FileCopyrightText: © 2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package lease

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/dgraph-io/badger/v4/y"
)

// The following constants mirror unexported Badger WAL metadata. They are
// duplicated here so the lease package can synthesise crash fixtures without
// reaching into Badger internals.
const (
	walHeaderSize = 20 // badger.vlogHeaderSize
	walBitTxn     = 1 << 6
	walBitFinTxn  = 1 << 7
	walTxnKey     = "!badger!txn"
)

// walEntry is one logical record in a memtable WAL.
type walEntry struct {
	key       []byte
	value     []byte
	meta      byte
	userMeta  byte
	expiresAt uint64
}

// walTxn is one fully-formed Badger transaction as it appears in the WAL: the
// data entries carrying bitTxn, followed by a finish marker carrying
// bitFinTxn. All entries share commitTs, which is also appended (big-endian,
// MaxUint64-ts) to each key.
type walTxn struct {
	commitTs uint64
	entries  []walEntry // excludes the finish marker
}

// walBuilder accumulates WAL bytes in Badger's on-disk format. The produced
// file begins with the 20-byte plain-text header (all zero, matching a database
// opened without encryption), exactly like the real memtable WAL.
type walBuilder struct {
	buf []byte
}

func newWALBuilder() *walBuilder {
	return &walBuilder{buf: make([]byte, walHeaderSize)}
}

// appendUvarint writes a base-128 varint, matching binary.PutUvarint used by
// Badger's header encoder.
func (b *walBuilder) appendUvarint(x uint64) {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], x)
	b.buf = append(b.buf, tmp[:n]...)
}

// appendRecord encodes one WAL record: varint header, key, value and a trailing
// Castagnoli CRC32 over the header and payload.
func (b *walBuilder) appendRecord(e walEntry) {
	headerStart := len(b.buf)
	b.buf = append(b.buf, e.meta, e.userMeta)
	b.appendUvarint(uint64(len(e.key)))
	b.appendUvarint(uint64(len(e.value)))
	b.appendUvarint(e.expiresAt)
	b.buf = append(b.buf, e.key...)
	b.buf = append(b.buf, e.value...)

	hash := crc32.New(y.CastagnoliCrcTable)
	_, _ = hash.Write(b.buf[headerStart:])
	var crc [4]byte
	binary.BigEndian.PutUint32(crc[:], hash.Sum32())
	b.buf = append(b.buf, crc[:]...)
}

// AppendTxn appends a complete, replayable transaction including its finish
// marker. On open Badger applies these entries only after reading the marker.
func (b *walBuilder) AppendTxn(t walTxn) {
	tsKey := func(k []byte) []byte { return y.KeyWithTs(k, t.commitTs) }
	for _, e := range t.entries {
		rec := e
		rec.key = tsKey(e.key)
		rec.meta |= walBitTxn
		b.appendRecord(rec)
	}
	fin := walEntry{
		key:   y.KeyWithTs([]byte(walTxnKey), t.commitTs),
		value: []byte(binaryUitoa(t.commitTs)),
		meta:  walBitFinTxn,
	}
	b.appendRecord(fin)
}

// AppendRaw appends raw bytes verbatim. It is used to attach a deliberately
// torn partial transaction whose CRC will fail and whose finish marker is
// absent.
func (b *walBuilder) AppendRaw(p []byte) {
	b.buf = append(b.buf, p...)
}

// WriteTo writes the accumulated WAL into dir/00001.mem, the file Badger opens
// first when replaying memtables.
func (b *walBuilder) WriteTo(dir string) (string, error) {
	path := filepath.Join(dir, "00001.mem")
	return path, os.WriteFile(path, b.buf, 0o600)
}

// binaryUitoa renders n in base 10 without pulling in strconv at call sites
// that prefer to stay allocation-light; strconv is already safe here, so this
// is a thin wrapper kept for readability.
func binaryUitoa(n uint64) string {
	if n == 0 {
		return "0"
	}
	var tmp [20]byte
	i := len(tmp)
	for n > 0 {
		i--
		tmp[i] = byte('0' + n%10)
		n /= 10
	}
	return string(tmp[i:])
}

// partialTxnBytes builds the on-disk bytes of a transaction but omits the
// finish marker and the final CRC, leaving a torn tail. Badger's replay stops
// at the first corrupt/incomplete record and truncates everything from there,
// so none of these entries ever become visible.
func partialTxnBytes(t walTxn) []byte {
	b := &walBuilder{buf: nil} // No 20-byte header: this is a fragment, not a file.
	for _, e := range t.entries {
		rec := e
		rec.key = y.KeyWithTs(e.key, t.commitTs)
		rec.meta |= walBitTxn
		b.appendRecord(rec)
	}
	// Drop the last four bytes (the CRC) of the final record so it is
	// recognisably incomplete rather than merely uncommitted.
	if len(b.buf) > 4 {
		b.buf = b.buf[:len(b.buf)-4]
	}
	return b.buf
}

// uncommittedTxnBytes builds a transaction whose data records all have valid
// checksums but whose bitFinTxn finish marker is missing. This models a crash
// after the data entries were synced but before the commit marker. Badger only
// applies a transaction when it reads the matching finish marker, so these
// records must also be discarded on replay.
func uncommittedTxnBytes(t walTxn) []byte {
	b := &walBuilder{buf: nil}
	for _, e := range t.entries {
		rec := e
		rec.key = y.KeyWithTs(e.key, t.commitTs)
		rec.meta |= walBitTxn
		b.appendRecord(rec)
	}
	return b.buf
}
