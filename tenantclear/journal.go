/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

// Package tenantclear provides online, atomic clearing of one tenant's data
// in a shared github.com/dgraph-io/badger/v4 disk database.
//
// A tenant's keys use the layout
//
//	tenantID (8 bytes, big-endian) || businessKey (non-empty)
//
// The package wraps the in-core DB.DropTenant operation with a small framed
// write-ahead journal so that the clear intent itself has an explicit,
// checksummed commit record with crash-safe tail repair and idempotent
// recovery. The in-Badger effect is a single atomic transaction carrying
// delete markers for every live tenant key plus a durable barrier; Badger's
// own transactional WAL makes that effect atomic across process crashes.
//
// See the repository's tenant-clear acceptance tests (../tenantcleartest) for
// the snapshot, conflict, crash-recovery and disk-space guarantees.
package tenantclear

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Journal file layout (append-only sequence of framed records):
//
//	frame := magic(4 = "TCL1") | payloadLen(4, big-endian) | payload | crc32IEEE(4)
//
// The CRC covers magic, length and payload. A frame is accepted only when the
// magic, length bounds, full body and CRC all validate. A crash while appending
// leaves at most one partial frame at the tail; openJournal truncates the
// file at the start of the first invalid frame, so a half-written clear can
// never be replayed.
const (
	journalMagic0 = byte('T')
	journalMagic1 = byte('C')
	journalMagic2 = byte('L')
	journalMagic3 = byte('1')

	JournalFileName = "tenantclear.wal"

	frameHeaderSize = 8
	frameCRCSize    = 4
	maxPayloadSize  = 1 << 20

	recordVersion byte = 1
)

var journalCRC = crc32.MakeTable(crc32.IEEE)

// JournalRecord is one durable tenant-clear intent.
type JournalRecord struct {
	// Seq is the gap-free journal sequence number (also the record id).
	Seq uint64
	// Tenant is the numeric tenant id for TenantClear calls; it is 0 for a
	// generic ClearPrefix record (in which case Prefix is the full prefix).
	Tenant uint64
	// Prefix is the raw key prefix cleared (the 8-byte tenant id for the
	// documented layout).
	Prefix []byte
}

type journal struct {
	dir  string
	path string

	mu  sync.Mutex
	f   *os.File
	seq uint64
}

func journalPath(dir, path string) (string, error) {
	if path != "" {
		return path, nil
	}
	if dir == "" {
		return "", errors.New("tenantclear: JournalDir/JournalPath required")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("create journal dir %q: %w", dir, err)
	}
	return filepath.Join(dir, JournalFileName), nil
}

// openJournal opens (creating if needed) the journal, repairs a torn tail and
// returns the complete records in order.
func openJournal(dir, path string) (*journal, []*JournalRecord, error) {
	p, err := journalPath(dir, path)
	if err != nil {
		return nil, nil, err
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, nil, fmt.Errorf("open journal %q: %w", p, err)
	}
	data, err := io.ReadAll(f)
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("read journal %q: %w", p, err)
	}
	records, goodEnd := scanJournalData(data)
	if goodEnd < int64(len(data)) {
		// Torn/corrupt tail: truncate to the last valid frame and persist.
		if err := f.Truncate(goodEnd); err != nil {
			_ = f.Close()
			return nil, nil, fmt.Errorf("repair journal tail %q: %w", p, err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, nil, fmt.Errorf("sync repaired journal %q: %w", p, err)
		}
	}
	j := &journal{dir: dir, path: p, f: f}
	for _, r := range records {
		if r.Seq > j.seq {
			j.seq = r.Seq
		}
	}
	return j, records, nil
}

// append durably writes one clear record and fsyncs the journal before the
// caller applies the clear to Badger. It returns the assigned record.
func (j *journal) append(tenant uint64, prefix []byte) (*JournalRecord, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.seq++
	rec := &JournalRecord{Seq: j.seq, Tenant: tenant, Prefix: append([]byte(nil), prefix...)}
	frame, err := encodeFrame(rec)
	if err != nil {
		j.seq--
		return nil, err
	}
	if _, err := j.f.Write(frame); err != nil {
		return nil, fmt.Errorf("append journal frame: %w", err)
	}
	if err := j.f.Sync(); err != nil {
		return nil, fmt.Errorf("sync journal: %w", err)
	}
	return rec, nil
}

func (j *journal) close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.f == nil {
		return nil
	}
	err := j.f.Close()
	j.f = nil
	return err
}

func (j *journal) path_() string { return j.path }

func encodePayload(r *JournalRecord) ([]byte, error) {
	if len(r.Prefix) == 0 || len(r.Prefix) > 0xffff {
		return nil, errors.New("tenantclear: invalid prefix length")
	}
	size := 1 + 8 + 8 + 2 + len(r.Prefix)
	buf := make([]byte, 0, size)
	buf = append(buf, recordVersion)
	var u64 [8]byte
	binary.BigEndian.PutUint64(u64[:], r.Seq)
	buf = append(buf, u64[:]...)
	binary.BigEndian.PutUint64(u64[:], r.Tenant)
	buf = append(buf, u64[:]...)
	var u16 [2]byte
	binary.BigEndian.PutUint16(u16[:], uint16(len(r.Prefix)))
	buf = append(buf, u16[:]...)
	buf = append(buf, r.Prefix...)
	return buf, nil
}

func decodePayload(p []byte) (*JournalRecord, error) {
	if len(p) < 1+8+8+2 {
		return nil, errors.New("journal payload too short")
	}
	off := 0
	if p[off] != recordVersion {
		return nil, fmt.Errorf("unsupported journal record version %d", p[off])
	}
	off++
	r := &JournalRecord{}
	r.Seq = binary.BigEndian.Uint64(p[off : off+8])
	off += 8
	r.Tenant = binary.BigEndian.Uint64(p[off : off+8])
	off += 8
	plen := int(binary.BigEndian.Uint16(p[off : off+2]))
	off += 2
	if off+plen != len(p) {
		return nil, errors.New("journal prefix length mismatch")
	}
	r.Prefix = append([]byte(nil), p[off:off+plen]...)
	if len(r.Prefix) == 0 {
		return nil, errors.New("journal record has empty prefix")
	}
	return r, nil
}

func encodeFrame(r *JournalRecord) ([]byte, error) {
	payload, err := encodePayload(r)
	if err != nil {
		return nil, err
	}
	if len(payload) > maxPayloadSize {
		return nil, errors.New("journal payload too large")
	}
	frame := make([]byte, 0, frameHeaderSize+len(payload)+frameCRCSize)
	frame = append(frame, journalMagic0, journalMagic1, journalMagic2, journalMagic3)
	var l [4]byte
	binary.BigEndian.PutUint32(l[:], uint32(len(payload)))
	frame = append(frame, l[:]...)
	frame = append(frame, payload...)
	crc := crc32.New(journalCRC)
	crc.Write(frame)
	var c [4]byte
	binary.BigEndian.PutUint32(c[:], crc.Sum32())
	frame = append(frame, c[:]...)
	return frame, nil
}

// scanJournalData parses all complete frames in data. It returns the records
// and the byte offset immediately after the last valid frame (the repair
// truncation point). The first malformed or truncated frame stops the scan;
// in an append-only log that frame is the torn tail.
func scanJournalData(data []byte) (records []*JournalRecord, goodEnd int64) {
	off := 0
	for off < len(data) {
		start := off
		if len(data)-off < frameHeaderSize {
			return records, int64(start)
		}
		if data[off] != journalMagic0 || data[off+1] != journalMagic1 ||
			data[off+2] != journalMagic2 || data[off+3] != journalMagic3 {
			return records, int64(start)
		}
		payloadLen := int(binary.BigEndian.Uint32(data[off+4 : off+8]))
		if payloadLen == 0 || payloadLen > maxPayloadSize {
			return records, int64(start)
		}
		frameLen := frameHeaderSize + payloadLen + frameCRCSize
		if off+frameLen > len(data) {
			return records, int64(start) // partial frame at the tail
		}
		frameEnd := off + frameLen
		body := data[off : frameEnd-frameCRCSize]
		wantCRC := binary.BigEndian.Uint32(data[frameEnd-frameCRCSize : frameEnd])
		if crc32.ChecksumIEEE(body) != wantCRC {
			return records, int64(start) // corrupt frame; stop before it
		}
		rec, err := decodePayload(data[off+frameHeaderSize : off+frameHeaderSize+payloadLen])
		if err != nil {
			return records, int64(start)
		}
		records = append(records, rec)
		off = frameEnd
	}
	return records, int64(off)
}
