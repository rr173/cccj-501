package crossbank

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

// Journal file layout.
//
// The journal is an append-only sequence of framed records:
//
//	frame := magic(4) | payloadLen(4, big endian) | payload(payloadLen) | crc32IEEE(4, big endian)
//
// The CRC covers the length field and the payload. A frame is accepted only
// when magic, length bounds, full body and CRC all validate. A process crash
// while appending leaves at most one partial frame at the tail; openJournal
// truncates the file at the start of the first invalid frame, so a half-written
// transfer can never be replayed and can never have caused balance changes
// (applications start only after the frame has been fully written and fsynced).
const (
	journalMagic0 = byte('C')
	journalMagic1 = byte('B')
	journalMagic2 = byte('J')
	journalMagic3 = byte('1')

	journalFileName = "crossbank.wal"

	frameHeaderSize = 8
	frameCRCSize    = 4
	maxPayloadSize  = 1 << 20

	recordVersion byte = 1
)

var journalCRC = crc32.MakeTable(crc32.IEEE)

// journalRecord is one durable cross-bank transfer intent. Its Seq is also the
// transfer ID used in per-side idempotency markers.
type journalRecord struct {
	Seq      uint64
	FromSide Side
	FromKey  []byte
	ToSide   Side
	ToKey    []byte
	Amount   int64
}

// encodePayload serializes the record in a strict, versioned binary form.
func (r *journalRecord) encodePayload() ([]byte, error) {
	if err := validateAccount(Account{Side: r.FromSide, Key: r.FromKey}); err != nil {
		return nil, fmt.Errorf("journal record from: %w", err)
	}
	if err := validateAccount(Account{Side: r.ToSide, Key: r.ToKey}); err != nil {
		return nil, fmt.Errorf("journal record to: %w", err)
	}
	if err := validatePositiveAmount(r.Amount); err != nil {
		return nil, err
	}
	if len(r.FromKey) > maxAccountKeyLen || len(r.ToKey) > maxAccountKeyLen {
		return nil, ErrInvalidAmount // key length is bounded by uint16 prefix
	}
	size := 1 + 8 + 1 + 2 + len(r.FromKey) + 1 + 2 + len(r.ToKey) + 8
	buf := make([]byte, 0, size)
	buf = append(buf, recordVersion)
	var u64 [8]byte
	binary.BigEndian.PutUint64(u64[:], r.Seq)
	buf = append(buf, u64[:]...)
	buf = append(buf, byte(r.FromSide))
	var u16 [2]byte
	binary.BigEndian.PutUint16(u16[:], uint16(len(r.FromKey)))
	buf = append(buf, u16[:]...)
	buf = append(buf, r.FromKey...)
	buf = append(buf, byte(r.ToSide))
	binary.BigEndian.PutUint16(u16[:], uint16(len(r.ToKey)))
	buf = append(buf, u16[:]...)
	buf = append(buf, r.ToKey...)
	binary.BigEndian.PutUint64(u64[:], uint64(r.Amount))
	buf = append(buf, u64[:]...)
	return buf, nil
}

// decodePayload parses one record payload. It is strict about lengths so a
// corrupted or truncated record never decodes into a partial transfer.
func decodePayload(p []byte) (*journalRecord, error) {
	if len(p) < 1+8+1+2+1+2+8 {
		return nil, errors.New("payload too short")
	}
	off := 0
	if p[off] != recordVersion {
		return nil, fmt.Errorf("unsupported record version %d", p[off])
	}
	off++
	r := &journalRecord{Seq: binary.BigEndian.Uint64(p[off : off+8])}
	off += 8
	r.FromSide = Side(p[off])
	off++
	fromLen := int(binary.BigEndian.Uint16(p[off : off+2]))
	off += 2
	if off+fromLen > len(p) {
		return nil, errors.New("from key exceeds payload")
	}
	r.FromKey = append([]byte(nil), p[off:off+fromLen]...)
	off += fromLen
	if off+1+2 > len(p) {
		return nil, errors.New("missing to side/length")
	}
	r.ToSide = Side(p[off])
	off++
	toLen := int(binary.BigEndian.Uint16(p[off : off+2]))
	off += 2
	if off+toLen+8 != len(p) {
		return nil, errors.New("to key/amount length mismatch")
	}
	r.ToKey = append([]byte(nil), p[off:off+toLen]...)
	off += toLen
	r.Amount = int64(binary.BigEndian.Uint64(p[off : off+8]))
	if err := validateAccount(Account{Side: r.FromSide, Key: r.FromKey}); err != nil {
		return nil, fmt.Errorf("decoded from account: %w", err)
	}
	if err := validateAccount(Account{Side: r.ToSide, Key: r.ToKey}); err != nil {
		return nil, fmt.Errorf("decoded to account: %w", err)
	}
	if err := validatePositiveAmount(r.Amount); err != nil {
		return nil, err
	}
	return r, nil
}

// scanJournalData parses all complete frames in data. It returns the valid
// records and the byte offset immediately after the last valid frame (the
// repair truncation point). The first malformed/truncated frame stops the
// scan; in an append-only log that frame is the torn tail.
func scanJournalData(data []byte) (records []*journalRecord, goodEnd int64) {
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
		frameEnd := off + frameHeaderSize + payloadLen + frameCRCSize
		if frameEnd > len(data) {
			return records, int64(start) // torn body or CRC tail
		}
		payload := data[off+frameHeaderSize : off+frameHeaderSize+payloadLen]
		storedCRC := binary.BigEndian.Uint32(data[off+frameHeaderSize+payloadLen : frameEnd])
		computedCRC := crc32.Checksum(data[off+4:off+frameHeaderSize+payloadLen], journalCRC)
		if storedCRC != computedCRC {
			return records, int64(start)
		}
		rec, err := decodePayload(payload)
		if err != nil {
			return records, int64(start)
		}
		records = append(records, rec)
		off = frameEnd
		goodEnd = int64(off)
	}
	return records, goodEnd
}

// journal is the durable append-only transfer log. All appends are serialized
// by mu; reads happen only at open.
type journal struct {
	dir  string
	path string
	f    *os.File

	mu     sync.Mutex
	seq    uint64
	closed bool
}

// openJournal opens (creating if needed) the WAL at cfg path or dir, acquires
// an exclusive lock, replays/repairs the tail and returns the complete
// records. The returned journal is positioned at end for appends.
func openJournal(dir, path string) (*journal, []*journalRecord, error) {
	if path == "" {
		if dir == "" {
			return nil, nil, errors.New("crossbank: journal directory or path is required")
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, nil, fmt.Errorf("create journal dir %q: %w", dir, err)
		}
		path = filepath.Join(dir, journalFileName)
	} else {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, nil, fmt.Errorf("create journal parent %q: %w", filepath.Dir(path), err)
		}
		dir = filepath.Dir(path)
	}

	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, nil, fmt.Errorf("open journal %q: %w", path, err)
	}
	if err := acquireJournalLock(f); err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("%w: %v", ErrJournalLocked, err)
	}

	data, err := io.ReadAll(f)
	if err != nil {
		_ = releaseJournalLock(f)
		_ = f.Close()
		return nil, nil, fmt.Errorf("read journal %q: %w", path, err)
	}
	records, goodEnd := scanJournalData(data)

	fi, err := f.Stat()
	if err != nil {
		_ = releaseJournalLock(f)
		_ = f.Close()
		return nil, nil, err
	}
	size := fi.Size()
	if goodEnd < size {
		// Repair the torn/corrupt tail: drop the invalid frame and everything
		// after it (only a torn tail can follow in a single-writer append log).
		if err := f.Truncate(goodEnd); err != nil {
			_ = releaseJournalLock(f)
			_ = f.Close()
			return nil, nil, fmt.Errorf("repair journal tail: %w", err)
		}
		if err := f.Sync(); err != nil {
			_ = releaseJournalLock(f)
			_ = f.Close()
			return nil, nil, fmt.Errorf("sync repaired journal: %w", err)
		}
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = releaseJournalLock(f)
		_ = f.Close()
		return nil, nil, err
	}
	// Durably persist the journal directory entry for a freshly created file.
	_ = syncDirectory(dir)

	var seq uint64
	for _, r := range records {
		if r.Seq > seq {
			seq = r.Seq
		}
	}
	j := &journal{dir: dir, path: path, f: f, seq: seq}
	return j, records, nil
}

// append durably appends one record and returns its assigned sequence/ID.
func (j *journal) append(r *journalRecord) (uint64, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return 0, ErrClosed
	}
	seq := j.seq + 1
	r.Seq = seq
	payload, err := r.encodePayload()
	if err != nil {
		return 0, err
	}
	if len(payload) > maxPayloadSize {
		return 0, fmt.Errorf("crossbank: journal payload too large: %d", len(payload))
	}
	frame := make([]byte, frameHeaderSize+len(payload)+frameCRCSize)
	frame[0] = journalMagic0
	frame[1] = journalMagic1
	frame[2] = journalMagic2
	frame[3] = journalMagic3
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(payload)))
	copy(frame[frameHeaderSize:], payload)
	crc := crc32.Checksum(frame[4:frameHeaderSize+len(payload)], journalCRC)
	binary.BigEndian.PutUint32(frame[frameHeaderSize+len(payload):], crc)

	if err := writeFull(j.f, frame); err != nil {
		return 0, fmt.Errorf("write journal frame: %w", err)
	}
	if err := j.f.Sync(); err != nil {
		return 0, fmt.Errorf("fsync journal: %w", err)
	}
	j.seq = seq
	return seq, nil
}

// Seq returns the highest durable record sequence.
func (j *journal) Seq() uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.seq
}

// Path returns the WAL file path.
func (j *journal) Path() string { return j.path }

// Close releases the lock and closes the file.
func (j *journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.closed = true
	var unlockErr error
	if j.f != nil {
		unlockErr = releaseJournalLock(j.f)
	}
	closeErr := j.f.Close()
	if unlockErr != nil {
		return unlockErr
	}
	return closeErr
}

func writeFull(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}
