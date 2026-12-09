package crossbank

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
)

// Side identifies one of the two independent Badger banks.
type Side uint8

const (
	// SideA is the first configured database (the conventional debit side for
	// the string-keyed Transfer convenience).
	SideA Side = 0
	// SideB is the second configured database (the conventional credit side).
	SideB Side = 1
)

// String returns "a" or "b".
func (s Side) String() string {
	switch s {
	case SideA:
		return "a"
	case SideB:
		return "b"
	default:
		return fmt.Sprintf("side(%d)", uint8(s))
	}
}

// Valid reports whether s is one of the two configured banks.
func (s Side) Valid() bool { return s == SideA || s == SideB }

// Account is an account located in one of the two banks.
type Account struct {
	Side Side
	Key  []byte
}

// A builds an account in bank A.
func A(key string) Account { return Account{Side: SideA, Key: []byte(key)} }

// B builds an account in bank B.
func B(key string) Account { return Account{Side: SideB, Key: []byte(key)} }

// maxAccountKeyLen matches the uint16 length prefix used in journal records.
const maxAccountKeyLen = 1<<16 - 1

// internalPrefix is the reserved key namespace inside each Badger database.
// User account keys whose first byte is 0x00 are rejected.
var internalPrefix = []byte{0x00, 'c', 'b', '/'}

// markerPrefix names per-transfer, per-side idempotency markers:
//
//	"\x00cb/m/" + uint64(transfer sequence, big endian) + byte(side)
var markerPrefix = []byte{0x00, 'c', 'b', '/', 'm', '/'}

// markerKey returns the idempotency marker key for one journal record side.
// The marker is written in the same Badger transaction as the balance change.
func markerKey(transferID uint64, side Side) []byte {
	k := make([]byte, 0, len(markerPrefix)+8+1)
	k = append(k, markerPrefix...)
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], transferID)
	k = append(k, buf[:]...)
	k = append(k, byte(side))
	return k
}

// IsInternalKey reports whether key belongs to the engine namespace.
func IsInternalKey(key []byte) bool {
	return len(key) > 0 && key[0] == 0x00
}

func validateAccount(a Account) error {
	if !a.Side.Valid() {
		return fmt.Errorf("%w: %d", ErrInvalidSide, uint8(a.Side))
	}
	if len(a.Key) == 0 {
		return ErrEmptyAccount
	}
	if len(a.Key) > maxAccountKeyLen {
		return fmt.Errorf("crossbank: account key too long: %d bytes (max %d)", len(a.Key), maxAccountKeyLen)
	}
	if a.Key[0] == 0x00 {
		return fmt.Errorf("%w: %q", ErrReservedAccount, a.Key)
	}
	return nil
}

func validatePositiveAmount(amount int64) error {
	if amount <= 0 {
		return fmt.Errorf("%w: amount=%d", ErrInvalidAmount, amount)
	}
	return nil
}

// encodeBalance stores a non-negative int64 as decimal ASCII. The encoding is
// human-inspectable and matches the decimal convention used by the Badger
// repository's bank workload; the engine is the only writer of account keys
// in the supported deployment.
func encodeBalance(v int64) []byte {
	return []byte(strconv.FormatInt(v, 10))
}

func decodeBalance(raw []byte) (int64, error) {
	v, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("crossbank: corrupt balance value %q: %w", string(raw), err)
	}
	if v < 0 {
		return 0, fmt.Errorf("crossbank: negative stored balance %d", v)
	}
	return v, nil
}

// debit subtracts amount from bal with the non-negative invariant.
func debit(bal, amount int64) (int64, error) {
	if err := validatePositiveAmount(amount); err != nil {
		return 0, err
	}
	if bal < 0 {
		return 0, fmt.Errorf("crossbank: negative balance %d", bal)
	}
	if bal < amount {
		return 0, fmt.Errorf("%w: balance=%d amount=%d", ErrInsufficientFunds, bal, amount)
	}
	return bal - amount, nil
}

// credit adds amount to bal with the int64 range invariant.
func credit(bal, amount int64) (int64, error) {
	if err := validatePositiveAmount(amount); err != nil {
		return 0, err
	}
	if bal < 0 {
		return 0, fmt.Errorf("crossbank: negative balance %d", bal)
	}
	if amount > math.MaxInt64-bal {
		return 0, fmt.Errorf("%w: balance=%d amount=%d", ErrOverflow, bal, amount)
	}
	return bal + amount, nil
}
