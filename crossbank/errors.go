package crossbank

import (
	"errors"
	"fmt"
)

// Sentinel errors returned by the engine. Callers should use errors.Is to
// distinguish rejection reasons; every rejection leaves both banks unchanged.
var (
	// ErrInvalidAmount is returned when the transfer amount is not a positive
	// integer.
	ErrInvalidAmount = errors.New("crossbank: amount must be a positive int64")

	// ErrEmptyAccount is returned for an empty account key.
	ErrEmptyAccount = errors.New("crossbank: account key must not be empty")

	// ErrReservedAccount is returned when an account key collides with the
	// engine's internal 0x00 namespace.
	ErrReservedAccount = errors.New("crossbank: account key uses reserved 0x00 namespace")

	// ErrInvalidSide is returned for a bank side other than SideA/SideB.
	ErrInvalidSide = errors.New("crossbank: unknown bank side")

	// ErrSameSide is returned when both endpoints name the same bank. This
	// engine performs cross-bank transfers; intra-bank moves are ordinary
	// Badger transactions on that bank.
	ErrSameSide = errors.New("crossbank: transfer endpoints must be on different banks")

	// ErrAccountNotFound is returned when a named account has no balance record
	// in its bank.
	ErrAccountNotFound = errors.New("crossbank: account does not exist")

	// ErrInsufficientFunds is returned when the source balance is smaller than
	// the transfer amount.
	ErrInsufficientFunds = errors.New("crossbank: insufficient balance")

	// ErrOverflow is returned when crediting the amount would make the
	// destination balance exceed math.MaxInt64.
	ErrOverflow = errors.New("crossbank: credit would overflow int64 balance")

	// ErrClosed is returned when the engine has been closed.
	ErrClosed = errors.New("crossbank: engine is closed")

	// ErrJournalLocked is returned when another engine already holds the
	// transfer journal exclusively.
	ErrJournalLocked = errors.New("crossbank: transfer journal is locked by another engine")

	// ErrJournalCorrupt is returned when the journal cannot be parsed beyond a
	// repairable torn tail.
	ErrJournalCorrupt = errors.New("crossbank: corrupt transfer journal")
)

// Aliases for callers that prefer the domain vocabulary of the specification.
var (
	// ErrInsufficientBalance mirrors ErrInsufficientFunds.
	ErrInsufficientBalance = ErrInsufficientFunds
	// ErrAccountMissing mirrors ErrAccountNotFound.
	ErrAccountMissing = ErrAccountNotFound
	// ErrAmountOutOfRange mirrors ErrOverflow (credit range violation).
	ErrAmountOutOfRange = ErrOverflow
)

func wrapErr(sentinel error, format string, args ...any) error {
	return fmt.Errorf("%w: %s", sentinel, fmt.Sprintf(format, args...))
}
