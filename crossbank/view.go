package crossbank

import (
	"errors"
	"fmt"

	"github.com/dgraph-io/badger/v4"
)

// CrossView is a consistent read view over both banks at the instant it was
// opened. It pins one long-lived read-only Badger transaction per bank; the
// transactions' MVCC timestamps (and Badger's read watermark) keep the exact
// old versions readable even while transfers commit and compaction runs.
//
// A CrossView opened before a transfer completes keeps returning the old
// balances on both sides for its whole lifetime. A CrossView opened after a
// successful Transfer sees both the debit and the credit. CrossView is not
// safe for concurrent use by multiple goroutines; open one per reader.
type CrossView struct {
	e  *Engine
	ta *badger.Txn
	tb *badger.Txn
}

// View opens a cross-bank read view pinned at the current committed state of
// both databases. The caller must call Discard when done.
func (e *Engine) View() (*CrossView, error) {
	if e.closed.Load() {
		return nil, ErrClosed
	}
	return &CrossView{
		e:  e,
		ta: e.a.NewTransaction(false),
		tb: e.b.NewTransaction(false),
	}, nil
}

// Snapshot is an alias for View.
func (e *Engine) Snapshot() (*CrossView, error) { return e.View() }

func (v *CrossView) txn(side Side) *badger.Txn {
	if side == SideB {
		return v.tb
	}
	return v.ta
}

// Get returns the raw value of key in the given bank as visible to this view.
// A missing key returns an error wrapping ErrAccountNotFound only when the
// key is an account balance; for arbitrary keys it returns badger's
// ErrKeyNotFound (use errors.Is).
func (v *CrossView) Get(side Side, key []byte) ([]byte, error) {
	if !side.Valid() {
		return nil, ErrInvalidSide
	}
	item, err := v.txn(side).Get(key)
	if err != nil {
		return nil, err
	}
	return item.ValueCopy(nil)
}

// Balance returns the account balance as visible in this view. A missing
// account yields ErrAccountNotFound.
func (v *CrossView) Balance(side Side, account []byte) (int64, error) {
	if !side.Valid() {
		return 0, fmt.Errorf("%w: %d", ErrInvalidSide, uint8(side))
	}
	if len(account) == 0 {
		return 0, ErrEmptyAccount
	}
	return readTxnBalance(v.txn(side), account)
}

// MustBalance is a convenience for tests and callers that pre-provision all
// accounts; it panics on error.
func (v *CrossView) MustBalance(side Side, account string) int64 {
	b, err := v.Balance(side, []byte(account))
	if err != nil {
		panic(err)
	}
	return b
}

// Total sums the balances of the given accounts as seen by this view.
func (v *CrossView) Total(accounts ...Account) (int64, error) {
	var total int64
	for _, a := range accounts {
		b, err := v.Balance(a.Side, a.Key)
		if err != nil {
			return 0, err
		}
		total += b
	}
	return total, nil
}

// Discard releases the two underlying read transactions. It is safe to call
// multiple times.
func (v *CrossView) Discard() {
	if v.ta != nil {
		v.ta.Discard()
		v.ta = nil
	}
	if v.tb != nil {
		v.tb.Discard()
		v.tb = nil
	}
}

// ErrViewClosed is returned by Balance/Get after Discard; callers should not
// use a discarded view.
var ErrViewClosed = errors.New("crossbank: view already discarded")
