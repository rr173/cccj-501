package crossbank

import (
	"fmt"
)

// TransferRequest describes one cross-bank transfer: debit Amount from
// From (in one bank) and credit it to To (in the other bank).
type TransferRequest struct {
	From   Account
	To     Account
	Amount int64
}

// Receipt is the durable result of a successful transfer. The transfer ID is
// the journal sequence and is also the key component of the per-side
// idempotency markers.
type Receipt struct {
	ID          uint64
	From        Account
	To          Account
	Amount      int64
	FromBalance int64 // source balance after the debit
	ToBalance   int64 // destination balance after the credit
}

// validate checks the request shape and the cross-bank requirement. Balance
// sufficiency and range are checked authoritatively inside the apply
// transactions as well.
func validateRequest(req TransferRequest) error {
	if err := validatePositiveAmount(req.Amount); err != nil {
		return err
	}
	if err := validateAccount(req.From); err != nil {
		return fmt.Errorf("from account: %w", err)
	}
	if err := validateAccount(req.To); err != nil {
		return fmt.Errorf("to account: %w", err)
	}
	if req.From.Side == req.To.Side {
		return fmt.Errorf("%w: %s:%q -> %s:%q", ErrSameSide,
			req.From.Side, req.From.Key, req.To.Side, req.To.Key)
	}
	return nil
}

// Transfer executes the canonical A→B transfer with string account keys:
// account from in bank A is debited and account to in bank B is credited.
//
// It rejects (without changing either bank) a non-positive amount, a missing
// account, an insufficient source balance or a destination credit that would
// exceed math.MaxInt64. Concurrent transfers sharing an account are serialized
// so the same balance can never be spent twice.
func (e *Engine) Transfer(fromAccount, toAccount string, amount int64) (*Receipt, error) {
	return e.TransferRequest(TransferRequest{
		From:   Account{Side: SideA, Key: []byte(fromAccount)},
		To:     Account{Side: SideB, Key: []byte(toAccount)},
		Amount: amount,
	})
}

// TransferBytes is the []byte-keyed form of Transfer (A→B).
func (e *Engine) TransferBytes(from, to []byte, amount int64) (*Receipt, error) {
	return e.TransferRequest(TransferRequest{
		From:   Account{Side: SideA, Key: append([]byte(nil), from...)},
		To:     Account{Side: SideB, Key: append([]byte(nil), to...)},
		Amount: amount,
	})
}

// TransferAccounts executes an explicitly routed transfer, including the
// reverse B→A direction.
func (e *Engine) TransferAccounts(from, to Account, amount int64) (*Receipt, error) {
	return e.TransferRequest(TransferRequest{
		From:   copyAccount(from),
		To:     copyAccount(to),
		Amount: amount,
	})
}

// TransferFunds is an alias for TransferBytes for callers that prefer the
// "funds" vocabulary.
func (e *Engine) TransferFunds(from, to []byte, amount int64) (*Receipt, error) {
	return e.TransferBytes(from, to, amount)
}

// Move is a short alias for the canonical string-keyed A→B transfer.
func (e *Engine) Move(fromAccount, toAccount string, amount int64) (*Receipt, error) {
	return e.Transfer(fromAccount, toAccount, amount)
}

// TransferRequest executes the full cross-bank commit protocol.
func (e *Engine) TransferRequest(req TransferRequest) (*Receipt, error) {
	if e.closed.Load() {
		return nil, ErrClosed
	}
	if err := validateRequest(req); err != nil {
		return nil, err
	}

	// Serialize all transfers touching either endpoint account. Lock ordering
	// by stripe index makes this deadlock-free for any routing direction.
	unlock := e.locks.lockTwo(req.From, req.To)
	defer unlock()

	// Advisory validation under the account lock. The authoritative checks
	// happen inside the idempotent apply transactions; the lock guarantees no
	// other engine transfer races these accounts.
	fromBal, err := e.liveBalance(req.From.Side, req.From.Key)
	if err != nil {
		return nil, err
	}
	toBal, err := e.liveBalance(req.To.Side, req.To.Key)
	if err != nil {
		return nil, err
	}
	if _, err := debit(fromBal, req.Amount); err != nil {
		return nil, err
	}
	if _, err := credit(toBal, req.Amount); err != nil {
		return nil, err
	}

	// The complete, fsynced journal record is the cross-bank commit point.
	rec := &journalRecord{
		FromSide: req.From.Side,
		FromKey:  append([]byte(nil), req.From.Key...),
		ToSide:   req.To.Side,
		ToKey:    append([]byte(nil), req.To.Key...),
		Amount:   req.Amount,
	}
	id, err := e.j.append(rec)
	if err != nil {
		return nil, fmt.Errorf("persist transfer intent: %w", err)
	}

	fromAfter, err := e.applySide(rec, req.From.Side, req.From.Key, -req.Amount)
	if err != nil {
		return nil, fmt.Errorf("apply debit to bank %s account %q (transfer %d): %w",
			req.From.Side, req.From.Key, id, err)
	}
	toAfter, err := e.applySide(rec, req.To.Side, req.To.Key, req.Amount)
	if err != nil {
		return nil, fmt.Errorf("apply credit to bank %s account %q (transfer %d): %w",
			req.To.Side, req.To.Key, id, err)
	}

	return &Receipt{
		ID:          id,
		From:        copyAccount(req.From),
		To:          copyAccount(req.To),
		Amount:      req.Amount,
		FromBalance: fromAfter,
		ToBalance:   toAfter,
	}, nil
}

func copyAccount(a Account) Account {
	return Account{Side: a.Side, Key: append([]byte(nil), a.Key...)}
}
