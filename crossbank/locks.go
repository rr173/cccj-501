package crossbank

import (
	"hash/fnv"
	"sync"
)

// stripeCount is the number of lock stripes. Same account always maps to the
// same stripe; different accounts may share a stripe (only reduces
// concurrency, never correctness).
const stripeCount = 256

// accountLocker serializes transfers that touch the same account. Locks are
// acquired in ascending stripe order, which gives a global lock ordering and
// makes deadlocks between transfers acquiring two accounts impossible.
type accountLocker struct {
	stripes [stripeCount]sync.Mutex
}

func accountIdentity(a Account) string {
	// Side is a single byte prefix; the separator 0x00 cannot appear as the
	// first byte of a validated user key (reserved namespace rejected).
	return string([]byte{byte(a.Side), 0x00}) + string(a.Key)
}

func stripeOf(identity string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(identity))
	return int(h.Sum32() % stripeCount)
}

// lockTwo acquires the stripes guarding x and y in deterministic order and
// returns the release function.
func (l *accountLocker) lockTwo(x, y Account) func() {
	sx := stripeOf(accountIdentity(x))
	sy := stripeOf(accountIdentity(y))
	if sx > sy {
		sx, sy = sy, sx
	}
	l.stripes[sx].Lock()
	if sy != sx {
		l.stripes[sy].Lock()
	}
	return func() {
		if sy != sx {
			l.stripes[sy].Unlock()
		}
		l.stripes[sx].Unlock()
	}
}
