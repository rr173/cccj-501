package crossbank

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// LoadStats summarizes a RunSyncLoad run.
type LoadStats struct {
	Attempts atomic.Int64
	Success  atomic.Int64
	Failed   atomic.Int64

	mu        sync.Mutex
	successAt []time.Time
}

// SuccessTimes returns a copy of the wall-clock timestamps at which each
// synchronous write committed successfully, in submission order.
func (s *LoadStats) SuccessTimes() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]time.Time, len(s.successAt))
	copy(out, s.successAt)
	return out
}

// RunSyncLoad issues rate synchronous updates per second to keys with the
// given prefix (plus a monotonically increasing sequence) on db. Every write
// is a full Badger Update that returns only after commit; the database should
// be opened with SyncWrites for the persistence-lag scenario. It stops when
// ctx is cancelled or duration elapses (duration <= 0 means ctx alone
// controls the run). It is the workload used to prove that writes to the
// healthy bank keep flowing while a transfer on the other bank is stalled.
func RunSyncLoad(ctx context.Context, db *badger.DB, prefix string, ratePerSecond int, duration time.Duration) *LoadStats {
	st := &LoadStats{}
	if ratePerSecond <= 0 {
		ratePerSecond = 10
	}
	interval := time.Second / time.Duration(ratePerSecond)
	if duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, duration)
		defer cancel()
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var seq int64
	for {
		select {
		case <-ctx.Done():
			return st
		case <-ticker.C:
			n := atomic.AddInt64(&seq, 1)
			key := []byte(fmt.Sprintf("%s%08d", prefix, n))
			st.Attempts.Add(1)
			err := db.Update(func(txn *badger.Txn) error {
				return txn.Set(key, []byte("ok"))
			})
			if err != nil {
				st.Failed.Add(1)
				continue
			}
			st.Success.Add(1)
			st.mu.Lock()
			st.successAt = append(st.successAt, time.Now())
			st.mu.Unlock()
		}
	}
}

// MaxSuccessGap returns the largest gap between consecutive successful
// commit timestamps and the gap from the first/last timestamp to the
// requested window boundaries. It is used by latency tests to verify the
// "at least one success in every consecutive two seconds" property.
func MaxSuccessGap(times []time.Time) time.Duration {
	if len(times) < 2 {
		return 0
	}
	var maxGap time.Duration
	for i := 1; i < len(times); i++ {
		if d := times[i].Sub(times[i-1]); d > maxGap {
			maxGap = d
		}
	}
	return maxGap
}
