package broker

import (
	"math"
	"sync"
	"time"
)

const (
	fileToReceiverMin    = 64 << 10
	fileToSenderRate     = 64 << 10
	fileToSenderMin      = 1 << 10
	fileRecordsPerSecond = 1024
	fileBandwidthDefault = 16 << 20
	fileIdleTimeout      = 120 * time.Second
)

// fileMeter meters one direction of a file-transfer connection or splice with a
// byte bucket and a record bucket. One goroutine reserves in a direction at a
// time.
type fileMeter struct {
	mu        sync.Mutex
	byteRate  func() float64
	byteMin   float64
	bytes     float64
	byteLast  time.Time
	recTokens float64
	recLast   time.Time
}

// newFileMeter returns a meter whose byte rate is read at each charge and whose
// smallest byte charge is min.
func newFileMeter(rate func() float64, min float64) *fileMeter {
	return &fileMeter{byteRate: rate, byteMin: min}
}

// reserve charges n bytes and one record and returns how long the caller must
// wait before writing the record onward.
func (m *fileMeter) reserve(n int, now time.Time) time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	byteWait := reserveTokens(&m.bytes, &m.byteLast, math.Max(float64(n), m.byteMin), m.rateLocked(), now)
	recWait := reserveTokens(&m.recTokens, &m.recLast, 1, fileRecordsPerSecond, now)
	if recWait > byteWait {
		return recWait
	}
	return byteWait
}

// rateLocked returns the current byte rate, never below one byte per second.
func (m *fileMeter) rateLocked() float64 {
	rate := 1.0
	if m.byteRate != nil {
		rate = m.byteRate()
	}
	if rate < 1 {
		return 1
	}
	return rate
}

// reserveTokens refills a bucket at rate, whose one-second worth is its burst,
// charges charge, and returns the wait the charge needs. A charge that needs a
// wait reserves its tokens at now plus that wait, so the next reserve sees them
// as already spent.
func reserveTokens(tokens *float64, last *time.Time, charge, rate float64, now time.Time) time.Duration {
	if last.IsZero() {
		*last = now
		*tokens = rate
	}
	if *tokens > rate {
		*tokens = rate
	}
	if elapsed := now.Sub(*last).Seconds(); elapsed > 0 {
		*tokens = math.Min(rate, *tokens+elapsed*rate)
		*last = now
	}
	if *tokens >= charge {
		*tokens -= charge
		return 0
	}
	wait := time.Duration(math.Ceil((charge - *tokens) / rate * float64(time.Second)))
	*tokens = 0
	*last = now.Add(wait)
	return wait
}
