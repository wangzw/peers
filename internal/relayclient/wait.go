package relayclient

import "time"

// registrationBase returns the wait before the next registration attempt, before
// the random offset is added. n counts consecutive failures from 0; f is the
// latest failure, nil when there is none.
func registrationBase(n int, f *Error, reconnectMin, reconnectMax time.Duration) time.Duration {
	base := reconnectMax
	if !waitsMaxInterval(f) {
		base = reconnectMin
		for i := 0; i < n; i++ {
			if base >= reconnectMax {
				break
			}
			// Compare by subtraction so the doubling never overflows.
			if base > reconnectMax-base {
				base = reconnectMax
				break
			}
			base *= 2
		}
		if base > reconnectMax {
			base = reconnectMax
		}
	}
	if f != nil && f.RetryAfter > base {
		base = f.RetryAfter
	}
	return base
}

// waitsMaxInterval reports whether f is a failure whose wait is reconnectMax
// from the first attempt.
func waitsMaxInterval(f *Error) bool {
	if f == nil {
		return false
	}
	switch f.Reason {
	case UserLimit, CannotJoin, CertificateUnverified:
		return true
	default:
		return false
	}
}
