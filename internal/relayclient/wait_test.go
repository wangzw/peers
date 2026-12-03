package relayclient

import (
	"testing"
	"time"
)

// TestWaitRegistrationBaseGrows checks that the base starts at reconnectMin,
// doubles with each consecutive failure and stays at reconnectMax.
func TestWaitRegistrationBaseGrows(t *testing.T) {
	const (
		min = time.Second
		max = time.Minute
	)
	failure := &Error{Reason: Unreachable}
	tests := []struct {
		name string
		n    int
		err  *Error
		want time.Duration
	}{
		{name: "first failure", n: 0, err: failure, want: 1 * time.Second},
		{name: "second failure", n: 1, err: failure, want: 2 * time.Second},
		{name: "third failure", n: 2, err: failure, want: 4 * time.Second},
		{name: "fourth failure", n: 3, err: failure, want: 8 * time.Second},
		{name: "fifth failure", n: 4, err: failure, want: 16 * time.Second},
		{name: "sixth failure", n: 5, err: failure, want: 32 * time.Second},
		{name: "doubling passes the maximum", n: 6, err: failure, want: time.Minute},
		{name: "stays at the maximum", n: 7, err: failure, want: time.Minute},
		{name: "no failure recorded", n: 2, err: nil, want: 4 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := registrationBase(tt.n, tt.err, min, max); got != tt.want {
				t.Errorf("registrationBase(%d, %+v, %v, %v) = %v, want %v", tt.n, tt.err, min, max, got, tt.want)
			}
		})
	}
}

// TestWaitRegistrationBaseMaxInterval checks that a limit refusal or an
// unverified certificate uses reconnectMax from the first attempt, while other
// failures keep the growing base.
func TestWaitRegistrationBaseMaxInterval(t *testing.T) {
	const (
		min = time.Second
		max = time.Minute
	)
	tests := []struct {
		name string
		n    int
		err  *Error
		want time.Duration
	}{
		{name: "user limit first failure", n: 0, err: &Error{Reason: UserLimit}, want: time.Minute},
		{name: "user limit later failure", n: 4, err: &Error{Reason: UserLimit}, want: time.Minute},
		{name: "user limit many failures", n: 1000, err: &Error{Reason: UserLimit}, want: time.Minute},
		{name: "cannot join", n: 0, err: &Error{Reason: CannotJoin}, want: time.Minute},
		{name: "certificate unverified", n: 0, err: &Error{Reason: CertificateUnverified}, want: time.Minute},
		{name: "certificate unverified later", n: 3, err: &Error{Reason: CertificateUnverified}, want: time.Minute},
		{name: "unreachable grows", n: 0, err: &Error{Reason: Unreachable}, want: time.Second},
		{name: "key rejected grows", n: 0, err: &Error{Reason: KeyRejected}, want: time.Second},
		{name: "target not registered grows", n: 0, err: &Error{Reason: TargetNotRegistered}, want: time.Second},
		{name: "no key grows", n: 0, err: &Error{Reason: NoKey}, want: time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := registrationBase(tt.n, tt.err, min, max); got != tt.want {
				t.Errorf("registrationBase(%d, %+v, %v, %v) = %v, want %v", tt.n, tt.err, min, max, got, tt.want)
			}
		})
	}
}

// TestWaitRegistrationBaseRetryAfter checks that a stated wait wins only when it
// is longer than the base.
func TestWaitRegistrationBaseRetryAfter(t *testing.T) {
	const (
		min = time.Second
		max = time.Minute
	)
	tests := []struct {
		name string
		n    int
		err  *Error
		want time.Duration
	}{
		{
			name: "shorter than the maximum base",
			n:    0,
			err:  &Error{Reason: UserLimit, RetryAfter: 30 * time.Second},
			want: time.Minute,
		},
		{
			name: "longer than the maximum base",
			n:    0,
			err:  &Error{Reason: UserLimit, RetryAfter: 90 * time.Second},
			want: 90 * time.Second,
		},
		{
			name: "shorter than the growing base",
			n:    3,
			err:  &Error{Reason: Unreachable, RetryAfter: 3 * time.Second},
			want: 8 * time.Second,
		},
		{
			name: "longer than the growing base",
			n:    3,
			err:  &Error{Reason: Unreachable, RetryAfter: 10 * time.Second},
			want: 10 * time.Second,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := registrationBase(tt.n, tt.err, min, max); got != tt.want {
				t.Errorf("registrationBase(%d, %+v, %v, %v) = %v, want %v", tt.n, tt.err, min, max, got, tt.want)
			}
		})
	}
}

// TestWaitRegistrationBaseLimits checks a large failure count and a
// reconnectMin above reconnectMax.
func TestWaitRegistrationBaseLimits(t *testing.T) {
	tests := []struct {
		name string
		n    int
		min  time.Duration
		max  time.Duration
		want time.Duration
	}{
		{name: "many failures do not overflow", n: 1000, min: time.Second, max: time.Minute, want: time.Minute},
		{name: "minimum above maximum first failure", n: 0, min: 2 * time.Minute, max: time.Minute, want: time.Minute},
		{name: "minimum above maximum many failures", n: 1000, min: 2 * time.Minute, max: time.Minute, want: time.Minute},
		{name: "minimum equals maximum", n: 0, min: 30 * time.Second, max: 30 * time.Second, want: 30 * time.Second},
		{name: "minimum equals maximum many failures", n: 1000, min: 30 * time.Second, max: 30 * time.Second, want: 30 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := registrationBase(tt.n, &Error{Reason: Unreachable}, tt.min, tt.max); got != tt.want {
				t.Errorf("registrationBase(%d, Unreachable, %v, %v) = %v, want %v", tt.n, tt.min, tt.max, got, tt.want)
			}
		})
	}
}
