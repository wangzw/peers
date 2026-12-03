//go:build peers_testenv

package relay

import (
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/update"
)

// noopTimer satisfies update.Timer without scheduling anything.
type noopTimer struct{}

func (noopTimer) Stop() bool { return true }

// recordAfter returns an after function that records the last delay it was
// given.
func recordAfter(got *time.Duration) func(time.Duration, func()) update.Timer {
	return func(d time.Duration, _ func()) update.Timer {
		*got = d
		return noopTimer{}
	}
}

func TestRelayUpdateAfterFuncDividesWaits(t *testing.T) {
	t.Setenv(relayUpdateWaitDivisorEnv, "3600")
	var got time.Duration
	wrapped := relayUpdateAfterFunc(recordAfter(&got))

	wrapped(time.Hour, func() {})
	if want := time.Second; got != want {
		t.Fatalf("one hour at divisor 3600 reached the function as %s, want %s", got, want)
	}

	wrapped(time.Minute, func() {})
	if want := time.Minute / 3600; got != want {
		t.Fatalf("the first-check minute at divisor 3600 reached the function as %s, want %s", got, want)
	}
}

func TestRelayUpdateAfterFuncPassesWaitsUnchanged(t *testing.T) {
	cases := map[string]string{
		"empty":  "",
		"zero":   "0",
		"below":  "-1",
		"text":   "abc",
		"absent": "",
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			t.Setenv(relayUpdateWaitDivisorEnv, value)
			if name == "absent" {
				if err := os.Unsetenv(relayUpdateWaitDivisorEnv); err != nil {
					t.Fatalf("unsetting %s: %v", relayUpdateWaitDivisorEnv, err)
				}
			}
			var got time.Duration
			wrapped := relayUpdateAfterFunc(recordAfter(&got))
			wrapped(2*time.Minute, func() {})
			if got != 2*time.Minute {
				t.Fatalf("a wait of two minutes reached the function as %s, want it unchanged", got)
			}
		})
	}
}

func TestRelayUpdateAfterFuncReachesThePackageSeam(t *testing.T) {
	t.Setenv(relayUpdateWaitDivisorEnv, "60")

	var mu sync.Mutex
	var delays []time.Duration
	after := func(d time.Duration, _ func()) update.Timer {
		mu.Lock()
		delays = append(delays, d)
		mu.Unlock()
		return noopTimer{}
	}
	// The relay schedules its first check one minute out; startVersionCheck
	// must divide that wait through the package seam the wrapper reaches.
	_ = newVersionRelayWithAfter(t, "", "0.8.0", fixedLookup(update.Release{}, errors.New("no release")), after)

	var first time.Duration
	waitFor(t, 5*time.Second, "the check's first wait", func() bool {
		mu.Lock()
		defer mu.Unlock()
		if len(delays) == 0 {
			return false
		}
		first = delays[0]
		return true
	})
	if want := time.Second; first != want {
		t.Fatalf("the first wait reached the package seam as %s, want %s", first, want)
	}
}
