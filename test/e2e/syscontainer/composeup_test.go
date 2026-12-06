package syscontainer

import (
	"errors"
	"net/netip"
	"slices"
	"strings"
	"testing"
)

// poolOverlapOutput is the compose error a system project meets when its subnet
// overlaps a network Docker already has.
const poolOverlapOutput = "Error response from daemon: invalid pool request: Pool overlaps with other one on this address space"

// TestRetryComposeUpRetriesOnPoolOverlap checks a compose up whose first attempt
// fails with a pool overlap releases the subnet and retries, and returns the
// successful attempt's output.
func TestRetryComposeUpRetriesOnPoolOverlap(t *testing.T) {
	var attempts, afterOverlap int
	got, err := retryComposeUp(3,
		func() ([]byte, error) {
			attempts++
			if attempts == 1 {
				return []byte(poolOverlapOutput), errors.New("exit status 1")
			}
			return []byte("started"), nil
		},
		func() { afterOverlap++ },
	)
	if err != nil {
		t.Fatalf("retryComposeUp returned %v after the overlap cleared", err)
	}
	if attempts != 2 {
		t.Fatalf("made %d attempts, want 2", attempts)
	}
	if afterOverlap != 1 {
		t.Fatalf("released and re-reserved %d times, want 1", afterOverlap)
	}
	if string(got) != "started" {
		t.Fatalf("returned %q, want the successful attempt's output", got)
	}
}

// TestRetryComposeUpStopsAtAttemptLimit checks compose up fails with the last
// error after every attempt overlaps.
func TestRetryComposeUpStopsAtAttemptLimit(t *testing.T) {
	var attempts int
	_, err := retryComposeUp(3,
		func() ([]byte, error) {
			attempts++
			return []byte(poolOverlapOutput), errors.New("exit status 1")
		},
		func() {},
	)
	if err == nil {
		t.Fatal("retryComposeUp returned no error after every attempt overlapped")
	}
	if attempts != 3 {
		t.Fatalf("made %d attempts, want 3", attempts)
	}
}

// composeEnvValue returns the value of key in entries, or "" when absent.
func composeEnvValue(entries []string, key string) string {
	for _, entry := range entries {
		if name, value, ok := strings.Cut(entry, "="); ok && name == key {
			return value
		}
	}
	return ""
}

// TestRetryComposeUpRenewsSubnetAndEnv checks a pool overlap reserves a subnet
// that differs from the refused one and rewrites it in the compose and forwarded
// environments before the retry.
func TestRetryComposeUpRenewsSubnetAndEnv(t *testing.T) {
	first := netip.MustParsePrefix("198.18.240.0/28")
	next := netip.MustParsePrefix("198.18.240.16/28")
	env := []string{"KEEP=1", systemSubnetEnv + "=" + first.String()}
	forward := append([]string(nil), env...)

	var seen []string
	up := func() ([]byte, error) {
		value := composeEnvValue(env, systemSubnetEnv)
		seen = append(seen, value)
		if value == next.String() {
			return []byte("started"), nil
		}
		return []byte(poolOverlapOutput), errors.New("exit status 1")
	}
	downed := 0
	out, err := retryComposeUpRenewingSubnet(3, &env, &forward,
		up,
		func() { downed++ },
		func() netip.Prefix { return next },
	)
	if err != nil {
		t.Fatalf("retryComposeUpRenewingSubnet returned %v after the overlap cleared", err)
	}
	if want := []string{first.String(), next.String()}; !slices.Equal(seen, want) {
		t.Fatalf("attempts saw subnets %v, want %v", seen, want)
	}
	if got := composeEnvValue(env, systemSubnetEnv); got != next.String() {
		t.Fatalf("the compose environment names %s, want the renewed %s", got, next)
	}
	if got := composeEnvValue(forward, systemSubnetEnv); got != next.String() {
		t.Fatalf("the forwarded environment names %s, want the renewed %s", got, next)
	}
	if downed != 1 {
		t.Fatalf("removed the failed project %d times, want 1", downed)
	}
	if string(out) != "started" {
		t.Fatalf("returned %q, want the successful attempt's output", out)
	}
}

// TestRetryComposeUpDoesNotRetryOtherErrors checks an error that is not a subnet
// overlap is returned without another attempt.
func TestRetryComposeUpDoesNotRetryOtherErrors(t *testing.T) {
	var attempts int
	want := errors.New("exit status 2")
	_, err := retryComposeUp(3,
		func() ([]byte, error) {
			attempts++
			return []byte("failed to start container"), want
		},
		func() {},
	)
	if !errors.Is(err, want) {
		t.Fatalf("retryComposeUp returned %v, want %v", err, want)
	}
	if attempts != 1 {
		t.Fatalf("made %d attempts, want 1", attempts)
	}
}
