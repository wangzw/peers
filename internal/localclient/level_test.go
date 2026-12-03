package localclient

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/socktest"
)

// TestFindSystemRefusedThenWrongPeerReportsMismatch checks that a peer mismatch
// during the retry ends it at once with the peer mismatch error.
func TestFindSystemRefusedThenWrongPeerReportsMismatch(t *testing.T) {
	userPath := socktest.Path(t, "user.sock")
	systemPath := socktest.Path(t, "system.sock")
	const foreign = uint32(4242)
	after, waits := recordingAfter()

	systemProbes := 0
	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   userPath,
		systemSocket: systemPath,
		probe: func(_ context.Context, path string) probeInfo {
			if path != systemPath {
				return probeInfo{Outcome: probeMissing}
			}
			systemProbes++
			if systemProbes <= 2 {
				return probeInfo{Outcome: probeRefused}
			}
			return probeInfo{Outcome: probeWrongPeer, PeerUID: foreign, PeerKnown: true}
		},
		after: after,
	}

	_, err := s.findForLevel(context.Background(), true, true)
	if err == nil {
		t.Fatal("findForLevel returned nil error for a system socket served by another account")
	}
	want := fmt.Sprintf("the system Broker socket %s is served by uid %d, not root", systemPath, foreign)
	if err.Error() != want {
		t.Fatalf("error = %q, want %q", err, want)
	}
	if errors.Is(err, errNoSystemBroker) {
		t.Fatalf("error = %v, want the peer mismatch rather than a missing system Broker", err)
	}
	wantWaits(t, waits(), 250*time.Millisecond)
	if systemProbes != 3 {
		t.Fatalf("system socket probed %d times, want 3 (level, retry start, one retry)", systemProbes)
	}
}

// TestFindAtLevelSelectsOnlyThatLevel checks that each explicit level picks its
// own socket even when both Brokers answer.
func TestFindAtLevelSelectsOnlyThatLevel(t *testing.T) {
	userPath := socktest.Path(t, "user.sock")
	systemPath := socktest.Path(t, "system.sock")

	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   userPath,
		systemSocket: systemPath,
		probe: func(_ context.Context, path string) probeInfo {
			return probeInfo{Outcome: probeOK}
		},
	}

	userTarget, found, err := s.findAtLevel(context.Background(), false)
	if err != nil || !found {
		t.Fatalf("findAtLevel(user) = (%+v, %v, %v), want the user socket", userTarget, found, err)
	}
	if userTarget.Kind != KindUser || userTarget.Path != userPath {
		t.Fatalf("findAtLevel(user) = %+v, want {%s KindUser}", userTarget, userPath)
	}

	systemTarget, found, err := s.findAtLevel(context.Background(), true)
	if err != nil || !found {
		t.Fatalf("findAtLevel(system) = (%+v, %v, %v), want the system socket", systemTarget, found, err)
	}
	if systemTarget.Kind != KindSystem || systemTarget.Path != systemPath {
		t.Fatalf("findAtLevel(system) = %+v, want {%s KindSystem}", systemTarget, systemPath)
	}
}

// TestFindAtLevelUserDoesNotFallThrough checks that --user does not fall through
// to a running system Broker.
func TestFindAtLevelUserDoesNotFallThrough(t *testing.T) {
	userPath := socktest.Path(t, "user.sock")
	systemPath := socktest.Path(t, "system.sock")

	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   userPath,
		systemSocket: systemPath,
		probe: func(_ context.Context, path string) probeInfo {
			if path == systemPath {
				return probeInfo{Outcome: probeOK}
			}
			return probeInfo{Outcome: probeMissing}
		},
	}

	got, found, err := s.findAtLevel(context.Background(), false)
	if err != nil {
		t.Fatalf("findAtLevel(user): %v", err)
	}
	if found {
		t.Fatalf("findAtLevel(user) = %+v, want no target despite the running system Broker", got)
	}
}

// TestFindForLevelExplainsAnEmptySelection checks the error text an empty
// selection returns for each level.
func TestFindForLevelExplainsAnEmptySelection(t *testing.T) {
	userPath := socktest.Path(t, "user.sock")
	systemPath := socktest.Path(t, "system.sock")

	cases := []struct {
		name          string
		system        bool
		explicit      bool
		root          bool
		userOutcome   probeResult
		systemOutcome probeResult
		want          error
	}{
		{
			name: "named system", system: true, explicit: true,
			userOutcome: probeMissing, systemOutcome: probeMissing,
			want: errNoSystemBroker,
		},
		{
			name: "root default level", system: true, explicit: false, root: true,
			userOutcome: probeMissing, systemOutcome: probeMissing,
			want: errNoSystemBroker,
		},
		{
			name: "default level with the system Broker running", system: false, explicit: false,
			userOutcome: probeMissing, systemOutcome: probeOK,
			want: errNoUserBrokerSystemRunning,
		},
		{
			name: "named user", system: false, explicit: true,
			userOutcome: probeMissing, systemOutcome: probeOK,
			want: ErrNoBroker,
		},
		{
			name: "default level with nothing running", system: false, explicit: false,
			userOutcome: probeMissing, systemOutcome: probeMissing,
			want: ErrNoBroker,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			userSocket := userPath
			if tc.root {
				userSocket = systemPath
			}
			s := &selector{
				userSocket:   userSocket,
				systemSocket: systemPath,
				probe: func(_ context.Context, path string) probeInfo {
					if path == userSocket {
						return probeInfo{Outcome: tc.userOutcome}
					}
					return probeInfo{Outcome: tc.systemOutcome}
				},
			}
			_, err := s.findForLevel(context.Background(), tc.system, tc.explicit)
			if !errors.Is(err, tc.want) {
				t.Fatalf("findForLevel error = %v, want %v", err, tc.want)
			}
		})
	}
}

// TestFindForLevelReturnsTheSelectedSocket checks that the level-aware finder
// returns the selected socket.
func TestFindForLevelReturnsTheSelectedSocket(t *testing.T) {
	userPath := socktest.Path(t, "user.sock")
	systemPath := socktest.Path(t, "system.sock")

	s := &selector{
		userSocket:   userPath,
		systemSocket: systemPath,
		probe: func(_ context.Context, path string) probeInfo {
			if path == systemPath {
				return probeInfo{Outcome: probeOK}
			}
			return probeInfo{Outcome: probeMissing}
		},
	}
	got, err := s.findForLevel(context.Background(), true, true)
	if err != nil {
		t.Fatalf("findForLevel: %v", err)
	}
	if got.Path != systemPath {
		t.Errorf("findForLevel = %+v, want the socket %q", got, systemPath)
	}
}

// TestFindAtLevelSystemDoesNotFallThrough checks that --system does not fall
// through to a running user Broker.
func TestFindAtLevelSystemDoesNotFallThrough(t *testing.T) {
	userPath := socktest.Path(t, "user.sock")
	systemPath := socktest.Path(t, "system.sock")

	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   userPath,
		systemSocket: systemPath,
		probe: func(_ context.Context, path string) probeInfo {
			if path == userPath {
				return probeInfo{Outcome: probeOK}
			}
			return probeInfo{Outcome: probeMissing}
		},
	}

	got, found, err := s.findAtLevel(context.Background(), true)
	if err != nil {
		t.Fatalf("findAtLevel(system): %v", err)
	}
	if found {
		t.Fatalf("findAtLevel(system) = %+v, want no target despite the running user Broker", got)
	}
}

// TestFindAtLevelSharedSocketPath selects a usable shared socket for root and
// reports one served by another account as a mismatch.
func TestFindAtLevelSharedSocketPath(t *testing.T) {
	shared := filepath.Join(shortTempDir(t), "broker.sock")

	t.Run("usable", func(t *testing.T) {
		s := &selector{
			userSocket:   shared,
			systemSocket: shared,
			probe: func(context.Context, string) probeInfo {
				return probeInfo{Outcome: probeOK, PeerUID: 0, PeerKnown: true}
			},
		}
		got, found, err := s.findAtLevel(context.Background(), true)
		if err != nil || !found {
			t.Fatalf("findAtLevel = (%+v, %v, %v), want the shared socket", got, found, err)
		}
		if got.Path != shared || got.Kind != KindSystem {
			t.Fatalf("findAtLevel = %+v, want {%s KindSystem}", got, shared)
		}
	})

	t.Run("wrong peer", func(t *testing.T) {
		const foreign = uint32(7)
		s := &selector{
			userSocket:   shared,
			systemSocket: shared,
			probe: func(context.Context, string) probeInfo {
				return probeInfo{Outcome: probeWrongPeer, PeerUID: foreign, PeerKnown: true}
			},
		}
		_, found, err := s.findAtLevel(context.Background(), true)
		if found || err == nil {
			t.Fatalf("findAtLevel = (found %v, err %v), want the peer mismatch", found, err)
		}
		want := fmt.Sprintf("the system Broker socket %s is served by uid %d, not root", shared, foreign)
		if err.Error() != want {
			t.Fatalf("error = %q, want %q", err, want)
		}
	})
}

// TestFindAtLevelSystemWrongPeerDifferingPaths reports a system socket served by
// another account as a mismatch rather than a missing Broker.
func TestFindAtLevelSystemWrongPeerDifferingPaths(t *testing.T) {
	const foreign = uint32(11)
	userPath := filepath.Join(shortTempDir(t), "user.sock")
	systemPath := filepath.Join(shortTempDir(t), "system.sock")
	s := &selector{
		userSocket:   userPath,
		systemSocket: systemPath,
		probe: func(_ context.Context, path string) probeInfo {
			if path == systemPath {
				return probeInfo{Outcome: probeWrongPeer, PeerUID: foreign, PeerKnown: true}
			}
			return probeInfo{Outcome: probeMissing}
		},
	}
	_, found, err := s.findAtLevel(context.Background(), true)
	if found || err == nil {
		t.Fatalf("findAtLevel = (found %v, err %v), want the peer mismatch", found, err)
	}
	want := fmt.Sprintf("the system Broker socket %s is served by uid %d, not root", systemPath, foreign)
	if err.Error() != want {
		t.Fatalf("error = %q, want %q", err, want)
	}
}

// TestFindAtLevelSystemRefusedThenUp retries a refused system socket and selects
// it after the first wait.
func TestFindAtLevelSystemRefusedThenUp(t *testing.T) {
	userPath := filepath.Join(shortTempDir(t), "user.sock")
	systemPath := filepath.Join(shortTempDir(t), "system.sock")
	after, waits := recordingAfter()

	s := &selector{
		userSocket:   userPath,
		systemSocket: systemPath,
		after:        after,
		probe: func(_ context.Context, path string) probeInfo {
			if path != systemPath {
				return probeInfo{Outcome: probeMissing}
			}
			if len(waits()) == 0 {
				return probeInfo{Outcome: probeRefused}
			}
			return probeInfo{Outcome: probeOK, PeerUID: 0, PeerKnown: true}
		},
	}

	got, found, err := s.findAtLevel(context.Background(), true)
	if err != nil || !found {
		t.Fatalf("findAtLevel = (%+v, %v, %v), want the system socket", got, found, err)
	}
	if got.Path != systemPath || got.Kind != KindSystem {
		t.Fatalf("findAtLevel = %+v, want {%s KindSystem}", got, systemPath)
	}
	if len(waits()) != 1 {
		t.Fatalf("waits = %v, want one retry wait", waits())
	}
}
