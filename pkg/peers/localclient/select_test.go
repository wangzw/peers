package localclient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/peerstest"
	"golang.org/x/sys/unix"
)

func recordingAfter() (func(time.Duration) <-chan time.Time, func() []time.Duration) {
	var waits []time.Duration
	after := func(d time.Duration) <-chan time.Time {
		waits = append(waits, d)
		ch := make(chan time.Time)
		close(ch)
		return ch
	}
	return after, func() []time.Duration {
		return append([]time.Duration(nil), waits...)
	}
}

func wantWaits(t *testing.T, got []time.Duration, want ...time.Duration) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("waits = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("waits = %v, want %v", got, want)
		}
	}
}

// TestSelectIgnoresSocketEnvironment checks that AGENT_PEER_SOCKET does not
// influence selection and the account's user Broker wins.
func TestSelectIgnoresSocketEnvironment(t *testing.T) {
	envPath := peerstest.SocketPath(t)
	peerstest.Start(t, envPath, peerstest.Handlers{})
	userPath := peerstest.SocketPath(t)
	peerstest.Start(t, userPath, peerstest.Handlers{})
	systemPath := peerstest.SocketPath(t)
	peerstest.Start(t, systemPath, peerstest.Handlers{})
	t.Setenv("AGENT_PEER_SOCKET", envPath)

	s := &selector{
		userSocket:   userPath,
		systemSocket: systemPath,
		probe:        inspectSocket,
	}

	got, err := s.Find(context.Background())
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if got.Kind != KindUser || got.Path != userPath {
		t.Fatalf("Find = %+v, want {%s KindUser} despite AGENT_PEER_SOCKET naming %s", got, userPath, envPath)
	}
}

// TestSelectUserBeforeSystem checks that the user Broker wins over the system
// one.
func TestSelectUserBeforeSystem(t *testing.T) {
	userPath := peerstest.SocketPath(t)
	peerstest.Start(t, userPath, peerstest.Handlers{})
	systemPath := peerstest.SocketPath(t)
	peerstest.Start(t, systemPath, peerstest.Handlers{})

	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   userPath,
		systemSocket: systemPath,
		probe:        inspectSocket,
	}

	got, err := s.Find(context.Background())
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if got.Kind != KindUser || got.Path != userPath {
		t.Fatalf("Find = %+v, want {%s KindUser}", got, userPath)
	}
}

// TestSelectSystemOnly checks that the system Broker is selected when no user
// Broker answers.
func TestSelectSystemOnly(t *testing.T) {
	systemPath := peerstest.SocketPath(t)
	peerstest.Start(t, systemPath, peerstest.Handlers{})

	old := peerUID
	peerUID = func(net.Conn) (uint32, error) { return 0, nil }
	t.Cleanup(func() { peerUID = old })

	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   peerstest.SocketFile(t, "broker.sock"),
		systemSocket: systemPath,
		probe:        inspectSocket,
	}

	got, err := s.Find(context.Background())
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if got.Kind != KindSystem || got.Path != systemPath {
		t.Fatalf("Find = %+v, want {%s KindSystem}", got, systemPath)
	}
}

// TestFindSystemDeniedReturnsNoBroker checks that a system socket this account
// may not use is not retried and selection finds no Broker.
func TestFindSystemDeniedReturnsNoBroker(t *testing.T) {
	userPath := peerstest.SocketFile(t, "user.sock")
	systemPath := peerstest.SocketFile(t, "system.sock")
	after, waits := recordingAfter()

	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   userPath,
		systemSocket: systemPath,
		probe: func(_ context.Context, path string) probeInfo {
			if path == systemPath {
				return probeInfo{Outcome: probeDenied}
			}
			return probeInfo{Outcome: probeMissing}
		},
		after: after,
	}

	_, err := s.Find(context.Background())
	if !errors.Is(err, ErrNoBroker) {
		t.Fatalf("Find error = %v, want ErrNoBroker", err)
	}
	if w := waits(); len(w) != 0 {
		t.Fatalf("waits = %v, want none for a denied system socket", w)
	}
}

// TestFindSystemDeniedReportsNoPermission checks that a denied system socket
// returns an error that both matches ErrNoBroker and names the denial, so a
// caller can tell it apart from a stopped Broker.
func TestFindSystemDeniedReportsNoPermission(t *testing.T) {
	userPath := peerstest.SocketFile(t, "user.sock")
	systemPath := peerstest.SocketFile(t, "system.sock")

	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   userPath,
		systemSocket: systemPath,
		probe: func(_ context.Context, path string) probeInfo {
			if path == systemPath {
				return probeInfo{Outcome: probeDenied}
			}
			return probeInfo{Outcome: probeMissing}
		},
	}

	_, err := s.Find(context.Background())
	if !errors.Is(err, ErrNoBroker) {
		t.Fatalf("Find error = %v, want it to match ErrNoBroker", err)
	}
	var denied *NoPermissionError
	if !errors.As(err, &denied) {
		t.Fatalf("Find error = %v, want a *NoPermissionError", err)
	}
	if denied.Path != systemPath || denied.Kind != KindSystem {
		t.Errorf("NoPermissionError = %+v, want path %s and kind system", denied, systemPath)
	}
	for _, want := range []string{systemPath, "permission denied"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Find error = %q, want it to contain %q", err, want)
		}
	}
}

// TestSelectRejectsForeignUserSocket checks that a user socket served by another
// account is not selected.
func TestSelectRejectsForeignUserSocket(t *testing.T) {
	userPath := peerstest.SocketPath(t)
	peerstest.Start(t, userPath, peerstest.Handlers{})

	foreign := uint32(os.Geteuid()) + 1
	old := peerUID
	peerUID = func(net.Conn) (uint32, error) { return foreign, nil }
	t.Cleanup(func() { peerUID = old })

	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   userPath,
		systemSocket: peerstest.SocketFile(t, "system.sock"),
		probe:        inspectSocket,
	}

	got, err := s.Find(context.Background())
	if err == nil {
		t.Fatalf("Find = %+v, want an error for a socket served by uid %d", got, foreign)
	}
	if got.Kind == KindUser {
		t.Fatalf("Find = %+v, want not KindUser", got)
	}
	wantUID := strconv.FormatUint(uint64(foreign), 10)
	if !strings.Contains(err.Error(), userPath) || !strings.Contains(err.Error(), wantUID) {
		t.Fatalf("error = %q, want it to name %s and uid %s", err, userPath, wantUID)
	}
}

// TestSelectRejectsRootServedUserSocket checks that a user socket served by
// root, rather than by the account, is rejected.
func TestSelectRejectsRootServedUserSocket(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root's own user socket is served by root")
	}
	userPath := peerstest.SocketPath(t)
	peerstest.Start(t, userPath, peerstest.Handlers{})

	old := peerUID
	peerUID = func(net.Conn) (uint32, error) { return 0, nil }
	t.Cleanup(func() { peerUID = old })

	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   userPath,
		systemSocket: peerstest.SocketFile(t, "system.sock"),
		probe:        inspectSocket,
	}

	_, err := s.Find(context.Background())
	if err == nil {
		t.Fatal("Find accepted a user socket served by root")
	}
	if !strings.Contains(err.Error(), userPath) || !strings.Contains(err.Error(), "uid 0") {
		t.Fatalf("error = %q, want it to name %s and uid 0", err, userPath)
	}
}

// TestFindNonRootSystemSocketReportsMismatch checks that a system socket served
// by a non-root account reports the peer mismatch rather than no Broker.
func TestFindNonRootSystemSocketReportsMismatch(t *testing.T) {
	userPath := peerstest.SocketPath(t)
	systemPath := peerstest.SocketFile(t, "system.sock")

	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   userPath,
		systemSocket: systemPath,
		probe: func(ctx context.Context, path string) probeInfo {
			if path == systemPath {
				return probeInfo{Outcome: probeOK, PeerUID: 1, PeerKnown: true}
			}
			return inspectSocket(ctx, path)
		},
	}

	_, err := s.Find(context.Background())
	if err == nil {
		t.Fatal("Find accepted a system socket served by a non-root account")
	}
	want := fmt.Sprintf("the system Broker socket %s is served by uid 1, not root", systemPath)
	if err.Error() != want {
		t.Fatalf("error = %q, want %q", err, want)
	}
	if errors.Is(err, ErrNoBroker) {
		t.Fatalf("error = %v, want the peer mismatch rather than ErrNoBroker", err)
	}
}

// TestFindNoBroker checks that no Broker at all is an error whose text names
// both ways to start one.
func TestFindNoBroker(t *testing.T) {
	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   peerstest.SocketFile(t, "user.sock"),
		systemSocket: peerstest.SocketFile(t, "system.sock"),
		probe:        inspectSocket,
	}

	_, err := s.Find(context.Background())
	if !errors.Is(err, ErrNoBroker) {
		t.Fatalf("Find error = %v, want ErrNoBroker", err)
	}
	for _, want := range []string{"ask the administrator", "peers-broker install", "peers-broker run", "code 6"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %q, want it to contain %q", err, want)
		}
	}
}

// TestSelectRootSharedSocketPath checks that when the user and system sockets
// are one path only one probe runs and the target is the user socket.
func TestSelectRootSharedSocketPath(t *testing.T) {
	same := peerstest.SocketFile(t, "broker.sock")
	probes := 0

	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   same,
		systemSocket: same,
		probe: func(context.Context, string) probeInfo {
			probes++
			return probeInfo{Outcome: probeOK}
		},
	}

	got, err := s.Find(context.Background())
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if got.Kind != KindUser || got.Path != same {
		t.Fatalf("Find = %+v, want {%s KindUser}", got, same)
	}
	if probes != 1 {
		t.Fatalf("probed %d times, want 1", probes)
	}
}

// TestFindSystemRefusedRetriesThenNoBroker checks that a refused system socket
// is retried for the full deadline and then reported as no Broker.
func TestFindSystemRefusedRetriesThenNoBroker(t *testing.T) {
	userPath := peerstest.SocketFile(t, "user.sock")
	systemPath := peerstest.SocketFile(t, "system.sock")
	after, waits := recordingAfter()

	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   userPath,
		systemSocket: systemPath,
		probe: func(_ context.Context, path string) probeInfo {
			if path == systemPath {
				return probeInfo{Outcome: probeRefused}
			}
			return probeInfo{Outcome: probeMissing}
		},
		after: after,
	}

	_, err := s.Find(context.Background())
	if !errors.Is(err, ErrNoBroker) {
		t.Fatalf("Find error = %v, want ErrNoBroker", err)
	}
	w := waits()
	wantWaits(t, w,
		250*time.Millisecond,
		500*time.Millisecond,
		time.Second,
		2*time.Second,
		4*time.Second,
		2250*time.Millisecond,
	)
	var total time.Duration
	for _, d := range w {
		total += d
	}
	if total != SystemRetryDeadline {
		t.Fatalf("waits total %v, want %v", total, SystemRetryDeadline)
	}
}

// TestSelectSystemRefusedThenUp checks that a system socket refusing connections
// is selected once it starts answering.
func TestSelectSystemRefusedThenUp(t *testing.T) {
	userPath := peerstest.SocketFile(t, "user.sock")
	systemPath := peerstest.SocketFile(t, "system.sock")
	systemProbes := 0
	after, waits := recordingAfter()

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
			return probeInfo{Outcome: probeOK}
		},
		after: after,
	}

	got, err := s.Find(context.Background())
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if got.Kind != KindSystem || got.Path != systemPath {
		t.Fatalf("Find = %+v, want {%s KindSystem}", got, systemPath)
	}
	wantWaits(t, waits(), 250*time.Millisecond, 500*time.Millisecond)
}

// TestFindSystemRefusedThenWrongPeerReportsMismatch checks that a peer mismatch
// during the system retry ends it at once with the peer mismatch error.
func TestFindSystemRefusedThenWrongPeerReportsMismatch(t *testing.T) {
	userPath := peerstest.SocketFile(t, "user.sock")
	systemPath := peerstest.SocketFile(t, "system.sock")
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

	_, err := s.Find(context.Background())
	if err == nil {
		t.Fatal("Find returned nil error for a system socket served by another account")
	}
	want := fmt.Sprintf("the system Broker socket %s is served by uid %d, not root", systemPath, foreign)
	if err.Error() != want {
		t.Fatalf("error = %q, want %q", err, want)
	}
	if errors.Is(err, ErrNoBroker) {
		t.Fatalf("error = %v, want the peer mismatch rather than ErrNoBroker", err)
	}
	wantWaits(t, waits(), 250*time.Millisecond, 500*time.Millisecond)
	if systemProbes != 3 {
		t.Fatalf("system socket probed %d times, want 3 (initial probe and two retries)", systemProbes)
	}
}

// TestFindSystemRefusedRetries checks that a refused system socket is retried
// with the backoff schedule plus the remaining wait, and then reported as no
// Broker.
func TestFindSystemRefusedRetries(t *testing.T) {
	systemPath := peerstest.SocketFile(t, "system.sock")
	after, waits := recordingAfter()

	s := &selector{
		getenv:       func(string) string { return "" },
		userSocket:   peerstest.SocketFile(t, "user.sock"),
		systemSocket: systemPath,
		probe: func(_ context.Context, path string) probeInfo {
			if path == systemPath {
				return probeInfo{Outcome: probeRefused}
			}
			return probeInfo{Outcome: probeMissing}
		},
		after: after,
	}

	_, err := s.Find(context.Background())
	if !errors.Is(err, ErrNoBroker) {
		t.Fatalf("Find error = %v, want ErrNoBroker", err)
	}
	wantWaits(t, waits(),
		250*time.Millisecond,
		500*time.Millisecond,
		time.Second,
		2*time.Second,
		4*time.Second,
		2250*time.Millisecond,
	)
}

// TestProbePathUsesInspectSocketByDefault reports a missing socket through the
// real inspection when no probe seam is set.
func TestProbePathUsesInspectSocketByDefault(t *testing.T) {
	path := filepath.Join(shortTempDir(t), "missing.sock")
	s := &selector{}
	got := s.probePath(context.Background(), path, KindUser)
	if got.Outcome != probeMissing {
		t.Fatalf("probePath = %+v, want probeMissing through inspectSocket", got)
	}
}

// shortTempDir returns a temporary directory under /tmp, because a Unix socket
// path is limited to 104 bytes on macOS and t.TempDir() is too long there.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "peers-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func listenUnix(t *testing.T, path string) {
	t.Helper()
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listen %s: %v", path, err)
	}
	t.Cleanup(func() { _ = ln.Close() })
}

func holdAccountLock(t *testing.T, path string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("open account lock %s: %v", path, err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		t.Fatalf("lock %s: %v", path, err)
	}
	t.Cleanup(func() { _ = f.Close() })
}

// TestFindUsesFallbackSocketAfterTakenDirDisappears checks that selection uses
// the fallback socket when the occupying directory disappears but the Broker
// still runs from the fallback location.
func TestFindUsesFallbackSocketAfterTakenDirDisappears(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the fallback rule applies to non-root accounts")
	}
	base := shortTempDir(t)
	preferred := filepath.Join(base, "preferred")
	fallback := filepath.Join(base, "fallback")
	target := filepath.Join(base, "target")
	mkdir(t, target, 0o700)
	symlink(t, target, preferred)
	mkdir(t, fallback, 0o700)
	withRuntimeDirs(t, preferred, fallback)

	runDir := filepath.Join(fallback, "peers")
	mkdir(t, runDir, 0o700)
	sock := filepath.Join(runDir, "broker.sock")
	listenUnix(t, sock)
	holdAccountLock(t, filepath.Join(runDir, "broker.lock"))

	if err := os.Remove(preferred); err != nil {
		t.Fatalf("remove taken directory: %v", err)
	}

	got, err := productionSelector().Find(context.Background())
	if err != nil {
		t.Fatalf("Find after the taken directory disappeared: %v", err)
	}
	if got.Path != sock {
		t.Errorf("Find selected %q, want the running fallback socket %q", got.Path, sock)
	}
}

// TestFindPrefersTheSocketWithTheLiveBroker covers both locations answering the
// probe: the account lock says which one is the running Broker.
func TestFindPrefersTheSocketWithTheLiveBroker(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the fallback rule applies to non-root accounts")
	}
	base := shortTempDir(t)
	preferred := filepath.Join(base, "preferred")
	fallback := filepath.Join(base, "fallback")
	mkdir(t, preferred, 0o700)
	mkdir(t, fallback, 0o700)
	withRuntimeDirs(t, preferred, fallback)

	listenUnix(t, filepath.Join(preferred, "broker.sock"))
	runDir := filepath.Join(fallback, "peers")
	mkdir(t, runDir, 0o700)
	fallbackSocket := filepath.Join(runDir, "broker.sock")
	listenUnix(t, fallbackSocket)
	holdAccountLock(t, filepath.Join(runDir, "broker.lock"))

	got, err := productionSelector().Find(context.Background())
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if got.Path != fallbackSocket {
		t.Errorf("Find selected %q, want the socket whose Broker holds the account lock %q", got.Path, fallbackSocket)
	}
}

// TestDialRefusesForeignPeer checks that Dial refuses a Broker socket taken
// over by another account before Hello is sent.
func TestDialRefusesForeignPeer(t *testing.T) {
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, peerstest.Handlers{})

	old := peerUID
	peerUID = func(net.Conn) (uint32, error) { return uint32(os.Geteuid()) + 1, nil }
	t.Cleanup(func() { peerUID = old })

	cc, client, err := Dial(Target{Path: path, Kind: KindUser})
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = cc.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	if _, err := Hello(ctx, client); err == nil {
		t.Fatal("Hello connected to a Broker socket served by another account")
	} else if !strings.Contains(err.Error(), "served by uid") {
		t.Errorf("Hello error = %q, want it to name the peer uid", err)
	}
	for _, c := range srv.Calls() {
		if c.Method == "Hello" {
			t.Fatal("the fake Broker received Hello over a connection served by another account")
		}
	}
}

// TestLiveUserSocketFallsBackToFirst returns the first socket unless exactly one
// runtime directory holds the lock.
func TestLiveUserSocketFallsBackToFirst(t *testing.T) {
	t.Run("no held lock", func(t *testing.T) {
		s := &selector{lockHeld: func(string) bool { return false }}
		if got := s.liveUserSocket([]string{"a", "b"}); got != "a" {
			t.Fatalf("liveUserSocket = %q, want the first path a", got)
		}
	})
	t.Run("two held locks", func(t *testing.T) {
		s := &selector{lockHeld: func(string) bool { return true }}
		if got := s.liveUserSocket([]string{"a", "b"}); got != "a" {
			t.Fatalf("liveUserSocket = %q, want the first path a", got)
		}
	})
	t.Run("one held lock", func(t *testing.T) {
		s := &selector{lockHeld: func(dir string) bool { return strings.HasSuffix(dir, "b") }}
		if got := s.liveUserSocket([]string{"/x/a/broker.sock", "/x/b/broker.sock"}); got != "/x/b/broker.sock" {
			t.Fatalf("liveUserSocket = %q, want the locked path", got)
		}
	})
}

// TestUserLockHeldWithoutSeam reports the account lock as held while this
// process holds it and free after unlocking.
func TestUserLockHeldWithoutSeam(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "broker.lock")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("creating the lock file: %v", err)
	}
	defer func() { _ = f.Close() }()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatalf("locking the file: %v", err)
	}

	s := &selector{}
	if !s.userLockHeld(dir) {
		t.Fatal("userLockHeld reported a held lock as free")
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_UN); err != nil {
		t.Fatalf("unlocking the file: %v", err)
	}
	if s.userLockHeld(dir) {
		t.Fatal("userLockHeld reported an unlocked file as held")
	}
}

func neverAfter(time.Duration) <-chan time.Time { return make(chan time.Time) }

// TestProbeSystemWithRetryReturnsContextError returns the context's error when it
// ends before the first wait.
func TestProbeSystemWithRetryReturnsContextError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	s := &selector{
		systemSocket: filepath.Join(shortTempDir(t), "system.sock"),
		after:        neverAfter,
		probe: func(context.Context, string) probeInfo {
			return probeInfo{Outcome: probeRefused}
		},
	}
	ok, err := s.probeSystemWithRetry(ctx)
	if ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("probeSystemWithRetry = (%v, %v), want (false, context.Canceled)", ok, err)
	}
}

// TestProbeSystemWithRetryFinalWaitContextError returns the context's error when
// it ends at the final wait.
func TestProbeSystemWithRetryFinalWaitContextError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	after := func(time.Duration) <-chan time.Time {
		calls++
		if calls == len(systemRetryWaits)+1 {
			cancel()
			return make(chan time.Time)
		}
		ch := make(chan time.Time)
		close(ch)
		return ch
	}

	s := &selector{
		systemSocket: filepath.Join(shortTempDir(t), "system.sock"),
		after:        after,
		probe: func(context.Context, string) probeInfo {
			return probeInfo{Outcome: probeRefused}
		},
	}
	ok, err := s.probeSystemWithRetry(ctx)
	if ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("probeSystemWithRetry = (%v, %v), want (false, context.Canceled)", ok, err)
	}
}

// TestProbeSystemWithRetryFindsBrokerOnFinalWait finds the Broker after the final
// wait.
func TestProbeSystemWithRetryFindsBrokerOnFinalWait(t *testing.T) {
	after, wait := recordingAfter()

	s := &selector{
		systemSocket: filepath.Join(shortTempDir(t), "system.sock"),
		after:        after,
		probe: func(context.Context, string) probeInfo {
			if len(wait()) <= len(systemRetryWaits) {
				return probeInfo{Outcome: probeRefused}
			}
			return probeInfo{Outcome: probeOK, PeerUID: 0, PeerKnown: true}
		},
	}
	ok, err := s.probeSystemWithRetry(context.Background())
	if err != nil || !ok {
		t.Fatalf("probeSystemWithRetry = (%v, %v), want (true, nil)", ok, err)
	}
	if len(wait()) != len(systemRetryWaits)+1 {
		t.Fatalf("waits = %v, want the five backoffs and the final rest", wait())
	}
}

// TestAfterFuncDefaultsToTimeAfter checks that a nil after field schedules on
// the real timer: a long request does not deliver at once and a short one fires.
func TestAfterFuncDefaultsToTimeAfter(t *testing.T) {
	t.Parallel()

	after := (&selector{}).afterFunc()
	select {
	case <-after(time.Hour):
		t.Fatal("the default after function fired before its duration")
	default:
	}
	select {
	case <-after(5 * time.Millisecond):
	case <-time.After(5 * time.Second):
		t.Fatal("the default after function did not fire")
	}
}

// TestUserSocketPathIsABrokerSocket names a broker.sock inside a runtime
// directory.
func TestUserSocketPathIsABrokerSocket(t *testing.T) {
	got := UserSocketPath()
	if filepath.Base(got) != "broker.sock" || filepath.Dir(got) == "." {
		t.Fatalf("UserSocketPath = %q, want a broker.sock inside a runtime directory", got)
	}
}

// TestDialEmbeddedReturnsError checks that Dial refuses an embedded target,
// which only a Connector with EmbeddedDial can reach.
func TestDialEmbeddedReturnsError(t *testing.T) {
	cc, client, err := Dial(Target{Kind: KindEmbedded})
	if err == nil {
		if cc != nil {
			_ = cc.Close()
		}
		t.Fatal("Dial of an embedded target succeeded, want an error")
	}
	if cc != nil || client != nil {
		t.Fatalf("Dial of an embedded target returned a connection, want none")
	}
}
