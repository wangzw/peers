package localclient

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc"

	"github.com/wangzw/peers/internal/broker/localpb"
)

// Kind is the kind of Broker a target names.
type Kind int

// Selection steps in trial order: test hook, user Broker, system Broker.
const (
	kindTest Kind = iota
	KindUser
	KindSystem
	// KindEmbedded names an embedded Broker reached through
	// ConnectorOptions.EmbeddedDial; it is not a selection step, and Find never
	// returns it.
	KindEmbedded
)

// Target names the local socket of a Broker and its kind.
type Target struct {
	Path string // the local socket
	Kind Kind
}

// SystemRetryDeadline is how long selection keeps retrying a system socket
// that exists and may be connected to but has no process answering.
const SystemRetryDeadline = 10 * time.Second

var systemRetryWaits = []time.Duration{
	250 * time.Millisecond,
	500 * time.Millisecond,
	1 * time.Second,
	2 * time.Second,
	4 * time.Second,
}

// selector applies the Broker selection order; its fields are seams for tests,
// and the production functions supply the production values.
type selector struct {
	getenv        func(string) string
	userSocket    string
	altUserSocket string
	systemSocket  string
	probe         func(ctx context.Context, path string) probeInfo
	after         func(time.Duration) <-chan time.Time
	lockHeld      func(runtimeDir string) bool
}

// Find selects the Broker that serves the calling account; it never starts one.
// It returns ErrNoBroker when no Broker answers, a *NoPermissionError that also
// matches ErrNoBroker when this account may not connect to the system socket,
// and a *PeerMismatchError when a socket is answered by an account that may not
// serve it.
func Find(ctx context.Context) (Target, error) {
	return productionSelector().Find(ctx)
}

// Find returns the first target of the selection order that holds. It never
// starts a Broker; when no socket answers it returns ErrNoBroker.
func (s *selector) Find(ctx context.Context) (Target, error) {
	t, found, err := s.find(ctx)
	if err != nil {
		return Target{}, err
	}
	if !found {
		return Target{}, ErrNoBroker
	}
	return t, nil
}

func (s *selector) find(ctx context.Context) (Target, bool, error) {
	if t, found, err := s.findNamedSocket(ctx); err != nil || found {
		return t, found, err
	}

	if t, found, err := s.findUserSocket(ctx); err != nil || found {
		return t, found, err
	}

	if s.systemSocket != s.userSocket {
		ok, err := s.probeSystemWithRetry(ctx)
		if err != nil {
			return Target{}, false, err
		}
		if ok {
			return Target{Path: s.systemSocket, Kind: KindSystem}, true, nil
		}
	}
	return Target{}, false, nil
}

func (s *selector) userSocketPaths() []string {
	paths := []string{s.userSocket}
	if s.altUserSocket != "" && s.altUserSocket != s.userSocket {
		paths = append(paths, s.altUserSocket)
	}
	return paths
}

func (s *selector) findUserSocket(ctx context.Context) (Target, bool, error) {
	var usable []string
	var wrongPath string
	var wrongUID uint32
	for _, path := range s.userSocketPaths() {
		r := s.probePath(ctx, path, KindUser)
		switch r.Outcome {
		case probeOK:
			usable = append(usable, path)
		case probeWrongPeer:
			if wrongPath == "" {
				wrongPath, wrongUID = path, r.PeerUID
			}
		}
	}
	if len(usable) == 0 {
		if wrongPath != "" {
			return Target{}, false, peerMismatchError(wrongPath, KindUser, wrongUID)
		}
		return Target{}, false, nil
	}
	path := usable[0]
	if len(usable) > 1 {
		path = s.liveUserSocket(usable)
	}
	return Target{Path: path, Kind: KindUser}, true, nil
}

// With several usable sockets the account lock says which Broker is running;
// with no held lock the first usable socket is kept, which is the one the
// location rule named first; two held locks must not happen.
func (s *selector) liveUserSocket(paths []string) string {
	held := make([]string, 0, len(paths))
	for _, path := range paths {
		if s.userLockHeld(filepath.Dir(path)) {
			held = append(held, path)
		}
	}
	if len(held) == 1 {
		return held[0]
	}
	return paths[0]
}

func (s *selector) userLockHeld(runtimeDir string) bool {
	if s.lockHeld != nil {
		return s.lockHeld(runtimeDir)
	}
	return accountLockHeld(runtimeDir)
}

// A refused connection is retried for SystemRetryDeadline; a peer mismatch ends
// the retry at once rather than running out the deadline. A socket this account
// may not connect to is not retried and reports the denial.
func (s *selector) probeSystemWithRetry(ctx context.Context) (bool, error) {
	switch r := s.probePath(ctx, s.systemSocket, KindSystem); r.Outcome {
	case probeOK:
		return true, nil
	case probeWrongPeer:
		return false, peerMismatchError(s.systemSocket, KindSystem, r.PeerUID)
	case probeDenied:
		return false, &NoPermissionError{Path: s.systemSocket, Kind: KindSystem}
	case probeRefused:
	default:
		return false, nil
	}

	var waited time.Duration
	for _, d := range systemRetryWaits {
		if err := s.wait(ctx, d); err != nil {
			return false, err
		}
		waited += d
		if ok, mismatch := s.probeSystemRetryStep(ctx); mismatch != nil || ok {
			return ok, mismatch
		}
	}
	if rest := SystemRetryDeadline - waited; rest > 0 {
		if err := s.wait(ctx, rest); err != nil {
			return false, err
		}
		if ok, mismatch := s.probeSystemRetryStep(ctx); mismatch != nil || ok {
			return ok, mismatch
		}
	}
	return false, nil
}

func (s *selector) probeSystemRetryStep(ctx context.Context) (ok bool, mismatch error) {
	r := s.probePath(ctx, s.systemSocket, KindSystem)
	switch r.Outcome {
	case probeOK:
		return true, nil
	case probeWrongPeer:
		return false, peerMismatchError(s.systemSocket, KindSystem, r.PeerUID)
	}
	return false, nil
}

func (s *selector) wait(ctx context.Context, d time.Duration) error {
	select {
	case <-s.afterFunc()(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *selector) probePath(ctx context.Context, path string, kind Kind) probeInfo {
	var info probeInfo
	if s.probe == nil {
		info = inspectSocket(ctx, path)
	} else {
		info = s.probe(ctx, path)
	}
	if info.Outcome == probeOK && info.PeerKnown && !peerAllowed(kind, info.PeerUID) {
		info.Outcome = probeWrongPeer
	}
	return info
}

func peerAllowed(kind Kind, uid uint32) bool {
	switch kind {
	case KindSystem:
		return uid == 0
	case kindTest:
		return peerMayServe(uid)
	default:
		return uid == uint32(os.Geteuid())
	}
}

// NoPermissionError reports that this account may not connect to a Broker's
// local socket, so no Broker was selected. It matches ErrNoBroker with
// errors.Is, and its text never says whether the Broker is running.
type NoPermissionError struct {
	Path string // the local socket
	Kind Kind   // the Broker's kind
}

func (e *NoPermissionError) Error() string {
	if e.Kind == KindSystem {
		return fmt.Sprintf("cannot reach the system Broker at %s: permission denied", e.Path)
	}
	return fmt.Sprintf("cannot reach the Broker at %s: permission denied", e.Path)
}

// Is makes errors.Is(err, ErrNoBroker) true, so a caller's no-Broker case
// covers a socket this account may not use.
func (e *NoPermissionError) Is(target error) bool { return target == ErrNoBroker }

// PeerMismatchError reports a socket served by an account that may not serve
// the Broker at its path; its text is shown as it stands, unlike the other
// selection errors the connection loop wraps.
type PeerMismatchError struct {
	path string
	kind Kind
	uid  uint32
}

func (e *PeerMismatchError) Error() string {
	switch e.kind {
	case KindSystem:
		return fmt.Sprintf("the system Broker socket %s is served by uid %d, not root", e.path, e.uid)
	default:
		return fmt.Sprintf("the user Broker socket %s is served by uid %d, not this account (%d)",
			e.path, e.uid, os.Geteuid())
	}
}

func peerMismatchError(path string, kind Kind, uid uint32) error {
	return &PeerMismatchError{path: path, kind: kind, uid: uid}
}

func (s *selector) afterFunc() func(time.Duration) <-chan time.Time {
	if s.after == nil {
		return time.After
	}
	return s.after
}

func productionSelector() *selector {
	sockets := userSocketCandidates(os.Geteuid())
	s := &selector{
		getenv:       os.Getenv,
		userSocket:   sockets[0],
		systemSocket: systemSocketPath(),
		probe:        inspectSocket,
		after:        time.After,
		lockHeld:     accountLockHeld,
	}
	if len(sockets) > 1 {
		s.altUserSocket = sockets[1]
	}
	return s
}

// UserSocketPath returns the socket path of the calling account's user
// Broker. For root it is the same path as the system socket.
func UserSocketPath() string {
	return userSocketPath(os.Geteuid())
}

// Dial opens a gRPC connection to t whose every underlying socket connection is
// checked by process credentials before gRPC writes a byte, so a socket taken
// over by another account after selection is never used; it returns an error for
// an embedded target, which is reached only through a Connector with EmbeddedDial.
func Dial(t Target) (*grpc.ClientConn, localpb.LocalClient, error) {
	if t.Kind == KindEmbedded {
		return nil, nil, errors.New("an embedded Broker is reached only through a Connector with EmbeddedDial")
	}
	return dialLocal(t.Path)
}
