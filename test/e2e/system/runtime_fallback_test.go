//go:build e2e

package e2e

import (
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	runtimeFallbackPeersBinary = "/usr/local/bin/peers"
	runtimeFallbackListen      = ":17446"
	runtimeFallbackStartBound  = 20 * time.Second
	// runtimeFallbackDoneBound bounds host B's wait for host A's done marker. It
	// covers host A's user-manager wait (twice userManagerBound), its wait for the
	// taken marker, the Broker socket wait and the session registration, plus one
	// EventTimeout margin.
	runtimeFallbackDoneBound = 2*userManagerBound + 2*runtimeFallbackStartBound +
		harness.ListAgentsWaitBound + harness.EventTimeout
	// runtimeFallbackTakenFile and runtimeFallbackDoneFile coordinate the two
	// accounts: other takes the preferred path first, and keeps it until peer's
	// scenario has finished.
	runtimeFallbackTakenFile = "runtime-fallback-taken"
	runtimeFallbackDoneFile  = "runtime-fallback-done"
)

// TestRuntimeDirectoryFallbackWhenAnotherAccountTakesThePreferredPath checks that
// a user Broker whose preferred runtime directory belongs to another account
// uses the per-account fallback and still serves a session. It runs as peer on
// role A, which runs the Broker, and as other on role B, which owns the taken
// directory.
func TestRuntimeDirectoryFallbackWhenAnotherAccountTakesThePreferredPath(t *testing.T) {
	if !syscontainer.InContainer() {
		t.Cleanup(func() { harness.CleanResidue(t.Logf) })
		syscontainer.RunAccountPair(t, syscontainer.Systemd, e2ePairOptions,
			syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("peer")),
			syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("other")))
		return
	}
	switch syscontainer.PairRole() {
	case syscontainer.RoleA:
		runtimeFallbackHostA(t)
	case syscontainer.RoleB:
		runtimeFallbackHostB(t)
	default:
		t.Fatalf("the pair test runs in a pair container as role A or B")
	}
}

// runtimeFallbackHostA runs peer's Broker against a preferred directory other
// took, so the Broker falls back to /run/user/<uid>.
func runtimeFallbackHostA(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	peerUID, _ := accountIDs(t, "peer")
	uid := strconv.Itoa(peerUID)

	preferred := "/tmp/peers-" + uid
	fallbackDir := filepath.Join("/run/user/"+uid, "peers")
	socket := filepath.Join(fallbackDir, "broker.sock")
	t.Cleanup(func() { _ = os.RemoveAll(fallbackDir) })

	// The fallback base comes from linger: a logind session creates
	// /run/user/<uid> owned by the account with mode 0700.
	waitUserManager(t, uint32(peerUID))

	// other takes the preferred path before peer's Broker starts.
	syscontainer.PairAwait(t, runtimeFallbackTakenFile, runtimeFallbackStartBound)

	stderr := &lockedBuffer{}
	startRuntimeFallbackBroker(t, stderr, socket)

	// The emptiness check is host B's: as peer, a 0700 directory owned by other
	// refuses Lstat on its children with EACCES, which is not evidence of absence.
	otherUID, _ := accountIDs(t, "other")
	info, err := os.Lstat(preferred)
	if err != nil {
		t.Fatal(err)
	}
	if st, ok := info.Sys().(*syscall.Stat_t); !ok || int(st.Uid) != otherUID {
		t.Errorf("%s is no longer owned by other", preferred)
	}

	if logs := stderr.String(); !strings.Contains(logs, "runtime_dir_fallback") {
		t.Errorf("the Broker log does not record runtime_dir_fallback:\n%s", logs)
	} else if !strings.Contains(logs, preferred) {
		t.Errorf("the Broker log does not name the taken path %s:\n%s", preferred, logs)
	}

	session := syscontainer.NewSession(t, "peer", "fallback")
	waitRegistered(t, session)

	syscontainer.PairWrite(t, runtimeFallbackDoneFile, []byte("done\n"))
}

// runtimeFallbackHostB takes peer's preferred runtime directory and holds it
// until peer's scenario finished.
func runtimeFallbackHostB(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	otherUID, otherGID := accountIDs(t, "other")
	peerUID, _ := accountIDs(t, "peer")
	preferred := "/tmp/peers-" + strconv.Itoa(peerUID)

	// other takes the preferred path; a plain directory is detected as taken
	// only by its owner.
	//tmp:allow the product's default runtime directory inside the container
	if err := os.Mkdir(preferred, 0o700); err != nil {
		t.Fatalf("creating %s: %v", preferred, err)
	}
	if err := os.Chown(preferred, otherUID, otherGID); err != nil {
		t.Fatalf("chown %s: %v", preferred, err)
	}
	if err := os.Chmod(preferred, 0o700); err != nil {
		t.Fatalf("chmod %s: %v", preferred, err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(preferred) })

	syscontainer.PairWrite(t, runtimeFallbackTakenFile, []byte("taken\n"))
	syscontainer.PairAwait(t, runtimeFallbackDoneFile, runtimeFallbackDoneBound)

	// other owns the taken directory, so Lstat on its children is conclusive: a
	// missing file is ENOENT, and anything present is peer's Broker writing into a
	// directory it does not own.
	for _, name := range []string{"broker.sock", "broker.lock"} {
		if _, err := os.Lstat(filepath.Join(preferred, name)); err == nil {
			t.Errorf("the taken directory %s contains %s, want nothing of peer's Broker", preferred, name)
		} else if !os.IsNotExist(err) {
			t.Errorf("checking %s in %s: %v", name, preferred, err)
		}
	}
}

func accountIDs(t *testing.T, account string) (int, int) {
	t.Helper()
	u, err := user.Lookup(account)
	if err != nil {
		t.Fatalf("looking up account %q: %v", account, err)
	}
	uid, err := strconv.Atoi(u.Uid)
	if err != nil {
		t.Fatalf("account %q has a non-numeric uid %q", account, u.Uid)
	}
	gid, err := strconv.Atoi(u.Gid)
	if err != nil {
		t.Fatalf("account %q has a non-numeric gid %q", account, u.Gid)
	}
	return uid, gid
}

func startRuntimeFallbackBroker(t *testing.T, stderr *lockedBuffer, socket string) {
	t.Helper()
	cmd := syscontainer.CommandProgram("peer", nil, runtimeFallbackPeersBinary, brokerProgram,
		"run", "--listen", runtimeFallbackListen)
	cmd.Stdout = &lockedBuffer{}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the peer user Broker: %v", err)
	}

	done := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		select {
		case <-done:
			return
		default:
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
			return
		case <-time.After(harness.EventTimeout):
		}
		_ = cmd.Process.Kill()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Logf("the peer user Broker did not exit after SIGKILL")
		}
	})

	harness.Eventually(t, runtimeFallbackStartBound, "the peer user Broker socket "+socket, func() (bool, string) {
		if _, err := os.Stat(socket); err == nil {
			return true, ""
		}
		select {
		case <-done:
			t.Fatalf("the peer user Broker exited before creating %s: %v\n%s", socket, waitErr, stderr.String())
		default:
		}
		return false, stderr.String()
	})
}
