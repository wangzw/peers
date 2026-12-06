package relay

import (
	"bytes"
	"crypto/tls"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
)

// TestLoadUsersCheckedReadsTheCheckedFile checks that the users and keys file is
// read from the descriptor whose owner was checked. The owner check renames
// another valid file, with one more key, over the path; a loader that reopens
// the path would adopt that file and authenticate its key.
func TestLoadUsersCheckedReadsTheCheckedFile(t *testing.T) {
	dir := t.TempDir()
	usersPath := usersFileWith(t, dir, false)
	original, err := os.ReadFile(usersPath)
	if err != nil {
		t.Fatal(err)
	}
	malloryKey := "prk_" + strings.Repeat("m", 52)
	replacement := writeRelayFile(t, dir, "replacement.yaml", fmt.Sprintf(`users:
  alice:
    keys:
      - id: %s
        hash: "%s"
  mallory:
    keys:
      - id: 4m2r7x9k
        hash: "%s"
`, aliceKeyID, relayusers.HashKey(aliceKey), relayusers.HashKey(malloryKey)))

	previous := fileOwner
	renamed := false
	fileOwner = func(info os.FileInfo) (uint32, uint32, os.FileMode, error) {
		if !renamed && info.Name() == filepath.Base(usersPath) {
			renamed = true
			if err := os.Rename(replacement, usersPath); err != nil {
				t.Fatalf("rename the replacement users file: %v", err)
			}
		}
		return previous(info)
	}
	t.Cleanup(func() { fileOwner = previous })

	f, err := loadUsersChecked(usersPath, fileRuleFor(LevelUser, os.Geteuid()))
	if err != nil {
		t.Fatalf("loadUsersChecked: %v", err)
	}
	if !renamed {
		t.Fatal("the owner check did not see the users file")
	}
	if want := relayusers.Digest(original); f.Digest != want {
		t.Errorf("users_digest = %q, want the digest of the checked file %q", f.Digest, want)
	}
	if _, ok := newRelayUserSource(f).Lookup(keyHash(malloryKey)); ok {
		t.Error("the key of the file renamed over the path authenticates; the file was reopened by path")
	}
}

// TestRunKeepsStatusRecordThroughShutdown checks that the status record stays
// while the engine shuts down and is gone when the lock is released.
func TestRunKeepsStatusRecordThroughShutdown(t *testing.T) {
	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)

	previousAfter := afterShutdown
	t.Cleanup(func() { afterShutdown = previousAfter })
	var recordDuringShutdown, lockHeldDuringShutdown bool
	afterShutdown = func() {
		_, err := os.Stat(paths.StatusFile)
		recordDuringShutdown = err == nil
		lock, err := acquireRelayLock(paths.LockFile)
		if err == nil {
			lock.release()
			return
		}
		lockHeldDuringShutdown = true
	}

	var recordAtRelease error
	run := startTestRun(t, Options{
		Paths: paths,
		onProgram: func(p *program) {
			release := p.releaseLockFunc
			p.releaseLockFunc = func() {
				_, recordAtRelease = os.Stat(paths.StatusFile)
				release()
			}
		},
	})
	run.stop(t)

	if !recordDuringShutdown {
		t.Error("the status record was already gone after Shutdown; it must stay until the watchers stop")
	}
	if !lockHeldDuringShutdown {
		t.Error("the lock was already released after Shutdown")
	}
	if !errors.Is(recordAtRelease, os.ErrNotExist) {
		t.Errorf("the status record at lock release = %v, want it removed", recordAtRelease)
	}
}

// certLogHook records the program's certificate expiry each time a line about a
// generated certificate is written.
type certLogHook struct {
	mu    sync.Mutex
	prog  *program
	atLog []*time.Time
	buf   bytes.Buffer
}

func (h *certLogHook) setProgram(p *program) {
	h.mu.Lock()
	h.prog = p
	h.mu.Unlock()
}

func (h *certLogHook) Write(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.prog != nil && bytes.Contains(p, []byte("relay: self-signed certificate generated")) {
		h.atLog = append(h.atLog, h.prog.selfSignedNotAfter())
	}
	return h.buf.Write(p)
}

func (h *certLogHook) expiriesAtLog() []*time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*time.Time(nil), h.atLog...)
}

func (h *certLogHook) String() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.buf.String()
}

// TestCertificateCheckRenewsAndLogsBeforeRecording checks that the daily check
// replaces the pair, that a handshake afterwards presents the new one, that the
// generated line is written before the record carries the new expiry, and that
// a failed check logs an error and keeps the pair.
func TestCertificateCheckRenewsAndLogsBeforeRecording(t *testing.T) {
	tick := make(chan time.Time, 1)
	previousTicker, previousNow := newCertificateTicker, certificateCheckNow
	newCertificateTicker = func(time.Duration) relayTicker { return fakeRelayTicker{ch: tick} }
	certificateCheckNow = func() time.Time { return time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC) }
	t.Cleanup(func() { newCertificateTicker, certificateCheckNow = previousTicker, previousNow })

	dir := t.TempDir()
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("self_signed", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)
	hook := new(certLogHook)
	run := startTestRun(t, Options{
		Paths:     paths,
		Version:   "0.9.0-test",
		Logger:    testRelayLog(hook),
		onProgram: hook.setProgram,
	})

	old := readStatus(t, paths.StatusFile).SelfSignedNotAfter
	if old == nil {
		t.Fatal("the status record names no self-signed expiry at start")
	}

	tick <- time.Now()
	waitFor(t, 5*time.Second, "the renewed expiry in the status record", func() bool {
		now := readStatusNoFail(paths.StatusFile).SelfSignedNotAfter
		return now != nil && !now.Equal(*old)
	})
	renewed := *readStatus(t, paths.StatusFile).SelfSignedNotAfter

	conn, err := tls.Dial("tcp", run.addr, &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"http/1.1"}})
	if err != nil {
		t.Fatalf("dial the relay after the renewal: %v", err)
	}
	presented := conn.ConnectionState().PeerCertificates[0].NotAfter
	_ = conn.Close()
	if !presented.Equal(renewed) {
		t.Errorf("the handshake presents a certificate expiring %v, the record says %v", presented, renewed)
	}

	expiries := hook.expiriesAtLog()
	if len(expiries) == 0 {
		t.Fatalf("no generated line was written:\n%s", hook.String())
	}
	for _, at := range expiries {
		if at == nil || !at.Equal(*old) {
			t.Errorf("the generated line saw the record at %v, want the previous expiry %v", at, old)
		}
	}

	// A failed check logs an error and keeps the pair in use.
	tlsDir := filepath.Join(paths.DataDir, selfSignedDir)
	chmod(t, tlsDir, 0o500)
	t.Cleanup(func() { _ = os.Chmod(tlsDir, 0o700) })
	certificateCheckNow = func() time.Time { return time.Date(2110, 1, 1, 0, 0, 0, 0, time.UTC) }
	tick <- time.Now()
	waitFor(t, 5*time.Second, "the certificate check failure line", func() bool {
		return countLines(decodedLines([]byte(hook.String())), "relay: cannot check the self-signed certificate", nil) == 1
	})
	if got := readStatus(t, paths.StatusFile).SelfSignedNotAfter; got == nil || !got.Equal(renewed) {
		t.Errorf("a failed check changed the expiry to %v, want it kept at %v", got, renewed)
	}
	run.stop(t)
}
