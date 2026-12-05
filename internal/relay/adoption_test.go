package relay

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
)

// setAdoptionSeams installs a short poll interval and the given liveness check
// for a test, restoring both afterwards.
func setAdoptionSeams(t *testing.T, alive func(int) bool) {
	t.Helper()
	oldPoll, oldAlive := adoptionPollInterval, adoptionAlive
	adoptionPollInterval = 5 * time.Millisecond
	adoptionAlive = alive
	t.Cleanup(func() {
		adoptionPollInterval, adoptionAlive = oldPoll, oldAlive
	})
}

func adoptionAliveTrue(int) bool { return true }

// writeAdoptionStatus writes a status record with the given pid and digest.
func writeAdoptionStatus(t *testing.T, path string, pid int, digest string) {
	t.Helper()
	if err := writeStatusFile(path, Status{PID: pid, Level: "user", UsersDigest: digest}); err != nil {
		t.Fatalf("write status record: %v", err)
	}
}

// writeAdoptionUsers writes a users file holding one key and returns its path
// and digest.
func writeAdoptionUsers(t *testing.T, dir, key string) (path, digest string) {
	t.Helper()
	path = filepath.Join(dir, "relay-users.yaml")
	body := fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n", relayusers.HashKey(key))
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write users file: %v", err)
	}
	f, err := relayusers.Load(path)
	if err != nil {
		t.Fatalf("load users file: %v", err)
	}
	return path, f.Digest
}

// TestWaitAdoptedDigest checks that a record reporting the written digest gives
// Adopted with the record's pid.
func TestWaitAdoptedDigest(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	usersPath, _ := writeAdoptionUsers(t, dir, "prk_thekey")
	req := AdoptionRequest{
		StatusFile: statusPath,
		UsersFile:  usersPath,
		Digest:     relayusers.Digest([]byte("written content")),
		KeyHash:    relayusers.HashKey("prk_thekey"),
		Bound:      time.Second,
	}
	writeAdoptionStatus(t, statusPath, 100, req.Digest)

	res, err := WaitAdopted(context.Background(), req)
	if err != nil {
		t.Fatalf("WaitAdopted = %v, want nil", err)
	}
	if res.Adoption != Adopted || res.PID != 100 {
		t.Errorf("result = %+v, want Adopted with pid 100", res)
	}
}

// TestWaitAdoptedLaterContentHoldingKey checks that a later digest equal to the
// users file's current digest is adopted while that file still holds the key.
func TestWaitAdoptedLaterContentHoldingKey(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	usersPath, fileDigest := writeAdoptionUsers(t, dir, "prk_thekey")
	req := AdoptionRequest{
		StatusFile: statusPath,
		UsersFile:  usersPath,
		Digest:     relayusers.Digest([]byte("an earlier content")),
		KeyHash:    relayusers.HashKey("prk_thekey"),
		Bound:      time.Second,
	}
	writeAdoptionStatus(t, statusPath, 100, fileDigest)

	res, err := WaitAdopted(context.Background(), req)
	if err != nil {
		t.Fatalf("WaitAdopted = %v, want nil", err)
	}
	if res.Adoption != Adopted || res.PID != 100 {
		t.Errorf("result = %+v, want Adopted with pid 100", res)
	}
}

// TestWaitAdoptedLaterContentWithoutKeyWaits checks that a digest matching the
// users file is not adopted when that file no longer holds the key.
func TestWaitAdoptedLaterContentWithoutKeyWaits(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	usersPath, fileDigest := writeAdoptionUsers(t, dir, "prk_thekey")
	req := AdoptionRequest{
		StatusFile: statusPath,
		UsersFile:  usersPath,
		Digest:     relayusers.Digest([]byte("an earlier content")),
		KeyHash:    relayusers.HashKey("prk_revoked"),
		Bound:      80 * time.Millisecond,
	}
	writeAdoptionStatus(t, statusPath, 100, fileDigest)

	_, err := WaitAdopted(context.Background(), req)
	var notAdopted *NotAdoptedError
	if !errors.As(err, &notAdopted) {
		t.Fatalf("WaitAdopted = %T %v, want *NotAdoptedError", err, err)
	}
	if notAdopted.PID != 100 {
		t.Errorf("PID = %d, want 100", notAdopted.PID)
	}
	if !strings.Contains(notAdopted.Reason, "did not report adopting it within") {
		t.Errorf("Reason = %q, want it to say the relay did not report adopting it", notAdopted.Reason)
	}
}

// TestWaitAdoptedMissingRecord checks that no record means NotRunning.
func TestWaitAdoptedMissingRecord(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()
	req := AdoptionRequest{StatusFile: filepath.Join(dir, "relay-status.json"), Bound: time.Second}

	res, err := WaitAdopted(context.Background(), req)
	if err != nil {
		t.Fatalf("WaitAdopted = %v, want nil", err)
	}
	if res.Adoption != NotRunning {
		t.Errorf("result = %+v, want NotRunning", res)
	}
}

// TestWaitAdoptedDeadPID checks that a record whose pid is not alive means
// NotRunning.
func TestWaitAdoptedDeadPID(t *testing.T) {
	setAdoptionSeams(t, func(pid int) bool { return pid != 200 })
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	req := AdoptionRequest{StatusFile: statusPath, Digest: relayusers.Digest([]byte("x")), Bound: time.Second}
	writeAdoptionStatus(t, statusPath, 200, req.Digest)

	res, err := WaitAdopted(context.Background(), req)
	if err != nil {
		t.Fatalf("WaitAdopted = %v, want nil", err)
	}
	if res.Adoption != NotRunning {
		t.Errorf("result = %+v, want NotRunning", res)
	}
}

// TestWaitAdoptedRecordRemoved checks that a record removed during the wait
// ends it with NotRunning.
func TestWaitAdoptedRecordRemoved(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	req := AdoptionRequest{
		StatusFile: statusPath,
		Digest:     relayusers.Digest([]byte("never adopted")),
		Bound:      2 * time.Second,
	}
	writeAdoptionStatus(t, statusPath, 100, relayusers.Digest([]byte("other content")))
	time.AfterFunc(30*time.Millisecond, func() { _ = os.Remove(statusPath) })

	res, err := WaitAdopted(context.Background(), req)
	if err != nil {
		t.Fatalf("WaitAdopted = %v, want nil", err)
	}
	if res.Adoption != NotRunning {
		t.Errorf("result = %+v, want NotRunning", res)
	}
}

// TestWaitAdoptedBound checks the failure after the bound, with the record's
// pid and the reason that names the bound.
func TestWaitAdoptedBound(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	req := AdoptionRequest{
		StatusFile: statusPath,
		Digest:     relayusers.Digest([]byte("never adopted")),
		Bound:      60 * time.Millisecond,
	}
	writeAdoptionStatus(t, statusPath, 100, relayusers.Digest([]byte("other content")))

	_, err := WaitAdopted(context.Background(), req)
	var notAdopted *NotAdoptedError
	if !errors.As(err, &notAdopted) {
		t.Fatalf("WaitAdopted = %T %v, want *NotAdoptedError", err, err)
	}
	if notAdopted.PID != 100 {
		t.Errorf("PID = %d, want 100", notAdopted.PID)
	}
	if want := "it did not report adopting it within 60ms; check the relay's log"; notAdopted.Reason != want {
		t.Errorf("Reason = %q, want %q", notAdopted.Reason, want)
	}
}

// TestWaitAdoptedInterrupted checks that a cancelled context ends the wait with
// the interrupted reason.
func TestWaitAdoptedInterrupted(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	writeAdoptionStatus(t, statusPath, 100, relayusers.Digest([]byte("other content")))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := WaitAdopted(ctx, AdoptionRequest{
		StatusFile: statusPath,
		Digest:     relayusers.Digest([]byte("never adopted")),
		Bound:      time.Second,
	})
	var notAdopted *NotAdoptedError
	if !errors.As(err, &notAdopted) {
		t.Fatalf("WaitAdopted = %T %v, want *NotAdoptedError", err, err)
	}
	if notAdopted.PID != 100 {
		t.Errorf("PID = %d, want 100", notAdopted.PID)
	}
	if notAdopted.Reason != "interrupted" {
		t.Errorf("Reason = %q, want interrupted", notAdopted.Reason)
	}
}

// TestWaitAdoptedMalformedThenValid checks that a malformed record is retried
// and a later valid one is adopted.
func TestWaitAdoptedMalformedThenValid(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	req := AdoptionRequest{
		StatusFile: statusPath,
		Digest:     relayusers.Digest([]byte("written content")),
		Bound:      2 * time.Second,
	}
	if err := os.WriteFile(statusPath, []byte("not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		time.Sleep(30 * time.Millisecond)
		done <- writeStatusFile(statusPath, Status{PID: 100, Level: "user", UsersDigest: req.Digest})
	}()

	res, err := WaitAdopted(context.Background(), req)
	if werr := <-done; werr != nil {
		t.Fatalf("write the valid record: %v", werr)
	}
	if err != nil {
		t.Fatalf("WaitAdopted = %v, want nil", err)
	}
	if res.Adoption != Adopted || res.PID != 100 {
		t.Errorf("result = %+v, want Adopted with pid 100", res)
	}
}

// TestWaitAdoptedUnreadableStatus checks the failure for a status path that
// cannot be read as a record.
func TestWaitAdoptedUnreadableStatus(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()

	_, err := WaitAdopted(context.Background(), AdoptionRequest{
		StatusFile: dir,
		Digest:     relayusers.Digest([]byte("never adopted")),
		Bound:      60 * time.Millisecond,
	})
	var notAdopted *NotAdoptedError
	if !errors.As(err, &notAdopted) {
		t.Fatalf("WaitAdopted = %T %v, want *NotAdoptedError", err, err)
	}
	if notAdopted.PID != 0 {
		t.Errorf("PID = %d, want 0 (no record was read)", notAdopted.PID)
	}
	if want := "cannot read its status record " + dir + ": "; !strings.HasPrefix(notAdopted.Reason, want) {
		t.Errorf("Reason = %q, want it to begin %q", notAdopted.Reason, want)
	}
}

// TestWaitAdoptedEmptyDigestNeverMatches checks that an empty users_digest gets
// no special case and never confirms the adoption.
func TestWaitAdoptedEmptyDigestNeverMatches(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	writeAdoptionStatus(t, statusPath, 100, "")

	_, err := WaitAdopted(context.Background(), AdoptionRequest{
		StatusFile: statusPath,
		Digest:     "",
		Bound:      60 * time.Millisecond,
	})
	var notAdopted *NotAdoptedError
	if !errors.As(err, &notAdopted) {
		t.Fatalf("WaitAdopted = %T %v, want *NotAdoptedError", err, err)
	}
	if notAdopted.PID != 100 {
		t.Errorf("PID = %d, want 100", notAdopted.PID)
	}
}

// TestWaitAdoptedRealRelay checks that a key issued against a running relay is
// reported adopted, and that the relay's key set holds it at that moment.
func TestWaitAdoptedRealRelay(t *testing.T) {
	dir := t.TempDir()
	_, certPath, keyPath := writeTestCertificate(t, dir)
	usersPath := writeTestUsers(t, dir)
	configPath := writeTestConfig(t, dir, "127.0.0.1:0", certPath, keyPath)
	paths := testPaths(dir, configPath, usersPath)

	run := startTestRun(t, Options{Paths: paths})
	issued, err := relayusers.IssueKey(usersPath, "alice", "", "")
	if err != nil {
		t.Fatalf("IssueKey: %v", err)
	}

	res, err := WaitAdopted(context.Background(), AdoptionRequest{
		StatusFile: paths.StatusFile,
		UsersFile:  usersPath,
		Digest:     issued.Digest,
		KeyHash:    relayusers.HashKey(issued.Key),
		Bound:      AdoptionBound,
	})
	if err != nil {
		t.Fatalf("WaitAdopted = %v, want nil", err)
	}
	if res.Adoption != Adopted || res.PID != os.Getpid() {
		t.Errorf("result = %+v, want Adopted with pid %d", res, os.Getpid())
	}
	if !keySetHas(run.srv, issued.Key) {
		t.Error("the relay reported adopting the file but its key set does not hold the key")
	}
}
