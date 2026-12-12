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
// for a test, restoring the interval, the check and the poll afterwards.
func setAdoptionSeams(t *testing.T, alive func(int) bool) {
	t.Helper()
	oldPoll, oldAlive, oldRead := adoptionPollInterval, adoptionAlive, adoptionPoll
	adoptionPollInterval = 5 * time.Millisecond
	adoptionAlive = alive
	t.Cleanup(func() {
		adoptionPollInterval, adoptionAlive, adoptionPoll = oldPoll, oldAlive, oldRead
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

// holdsKey reports whether the file holds the hash and the key is not revoked.
func holdsKey(hash string) func(relayusers.File) bool {
	return func(f relayusers.File) bool {
		for _, u := range f.Users {
			for _, k := range u.Keys {
				if k.Hash == hash && k.Revoked.IsZero() {
					return true
				}
			}
		}
		return false
	}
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
		Kind:       ChangeKeyIssued,
		Digest:     relayusers.Digest([]byte("written content")),
		Holds:      holdsKey(relayusers.HashKey("prk_thekey")),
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

// writeConfigAdoptionStatus writes a serving status record carrying the given
// configuration digest.
func writeConfigAdoptionStatus(t *testing.T, path string, pid int, digest string) {
	t.Helper()
	if err := writeStatusFile(path, Status{PID: pid, Level: "user", Listen: ":17444", ConfigDigest: digest}); err != nil {
		t.Fatalf("write status record: %v", err)
	}
}

// TestWaitAdoptedConfigDigest checks that a record reporting the written
// configuration digest gives Adopted with the record's pid.
func TestWaitAdoptedConfigDigest(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	statusPath := filepath.Join(t.TempDir(), "relay-status.json")
	digest := relayusers.Digest([]byte("configuration content"))
	writeConfigAdoptionStatus(t, statusPath, 100, digest)

	res, err := WaitAdopted(context.Background(), AdoptionRequest{
		StatusFile: statusPath,
		Digest:     digest,
		Bound:      time.Second,
		Config:     true,
	})
	if err != nil {
		t.Fatalf("WaitAdopted = %v, want nil", err)
	}
	if res.Adoption != Adopted || res.PID != 100 {
		t.Errorf("result = %+v, want Adopted with pid 100", res)
	}
}

// TestWaitAdoptedConfigNotServing checks that a record without a listen address
// belongs to a relay that is not serving, so the wait ends as NotRunning at
// once.
func TestWaitAdoptedConfigNotServing(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	statusPath := filepath.Join(t.TempDir(), "relay-status.json")
	if err := writeStatusFile(statusPath, Status{PID: 100, Level: "user", ConfigDigest: relayusers.Digest([]byte("other"))}); err != nil {
		t.Fatalf("write status record: %v", err)
	}

	start := time.Now()
	res, err := WaitAdopted(context.Background(), AdoptionRequest{
		StatusFile: statusPath,
		Digest:     relayusers.Digest([]byte("configuration content")),
		Bound:      time.Second,
		Config:     true,
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("WaitAdopted = %v, want nil", err)
	}
	if res.Adoption != NotRunning {
		t.Errorf("result = %+v, want NotRunning", res)
	}
	if elapsed > 250*time.Millisecond {
		t.Errorf("wait took %v, want an immediate NotRunning", elapsed)
	}
}

// TestWaitAdoptedConfigBound checks that a serving record with another digest
// ends at the bound with the wording the user and key commands carry.
func TestWaitAdoptedConfigBound(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	statusPath := filepath.Join(t.TempDir(), "relay-status.json")
	writeConfigAdoptionStatus(t, statusPath, 100, relayusers.Digest([]byte("other")))

	_, err := WaitAdopted(context.Background(), AdoptionRequest{
		StatusFile: statusPath,
		Digest:     relayusers.Digest([]byte("configuration content")),
		Bound:      20 * time.Millisecond,
		Config:     true,
	})
	var notAdopted *NotAdoptedError
	if !errors.As(err, &notAdopted) {
		t.Fatalf("WaitAdopted = %v, want a *NotAdoptedError", err)
	}
	if notAdopted.PID != 100 {
		t.Errorf("PID = %d, want 100", notAdopted.PID)
	}
	if !strings.Contains(notAdopted.Reason, "did not report adopting it within") {
		t.Errorf("Reason = %q, want the bound wording", notAdopted.Reason)
	}
}

// TestWaitAdoptedHoldsPerKind checks that every kind is adopted through its
// Holds check when the record names an older digest and the file on disk has
// the change.
func TestWaitAdoptedHoldsPerKind(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	type testCase struct {
		name  string
		kind  ChangeKind
		body  string
		holds func(relayusers.File) bool
	}
	hashA := relayusers.HashKey("prk_a")
	cases := []testCase{
		{
			name: "key issued", kind: ChangeKeyIssued,
			body:  fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n", hashA),
			holds: holdsKey(hashA),
		},
		{
			name: "key revoked", kind: ChangeKeyRevoked,
			body: fmt.Sprintf("users:\n  alice:\n    keys:\n      - id: 7k2m9x4q\n        hash: %q\n        revoked: 2026-12-05T09:00:00Z\n", hashA),
			holds: func(f relayusers.File) bool {
				return !f.Users[0].Keys[0].Revoked.IsZero()
			},
		},
		{
			name: "user disabled", kind: ChangeUserDisabled,
			body:  "users:\n  alice:\n    disabled: true\n",
			holds: func(f relayusers.File) bool { return f.Users[0].Disabled },
		},
		{
			name: "user enabled", kind: ChangeUserEnabled,
			body:  "users:\n  alice:\n    disabled: false\n",
			holds: func(f relayusers.File) bool { return !f.Users[0].Disabled },
		},
		{
			name: "user removed", kind: ChangeUserRemoved,
			body: "users:\n  bob: {}\n",
			holds: func(f relayusers.File) bool {
				for _, u := range f.Users {
					if u.Name == "alice" {
						return false
					}
				}
				return true
			},
		},
		{
			name: "user added with key", kind: ChangeUserAddedWithKey,
			body: fmt.Sprintf("users:\n  carol:\n    keys:\n      - id: 8k2m9x4q\n        hash: %q\n", hashA),
			holds: func(f relayusers.File) bool {
				for _, u := range f.Users {
					if u.Name == "carol" && len(u.Keys) == 1 && u.Keys[0].Hash == hashA {
						return true
					}
				}
				return false
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			statusPath := filepath.Join(dir, "relay-status.json")
			usersPath := filepath.Join(dir, "relay-users.yaml")
			if err := os.WriteFile(usersPath, []byte(tc.body), 0o600); err != nil {
				t.Fatal(err)
			}
			f, err := relayusers.Load(usersPath)
			if err != nil {
				t.Fatalf("load users file: %v", err)
			}
			writeAdoptionStatus(t, statusPath, 100, f.Digest)
			res, err := WaitAdopted(context.Background(), AdoptionRequest{
				StatusFile: statusPath,
				UsersFile:  usersPath,
				Kind:       tc.kind,
				Digest:     relayusers.Digest([]byte("an earlier content")),
				Holds:      tc.holds,
				Bound:      time.Second,
			})
			if err != nil {
				t.Fatalf("WaitAdopted = %v, want nil", err)
			}
			if res.Adoption != Adopted || res.PID != 100 {
				t.Errorf("result = %+v, want Adopted with pid 100", res)
			}
		})
	}
}

// TestWaitAdoptedHoldsFalseWaits checks that a matching digest is not adopted
// when Holds reports the file lacks the change.
func TestWaitAdoptedHoldsFalseWaits(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	usersPath, fileDigest := writeAdoptionUsers(t, dir, "prk_thekey")
	writeAdoptionStatus(t, statusPath, 100, fileDigest)

	_, err := WaitAdopted(context.Background(), AdoptionRequest{
		StatusFile: statusPath,
		UsersFile:  usersPath,
		Kind:       ChangeKeyIssued,
		Digest:     relayusers.Digest([]byte("an earlier content")),
		Holds:      holdsKey(relayusers.HashKey("prk_revoked")),
		Bound:      80 * time.Millisecond,
	})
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

// TestWaitAdoptedUsersErrorReason checks that the record's users_error is the
// reason the wait ends.
func TestWaitAdoptedUsersErrorReason(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	if err := writeStatusFile(statusPath, Status{
		PID: 100, Level: "user", UsersDigest: relayusers.Digest([]byte("other")),
		UsersError: "/p/users.yaml: line 1: bad",
	}); err != nil {
		t.Fatal(err)
	}
	_, err := WaitAdopted(context.Background(), AdoptionRequest{
		StatusFile: statusPath,
		Digest:     relayusers.Digest([]byte("never adopted")),
		Bound:      60 * time.Millisecond,
	})
	var notAdopted *NotAdoptedError
	if !errors.As(err, &notAdopted) {
		t.Fatalf("WaitAdopted = %T %v, want *NotAdoptedError", err, err)
	}
	if want := "the relay did not adopt the file: /p/users.yaml: line 1: bad"; notAdopted.Reason != want {
		t.Errorf("Reason = %q, want %q", notAdopted.Reason, want)
	}
}

// TestWaitAdoptedUsersErrorCleared checks that a record without users_error
// clears an earlier one, so the bound reports the timeout rather than a stale
// failure.
func TestWaitAdoptedUsersErrorCleared(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	if err := writeStatusFile(statusPath, Status{
		PID: 100, Level: "user", UsersDigest: relayusers.Digest([]byte("other")),
		UsersError: "/p/users.yaml: line 1: bad",
	}); err != nil {
		t.Fatal(err)
	}
	// Write the record without users_error only after the first read has taken
	// the one that carries it, so the order the check relies on does not race
	// the bound.
	read := adoptionPoll
	polls := 0
	adoptionPoll = func(r AdoptionRequest) (AdoptionResult, string, bool, error) {
		res, recorded, readRecord, err := read(r)
		polls++
		if polls == 1 {
			if werr := writeStatusFile(statusPath, Status{PID: 100, Level: "user", UsersDigest: relayusers.Digest([]byte("other"))}); werr != nil {
				t.Fatalf("write the cleared record: %v", werr)
			}
		}
		return res, recorded, readRecord, err
	}
	_, err := WaitAdopted(context.Background(), AdoptionRequest{
		StatusFile: statusPath,
		Digest:     relayusers.Digest([]byte("never adopted")),
		Bound:      150 * time.Millisecond,
	})
	var notAdopted *NotAdoptedError
	if !errors.As(err, &notAdopted) {
		t.Fatalf("WaitAdopted = %T %v, want *NotAdoptedError", err, err)
	}
	if strings.Contains(notAdopted.Reason, "did not adopt the file") {
		t.Errorf("Reason = %q, want the stale users_error cleared", notAdopted.Reason)
	}
	if !strings.Contains(notAdopted.Reason, "did not report adopting it within") {
		t.Errorf("Reason = %q, want the bound's timeout reason", notAdopted.Reason)
	}
}

// TestWaitAdoptedUsersErrorAtBound checks that the record read at the bound
// supplies the reason, not only an earlier record.
func TestWaitAdoptedUsersErrorAtBound(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	// Keep the poll from firing inside the bound, so only the read at the bound
	// can see the later users_error.
	adoptionPollInterval = time.Hour
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	writeAdoptionStatus(t, statusPath, 100, relayusers.Digest([]byte("other")))
	// Land the later record between the first poll and the read at the bound. A
	// writer goroutine racing the bound can lose that race under load, when the
	// bound fires before the write.
	polls := 0
	read := adoptionPoll
	adoptionPoll = func(req AdoptionRequest) (AdoptionResult, string, bool, error) {
		polls++
		if polls == 2 {
			if err := writeStatusFile(statusPath, Status{
				PID: 100, Level: "user", UsersDigest: relayusers.Digest([]byte("other")),
				UsersError: "/p/users.yaml: line 2: bad",
			}); err != nil {
				t.Fatalf("write the later record: %v", err)
			}
		}
		return read(req)
	}
	_, err := WaitAdopted(context.Background(), AdoptionRequest{
		StatusFile: statusPath,
		Digest:     relayusers.Digest([]byte("never adopted")),
		Bound:      150 * time.Millisecond,
	})
	var notAdopted *NotAdoptedError
	if !errors.As(err, &notAdopted) {
		t.Fatalf("WaitAdopted = %T %v, want *NotAdoptedError", err, err)
	}
	if want := "the relay did not adopt the file: /p/users.yaml: line 2: bad"; notAdopted.Reason != want {
		t.Errorf("Reason = %q, want %q", notAdopted.Reason, want)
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
	// Remove the record after the first read has taken it, so the removal the
	// check relies on does not race the bound.
	read := adoptionPoll
	polls := 0
	adoptionPoll = func(r AdoptionRequest) (AdoptionResult, string, bool, error) {
		res, recorded, readRecord, err := read(r)
		polls++
		if polls == 1 {
			if rerr := os.Remove(statusPath); rerr != nil {
				t.Fatalf("remove the record: %v", rerr)
			}
		}
		return res, recorded, readRecord, err
	}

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
	// Write the valid record after the first read has taken the malformed one,
	// so the retry the check relies on does not race the bound.
	read := adoptionPoll
	polls := 0
	adoptionPoll = func(r AdoptionRequest) (AdoptionResult, string, bool, error) {
		res, recorded, readRecord, err := read(r)
		polls++
		if polls == 1 {
			if werr := writeStatusFile(statusPath, Status{PID: 100, Level: "user", UsersDigest: r.Digest}); werr != nil {
				t.Fatalf("write the valid record: %v", werr)
			}
		}
		return res, recorded, readRecord, err
	}

	res, err := WaitAdopted(context.Background(), req)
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
	if want := "cannot read its status record: " + dir + " is not a regular file"; !strings.HasPrefix(notAdopted.Reason, want) {
		t.Errorf("Reason = %q, want it to begin %q (the path appears once)", notAdopted.Reason, want)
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
	usersPath := writeTestUsers(t, dir)
	configPath := writeRelayFile(t, dir, "relay.yaml", relayConfig("off", "127.0.0.1:0", ""))
	paths := testPaths(dir, configPath, usersPath)

	run := startTestRun(t, Options{Paths: paths})
	issued, err := relayusers.IssueKey(usersPath, "alice", "", "")
	if err != nil {
		t.Fatalf("IssueKey: %v", err)
	}

	res, err := WaitAdopted(context.Background(), AdoptionRequest{
		StatusFile: paths.StatusFile,
		UsersFile:  usersPath,
		Kind:       ChangeKeyIssued,
		Digest:     issued.Digest,
		Holds:      holdsKey(issued.Hash),
		Bound:      AdoptionBound,
	})
	if err != nil {
		t.Fatalf("WaitAdopted = %v, want nil", err)
	}
	if res.Adoption != Adopted || res.PID != os.Getpid() {
		t.Errorf("result = %+v, want Adopted with pid %d", res, os.Getpid())
	}
	if status, _ := newV2Client(t, run.addr, "off").me(issued.Key); status != 200 {
		t.Error("the relay reported adopting the file but the issued key does not authenticate")
	}
}

// TestWaitAdoptedHoldingRecord checks that a record of a relay holding without
// relay.address, whose pid is alive, means NotRunning at once.
func TestWaitAdoptedHoldingRecord(t *testing.T) {
	setAdoptionSeams(t, adoptionAliveTrue)
	dir := t.TempDir()
	statusPath := filepath.Join(dir, "relay-status.json")
	if err := writeStatusFile(statusPath, Status{
		PID:              100,
		Level:            "user",
		ProtocolVersions: []int{2},
		Warnings:         []Warning{{Code: "address_not_set", Message: "relay.address is not set in /p/relay.yaml"}},
	}); err != nil {
		t.Fatalf("write status record: %v", err)
	}

	start := time.Now()
	res, err := WaitAdopted(context.Background(), AdoptionRequest{
		StatusFile: statusPath,
		Digest:     relayusers.Digest([]byte("written content")),
		Bound:      time.Second,
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("WaitAdopted = %v, want nil", err)
	}
	if res.Adoption != NotRunning {
		t.Errorf("result = %+v, want NotRunning", res)
	}
	if elapsed > 250*time.Millisecond {
		t.Errorf("WaitAdopted took %s, want it to return at once", elapsed)
	}
}
