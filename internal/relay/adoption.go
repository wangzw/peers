package relay

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/internal/relay/relayusers"
)

// AdoptionBound bounds how long WaitAdopted waits for a running relay to report
// that it adopted a users and keys file.
const AdoptionBound = 10 * time.Second

// adoptionPollInterval and adoptionAlive are seams tests replace to drive the
// poll cadence and the liveness check; production code never replaces them.
var (
	adoptionPollInterval = 100 * time.Millisecond
	adoptionAlive        = procsig.Alive
)

// Adoption is what WaitAdopted learned about a users and keys file.
type Adoption int

const (
	// Adopted means the running relay reported adopting the content.
	Adopted Adoption = iota + 1
	// NotRunning means no relay of the level runs; the next one to start reads
	// the file.
	NotRunning
)

// AdoptionRequest names the files and content WaitAdopted watches.
type AdoptionRequest struct {
	StatusFile string        // the level's status record file
	UsersFile  string        // the level's users and keys file
	Digest     string        // Issued.Digest
	KeyHash    string        // relayusers.HashKey(Issued.Key)
	Bound      time.Duration // AdoptionBound in production
}

// AdoptionResult is what WaitAdopted observed.
type AdoptionResult struct {
	Adoption Adoption
	PID      int // the relay's pid when Adopted
}

// NotAdoptedError reports that a running relay did not confirm the adoption.
type NotAdoptedError struct {
	PID    int    // 0 when no record was read
	Reason string // the reason the wait ended without a confirmation
}

func (e *NotAdoptedError) Error() string {
	if e.PID > 0 {
		return fmt.Sprintf("relay (pid %d) did not adopt the users and keys file: %s", e.PID, e.Reason)
	}
	return "no relay adopted the users and keys file: " + e.Reason
}

// WaitAdopted waits until the relay of the request's level is known to have
// adopted the content, polling its status record every 100 ms. It returns
// Adopted once the record's users_digest matches the written digest, or the
// digest of the users file as it is now while that file still holds KeyHash. A
// missing record, or a record whose pid is no longer alive, returns NotRunning
// at once. The wait is bounded by req.Bound (AdoptionBound when zero); a bound
// reached, a cancelled context or a status read error that persists returns a
// *NotAdoptedError.
func WaitAdopted(ctx context.Context, req AdoptionRequest) (AdoptionResult, error) {
	bound := req.Bound
	if bound <= 0 {
		bound = AdoptionBound
	}
	timer := time.NewTimer(bound)
	defer timer.Stop()
	ticker := time.NewTicker(adoptionPollInterval)
	defer ticker.Stop()

	pid := 0
	for {
		res, err := adoptionPoll(req)
		if res.PID > 0 {
			pid = res.PID
		}
		switch res.Adoption {
		case Adopted:
			return res, nil
		case NotRunning:
			return res, nil
		}
		select {
		case <-ctx.Done():
			return AdoptionResult{}, &NotAdoptedError{PID: pid, Reason: "interrupted"}
		case <-timer.C:
			if err != nil {
				return AdoptionResult{}, &NotAdoptedError{
					PID:    pid,
					Reason: fmt.Sprintf("cannot read its status record %s: %v", req.StatusFile, err),
				}
			}
			return AdoptionResult{}, &NotAdoptedError{
				PID:    pid,
				Reason: fmt.Sprintf("it did not report adopting it within %s; check the relay's log", bound),
			}
		case <-ticker.C:
		}
	}
}

// adoptionPoll reads the status record and the users file once.
func adoptionPoll(req AdoptionRequest) (AdoptionResult, error) {
	st, err := ReadStatus(req.StatusFile)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return AdoptionResult{Adoption: NotRunning}, nil
		}
		return AdoptionResult{}, err
	}
	if !adoptionAlive(st.PID) {
		return AdoptionResult{Adoption: NotRunning}, nil
	}
	if recordDigestMatches(st.UsersDigest, req.Digest) {
		return AdoptionResult{Adoption: Adopted, PID: st.PID}, nil
	}
	if usersFileHoldsAdopted(req, st.UsersDigest) {
		return AdoptionResult{Adoption: Adopted, PID: st.PID}, nil
	}
	return AdoptionResult{PID: st.PID}, nil
}

// recordDigestMatches reports whether the record's digest is non-empty and
// equals the written one; an empty users_digest never matches.
func recordDigestMatches(recordDigest, written string) bool {
	return recordDigest != "" && recordDigest == written
}

// usersFileHoldsAdopted reports whether the users file on disk has the record's
// digest and still holds KeyHash.
func usersFileHoldsAdopted(req AdoptionRequest, recordDigest string) bool {
	if recordDigest == "" || req.UsersFile == "" {
		return false
	}
	f, err := relayusers.Load(req.UsersFile)
	if err != nil || f.Digest != recordDigest {
		return false
	}
	for _, u := range f.Users {
		for _, k := range u.Keys {
			if k.Hash == req.KeyHash {
				return true
			}
		}
	}
	return false
}
