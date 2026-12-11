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

// adoptionPollInterval, adoptionAlive and adoptionPoll are seams tests replace
// to drive the poll cadence, the liveness check and the reads; production code
// never replaces them.
var (
	adoptionPollInterval = 100 * time.Millisecond
	adoptionAlive        = procsig.Alive
	adoptionPoll         = pollAdoption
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

// ChangeKind names the kind of users and keys change a wait covers.
type ChangeKind int

const (
	// ChangeKeyIssued is an issued key.
	ChangeKeyIssued ChangeKind = iota + 1
	// ChangeKeyRevoked is a revoked key.
	ChangeKeyRevoked
	// ChangeUserDisabled is a disabled user.
	ChangeUserDisabled
	// ChangeUserEnabled is an enabled user.
	ChangeUserEnabled
	// ChangeUserRemoved is a removed user.
	ChangeUserRemoved
	// ChangeUserAddedWithKey is a new user and its key.
	ChangeUserAddedWithKey
)

// AdoptionRequest names the files and content WaitAdopted watches. With Config
// set it watches the status record's configuration digest instead of the users
// digest; UsersFile, Kind and Holds are then unused.
type AdoptionRequest struct {
	StatusFile string                     // the level's status record file
	UsersFile  string                     // the level's users and keys file
	Kind       ChangeKind                 // the change that was written
	Digest     string                     // the digest of the written content
	Holds      func(relayusers.File) bool // whether a users file holds the change
	Bound      time.Duration              // AdoptionBound in production
	Config     bool                       // watch the configuration digest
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
// digest of the users file as it is now while req.Holds reports that the file
// holds the change; in config mode it returns Adopted once the record's
// config_digest matches. A missing record, a record whose pid is no longer
// alive, or a record of a relay that is not serving (holding without
// relay.address, or with no listen address) returns NotRunning at once. The wait
// is bounded by req.Bound (AdoptionBound when zero); a bound reached, a
// cancelled context or a status read error that persists returns a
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
	usersError := ""
	for {
		res, recorded, read, _ := adoptionPoll(req)
		if res.PID > 0 {
			pid = res.PID
		}
		if read {
			usersError = recorded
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
			// The reason names the record at the bound, not an older one that
			// carried users_error.
			res, recorded, read, err := adoptionPoll(req)
			if res.PID > 0 {
				pid = res.PID
			}
			if read {
				usersError = recorded
			}
			switch res.Adoption {
			case Adopted:
				return res, nil
			case NotRunning:
				return res, nil
			}
			if err != nil {
				return AdoptionResult{}, &NotAdoptedError{
					PID:    pid,
					Reason: fmt.Sprintf("cannot read its status record: %v", err),
				}
			}
			if usersError != "" {
				return AdoptionResult{}, &NotAdoptedError{
					PID:    pid,
					Reason: "the relay did not adopt the file: " + usersError,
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

// pollAdoption reads the status record and the users file once. It reports the
// record's users_error and whether a record was read, so a later record without
// users_error clears an earlier one.
func pollAdoption(req AdoptionRequest) (AdoptionResult, string, bool, error) {
	st, err := ReadStatus(req.StatusFile)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return AdoptionResult{Adoption: NotRunning}, "", false, nil
		}
		return AdoptionResult{}, "", false, err
	}
	if !adoptionAlive(st.PID) {
		return AdoptionResult{Adoption: NotRunning}, st.UsersError, true, nil
	}
	if req.Config {
		if st.Listen == "" {
			return AdoptionResult{Adoption: NotRunning}, "", true, nil
		}
		if recordDigestMatches(st.ConfigDigest, req.Digest) {
			return AdoptionResult{Adoption: Adopted, PID: st.PID}, "", true, nil
		}
		return AdoptionResult{PID: st.PID}, "", true, nil
	}
	if holdsWithoutAddress(st) {
		return AdoptionResult{Adoption: NotRunning}, st.UsersError, true, nil
	}
	if recordDigestMatches(st.UsersDigest, req.Digest) {
		return AdoptionResult{Adoption: Adopted, PID: st.PID}, st.UsersError, true, nil
	}
	if usersFileHoldsAdopted(req, st.UsersDigest) {
		return AdoptionResult{Adoption: Adopted, PID: st.PID}, st.UsersError, true, nil
	}
	return AdoptionResult{PID: st.PID}, st.UsersError, true, nil
}

// recordDigestMatches reports whether the record's digest is non-empty and
// equals the written one; an empty users_digest never matches.
func recordDigestMatches(recordDigest, written string) bool {
	return recordDigest != "" && recordDigest == written
}

// holdsWithoutAddress reports whether the record belongs to a relay holding
// without relay.address. Such a relay adopts nothing, so a users and keys
// change takes effect only when the relay starts.
func holdsWithoutAddress(st Status) bool {
	for _, warning := range st.Warnings {
		if warning.Code == "address_not_set" {
			return true
		}
	}
	return false
}

// usersFileHoldsAdopted reports whether the users file on disk has the record's
// digest and req.Holds reports that it holds the change.
func usersFileHoldsAdopted(req AdoptionRequest, recordDigest string) bool {
	if recordDigest == "" || req.UsersFile == "" || req.Holds == nil {
		return false
	}
	f, err := relayusers.Load(req.UsersFile)
	if err != nil || f.Digest != recordDigest {
		return false
	}
	return req.Holds(*f)
}
