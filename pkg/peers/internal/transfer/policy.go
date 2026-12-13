package transfer

import (
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Policy is the part of a Broker's file policy an adapter enforces.
type Policy struct {
	ReceiveDir      string
	ReceiveQuotaMiB uint64
	MinFreeMiB      uint64
	NoWriteDirs     []string // unexpanded
	NeverSend       []string // unexpanded
	OfferLifetime   time.Duration
	ResumeWindow    time.Duration
	StallTimeout    time.Duration
}

// ParsePolicy checks and converts a GetFilePolicy answer; any missing or
// invalid value is an error, never a default.
func ParsePolicy(p *localpb.FilePolicy) (Policy, error) {
	if p == nil {
		return Policy{}, invalid("file policy: the Broker returned no policy")
	}
	quota := p.GetReceiveQuotaMib()
	if quota < 1 || quota > 1048576 {
		return Policy{}, invalid(fmt.Sprintf("files.receive_quota_mib: must be between 1 and 1048576, got %d", quota))
	}
	offerLifetime, err := positiveDuration("files.offer_lifetime", p.GetOfferLifetime())
	if err != nil {
		return Policy{}, err
	}
	resumeWindow, err := positiveDuration("files.resume_window", p.GetResumeWindow())
	if err != nil {
		return Policy{}, err
	}
	stallTimeout, err := positiveDuration("files.stall_timeout", p.GetStallTimeout())
	if err != nil {
		return Policy{}, err
	}
	for _, entry := range p.GetNoWriteDirs() {
		if !validNoWriteDir(entry) {
			return Policy{}, invalid(fmt.Sprintf(
				"files.no_write_dirs entry %q: must be an absolute path, ~/…, or one path component without /", entry))
		}
	}
	for _, entry := range p.GetNeverSend() {
		if !validNeverSend(entry) {
			return Policy{}, invalid(fmt.Sprintf(
				"files.never_send entry %q: must be an absolute path or ~/…", entry))
		}
	}
	return Policy{
		ReceiveDir:      p.GetReceiveDir(),
		ReceiveQuotaMiB: quota,
		MinFreeMiB:      p.GetMinFreeMib(),
		NoWriteDirs:     append([]string(nil), p.GetNoWriteDirs()...),
		NeverSend:       append([]string(nil), p.GetNeverSend()...),
		OfferLifetime:   offerLifetime,
		ResumeWindow:    resumeWindow,
		StallTimeout:    stallTimeout,
	}, nil
}

// invalid builds the engine error a refused policy gets.
func invalid(text string) *Error {
	return &Error{Code: "invalid_argument", Text: text}
}

// positiveDuration converts a wire duration, refusing a missing or non-positive
// one and naming the member and the rule.
func positiveDuration(member string, d *durationpb.Duration) (time.Duration, error) {
	if d == nil {
		return 0, invalid(fmt.Sprintf("%s: must be present and positive", member))
	}
	value := d.AsDuration()
	if value <= 0 {
		return 0, invalid(fmt.Sprintf("%s: must be positive, got %s", member, value))
	}
	return value, nil
}

// validNoWriteDir reports whether entry is absolute, begins with "~/", or is
// one path component without "/".
func validNoWriteDir(entry string) bool {
	if entry == "" {
		return false
	}
	if filepath.IsAbs(entry) || strings.HasPrefix(entry, "~/") {
		return true
	}
	return !strings.Contains(entry, "/")
}

// validNeverSend reports whether entry is absolute or begins with "~/".
func validNeverSend(entry string) bool {
	if entry == "" {
		return false
	}
	return filepath.IsAbs(entry) || strings.HasPrefix(entry, "~/")
}
