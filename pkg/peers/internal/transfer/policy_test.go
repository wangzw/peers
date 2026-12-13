package transfer

import (
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

func validPolicy() *localpb.FilePolicy {
	return &localpb.FilePolicy{
		ReceiveDir:      "/srv/received",
		ReceiveQuotaMib: 10240,
		MinFreeMib:      1024,
		NoWriteDirs:     []string{"/etc", "~/secret", "ssh"},
		NeverSend:       []string{"/home/u/.ssh", "~/.aws"},
		OfferLifetime:   durationpb.New(30 * time.Minute),
		ResumeWindow:    durationpb.New(5 * time.Minute),
		StallTimeout:    durationpb.New(2 * time.Minute),
	}
}

// TestParsePolicyValid checks that a valid answer converts member by member.
func TestParsePolicyValid(t *testing.T) {
	got, err := ParsePolicy(validPolicy())
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	if got.ReceiveDir != "/srv/received" {
		t.Errorf("ReceiveDir = %q", got.ReceiveDir)
	}
	if got.ReceiveQuotaMiB != 10240 {
		t.Errorf("ReceiveQuotaMiB = %d", got.ReceiveQuotaMiB)
	}
	if got.MinFreeMiB != 1024 {
		t.Errorf("MinFreeMiB = %d", got.MinFreeMiB)
	}
	if len(got.NoWriteDirs) != 3 || got.NoWriteDirs[2] != "ssh" {
		t.Errorf("NoWriteDirs = %v", got.NoWriteDirs)
	}
	if len(got.NeverSend) != 2 || got.NeverSend[1] != "~/.aws" {
		t.Errorf("NeverSend = %v", got.NeverSend)
	}
	if got.OfferLifetime != 30*time.Minute || got.ResumeWindow != 5*time.Minute || got.StallTimeout != 2*time.Minute {
		t.Errorf("durations = %v, %v, %v", got.OfferLifetime, got.ResumeWindow, got.StallTimeout)
	}
}

// TestParsePolicyAllowsEmptyOptionalValues checks that an empty receiving
// directory and empty lists are accepted.
func TestParsePolicyAllowsEmptyOptionalValues(t *testing.T) {
	p := validPolicy()
	p.ReceiveDir = ""
	p.NoWriteDirs = nil
	p.NeverSend = nil
	got, err := ParsePolicy(p)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	if got.ReceiveDir != "" || got.NoWriteDirs != nil || got.NeverSend != nil {
		t.Fatalf("converted = %+v", got)
	}
}

// TestParsePolicyRejectsEachBadValue checks that each check fails alone and
// names the member it refuses.
func TestParsePolicyRejectsEachBadValue(t *testing.T) {
	cases := []struct {
		name string
		edit func(*localpb.FilePolicy)
		want string
	}{
		{"quota zero", func(p *localpb.FilePolicy) { p.ReceiveQuotaMib = 0 }, "files.receive_quota_mib"},
		{"quota too large", func(p *localpb.FilePolicy) { p.ReceiveQuotaMib = 1048577 }, "files.receive_quota_mib"},
		{"offer lifetime missing", func(p *localpb.FilePolicy) { p.OfferLifetime = nil }, "files.offer_lifetime"},
		{"offer lifetime zero", func(p *localpb.FilePolicy) { p.OfferLifetime = durationpb.New(0) }, "files.offer_lifetime"},
		{"resume window missing", func(p *localpb.FilePolicy) { p.ResumeWindow = nil }, "files.resume_window"},
		{"resume window negative", func(p *localpb.FilePolicy) { p.ResumeWindow = durationpb.New(-time.Second) }, "files.resume_window"},
		{"stall timeout missing", func(p *localpb.FilePolicy) { p.StallTimeout = nil }, "files.stall_timeout"},
		{"no-write empty entry", func(p *localpb.FilePolicy) { p.NoWriteDirs = []string{""} }, "files.no_write_dirs"},
		{"no-write relative with slash", func(p *localpb.FilePolicy) { p.NoWriteDirs = []string{"a/b"} }, "files.no_write_dirs"},
		{"never-send empty entry", func(p *localpb.FilePolicy) { p.NeverSend = []string{""} }, "files.never_send"},
		{"never-send relative", func(p *localpb.FilePolicy) { p.NeverSend = []string{"secrets"} }, "files.never_send"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPolicy()
			tc.edit(p)
			_, err := ParsePolicy(p)
			if err == nil {
				t.Fatal("ParsePolicy accepted an invalid policy")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q does not name %q", err.Error(), tc.want)
			}
			var e *Error
			if !errors.As(err, &e) || e.Code != "invalid_argument" {
				t.Errorf("error = %#v, want an invalid_argument *Error", err)
			}
		})
	}

	t.Run("nil policy", func(t *testing.T) {
		_, err := ParsePolicy(nil)
		if err == nil {
			t.Fatal("ParsePolicy(nil) returned no error")
		}
	})
}
