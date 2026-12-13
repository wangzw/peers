package broker

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// setFilePolicyValues fills every files.* key GetFilePolicy reads.
func setFilePolicyValues(cfg *fakeConfig) {
	cfg.setValue("files.receive_dir", config.Value{Kind: config.KindString, String: "/srv/files"})
	cfg.setValue("files.receive_quota_mib", config.Value{Kind: config.KindInt, Int: 2048})
	cfg.setValue("files.min_free_mib", config.Value{Kind: config.KindInt, Int: 512})
	cfg.setValue("files.no_write_dirs", config.Value{Kind: config.KindStringList, Strings: []string{"/etc", ".git"}})
	cfg.setValue("files.never_send", config.Value{Kind: config.KindStringList, Strings: []string{"/home/u/secret", "~/private"}})
	cfg.setValue("files.offer_lifetime", config.Value{Kind: config.KindDuration, Duration: 45 * time.Minute})
	cfg.setValue("files.resume_window", config.Value{Kind: config.KindDuration, Duration: 7 * time.Minute})
	cfg.setValue("files.stall_timeout", config.Value{Kind: config.KindDuration, Duration: 3 * time.Minute})
	// files.accept_from and files.bandwidth must never reach the policy.
	cfg.setValue("files.accept_from", config.Value{Kind: config.KindStringList, Strings: []string{"*"}})
	cfg.setValue("files.bandwidth", config.Value{Kind: config.KindInt, Int: 1})
}

func wantFilePolicy() *localpb.FilePolicy {
	return &localpb.FilePolicy{
		ReceiveDir:      "/srv/files",
		ReceiveQuotaMib: 2048,
		MinFreeMib:      512,
		NoWriteDirs:     []string{"/etc", ".git"},
		NeverSend:       []string{"/home/u/secret", "~/private"},
		OfferLifetime:   durationpb.New(45 * time.Minute),
		ResumeWindow:    durationpb.New(7 * time.Minute),
		StallTimeout:    durationpb.New(3 * time.Minute),
	}
}

// TestGetFilePolicyReturnsTheFilesValues checks that the answer carries the
// files.* values the adapter enforces and follows a change with no restart.
func TestGetFilePolicyReturnsTheFilesValues(t *testing.T) {
	tb := newTestBroker(t)
	setFilePolicyValues(tb.cfg)
	agent := registerAgentAs(t, tb, nil, "alpha")

	got, err := tb.b.GetFilePolicy(accessCallerContext(uint32(os.Geteuid()), "u"), &localpb.FilePolicyRequest{AgentId: string(agent.id)})
	if err != nil {
		t.Fatalf("GetFilePolicy: %v", err)
	}
	if !proto.Equal(got, wantFilePolicy()) {
		t.Errorf("policy = %v, want %v", got, wantFilePolicy())
	}

	tb.cfg.setValue("files.receive_dir", config.Value{Kind: config.KindString, String: "/tmp/inbox"})
	tb.cfg.setValue("files.offer_lifetime", config.Value{Kind: config.KindDuration, Duration: time.Hour})
	got, err = tb.b.GetFilePolicy(accessCallerContext(uint32(os.Geteuid()), "u"), &localpb.FilePolicyRequest{AgentId: string(agent.id)})
	if err != nil {
		t.Fatalf("GetFilePolicy after a change: %v", err)
	}
	if got.GetReceiveDir() != "/tmp/inbox" {
		t.Errorf("receive_dir after a change = %q, want /tmp/inbox", got.GetReceiveDir())
	}
	if got.GetOfferLifetime().AsDuration() != time.Hour {
		t.Errorf("offer_lifetime after a change = %v, want 1h", got.GetOfferLifetime().AsDuration())
	}
}

// TestGetFilePolicyNeedsNoReadPermission checks that an account without read
// permission on a system Broker gets the same policy as one with it.
func TestGetFilePolicyNeedsNoReadPermission(t *testing.T) {
	tb := newTestBroker(t)
	setFilePolicyValues(tb.cfg)
	agent := registerAgentAs(t, tb, nil, "alpha")

	denied, err := tb.b.GetFilePolicy(withReadGranted(accessCallerContext(uint32(os.Geteuid()), "u"), false),
		&localpb.FilePolicyRequest{AgentId: string(agent.id)})
	if err != nil {
		t.Fatalf("GetFilePolicy without read permission: %v", err)
	}
	granted, err := tb.b.GetFilePolicy(withReadGranted(accessCallerContext(uint32(os.Geteuid()), "u"), true),
		&localpb.FilePolicyRequest{AgentId: string(agent.id)})
	if err != nil {
		t.Fatalf("GetFilePolicy with read permission: %v", err)
	}
	if !proto.Equal(denied, granted) {
		t.Errorf("policies differ by read permission: %v and %v", denied, granted)
	}
}

// TestGetFilePolicyRefusesOtherAgents checks that another account's agent and
// an unknown agent are answered not_registered.
func TestGetFilePolicyRefusesOtherAgents(t *testing.T) {
	tb := newTestBroker(t)
	setFilePolicyValues(tb.cfg)
	agent := registerAgentAs(t, tb, nil, "alpha")
	tb.b.mu.Lock()
	tb.b.agents[agent.id].caller.UID = 4242
	tb.b.mu.Unlock()

	for _, tc := range []struct {
		name  string
		ctx   context.Context
		agent string
	}{
		{"another account's agent", accessCallerContext(1000, "u"), string(agent.id)},
		{"unknown agent", accessCallerContext(4242, "u"), "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tb.b.GetFilePolicy(tc.ctx, &localpb.FilePolicyRequest{AgentId: tc.agent})
			detail := errorDetailOf(t, err)
			if detail.Code != localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED {
				t.Errorf("code = %v, want NOT_REGISTERED", detail.Code)
			}
		})
	}
}

// TestGetFilePolicyReadFailure checks that a failed value read fails the call
// rather than falling back to an empty policy.
func TestGetFilePolicyReadFailure(t *testing.T) {
	tb := newTestBroker(t)
	setFilePolicyValues(tb.cfg)
	agent := registerAgentAs(t, tb, nil, "alpha")
	tb.cfg.getErrs["files.min_free_mib"] = errors.New("boom")

	_, err := tb.b.GetFilePolicy(accessCallerContext(uint32(os.Geteuid()), "u"), &localpb.FilePolicyRequest{AgentId: string(agent.id)})
	detail := errorDetailOf(t, err)
	if detail.Code != localpb.ErrorCode_ERROR_CODE_INTERNAL {
		t.Errorf("code = %v, want INTERNAL", detail.Code)
	}
}
