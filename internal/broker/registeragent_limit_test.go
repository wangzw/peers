package broker

import (
	"fmt"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/testkit/fakesession"
)

func adapterLimitMessage(account string, count int) string {
	return fmt.Sprintf("cannot register: account %s already holds %d agents, the limit set by broker.max_agents_per_account", account, count)
}

// TestRegisterAgentLimitRefusesNewAdapterAgent checks that a new adapter agent
// past the account's limit is refused with the shared text and one Warn.
func TestRegisterAgentLimitRefusesNewAdapterAgent(t *testing.T) {
	tb := newTestBroker(t)
	setAgentLimit(tb, 1)
	uid := uint32(os.Geteuid())

	first := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "first", StableId: "stable-1"})
	first.complete(eventTimeout)

	second := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "second", StableId: "stable-2"})
	err := second.closeErr(eventTimeout)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("refusal: err = %v (code %v), want ResourceExhausted", err, status.Code(err))
	}
	assertAgentRefusal(t, err, localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, adapterLimitMessage(usernameFor(uid), 1))
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agents after the refusal = %d, want 1", n)
	}

	records := limitLogRecords(t, tb, registerLimitEventName)
	if len(records) != 1 {
		t.Fatalf("%s records = %d, want 1", registerLimitEventName, len(records))
	}
	rec := records[0]
	if got := rec["level"]; got != "WARN" {
		t.Errorf("record level = %v, want WARN", got)
	}
	if got := rec["uid"]; got != float64(uid) {
		t.Errorf("record uid = %v, want %d", got, uid)
	}
	if got := rec["limit"]; got != float64(1) {
		t.Errorf("record limit = %v, want 1", got)
	}
}

// TestRegisterAgentLimitAttachesAtLimit checks that a registration attaching to
// an agent the account already holds succeeds when the account is at its limit.
func TestRegisterAgentLimitAttachesAtLimit(t *testing.T) {
	tb := newTestBroker(t)
	setAgentLimit(tb, 1)

	reg := &localpb.Registration{Name: "bot", StableId: "stable-1"}
	first := startAgentRegistration(t, tb.client, reg)
	want := first.complete(eventTimeout).GetAgentId()

	second := startAgentRegistration(t, tb.client, reg)
	if got := second.complete(eventTimeout).GetAgentId(); got != want {
		t.Fatalf("second registration agent = %q, want %q", got, want)
	}
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agents = %d, want 1", n)
	}
}

// TestRegisterAgentLimitCountsBothKinds checks that agents created through
// Register and RegisterAgent share one per-account count.
func TestRegisterAgentLimitCountsBothKinds(t *testing.T) {
	uid := uint32(os.Geteuid())
	t.Run("session agent fills the limit", func(t *testing.T) {
		tb := newTestBroker(t)
		setAgentLimit(tb, 1)
		fake := fakesession.New(t, fakesession.Options{Name: "session"})
		startRegistration(t, tb, fake).complete(eventTimeout)

		as := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "adapter", StableId: "stable-1"})
		assertAgentRefusal(t, as.closeErr(eventTimeout),
			localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, adapterLimitMessage(usernameFor(uid), 1))
	})
	t.Run("adapter agent fills the limit", func(t *testing.T) {
		tb := newTestBroker(t)
		setAgentLimit(tb, 1)
		startAgentRegistration(t, tb.client, &localpb.Registration{Name: "adapter", StableId: "stable-1"}).complete(eventTimeout)

		fake := fakesession.New(t, fakesession.Options{Name: "session"})
		err := startRegistration(t, tb, fake).closeErr(eventTimeout)
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("session registration: err = %v (code %v), want ResourceExhausted", err, status.Code(err))
		}
	})
}

// TestRegisterAgentLimitUnknownAccountsShareCount checks that uids without an
// account entry count under the shared unknown-account bucket.
func TestRegisterAgentLimitUnknownAccountsShareCount(t *testing.T) {
	stubAccountDB(t, map[uint32]string{})
	tb := newTestBroker(t, func(d *Deps) {
		d.AllowCaller = allowEveryCaller
		d.ReadPeerCred = credSequence(t, 6001, 6002)
	})
	setAgentLimit(tb, 1)

	first := startAgentRegistration(t, tb.newClient(t), &localpb.Registration{Name: "first", StableId: "stable-1"})
	first.complete(eventTimeout)

	second := startAgentRegistration(t, tb.newClient(t), &localpb.Registration{Name: "second", StableId: "stable-2"})
	assertAgentRefusal(t, second.closeErr(eventTimeout),
		localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, adapterLimitMessage("6002", 1))
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agents = %d, want the first agent only", n)
	}
}

// TestRegisterAgentLimitLoweringAndRemoval checks that lowering the limit below
// the current count keeps the agents and refuses only the next new one, and that
// a freed slot admits a new agent.
func TestRegisterAgentLimitLoweringAndRemoval(t *testing.T) {
	tb := newTestBroker(t)
	setAgentLimit(tb, 3)
	uid := uint32(os.Geteuid())

	first := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "first", StableId: "stable-1"})
	first.complete(eventTimeout)
	second := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "second", StableId: "stable-2"})
	second.complete(eventTimeout)

	setAgentLimit(tb, 1)
	first.expectNoEvent(50 * time.Millisecond)
	second.expectNoEvent(50 * time.Millisecond)
	if n := tb.lockedAgentCount(); n != 2 {
		t.Fatalf("agents after lowering = %d, want 2", n)
	}

	third := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "third", StableId: "stable-3"})
	err := third.closeErr(eventTimeout)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("next new agent: err = %v (code %v), want ResourceExhausted", err, status.Code(err))
	}
	if got := agentErrorDetail(t, err).GetMessage(); got != adapterLimitMessage(usernameFor(uid), 2) {
		t.Fatalf("message = %q, want it to name the count 2", got)
	}

	first.cancel()
	second.cancel()
	waitForReg(t, "the agents to leave", func() bool { return tb.lockedAgentCount() == 0 })

	fourth := startAgentRegistration(t, tb.client, &localpb.Registration{Name: "fourth", StableId: "stable-4"})
	fourth.complete(eventTimeout)
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agents after a freed slot = %d, want 1", n)
	}
}
