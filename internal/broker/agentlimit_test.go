package broker

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/fakesession"
)

// setAgentLimit sets broker.max_agents_per_account on one test Broker.
func setAgentLimit(tb *testBroker, limit int) {
	tb.cfg.setValue(agentLimitKey, config.Value{Kind: config.KindInt, Int: int64(limit)})
}

func refusalDetail(t *testing.T, err error) *localpb.ErrorDetail {
	t.Helper()
	var detail *localpb.ErrorDetail
	st, _ := status.FromError(err)
	for _, d := range st.Details() {
		if ed, ok := d.(*localpb.ErrorDetail); ok {
			detail = ed
		}
	}
	return detail
}

// TestAgentLimitRefusesNewAgentAndLogs checks that a new agent past the limit is
// refused with the stated text and that every refusal writes one Warn.
func TestAgentLimitRefusesNewAgentAndLogs(t *testing.T) {
	tb := newTestBroker(t)
	setAgentLimit(tb, 1)
	uid := uint32(os.Geteuid())

	first := fakesession.New(t, fakesession.Options{Name: "first"})
	startRegistration(t, tb, first).complete(eventTimeout)

	for i := 0; i < 2; i++ {
		fake := fakesession.New(t, fakesession.Options{Name: fmt.Sprintf("extra-%d", i)})
		watchesBefore := tb.lockedWatchCount()
		err := startRegistration(t, tb, fake).closeErr(eventTimeout)
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("refusal %d: err = %v (code %v), want ResourceExhausted", i+1, err, status.Code(err))
		}
		detail := refusalDetail(t, err)
		if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED {
			t.Fatalf("refusal %d code = %v, want quota_exceeded", i+1, detail.GetCode())
		}
		want := fmt.Sprintf("cannot register: account %s already holds 1 agents, the limit set by broker.max_agents_per_account",
			usernameFor(uid))
		if got := detail.GetMessage(); got != want {
			t.Fatalf("refusal %d message = %q, want %q", i+1, got, want)
		}
		if n := tb.lockedAgentCount(); n != 1 {
			t.Fatalf("after refusal %d: agents = %d, want 1", i+1, n)
		}
		if n := tb.lockedWaitingCount(); n != 0 {
			t.Fatalf("after refusal %d: waiting = %d, want 0", i+1, n)
		}
		if n := tb.lockedWatchCount(); n != watchesBefore {
			t.Fatalf("after refusal %d: watches = %d, want %d", i+1, n, watchesBefore)
		}
	}

	records := limitLogRecords(t, tb, registerLimitEventName)
	if len(records) != 2 {
		t.Fatalf("%s records = %d, want 2 for two refusals", registerLimitEventName, len(records))
	}
	for i, rec := range records {
		if got := rec["level"]; got != "WARN" {
			t.Errorf("record %d level = %v, want WARN", i+1, got)
		}
		if got := rec["uid"]; got != float64(uid) {
			t.Errorf("record %d uid = %v, want %d", i+1, got, uid)
		}
		if got := rec["limit"]; got != float64(1) {
			t.Errorf("record %d limit = %v, want 1", i+1, got)
		}
		if got, ok := rec["scope"]; ok {
			t.Errorf("record %d scope = %v, want no scope field", i+1, got)
		}
	}
}

// TestAgentLimitSecondConnectionAttaches checks that a second registration of an
// agent the account already holds attaches at the limit.
func TestAgentLimitSecondConnectionAttaches(t *testing.T) {
	tb := newTestBroker(t)
	setAgentLimit(tb, 1)
	fake := fakesession.New(t, fakesession.Options{Name: "shared"})

	want := startRegistration(t, tb, fake).complete(eventTimeout).GetAgentId()
	second := startRegistrationAt(t, localpb.NewLocalClient(newCredClient(t, tb.sock)), fake.ConfigDir(), fake.SocketPath())
	if got := second.complete(eventTimeout).GetAgentId(); got != want {
		t.Fatalf("second registration agent = %q, want %q", got, want)
	}
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agents = %d, want 1", n)
	}
}

// TestAgentLimitWaitingStreamsStayOpen checks that waiting registrations of an
// account at the limit are not refused.
func TestAgentLimitWaitingStreamsStayOpen(t *testing.T) {
	tb := newTestBroker(t)
	setAgentLimit(tb, 1)
	first := fakesession.New(t, fakesession.Options{Name: "first"})
	startRegistration(t, tb, first).complete(eventTimeout)

	missingPath := startRegistrationAt(t, tb.client, "", "")
	if got := missingPath.problem(eventTimeout); got != localpb.NotRegisteredReason_NOT_REGISTERED_REASON_SOCKET_PATH_MISSING {
		t.Fatalf("missing-path reason = %v, want socket_path_missing", got)
	}

	dir := shortTempDir(t)
	noRecord := startRegistrationAt(t, tb.client, dir, filepath.Join(dir, "s.sock"))
	waitForReg(t, "the connection to wait", func() bool {
		return tb.lockedWaitingCount() == 2
	})
	tb.clock.Advance(registrationWait)
	if got := noRecord.problem(eventTimeout); got != localpb.NotRegisteredReason_NOT_REGISTERED_REASON_SESSION_RECORD_NOT_FOUND {
		t.Fatalf("no-record reason = %v, want session_record_not_found", got)
	}

	missingPath.expectNoEvent(50 * time.Millisecond)
	noRecord.expectNoEvent(50 * time.Millisecond)
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agents = %d, want 1", n)
	}
}

// TestAgentLimitLoweringEndsNoRegistration checks that lowering the limit below
// an account's count keeps its agents and refuses its next new agent.
func TestAgentLimitLoweringEndsNoRegistration(t *testing.T) {
	tb := newTestBroker(t)
	setAgentLimit(tb, 3)

	first := fakesession.New(t, fakesession.Options{Name: "first"})
	firstReg := startRegistration(t, tb, first)
	firstReg.complete(eventTimeout)
	second := fakesession.New(t, fakesession.Options{Name: "second"})
	startRegistration(t, tb, second).complete(eventTimeout)

	setAgentLimit(tb, 1)

	firstReg.expectNoEvent(50 * time.Millisecond)
	if n := tb.lockedAgentCount(); n != 2 {
		t.Fatalf("agents after lowering = %d, want 2", n)
	}

	third := fakesession.New(t, fakesession.Options{Name: "third"})
	err := startRegistration(t, tb, third).closeErr(eventTimeout)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("next new agent: err = %v (code %v), want ResourceExhausted", err, status.Code(err))
	}
	if got := refusalDetail(t, err).GetMessage(); !strings.Contains(got, "already holds 2 agents") {
		t.Fatalf("message = %q, want it to name the count 2", got)
	}
}

// TestAgentLimitConfigReadFailureUsesDefault checks that an unreadable or
// unusable value falls back to the default.
func TestAgentLimitConfigReadFailureUsesDefault(t *testing.T) {
	const accountKey = uint32(7000)
	caller := Caller{UID: accountKey}

	tests := []struct {
		name   string
		remove bool
		value  config.Value
	}{
		{name: "read fails", remove: true},
		{name: "below one", value: config.Value{Kind: config.KindInt, Int: 0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tb := newTestBroker(t)
			tb.cfg.mu.Lock()
			if tt.remove {
				delete(tb.cfg.values, agentLimitKey)
			} else {
				tb.cfg.values[agentLimitKey] = tt.value
			}
			tb.cfg.mu.Unlock()

			tb.b.mu.Lock()
			for i := 0; i < agentLimitDefault-1; i++ {
				tb.b.agents[testAgentID(fmt.Sprintf("%06d", i))] = &agent{accountKey: accountKey}
			}
			if got := tb.b.agentLimitLocked(caller, accountKey); got != nil {
				tb.b.mu.Unlock()
				t.Fatalf("refused below the default limit: %v", got)
			}
			tb.b.agents[testAgentID("ffffff")] = &agent{accountKey: accountKey}
			got := tb.b.agentLimitLocked(caller, accountKey)
			tb.b.mu.Unlock()

			if got == nil {
				t.Fatal("accepted at the default limit")
			}
			if !strings.Contains(got.Message, fmt.Sprintf("already holds %d agents", agentLimitDefault)) {
				t.Fatalf("message = %q, want it to name the count %d", got.Message, agentLimitDefault)
			}
			records := limitLogRecords(t, tb, EvAgentRegistered)
			if len(records) == 0 {
				t.Fatal("no warning for the unusable key")
			}
			if got := records[0]["key"]; got != agentLimitKey {
				t.Fatalf("warning key = %v, want %s", got, agentLimitKey)
			}
		})
	}
}

// TestAgentLimitLockedCountsOnlyGivenKey checks that the direct check counts
// only agents of the account key it is given.
func TestAgentLimitLockedCountsOnlyGivenKey(t *testing.T) {
	tb := newTestBroker(t)
	setAgentLimit(tb, 2)
	keyA, keyB := uint32(7001), uint32(7002)

	tb.b.mu.Lock()
	for i := 0; i < 3; i++ {
		tb.b.agents[testAgentID(fmt.Sprintf("%06d", i))] = &agent{accountKey: keyA}
	}
	tb.b.agents[testAgentID("eeeeee")] = &agent{accountKey: keyB}
	aRefusal := tb.b.agentLimitLocked(Caller{UID: keyA}, keyA)
	bRefusal := tb.b.agentLimitLocked(Caller{UID: keyB}, keyB)
	tb.b.mu.Unlock()

	if aRefusal == nil {
		t.Fatal("key A with 3 agents was not refused at limit 2")
	}
	if !strings.Contains(aRefusal.Message, "already holds 3 agents") {
		t.Fatalf("key A message = %q, want it to name the count 3", aRefusal.Message)
	}
	if bRefusal != nil {
		t.Fatalf("key B with 1 agent was refused: %v", bRefusal)
	}
}

// TestAgentLimitRaceAfterWatchCreation checks that a registration blocked while
// its agent's watch is created cannot create an agent after another session
// takes the account's last slot.
func TestAgentLimitRaceAfterWatchCreation(t *testing.T) {
	gate := newWatchGate()
	blocked := fakesession.New(t, fakesession.Options{Name: "blocked"})
	tb := newTestBroker(t, func(d *Deps) {
		d.Sessions = &resolvedDirSessions{SessionRouter: d.Sessions, gate: gate, dir: blocked.ConfigDir()}
	})
	setAgentLimit(tb, 1)

	a := startRegistrationAt(t, tb.client, "", blocked.SocketPath())
	gate.waitSecond(t, eventTimeout)

	winner := fakesession.New(t, fakesession.Options{Name: "winner"})
	startRegistration(t, tb, winner).complete(eventTimeout)
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agents after the second session registered = %d, want 1", n)
	}

	close(gate.release)
	err := a.closeErr(eventTimeout)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("blocked session: err = %v (code %v), want ResourceExhausted", err, status.Code(err))
	}
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agents after the refusal = %d, want 1", n)
	}
	if n := tb.lockedWaitingCount(); n != 0 {
		t.Fatalf("waiting registrations after the refusal = %d, want 0", n)
	}
	if n := tb.lockedWatchCount(); n != 1 {
		t.Fatalf("watches after the refusal = %d, want the winner's only", n)
	}
}

// TestAgentLimitUnknownAccountViaRegister checks that a uid with no account
// entry is refused through Register when the shared unknown-account bucket
// already holds the limit.
func TestAgentLimitUnknownAccountViaRegister(t *testing.T) {
	stubAccountDB(t, map[uint32]string{})
	tb := newTestBroker(t)
	setAgentLimit(tb, 1)

	tb.b.mu.Lock()
	tb.b.agents[testAgentID("aaaaaa")] = &agent{accountKey: unknownAccountKey}
	tb.b.mu.Unlock()

	fake := fakesession.New(t, fakesession.Options{Name: "unknown"})
	err := startRegistration(t, tb, fake).closeErr(eventTimeout)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("err = %v (code %v), want ResourceExhausted", err, status.Code(err))
	}
	if n := tb.lockedAgentCount(); n != 1 {
		t.Fatalf("agents = %d, want the pre-inserted agent only", n)
	}
}
