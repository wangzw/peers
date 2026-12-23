package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// headlessPairingLog is one embedded_broker_pairing run-log record.
type headlessPairingLog struct {
	Level       string `json:"level"`
	Event       string `json:"event"`
	Outcome     string `json:"outcome"`
	Address     string `json:"address"`
	Fingerprint string `json:"fingerprint"`
	Error       string `json:"error"`
}

// headlessPairingEvents returns the embedded_broker_pairing records in buf.
func headlessPairingEvents(t *testing.T, buf *syncBuffer) []headlessPairingLog {
	t.Helper()
	var out []headlessPairingLog
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec headlessPairingLog
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		if rec.Event == EvEmbeddedBrokerPairing {
			out = append(out, rec)
		}
	}
	return out
}

// startHeadlessTestBroker starts an embedded Broker with p and links installed
// and the given headless pairing.
func startHeadlessTestBroker(t *testing.T, pair *EmbeddedPair, p *fakePairing, links *fakePeerLinks, logs *syncBuffer) (*Embedded, *fakeConfig) {
	t.Helper()
	return startHeadlessTestBrokerWithClock(t, pair, p, links, logs, nil)
}

// startHeadlessTestBrokerWithClock is startHeadlessTestBroker with the test
// clock the Broker's link waits use.
func startHeadlessTestBrokerWithClock(t *testing.T, pair *EmbeddedPair, p *fakePairing, links *fakePeerLinks, logs *syncBuffer, clock Clock) (*Embedded, *fakeConfig) {
	t.Helper()
	cfg := newFakeConfig(t.TempDir())
	e := startHeadlessTestBrokerUsing(t, cfg, pair, p, links, logs, clock)
	return e, cfg
}

// startHeadlessTestBrokerWithConfig is startHeadlessTestBroker with cfg in
// place of the fake configuration.
func startHeadlessTestBrokerWithConfig(t *testing.T, cfg ConfigSource, pair *EmbeddedPair, p *fakePairing, links *fakePeerLinks, logs *syncBuffer) *Embedded {
	t.Helper()
	return startHeadlessTestBrokerUsing(t, cfg, pair, p, links, logs, nil)
}

func startHeadlessTestBrokerUsing(t *testing.T, cfg ConfigSource, pair *EmbeddedPair, p *fakePairing, links *fakePeerLinks, logs *syncBuffer, clock Clock) *Embedded {
	t.Helper()
	asm := &embeddedAssembler{name: "headless", fn: func(_ context.Context, deps *Deps, _ *Assembly) ([]Component, error) {
		deps.Pairing = p
		deps.PeerLinks = links
		return nil, nil
	}}
	if logs == nil {
		logs = &syncBuffer{}
	}
	seams := embeddedSeams{Config: cfg, Assemblers: []Assembler{asm}}
	if clock != nil {
		seams.Deps.Clock = clock
	}
	e := startEmbedded(context.Background(), EmbeddedOptions{Pair: pair, LogOutput: logs}, seams)
	t.Cleanup(e.Stop)
	return e
}

// headlessInMemoryConfig reports the configuration of an embedded Broker that
// keeps every record in memory.
type headlessInMemoryConfig struct{ *fakeConfig }

func (headlessInMemoryConfig) Paths() config.PathSet {
	return config.PathSet{InMemory: true}
}

// waitHeadlessPairNotice waits for PairNotice to report an outcome.
func waitHeadlessPairNotice(t *testing.T, e *Embedded) string {
	t.Helper()
	deadline := time.Now().Add(embeddedWait)
	for {
		if text, ok := e.PairNotice(); ok {
			return text
		}
		if time.Now().After(deadline) {
			t.Fatal("PairNotice did not report an outcome in time")
		}
		time.Sleep(time.Millisecond)
	}
}

func countPairingConnectCalls(p *fakePairing) int {
	n := 0
	for _, call := range connectPairingCalls(p) {
		if strings.HasPrefix(call, "Connect ") {
			n++
		}
	}
	return n
}

func countPairingLookupCalls(p *fakePairing) int {
	n := 0
	for _, call := range connectPairingCalls(p) {
		if strings.HasPrefix(call, "PeerAtPairingAddress ") {
			n++
		}
	}
	return n
}

func auditText(cfg *fakeConfig) string {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	var b strings.Builder
	for _, ev := range cfg.audits {
		fmt.Fprintf(&b, "%+v\n", ev)
	}
	return b.String()
}

// TestHeadlessPairingSuccess checks that a successful attempt posts the paired
// notice with each link outcome line and writes the pairing_succeeded audit
// record with this process's account and no internal error. No notice, run log
// line or audit record contains the key.
func TestHeadlessPairingSuccess(t *testing.T) {
	const (
		address = "192.0.2.10:17443"
		key     = "K7QF-2M9X-HT4C-PWZ3"
		wantFP  = "0707070707070707070707070707070707070707070707070707070707070707"
	)
	tests := []struct {
		name     string
		status   PeerLinkStatus
		linkLine string
	}{
		{
			name:     "established direct",
			status:   PeerLinkStatus{Phase: LinkEstablished},
			linkLine: "Link established, direct.",
		},
		{
			name:     "established through a relay",
			status:   PeerLinkStatus{Phase: LinkEstablished, Via: "relay.example.net:17444"},
			linkLine: "Link established through relay relay.example.net:17444.",
		},
		{
			name:     "established through a relay on the default port",
			status:   PeerLinkStatus{Phase: LinkEstablished, Via: "relay.example.net:443"},
			linkLine: "Link established through relay relay.example.net.",
		},
		{
			name:     "failed without a detail",
			status:   PeerLinkStatus{Phase: LinkRejected},
			linkLine: "Link failed.",
		},
		{
			name:     "failed with a detail",
			status:   PeerLinkStatus{Phase: LinkRejected, Failure: FailureRoleMismatch},
			linkLine: "Link failed: both Brokers consider themselves the dialer for this pair; pair again to fix the roles.",
		},
		{
			name:     "not established yet without a detail",
			status:   PeerLinkStatus{Phase: LinkDialing},
			linkLine: "Link not established yet; this Broker keeps trying, and peers broker list shows when it is up.",
		},
		{
			name:     "not established yet with a detail",
			status:   PeerLinkStatus{Phase: LinkWaiting, Failure: FailureNotAPeer},
			linkLine: "Link not established yet: the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect; this Broker keeps trying, and peers broker list shows when it is up.",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &syncBuffer{}
			started := make(chan struct{})
			var startedOnce sync.Once
			p := &fakePairing{connectFn: func(context.Context, string, string) (pairing.Peer, string, error) {
				startedOnce.Do(func() { close(started) })
				return connectSuccessPeer(), "", nil
			}}
			links := &fakePeerLinks{statusFn: fixedStatus(tt.status)}
			clock := newFakeClock(time.Now())
			e, cfg := startHeadlessTestBrokerWithClock(t, &EmbeddedPair{Address: address, Key: key}, p, links, logs, clock)
			conn := waitEmbeddedDial(t, e)
			_ = conn.Close()
			select {
			case <-started:
			case <-time.After(embeddedWait):
				t.Fatal("the pairing attempt did not reach the pairing handshake")
			}
			if tt.status.Phase != LinkEstablished && tt.status.Phase != LinkRejected {
				// Connect waits up to connectLinkWaitLimit for the link; end the
				// wait on the fake clock instead of sleeping.
				clock.WaitTimerAt(t, clock.Now().Add(connectLinkWaitLimit))
				clock.Advance(connectLinkWaitLimit + time.Second)
			}

			want := fmt.Sprintf("peers: paired with hostA (%s) at %s from PEERS_PAIR_ADDRESS; %s", wantFP, address, tt.linkLine)
			if got := waitHeadlessPairNotice(t, e); got != want {
				t.Errorf("PairNotice = %q, want %q", got, want)
			}
			if n := countPairingConnectCalls(p); n != 1 {
				t.Errorf("Connect calls = %d, want 1", n)
			}
			if keys := connectKeys(p); len(keys) != 1 || keys[0] != key {
				t.Errorf("Connect keys = %q, want the pairing key once", keys)
			}

			succeeded := auditsOf(cfg, config.EventPairingSucceeded)
			if len(succeeded) != 1 {
				t.Fatalf("pairing_succeeded records = %d, want 1 (%+v)", len(succeeded), succeeded)
			}
			ev := succeeded[0]
			if wantAccount := usernameFor(uint32(os.Geteuid())); ev.Account != wantAccount {
				t.Errorf("audit account = %q, want this process's account %q", ev.Account, wantAccount)
			}
			if ev.Actor != "" || ev.Detail != "" {
				t.Errorf("pairing_succeeded audit = %+v, want no actor and no detail", ev)
			}
			if ev.Peer == nil || ev.Peer.Fingerprint != fp(7) || ev.Peer.Alias != "hostA" {
				t.Errorf("pairing_succeeded peer = %+v, want hostA with fp 07", ev.Peer)
			}
			if failed := auditsOf(cfg, config.EventPairingFailed); len(failed) != 0 {
				t.Errorf("pairing_failed records = %d, want none", len(failed))
			}

			events := headlessPairingEvents(t, logs)
			if len(events) != 1 {
				t.Fatalf("embedded_broker_pairing records = %d, want 1 (%s)", len(events), logs.String())
			}
			rec := events[0]
			if rec.Level != "INFO" || rec.Outcome != "paired" || rec.Address != address || rec.Fingerprint != wantFP || rec.Error != "" {
				t.Errorf("embedded_broker_pairing = %+v, want INFO paired with address and fingerprint", rec)
			}
			if strings.Contains(logs.String(), key) || strings.Contains(auditText(cfg), key) {
				t.Errorf("the pairing key reached the log or audit records: logs %s, audit %s", logs.String(), auditText(cfg))
			}
		})
	}
}

// failStartComponent makes an embedded Broker's startup fail after its
// assemblers have installed the test's dependencies.
type failStartComponent struct {
	err error
}

func (c *failStartComponent) Name() string                         { return "fail start" }
func (c *failStartComponent) Start(context.Context, *Broker) error { return c.err }
func (c *failStartComponent) Stop()                                {}

// TestHeadlessPairingNotAttemptedWhenStartupFails checks that a failed startup
// makes no pairing attempt and sets no notice.
func TestHeadlessPairingNotAttemptedWhenStartupFails(t *testing.T) {
	const (
		address = "192.0.2.10:17443"
		key     = "K7QF-2M9X-HT4C-PWZ3"
	)
	startErr := errors.New("component start failed")
	logs := &syncBuffer{}
	p := &fakePairing{
		peerAtAddress: map[string]pairing.Peer{address: {Fingerprint: fp(7), Alias: "hostA"}},
		connectFn:     connectFunc(connectSuccessPeer(), "", nil),
	}
	links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkEstablished})}
	asm := &embeddedAssembler{name: "fail start", fn: func(_ context.Context, deps *Deps, _ *Assembly) ([]Component, error) {
		deps.Pairing = p
		deps.PeerLinks = links
		return []Component{&failStartComponent{err: startErr}}, nil
	}}
	cfg := newFakeConfig(t.TempDir())
	e := startEmbedded(context.Background(), EmbeddedOptions{
		Pair:      &EmbeddedPair{Address: address, Key: key},
		LogOutput: logs,
	}, embeddedSeams{Config: cfg, Assemblers: []Assembler{asm}})
	t.Cleanup(e.Stop)

	if _, err := e.DialLocal(context.Background()); !errors.Is(err, startErr) {
		t.Fatalf("DialLocal = %v, want the component start failure", err)
	}
	<-e.done
	e.pairWG.Wait()

	if text, ok := e.PairNotice(); ok || text != "" {
		t.Errorf("PairNotice after a failed startup = (%q, %v), want (\"\", false)", text, ok)
	}
	if text, pending := e.PairPending(); pending || text != "" {
		t.Errorf("PairPending after a failed startup = (%q, %v), want (\"\", false)", text, pending)
	}
	if n := countPairingLookupCalls(p); n != 0 {
		t.Errorf("PeerAtPairingAddress calls after a failed startup = %d, want 0", n)
	}
	if n := countPairingConnectCalls(p); n != 0 {
		t.Errorf("Connect calls after a failed startup = %d, want 0", n)
	}
	if events := headlessPairingEvents(t, logs); len(events) != 0 {
		t.Errorf("embedded_broker_pairing events after a failed startup = %+v, want none", events)
	}
	if strings.Contains(logs.String(), key) {
		t.Errorf("the failed startup log contains the pairing key")
	}
}

// TestHeadlessPairingRefusedKey checks that a refused key posts the failed
// notice with the reason, leaves the Broker serving DialLocal, makes exactly
// one attempt and keeps the key out of every output.
func TestHeadlessPairingRefusedKey(t *testing.T) {
	const (
		address    = "198.51.100.4:17443"
		key        = "K7QF-2M9X-HT4C-PWZ3"
		detailText = "pairing key is invalid"
	)
	logs := &syncBuffer{}
	p := &fakePairing{connectFn: connectFunc(pairing.Peer{}, "",
		&pairing.PairingError{Reason: pairing.ReasonKeyInvalid, Detail: detailText})}
	links := &fakePeerLinks{}
	e, cfg := startHeadlessTestBroker(t, &EmbeddedPair{Address: address, Key: key}, p, links, logs)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	want := fmt.Sprintf("peers: not paired with the Broker at %s from PEERS_PAIR_ADDRESS: %s", address, detailText)
	if got := waitHeadlessPairNotice(t, e); got != want {
		t.Errorf("PairNotice = %q, want %q", got, want)
	}
	if n := countPairingConnectCalls(p); n != 1 {
		t.Errorf("Connect calls = %d, want 1", n)
	}

	// The Broker keeps serving the local interface after the failure.
	alive := waitEmbeddedDial(t, e)
	_ = alive.Close()

	failed := auditsOf(cfg, config.EventPairingFailed)
	if len(failed) != 1 {
		t.Fatalf("pairing_failed records = %d, want 1 (%+v)", len(failed), failed)
	}
	if wantAccount := usernameFor(uint32(os.Geteuid())); failed[0].Account != wantAccount {
		t.Errorf("audit account = %q, want this process's account %q", failed[0].Account, wantAccount)
	}
	if wantDetail := "key invalid; address " + address; failed[0].Detail != wantDetail {
		t.Errorf("pairing_failed detail = %q, want %q", failed[0].Detail, wantDetail)
	}
	if succeeded := auditsOf(cfg, config.EventPairingSucceeded); len(succeeded) != 0 {
		t.Errorf("pairing_succeeded records = %d, want none", len(succeeded))
	}

	events := headlessPairingEvents(t, logs)
	if len(events) != 1 {
		t.Fatalf("embedded_broker_pairing records = %d, want 1 (%s)", len(events), logs.String())
	}
	rec := events[0]
	if rec.Level != "WARN" || rec.Outcome != "failed" || rec.Address != address || rec.Error != detailText || rec.Fingerprint != "" {
		t.Errorf("embedded_broker_pairing = %+v, want WARN failed with address and error", rec)
	}
	if strings.Contains(logs.String(), key) || strings.Contains(auditText(cfg), key) {
		t.Errorf("the pairing key reached the log or audit records: logs %s, audit %s", logs.String(), auditText(cfg))
	}

	// No retry follows the failure.
	time.Sleep(20 * time.Millisecond)
	if n := countPairingConnectCalls(p); n != 1 {
		t.Errorf("Connect calls after waiting = %d, want 1 (no retry)", n)
	}
}

// TestHeadlessPairingProblem checks that a Problem makes no attempt, posts the
// not-attempted notice and logs outcome skipped with the address when set.
func TestHeadlessPairingProblem(t *testing.T) {
	tests := []struct {
		name        string
		address     string
		problem     string
		wantAddress string
	}{
		{
			name:        "key missing with address set",
			address:     "192.0.2.10:17443",
			problem:     "PEERS_PAIR_KEY is not set",
			wantAddress: "192.0.2.10:17443",
		},
		{
			name:        "address missing",
			problem:     "PEERS_PAIR_ADDRESS is not set",
			wantAddress: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &syncBuffer{}
			p := &fakePairing{peerAtAddress: map[string]pairing.Peer{
				tt.address: {Fingerprint: fp(7), Alias: "hostA"},
			}}
			e, _ := startHeadlessTestBroker(t, &EmbeddedPair{Address: tt.address, Problem: tt.problem}, p, &fakePeerLinks{}, logs)
			conn := waitEmbeddedDial(t, e)
			_ = conn.Close()

			want := "peers: no pairing was attempted from PEERS_PAIR_ADDRESS and PEERS_PAIR_KEY: " + tt.problem
			if got := waitHeadlessPairNotice(t, e); got != want {
				t.Errorf("PairNotice = %q, want %q", got, want)
			}
			if n := countPairingConnectCalls(p); n != 0 {
				t.Errorf("Connect calls = %d, want 0", n)
			}
			if n := countPairingLookupCalls(p); n != 0 {
				t.Errorf("PeerAtPairingAddress calls = %d, want 0 with a Problem", n)
			}
			waitForReg(t, "the skipped pairing event", func() bool {
				return len(headlessPairingEvents(t, logs)) == 1
			})
			events := headlessPairingEvents(t, logs)
			if len(events) != 1 {
				t.Fatalf("embedded_broker_pairing records = %d, want 1 (%s)", len(events), logs.String())
			}
			rec := events[0]
			if rec.Level != "INFO" || rec.Outcome != "skipped" || rec.Address != tt.wantAddress || rec.Error != tt.problem || rec.Fingerprint != "" {
				t.Errorf("embedded_broker_pairing = %+v, want INFO skipped with error %q and address %q", rec, tt.problem, tt.wantAddress)
			}
		})
	}
}

// TestHeadlessPairingSkipsWhenAlreadyPaired checks that a persisted peer paired
// at the address skips the attempt with the skip notice and event, and that no
// output carries the key.
func TestHeadlessPairingSkipsWhenAlreadyPaired(t *testing.T) {
	const (
		key    = "K7QF-2M9X-HT4C-PWZ3"
		wantFP = "0707070707070707070707070707070707070707070707070707070707070707"
	)
	tests := []struct {
		name      string
		address   string
		peer      pairing.Peer
		wantAlias string
	}{
		{
			name:      "alias reported",
			address:   "buildbox(example.com:17443)",
			peer:      pairing.Peer{Fingerprint: fp(7), Alias: "hostA"},
			wantAlias: "hostA",
		},
		{
			name:      "no alias uses the fingerprint prefix",
			address:   "192.0.2.10:17443",
			peer:      pairing.Peer{Fingerprint: fp(7)},
			wantAlias: FingerprintPrefix(fp(7)),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &syncBuffer{}
			p := &fakePairing{peerAtAddress: map[string]pairing.Peer{tt.address: tt.peer}}
			e, cfg := startHeadlessTestBroker(t, &EmbeddedPair{Address: tt.address, Key: key}, p, &fakePeerLinks{}, logs)
			conn := waitEmbeddedDial(t, e)
			_ = conn.Close()

			want := fmt.Sprintf("peers: this Broker is already paired at %s with %s (%s), so the pairing key in PEERS_PAIR_KEY was not used",
				tt.address, tt.wantAlias, wantFP)
			if got := waitHeadlessPairNotice(t, e); got != want {
				t.Errorf("PairNotice = %q, want %q", got, want)
			}
			if n := countPairingConnectCalls(p); n != 0 {
				t.Errorf("Connect calls = %d, want 0", n)
			}
			if calls := connectPairingCalls(p); len(calls) != 1 || calls[0] != "PeerAtPairingAddress "+tt.address {
				t.Errorf("pairing calls = %q, want the lookup with the address as given", calls)
			}
			if succeeded := auditsOf(cfg, config.EventPairingSucceeded); len(succeeded) != 0 {
				t.Errorf("pairing_succeeded records = %d, want none", len(succeeded))
			}
			if failed := auditsOf(cfg, config.EventPairingFailed); len(failed) != 0 {
				t.Errorf("pairing_failed records = %d, want none", len(failed))
			}
			events := headlessPairingEvents(t, logs)
			if len(events) != 1 {
				t.Fatalf("embedded_broker_pairing records = %d, want 1 (%s)", len(events), logs.String())
			}
			rec := events[0]
			if rec.Level != "INFO" || rec.Outcome != "skipped" || rec.Address != tt.address || rec.Fingerprint != wantFP || rec.Error != "" {
				t.Errorf("embedded_broker_pairing = %+v, want INFO skipped with address and fingerprint", rec)
			}
			if strings.Contains(logs.String(), key) || strings.Contains(auditText(cfg), key) {
				t.Errorf("the pairing key reached the log or audit records: logs %s, audit %s", logs.String(), auditText(cfg))
			}
		})
	}
}

// TestHeadlessPairingLookupMissAttempts checks that an address with no paired
// peer makes the one Connect attempt.
func TestHeadlessPairingLookupMissAttempts(t *testing.T) {
	const (
		address = "192.0.2.10:17443"
		key     = "K7QF-2M9X-HT4C-PWZ3"
		wantFP  = "0707070707070707070707070707070707070707070707070707070707070707"
	)
	p := &fakePairing{
		peerAtAddress: map[string]pairing.Peer{
			"other.example:17443": {Fingerprint: fp(9), Alias: "hostC"},
		},
		connectFn: connectFunc(connectSuccessPeer(), "", nil),
	}
	links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkEstablished})}
	logs := &syncBuffer{}
	e, cfg := startHeadlessTestBroker(t, &EmbeddedPair{Address: address, Key: key}, p, links, logs)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	want := fmt.Sprintf("peers: paired with hostA (%s) at %s from PEERS_PAIR_ADDRESS; Link established, direct.", wantFP, address)
	if got := waitHeadlessPairNotice(t, e); got != want {
		t.Errorf("PairNotice = %q, want %q", got, want)
	}
	if n := countPairingLookupCalls(p); n != 1 {
		t.Errorf("PeerAtPairingAddress calls = %d, want 1", n)
	}
	if n := countPairingConnectCalls(p); n != 1 {
		t.Errorf("Connect calls = %d, want 1", n)
	}
	if succeeded := auditsOf(cfg, config.EventPairingSucceeded); len(succeeded) != 1 {
		t.Fatalf("pairing_succeeded records = %d, want 1", len(succeeded))
	}
	events := headlessPairingEvents(t, logs)
	if len(events) != 1 || events[0].Outcome != "paired" {
		t.Fatalf("embedded_broker_pairing = %+v, want one paired event", events)
	}
}

// TestHeadlessPairingInMemoryNeverConsultsLookup checks that a Broker keeping
// its records in memory never calls the pairing-address lookup and attempts the
// pairing instead.
func TestHeadlessPairingInMemoryNeverConsultsLookup(t *testing.T) {
	const (
		address = "192.0.2.10:17443"
		key     = "K7QF-2M9X-HT4C-PWZ3"
		wantFP  = "0707070707070707070707070707070707070707070707070707070707070707"
	)
	base := newFakeConfig(t.TempDir())
	cfg := headlessInMemoryConfig{fakeConfig: base}
	p := &fakePairing{
		peerAtAddress: map[string]pairing.Peer{
			address: {Fingerprint: fp(7), Alias: "hostA"},
		},
		connectFn: connectFunc(connectSuccessPeer(), "", nil),
	}
	links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkEstablished})}
	logs := &syncBuffer{}
	e := startHeadlessTestBrokerWithConfig(t, cfg, &EmbeddedPair{Address: address, Key: key}, p, links, logs)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	want := fmt.Sprintf("peers: paired with hostA (%s) at %s from PEERS_PAIR_ADDRESS; Link established, direct.", wantFP, address)
	if got := waitHeadlessPairNotice(t, e); got != want {
		t.Errorf("PairNotice = %q, want %q", got, want)
	}
	if n := countPairingLookupCalls(p); n != 0 {
		t.Errorf("PeerAtPairingAddress calls = %d, want 0 for an in-memory Broker", n)
	}
	if n := countPairingConnectCalls(p); n != 1 {
		t.Errorf("Connect calls = %d, want 1", n)
	}
	if succeeded := auditsOf(base, config.EventPairingSucceeded); len(succeeded) != 1 {
		t.Fatalf("pairing_succeeded records = %d, want 1", len(succeeded))
	}
	events := headlessPairingEvents(t, logs)
	if len(events) != 1 || events[0].Outcome != "paired" {
		t.Fatalf("embedded_broker_pairing = %+v, want one paired event", events)
	}
}

// TestHeadlessPairingNoticeNotReadyBeforeEnd checks that PairNotice reports ok
// false while the attempt is running and ok true once it ends.
func TestHeadlessPairingNoticeNotReadyBeforeEnd(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	p := &fakePairing{connectFn: func(ctx context.Context, _, _ string) (pairing.Peer, string, error) {
		once.Do(func() { close(entered) })
		select {
		case <-release:
			return connectSuccessPeer(), "", nil
		case <-ctx.Done():
			return pairing.Peer{}, "", ctx.Err()
		}
	}}
	links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkEstablished})}
	e, _ := startHeadlessTestBroker(t, &EmbeddedPair{Address: "192.0.2.10:17443", Key: "K"}, p, links, nil)

	select {
	case <-entered:
	case <-time.After(embeddedWait):
		t.Fatal("the pairing attempt did not start")
	}
	if text, ok := e.PairNotice(); ok || text != "" {
		t.Fatalf("PairNotice while the attempt runs = (%q, %v), want (\"\", false)", text, ok)
	}
	close(release)
	if got := waitHeadlessPairNotice(t, e); !strings.HasPrefix(got, "peers: paired with hostA") {
		t.Errorf("PairNotice after the attempt = %q, want the paired notice", got)
	}
}

// TestHeadlessPairingStopEndsAttempt checks that Stop cancels a running attempt,
// waits for its goroutine and sets no notice.
func TestHeadlessPairingStopEndsAttempt(t *testing.T) {
	entered := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan struct{})
	p := &fakePairing{connectFn: func(ctx context.Context, _, _ string) (pairing.Peer, string, error) {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-release
		close(finished)
		return pairing.Peer{}, "", ctx.Err()
	}}
	e, _ := startHeadlessTestBroker(t, &EmbeddedPair{Address: "192.0.2.10:17443", Key: "K"}, p, &fakePeerLinks{}, nil)

	select {
	case <-entered:
	case <-time.After(embeddedWait):
		t.Fatal("the pairing attempt did not start")
	}
	stopped := make(chan struct{})
	go func() {
		e.Stop()
		close(stopped)
	}()
	select {
	case <-canceled:
	case <-time.After(embeddedWait):
		t.Fatal("Stop did not cancel the running attempt")
	}
	select {
	case <-stopped:
		t.Fatal("Stop returned before the attempt goroutine ended")
	default:
	}
	close(release)
	select {
	case <-finished:
	case <-time.After(embeddedWait):
		t.Fatal("the attempt goroutine did not finish")
	}
	select {
	case <-stopped:
	case <-time.After(embeddedWait):
		t.Fatal("Stop did not return after the attempt ended")
	}
	if text, ok := e.PairNotice(); ok || text != "" {
		t.Errorf("PairNotice after Stop ended the attempt = (%q, %v), want (\"\", false)", text, ok)
	}
	if text, pending := e.PairPending(); pending || text != "" {
		t.Errorf("PairPending after Stop ended the attempt = (%q, %v), want (\"\", false)", text, pending)
	}
}

// TestHeadlessPairingPairNoticeConcurrentReads checks that PairNotice is safe
// for concurrent calls while the attempt ends.
func TestHeadlessPairingPairNoticeConcurrentReads(t *testing.T) {
	release := make(chan struct{})
	p := &fakePairing{connectFn: func(ctx context.Context, _, _ string) (pairing.Peer, string, error) {
		select {
		case <-release:
			return connectSuccessPeer(), "", nil
		case <-ctx.Done():
			return pairing.Peer{}, "", ctx.Err()
		}
	}}
	links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkEstablished})}
	e, _ := startHeadlessTestBroker(t, &EmbeddedPair{Address: "192.0.2.10:17443", Key: "K"}, p, links, nil)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					e.PairNotice()
				}
			}
		}()
	}
	close(release)
	_ = waitHeadlessPairNotice(t, e)
	close(stop)
	wg.Wait()
}

// heldConnect returns a fakePairing whose Connect blocks until release is closed
// or its context ends, and the entered channel closed when Connect is entered.
func heldConnect() (*fakePairing, chan struct{}, chan struct{}) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	p := &fakePairing{connectFn: func(ctx context.Context, _, _ string) (pairing.Peer, string, error) {
		once.Do(func() { close(entered) })
		select {
		case <-release:
			return connectSuccessPeer(), "", nil
		case <-ctx.Done():
			return pairing.Peer{}, "", ctx.Err()
		}
	}}
	return p, entered, release
}

// wantHeadlessInProgressText is the exact in-progress notice for address.
func wantHeadlessInProgressText(address string) string {
	return fmt.Sprintf("peers: pairing with the Broker at %s from PEERS_PAIR_ADDRESS is still in progress; its outcome comes with a later tool result", address)
}

// startHeldHeadlessTestBroker starts an embedded Broker whose pairing attempt
// holds Connect, and returns once Connect is entered.
func startHeldHeadlessTestBroker(t *testing.T, cfg ConfigSource, p *fakePairing, entered <-chan struct{}, address, key string) *Embedded {
	t.Helper()
	links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkEstablished})}
	e := startHeadlessTestBrokerWithConfig(t, cfg, &EmbeddedPair{Address: address, Key: key}, p, links, nil)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
	select {
	case <-entered:
	case <-time.After(embeddedWait):
		t.Fatal("the pairing attempt did not reach Connect")
	}
	return e
}

// holdStartupAssembler returns an assembler that installs p and links and then
// holds the startup until release closes, returning startErr after it.
func holdStartupAssembler(p *fakePairing, links *fakePeerLinks, entered, release chan struct{}, startErr error) *embeddedAssembler {
	var once sync.Once
	return &embeddedAssembler{name: "hold startup", fn: func(ctx context.Context, deps *Deps, _ *Assembly) ([]Component, error) {
		deps.Pairing = p
		deps.PeerLinks = links
		once.Do(func() { close(entered) })
		select {
		case <-release:
			return nil, startErr
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
}

// TestHeadlessPairingPendingDuringStartup checks that PairPending reports the
// in-progress notice while the embedded Broker's startup is held before the
// Broker is served.
func TestHeadlessPairingPendingDuringStartup(t *testing.T) {
	const (
		address = "192.0.2.10:17443"
		key     = "K7QF-2M9X-HT4C-PWZ3"
	)
	entered := make(chan struct{})
	release := make(chan struct{})
	p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "", nil)}
	links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkEstablished})}
	cfg := newFakeConfig(t.TempDir())
	e := startEmbedded(context.Background(), EmbeddedOptions{
		Pair: &EmbeddedPair{Address: address, Key: key},
	}, embeddedSeams{
		Config:     cfg,
		Assemblers: []Assembler{holdStartupAssembler(p, links, entered, release, nil)},
	})
	t.Cleanup(e.Stop)

	select {
	case <-entered:
	case <-time.After(embeddedWait):
		t.Fatal("the embedded Broker's startup did not reach the assembler")
	}
	want := wantHeadlessInProgressText(address)
	if text, pending := e.PairPending(); !pending || text != want {
		t.Fatalf("PairPending during startup = (%q, %v), want (%q, true)", text, pending, want)
	}
	if notice, ok := e.PairNotice(); ok || notice != "" {
		t.Errorf("PairNotice during startup = (%q, %v), want (\"\", false)", notice, ok)
	}

	close(release)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
	if got := waitHeadlessPairNotice(t, e); !strings.HasPrefix(got, "peers: paired with hostA") {
		t.Errorf("PairNotice after startup = %q, want the paired notice", got)
	}
	if text, pending := e.PairPending(); pending || text != "" {
		t.Errorf("PairPending after the attempt = (%q, %v), want (\"\", false)", text, pending)
	}
}

// TestHeadlessPairWaitStartedDuringStartup checks that WaitPairOutcome started
// while the startup is held returns only after the pairing attempt ends.
func TestHeadlessPairWaitStartedDuringStartup(t *testing.T) {
	const address = "192.0.2.10:17443"
	entered := make(chan struct{})
	releaseStartup := make(chan struct{})
	p, enteredConnect, releaseConnect := heldConnect()
	links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkEstablished})}
	cfg := newFakeConfig(t.TempDir())
	cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: 10 * time.Second})
	e := startEmbedded(context.Background(), EmbeddedOptions{
		Pair: &EmbeddedPair{Address: address, Key: "K"},
	}, embeddedSeams{
		Config:     cfg,
		Assemblers: []Assembler{holdStartupAssembler(p, links, entered, releaseStartup, nil)},
	})
	t.Cleanup(e.Stop)

	select {
	case <-entered:
	case <-time.After(embeddedWait):
		t.Fatal("the embedded Broker's startup did not reach the assembler")
	}
	done := make(chan struct{})
	go func() {
		e.WaitPairOutcome(context.Background())
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("WaitPairOutcome returned while the startup was held")
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseStartup)
	select {
	case <-enteredConnect:
	case <-time.After(embeddedWait):
		t.Fatal("the pairing attempt did not reach Connect")
	}
	select {
	case <-done:
		t.Fatal("WaitPairOutcome returned while the pairing attempt was still in progress")
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseConnect)
	select {
	case <-done:
	case <-time.After(embeddedWait):
		t.Fatal("WaitPairOutcome did not return after the pairing attempt ended")
	}
	if notice, ok := e.PairNotice(); !ok || !strings.HasPrefix(notice, "peers: paired with hostA") {
		t.Errorf("PairNotice after WaitPairOutcome = (%q, %v), want the paired notice", notice, ok)
	}
}

// TestHeadlessPairingFailedStartupDuringHoldReleasesWaiter checks that a
// startup that fails while its pairing is pending ends the pending state
// without a notice and releases a waiter.
func TestHeadlessPairingFailedStartupDuringHoldReleasesWaiter(t *testing.T) {
	const address = "192.0.2.10:17443"
	startErr := errors.New("assemble failed")
	entered := make(chan struct{})
	release := make(chan struct{})
	p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "", nil)}
	cfg := newFakeConfig(t.TempDir())
	cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: 10 * time.Second})
	e := startEmbedded(context.Background(), EmbeddedOptions{
		Pair: &EmbeddedPair{Address: address, Key: "K"},
	}, embeddedSeams{
		Config:     cfg,
		Assemblers: []Assembler{holdStartupAssembler(p, &fakePeerLinks{}, entered, release, startErr)},
	})
	t.Cleanup(e.Stop)

	select {
	case <-entered:
	case <-time.After(embeddedWait):
		t.Fatal("the embedded Broker's startup did not reach the assembler")
	}
	if text, pending := e.PairPending(); !pending || text != wantHeadlessInProgressText(address) {
		t.Fatalf("PairPending during startup = (%q, %v), want the in-progress notice", text, pending)
	}
	done := make(chan struct{})
	go func() {
		e.WaitPairOutcome(context.Background())
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("WaitPairOutcome returned before the startup failed")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case <-done:
	case <-time.After(embeddedWait):
		t.Fatal("WaitPairOutcome did not return after the startup failed")
	}
	if text, pending := e.PairPending(); pending || text != "" {
		t.Errorf("PairPending after the failed startup = (%q, %v), want (\"\", false)", text, pending)
	}
	if notice, ok := e.PairNotice(); ok || notice != "" {
		t.Errorf("PairNotice after the failed startup = (%q, %v), want (\"\", false)", notice, ok)
	}
	if _, err := e.DialLocal(context.Background()); !errors.Is(err, startErr) {
		t.Errorf("DialLocal after the failed startup = %v, want %v", err, startErr)
	}
}

// TestHeadlessPairingProblemNoticeBeforeStartupEnds checks that a Problem
// publishes the not-attempted notice before the embedded Broker's startup ends.
func TestHeadlessPairingProblemNoticeBeforeStartupEnds(t *testing.T) {
	const (
		address = "192.0.2.10:17443"
		problem = "PEERS_PAIR_KEY is not set"
	)
	entered := make(chan struct{})
	release := make(chan struct{})
	p := &fakePairing{}
	logs := &syncBuffer{}
	cfg := newFakeConfig(t.TempDir())
	e := startEmbedded(context.Background(), EmbeddedOptions{
		Pair:      &EmbeddedPair{Address: address, Problem: problem},
		LogOutput: logs,
	}, embeddedSeams{
		Config:     cfg,
		Assemblers: []Assembler{holdStartupAssembler(p, &fakePeerLinks{}, entered, release, nil)},
	})
	t.Cleanup(e.Stop)

	select {
	case <-entered:
	case <-time.After(embeddedWait):
		t.Fatal("the embedded Broker's startup did not reach the assembler")
	}
	want := "peers: no pairing was attempted from PEERS_PAIR_ADDRESS and PEERS_PAIR_KEY: " + problem
	if got, ok := e.PairNotice(); !ok || got != want {
		t.Fatalf("PairNotice during startup = (%q, %v), want (%q, true)", got, ok, want)
	}
	if text, pending := e.PairPending(); pending || text != "" {
		t.Errorf("PairPending with a Problem = (%q, %v), want (\"\", false)", text, pending)
	}

	close(release)
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
	if got := waitHeadlessPairNotice(t, e); got != want {
		t.Errorf("PairNotice after startup = %q, want %q", got, want)
	}
	if n := countPairingConnectCalls(p); n != 0 {
		t.Errorf("Connect calls = %d, want 0", n)
	}
	waitForReg(t, "the skipped pairing event", func() bool {
		return len(headlessPairingEvents(t, logs)) == 1
	})
}

// TestHeadlessPairingNotPendingWithoutAttempt checks that PairPending reports no
// attempt for a nil Pair and for a Pair with a Problem while the not-attempted
// notice still arrives.
func TestHeadlessPairingNotPendingWithoutAttempt(t *testing.T) {
	const address = "192.0.2.10:17443"
	t.Run("nil pair", func(t *testing.T) {
		e, _ := startHeadlessTestBroker(t, nil, &fakePairing{}, &fakePeerLinks{}, nil)
		conn := waitEmbeddedDial(t, e)
		_ = conn.Close()
		if text, pending := e.PairPending(); pending || text != "" {
			t.Errorf("PairPending = (%q, %v), want (\"\", false)", text, pending)
		}
	})
	t.Run("problem set", func(t *testing.T) {
		const problem = "PEERS_PAIR_KEY is not set"
		e, _ := startHeadlessTestBroker(t, &EmbeddedPair{Address: address, Problem: problem}, &fakePairing{}, &fakePeerLinks{}, nil)
		conn := waitEmbeddedDial(t, e)
		_ = conn.Close()
		if text, pending := e.PairPending(); pending || text != "" {
			t.Errorf("PairPending with a Problem = (%q, %v), want (\"\", false)", text, pending)
		}
		want := "peers: no pairing was attempted from PEERS_PAIR_ADDRESS and PEERS_PAIR_KEY: " + problem
		if got := waitHeadlessPairNotice(t, e); got != want {
			t.Errorf("PairNotice = %q, want %q", got, want)
		}
	})
}

// TestHeadlessPairingPendingDuringAttempt checks that PairPending reports the
// in-progress notice naming the address while Connect is held, without the key,
// and reports no attempt once it ends.
func TestHeadlessPairingPendingDuringAttempt(t *testing.T) {
	const (
		address = "192.0.2.10:17443"
		key     = "K7QF-2M9X-HT4C-PWZ3"
	)
	p, entered, release := heldConnect()
	cfg := newFakeConfig(t.TempDir())
	e := startHeldHeadlessTestBroker(t, cfg, p, entered, address, key)

	want := wantHeadlessInProgressText(address)
	text, pending := e.PairPending()
	if !pending || text != want {
		t.Fatalf("PairPending while Connect is held = (%q, %v), want (%q, true)", text, pending, want)
	}
	if !strings.Contains(text, address) || strings.Contains(text, key) {
		t.Errorf("PairPending text = %q, want the address and not the key", text)
	}
	if notice, ok := e.PairNotice(); ok || notice != "" {
		t.Errorf("PairNotice while Connect is held = (%q, %v), want (\"\", false)", notice, ok)
	}

	close(release)
	if got := waitHeadlessPairNotice(t, e); !strings.HasPrefix(got, "peers: paired with hostA") {
		t.Errorf("PairNotice after the attempt = %q, want the paired notice", got)
	}
	if text, pending := e.PairPending(); pending || text != "" {
		t.Errorf("PairPending after the attempt = (%q, %v), want (\"\", false)", text, pending)
	}
}

// TestHeadlessPairingPendingEndsWithOutcome checks that PairPending is false and
// PairNotice reports ok once an attempt ends paired, failed or skipped.
func TestHeadlessPairingPendingEndsWithOutcome(t *testing.T) {
	const (
		address = "192.0.2.10:17443"
		key     = "K7QF-2M9X-HT4C-PWZ3"
	)
	tests := []struct {
		name       string
		pairing    *fakePairing
		wantPrefix string
	}{
		{
			name:       "paired",
			pairing:    &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "", nil)},
			wantPrefix: "peers: paired with hostA",
		},
		{
			name: "failed",
			pairing: &fakePairing{connectFn: connectFunc(pairing.Peer{}, "",
				&pairing.PairingError{Reason: pairing.ReasonKeyInvalid, Detail: "pairing key is invalid"})},
			wantPrefix: "peers: not paired with the Broker at " + address,
		},
		{
			name: "skipped",
			pairing: &fakePairing{peerAtAddress: map[string]pairing.Peer{
				address: {Fingerprint: fp(7), Alias: "hostA"},
			}},
			wantPrefix: "peers: this Broker is already paired at " + address,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkEstablished})}
			e := startHeadlessTestBrokerWithConfig(t, newFakeConfig(t.TempDir()), &EmbeddedPair{Address: address, Key: key}, tt.pairing, links, nil)
			conn := waitEmbeddedDial(t, e)
			_ = conn.Close()
			notice := waitHeadlessPairNotice(t, e)
			if !strings.HasPrefix(notice, tt.wantPrefix) {
				t.Errorf("PairNotice = %q, want prefix %q", notice, tt.wantPrefix)
			}
			if text, pending := e.PairPending(); pending || text != "" {
				t.Errorf("PairPending after %s = (%q, %v), want (\"\", false)", tt.name, text, pending)
			}
			if got, ok := e.PairNotice(); !ok || got != notice {
				t.Errorf("PairNotice = (%q, %v), want (%q, true)", got, ok, notice)
			}
		})
	}
}

// pairWaitTimers records the durations WaitPairOutcome passes to
// newPairWaitTimer.
type pairWaitTimers struct {
	mu        sync.Mutex
	durations []time.Duration
}

// recordPairWaitTimers replaces newPairWaitTimer with one that records its
// duration and returns the real timer, restoring it when the test ends.
func recordPairWaitTimers(t *testing.T) *pairWaitTimers {
	t.Helper()
	recorded := &pairWaitTimers{}
	previous := newPairWaitTimer
	newPairWaitTimer = func(d time.Duration) *time.Timer {
		recorded.mu.Lock()
		recorded.durations = append(recorded.durations, d)
		recorded.mu.Unlock()
		return time.NewTimer(d)
	}
	t.Cleanup(func() { newPairWaitTimer = previous })
	return recorded
}

func (r *pairWaitTimers) snapshot() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]time.Duration(nil), r.durations...)
}

// waitPairOutcomeWithin calls WaitPairOutcome and fails the test if it does not
// return within limit.
func waitPairOutcomeWithin(t *testing.T, e *Embedded, limit time.Duration) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		e.WaitPairOutcome(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(limit):
		t.Fatalf("WaitPairOutcome did not return within %s", limit)
	}
}

// TestHeadlessPairWaitReturnsAtOnce checks that WaitPairOutcome returns at once
// when no pairing attempt is in progress.
func TestHeadlessPairWaitReturnsAtOnce(t *testing.T) {
	const address = "192.0.2.10:17443"
	t.Run("nil pair", func(t *testing.T) {
		e, _ := startHeadlessTestBroker(t, nil, &fakePairing{}, &fakePeerLinks{}, nil)
		conn := waitEmbeddedDial(t, e)
		_ = conn.Close()
		waitPairOutcomeWithin(t, e, time.Second)
	})
	t.Run("after outcome", func(t *testing.T) {
		p := &fakePairing{connectFn: connectFunc(connectSuccessPeer(), "", nil)}
		links := &fakePeerLinks{statusFn: fixedStatus(PeerLinkStatus{Phase: LinkEstablished})}
		e := startHeadlessTestBrokerWithConfig(t, newFakeConfig(t.TempDir()), &EmbeddedPair{Address: address, Key: "K"}, p, links, nil)
		conn := waitEmbeddedDial(t, e)
		_ = conn.Close()
		_ = waitHeadlessPairNotice(t, e)
		waitPairOutcomeWithin(t, e, time.Second)
	})
}

// TestHeadlessPairWaitEndsOnOutcome checks that WaitPairOutcome returns when the
// attempt ends before the bound, with the outcome notice readable afterwards.
func TestHeadlessPairWaitEndsOnOutcome(t *testing.T) {
	const address = "192.0.2.10:17443"
	cfg := newFakeConfig(t.TempDir())
	cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: 10 * time.Second})
	p, entered, release := heldConnect()
	e := startHeldHeadlessTestBroker(t, cfg, p, entered, address, "K")

	done := make(chan struct{})
	go func() {
		e.WaitPairOutcome(context.Background())
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("WaitPairOutcome returned while Connect was held")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case <-done:
	case <-time.After(embeddedWait):
		t.Fatal("WaitPairOutcome did not return after the attempt ended")
	}
	if notice, ok := e.PairNotice(); !ok || !strings.HasPrefix(notice, "peers: paired with hostA") {
		t.Errorf("PairNotice after WaitPairOutcome = (%q, %v), want the paired notice", notice, ok)
	}
	if text, pending := e.PairPending(); pending || text != "" {
		t.Errorf("PairPending after WaitPairOutcome = (%q, %v), want (\"\", false)", text, pending)
	}
}

// TestHeadlessPairWaitTimeout checks that WaitPairOutcome returns after the
// configured link.dial_timeout while Connect stays held.
func TestHeadlessPairWaitTimeout(t *testing.T) {
	const address = "192.0.2.10:17443"
	const timeout = 100 * time.Millisecond
	timers := recordPairWaitTimers(t)
	cfg := newFakeConfig(t.TempDir())
	cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: timeout})
	p, entered, release := heldConnect()
	e := startHeldHeadlessTestBroker(t, cfg, p, entered, address, "K")
	defer close(release)

	start := time.Now()
	e.WaitPairOutcome(context.Background())
	elapsed := time.Since(start)
	if got := timers.snapshot(); len(got) != 1 || got[0] != timeout {
		t.Errorf("WaitPairOutcome timer durations = %v, want [%s]", got, timeout)
	}
	if elapsed < timeout {
		t.Errorf("WaitPairOutcome returned after %s, want at least %s", elapsed, timeout)
	}
	if text, pending := e.PairPending(); !pending || text != wantHeadlessInProgressText(address) {
		t.Errorf("PairPending after the wait = (%q, %v), want the in-progress notice", text, pending)
	}
}

// TestHeadlessPairWaitContextCancel checks that cancelling the context ends
// WaitPairOutcome while the attempt stays in progress.
func TestHeadlessPairWaitContextCancel(t *testing.T) {
	const address = "192.0.2.10:17443"
	cfg := newFakeConfig(t.TempDir())
	cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: 10 * time.Second})
	p, entered, release := heldConnect()
	e := startHeldHeadlessTestBroker(t, cfg, p, entered, address, "K")
	defer close(release)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		e.WaitPairOutcome(ctx)
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("WaitPairOutcome returned before its context ended")
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	select {
	case <-done:
	case <-time.After(embeddedWait):
		t.Fatal("WaitPairOutcome did not return after its context ended")
	}
	if text, pending := e.PairPending(); !pending || text != wantHeadlessInProgressText(address) {
		t.Errorf("PairPending after the cancelled wait = (%q, %v), want the in-progress notice", text, pending)
	}
	if notice, ok := e.PairNotice(); ok || notice != "" {
		t.Errorf("PairNotice after the cancelled wait = (%q, %v), want (\"\", false)", notice, ok)
	}
}

// TestHeadlessPairWaitReadsTimeoutPerCall checks that a link.dial_timeout change
// between two waits applies to the second.
func TestHeadlessPairWaitReadsTimeoutPerCall(t *testing.T) {
	const address = "192.0.2.10:17443"
	const (
		firstTimeout  = 60 * time.Millisecond
		secondTimeout = 250 * time.Millisecond
	)
	timers := recordPairWaitTimers(t)
	cfg := newFakeConfig(t.TempDir())
	cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: firstTimeout})
	p, entered, release := heldConnect()
	e := startHeldHeadlessTestBroker(t, cfg, p, entered, address, "K")
	defer close(release)

	first := time.Now()
	e.WaitPairOutcome(context.Background())
	firstElapsed := time.Since(first)
	if got := timers.snapshot(); len(got) != 1 || got[0] != firstTimeout {
		t.Errorf("first WaitPairOutcome timer durations = %v, want [%s]", got, firstTimeout)
	}
	if firstElapsed < firstTimeout {
		t.Errorf("first WaitPairOutcome returned after %s, want at least %s", firstElapsed, firstTimeout)
	}

	cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: secondTimeout})
	if got := e.linkDialTimeout(); got != secondTimeout {
		t.Fatalf("linkDialTimeout after the change = %s, want %s", got, secondTimeout)
	}
	second := time.Now()
	e.WaitPairOutcome(context.Background())
	secondElapsed := time.Since(second)
	if got := timers.snapshot(); len(got) != 2 || got[0] != firstTimeout || got[1] != secondTimeout {
		t.Errorf("WaitPairOutcome timer durations = %v, want [%s %s]", got, firstTimeout, secondTimeout)
	}
	if secondElapsed < secondTimeout {
		t.Errorf("second WaitPairOutcome returned after %s, want at least %s", secondElapsed, secondTimeout)
	}
	if _, pending := e.PairPending(); !pending {
		t.Errorf("PairPending after the waits = false, want true while Connect is held")
	}
}

// TestHeadlessPairWaitTimeoutFallback checks the link.dial_timeout fallback when
// the configuration cannot be read or is not positive.
func TestHeadlessPairWaitTimeoutFallback(t *testing.T) {
	tests := []struct {
		name string
		cfg  func(t *testing.T) *fakeConfig
	}{
		{
			name: "unreadable",
			cfg: func(t *testing.T) *fakeConfig {
				cfg := newFakeConfig(t.TempDir())
				cfg.getErrs["link.dial_timeout"] = errors.New("config read failed")
				return cfg
			},
		},
		{
			name: "non-positive",
			cfg: func(t *testing.T) *fakeConfig {
				cfg := newFakeConfig(t.TempDir())
				cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: 0})
				return cfg
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			timers := recordPairWaitTimers(t)
			e := &Embedded{
				cfg:         tt.cfg(t),
				pairPending: true,
				pairDone:    make(chan struct{}),
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			e.WaitPairOutcome(ctx)
			if got := e.linkDialTimeout(); got != 5*time.Second {
				t.Errorf("linkDialTimeout = %s, want 5s", got)
			}
			if got := timers.snapshot(); len(got) != 1 || got[0] != 5*time.Second {
				t.Errorf("WaitPairOutcome timer durations = %v, want [5s]", got)
			}
		})
	}
}

// TestHeadlessPairWaitStopEndsWait checks that Stop ends a held attempt and
// releases every waiter.
func TestHeadlessPairWaitStopEndsWait(t *testing.T) {
	const address = "192.0.2.10:17443"
	cfg := newFakeConfig(t.TempDir())
	cfg.setValue("link.dial_timeout", config.Value{Kind: config.KindDuration, Duration: 10 * time.Second})
	p, entered, _ := heldConnect()
	e := startHeldHeadlessTestBroker(t, cfg, p, entered, address, "K")

	done := make([]chan struct{}, 3)
	for i := range done {
		done[i] = make(chan struct{})
		go func(ch chan struct{}) {
			e.WaitPairOutcome(context.Background())
			close(ch)
		}(done[i])
	}
	time.Sleep(30 * time.Millisecond)
	e.Stop()
	for i, ch := range done {
		select {
		case <-ch:
		case <-time.After(embeddedWait):
			t.Fatalf("waiter %d did not return after Stop", i)
		}
	}
	if text, pending := e.PairPending(); pending || text != "" {
		t.Errorf("PairPending after Stop = (%q, %v), want (\"\", false)", text, pending)
	}
	if notice, ok := e.PairNotice(); ok || notice != "" {
		t.Errorf("PairNotice after Stop = (%q, %v), want (\"\", false)", notice, ok)
	}
}

// TestHeadlessPairSetPairNoticeEndsPendingInOneHold checks that setPairNotice
// ends the in-progress state and publishes the notice together, closing the
// wait channel.
func TestHeadlessPairSetPairNoticeEndsPendingInOneHold(t *testing.T) {
	done := make(chan struct{})
	e := &Embedded{
		pairPending:     true,
		pairPendingText: "peers: pairing in progress",
		pairDone:        done,
	}
	e.setPairNotice("peers: paired with hostA")
	if text, pending := e.PairPending(); pending || text != "" {
		t.Errorf("PairPending after setPairNotice = (%q, %v), want (\"\", false)", text, pending)
	}
	if notice, ok := e.PairNotice(); !ok || notice != "peers: paired with hostA" {
		t.Errorf("PairNotice after setPairNotice = (%q, %v), want the notice", notice, ok)
	}
	select {
	case <-done:
	default:
		t.Error("pairDone was not closed by setPairNotice")
	}
}

// TestHeadlessPairNoticePendingConcurrentReads checks that concurrent readers of
// PairNotice and PairPending never see an attempt that ends with a notice as
// neither pending nor having one.
func TestHeadlessPairNoticePendingConcurrentReads(t *testing.T) {
	const address = "192.0.2.10:17443"
	p, entered, release := heldConnect()
	cfg := newFakeConfig(t.TempDir())
	e := startHeldHeadlessTestBroker(t, cfg, p, entered, address, "K")
	if _, pending := e.PairPending(); !pending {
		t.Fatal("PairPending = false while Connect is held")
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if text, pending := e.PairPending(); !pending {
					if text != "" {
						t.Errorf("PairPending = (%q, false), want empty text", text)
					}
					if notice, ok := e.PairNotice(); !ok || notice == "" {
						t.Errorf("PairPending is false while PairNotice = (%q, %v)", notice, ok)
					}
				} else if text == "" {
					t.Errorf("PairPending reported pending with empty text")
				}
				if notice, ok := e.PairNotice(); ok {
					if notice == "" {
						t.Errorf("PairNotice reported ok with empty text")
					}
					if _, pending := e.PairPending(); pending {
						t.Errorf("PairNotice reported ok while PairPending is still true")
					}
				}
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)
	close(release)
	_ = waitHeadlessPairNotice(t, e)
	close(stop)
	wg.Wait()
}

// TestHeadlessLinkOutcomeLineMatchesWritePairingResult checks each line against
// the literal termcmd.WritePairingResult writes, including sanitizing.
func TestHeadlessLinkOutcomeLineMatchesWritePairingResult(t *testing.T) {
	tests := []struct {
		name string
		resp *localpb.ConnectResponse
		want string
	}{
		{
			name: "established direct",
			resp: &localpb.ConnectResponse{
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:    localpb.LinkPath_LINK_PATH_DIRECT,
			},
			want: "Link established, direct.",
		},
		{
			name: "established through a relay",
			resp: &localpb.ConnectResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
				RelayAddress: "relay.example.net:17444",
			},
			want: "Link established through relay relay.example.net:17444.",
		},
		{
			name: "established through a relay on the default port",
			resp: &localpb.ConnectResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
				RelayAddress: "relay.example.net:443",
			},
			want: "Link established through relay relay.example.net.",
		},
		{
			name: "failed",
			resp: &localpb.ConnectResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
				StatusDetail: "both Brokers consider themselves the dialer for this pair; pair again to fix the roles",
			},
			want: "Link failed: both Brokers consider themselves the dialer for this pair; pair again to fix the roles.",
		},
		{
			name: "failed without a detail",
			resp: &localpb.ConnectResponse{
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
			},
			want: "Link failed.",
		},
		{
			name: "not established yet",
			resp: &localpb.ConnectResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
				StatusDetail: "relay relay.example.net:17444 cannot join the connection at this time",
			},
			want: "Link not established yet: relay relay.example.net:17444 cannot join the connection at this time; this Broker keeps trying, and peers broker list shows when it is up.",
		},
		{
			name: "not established yet without a detail",
			resp: &localpb.ConnectResponse{
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
			},
			want: "Link not established yet; this Broker keeps trying, and peers broker list shows when it is up.",
		},
		{
			name: "unspecified",
			resp: &localpb.ConnectResponse{},
			want: "",
		},
		{
			name: "control character in the relay address",
			resp: &localpb.ConnectResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
				RelayAddress: "relay\x01.example:17444",
			},
			want: `Link established through relay relay\x01.example:17444.`,
		},
		{
			name: "control character in the detail",
			resp: &localpb.ConnectResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
				StatusDetail: "reason\x02",
			},
			want: `Link failed: reason\x02.`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := headlessLinkOutcomeLine(tt.resp); got != tt.want {
				t.Errorf("headlessLinkOutcomeLine = %q, want %q", got, tt.want)
			}
		})
	}
}
