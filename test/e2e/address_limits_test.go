//go:build e2e

package e2e

import (
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/test/e2e/fakepeer/fakerec"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	limStaticKeyOne = "e2e-address-limits-key-one"
	limStaticKeyTwo = "e2e-address-limits-key-two"
	limRefusedText  = "the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted"
	limListDetail   = "advertised address list exceeds 8 direct or 4 relay items"
	limCardDetail   = "card advertised address list exceeds 8 direct or 4 relay items"
)

// limNode starts a local Broker whose periodic directory reconciliation is far
// beyond any test, so only a record list a peer sends makes it fetch.
func limNode(t *testing.T, name string) *discNode {
	t.Helper()
	return discNewNodeEnv(t, name, "directory:\n  reconcile_interval: 1h", false, nil)
}

func limConnect(t *testing.T, d *discNode, address, key string) mcpserver.ConnectBrokerOut {
	t.Helper()
	op := discOperator(t, d)
	defer op.End(t)
	r := discCallOK(t, op, "connect_broker", map[string]any{"address": address, "key": key}, harness.EventTimeout)
	out, err := harness.Decode[mcpserver.ConnectBrokerOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding connect_broker on %s: %v", d.name, err)
	}
	return out
}

func limDocDirect(n, first int) []fakePeerWireAddress {
	out := make([]fakePeerWireAddress, n)
	for i := range out {
		out[i] = fakePeerWireAddress{Kind: "direct", Addr: fmt.Sprintf("198.51.100.%d:17443", first+i)}
	}
	return out
}

// limDocRelay builds n distinct, valid relay addresses at relays that need not
// exist.
func limDocRelay(n, first int) []fakePeerWireAddress {
	out := make([]fakePeerWireAddress, n)
	for i := range out {
		out[i] = fakePeerWireAddress{
			Kind: "relay",
			Addr: relayaddr.Format(fmt.Sprintf("relay%d.example:17444", first+i), strings.Repeat("0", relayaddr.IDLength)),
		}
	}
	return out
}

func limDirectAddrs(n int, address string) []fakePeerWireAddress {
	out := make([]fakePeerWireAddress, n)
	for i := range out {
		out[i] = fakePeerWireAddress{Kind: "direct", Addr: address}
	}
	return out
}

// limRelayAddr spells the relay address of the publisher derived from seed at
// hostport, in canonical form.
func limRelayAddr(t *testing.T, seed, hostport string) string {
	t.Helper()
	id, err := relayaddr.ID(hostport, fakerec.PublisherOf(seed))
	if err != nil {
		t.Fatalf("deriving the rendezvous id at %s for %q: %v", hostport, seed, err)
	}
	return relayaddr.Format(hostport, id)
}

func limCard(t *testing.T, seed, alias string, addresses []fakerec.Addr, version uint64) *directorypb.Record {
	t.Helper()
	rec, err := fakerec.Build(fakerec.Spec{
		Seed:      seed,
		Kind:      "card",
		Alias:     alias,
		Addresses: addresses,
		Version:   version,
		ExpiresIn: 168 * time.Hour,
	}, time.Now())
	if err != nil {
		t.Fatalf("building the card %q: %v", seed, err)
	}
	return rec
}

func limFingerprintHex(fp pairing.Fingerprint) string {
	return hex.EncodeToString(fp[:])
}

func limHasAddress(info *localpb.BrokerInfo, address string) bool {
	for _, a := range info.GetAdvertisedAddresses() {
		if a.GetAddr() == address {
			return true
		}
	}
	return false
}

// limWait polls cond until it reports success or bound elapses.
func limWait(t *testing.T, bound time.Duration, what string, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(bound)
	var state string
	for {
		ok, s := cond()
		if ok {
			return
		}
		state = s
		if !time.Now().Before(deadline) {
			t.Fatalf("%s did not happen within %s: %s", what, bound, state)
		}
		time.Sleep(harness.PollInterval)
	}
}

// limHold polls cond for window and fails as soon as it reports failure.
func limHold(t *testing.T, window time.Duration, what string, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(window)
	for {
		if ok, state := cond(); !ok {
			t.Fatalf("%s: %s", what, state)
		}
		if !time.Now().Before(deadline) {
			return
		}
		time.Sleep(harness.PollInterval)
	}
}

func limWaitBroker(t *testing.T, d *discNode, fpHex string, bound time.Duration, check func(*localpb.BrokerInfo) string) *localpb.BrokerInfo {
	t.Helper()
	var found *localpb.BrokerInfo
	limWait(t, bound, fmt.Sprintf("%s lists broker %s", d.name, fpHex), func() (bool, string) {
		brokers, state := discList(t, d)
		if state != "" {
			return false, state
		}
		b, ok := discFindFingerprint(brokers, fpHex)
		if !ok {
			return false, "the broker is not listed"
		}
		if check != nil {
			if msg := check(b); msg != "" {
				return false, msg
			}
		}
		found = b
		return true, ""
	})
	return found
}

func limHoldAbsent(t *testing.T, d *discNode, window time.Duration, what string, fingerprints ...string) {
	t.Helper()
	limHold(t, window, what, func() (bool, string) {
		brokers, state := discList(t, d)
		if state != "" {
			return false, state
		}
		for _, broker := range brokers {
			for _, fp := range fingerprints {
				if hex.EncodeToString(broker.GetFingerprint()) == fp {
					return false, "fingerprint " + fp + " is listed"
				}
			}
		}
		return true, ""
	})
}

func limAudit(t *testing.T, d *discNode, since time.Time) []*localpb.AuditEvent {
	t.Helper()
	events, detail := d.Oracle().Audit(t, since, 0)
	if detail != nil {
		t.Fatalf("reading the audit log of %s: %s", d.name, detail.GetMessage())
	}
	return events
}

func limOfKind(events []*localpb.AuditEvent, kind localpb.AuditEventKind) []*localpb.AuditEvent {
	out := make([]*localpb.AuditEvent, 0, len(events))
	for _, event := range events {
		if event.GetEvent() == kind {
			out = append(out, event)
		}
	}
	return out
}

func limEventOf(events []*localpb.AuditEvent, fingerprint string) *localpb.AuditEvent {
	for _, event := range events {
		if hex.EncodeToString(event.GetPeer().GetFingerprint()) == fingerprint {
			return event
		}
	}
	return nil
}

// limWaitInvalidCards waits until the Broker's merged card_invalid record for
// publisher has counted cardsSoFar cards. The record carries no count while
// only one card has arrived and the number once several have merged.
func limWaitInvalidCards(t *testing.T, d *discNode, publisher string, cardsSoFar int) {
	t.Helper()
	want := uint64(0)
	if cardsSoFar > 1 {
		want = uint64(cardsSoFar)
	}
	limWait(t, harness.EventTimeout, fmt.Sprintf("%s counts %d invalid cards of %s", d.name, cardsSoFar, publisher), func() (bool, string) {
		event := limEventOf(limOfKind(limAudit(t, d, time.Time{}), localpb.AuditEventKind_AUDIT_EVENT_KIND_CARD_INVALID), publisher)
		if event == nil {
			return false, "no record names the publisher"
		}
		if event.GetCount() != want {
			return false, fmt.Sprintf("the record counts %d cards, want %d", event.GetCount(), want)
		}
		return true, ""
	})
}

// limForwarder proxies every accepted loopback connection to target. Closing
// its listener only stops new connections, so a link it carries stays up while
// the address it listens on stops answering later dials.
type limForwarder struct {
	target string
	ln     net.Listener

	mu       sync.Mutex
	closed   bool
	conns    []net.Conn
	accepted int
	wg       sync.WaitGroup
}

func limStartForwarder(t *testing.T, target string) *limForwarder {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("starting a forwarder to %s: %v", target, err)
	}
	f := &limForwarder{target: target, ln: ln}
	f.wg.Add(1)
	go f.accept()
	t.Cleanup(f.Close)
	return f
}

func (f *limForwarder) Addr() string { return f.ln.Addr().String() }

func (f *limForwarder) StopListening() { _ = f.ln.Close() }

func (f *limForwarder) Accepted() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.accepted
}

func (f *limForwarder) accept() {
	defer f.wg.Done()
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return
		}
		go f.serve(conn)
	}
}

func (f *limForwarder) serve(down net.Conn) {
	up, err := net.Dial("tcp", f.target)
	if err != nil {
		_ = down.Close()
		return
	}
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		_ = down.Close()
		_ = up.Close()
		return
	}
	f.conns = append(f.conns, down, up)
	f.accepted++
	f.mu.Unlock()

	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(up, down); done <- struct{}{} }()
	go func() { _, _ = io.Copy(down, up); done <- struct{}{} }()
	<-done
	_ = down.Close()
	_ = up.Close()
	<-done
}

func (f *limForwarder) Close() {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return
	}
	f.closed = true
	conns := append([]net.Conn(nil), f.conns...)
	f.mu.Unlock()
	_ = f.ln.Close()
	for _, conn := range conns {
		_ = conn.Close()
	}
	f.wg.Wait()
}

// limCounter accepts loopback connections and counts them, closing each at
// once; a Broker must never dial it.
type limCounter struct {
	ln net.Listener

	mu    sync.Mutex
	dials int
}

func limStartCounter(t *testing.T) *limCounter {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("starting the counting listener: %v", err)
	}
	c := &limCounter{ln: ln}
	t.Cleanup(func() { _ = ln.Close() })
	go c.accept()
	return c
}

func (c *limCounter) Addr() string { return c.ln.Addr().String() }

func (c *limCounter) DialCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dials
}

func (c *limCounter) accept() {
	for {
		conn, err := c.ln.Accept()
		if err != nil {
			return
		}
		c.mu.Lock()
		c.dials++
		c.mu.Unlock()
		_ = conn.Close()
	}
}

// TestREQBrokerPairing048_OverLimitListRefusedWhole checks that an acceptor's
// advertised address list over the direct cap is refused whole in the link
// handshake and on an established link, the link survives, and a later card
// crosses it while the refused addresses are never dialed.
func TestREQBrokerPairing048_OverLimitListRefusedWhole(t *testing.T) {
	t.Parallel()

	b := limNode(t, "limits-b")
	a := startFakePeerWithKey(t, limStaticKeyOne)
	aAddr := a.Listen(t)
	// The pairing route is a forwarder the test closes later, so the address B
	// paired with stops answering while the connection it carries stays up.
	pairingRoute := limStartForwarder(t, aAddr)

	a.SetAdvertised(t, limDocDirect(9, 10), 0)
	out := limConnect(t, b, pairingRoute.Addr(), limStaticKeyOne)
	fpA := out.Fingerprint
	peerB := a.WaitLinked(t, harness.EventTimeout)

	limWaitBroker(t, b, fpA, harness.EventTimeout, func(info *localpb.BrokerInfo) string {
		if info.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return fmt.Sprintf("status is %v, want CONNECTED", info.GetStatus())
		}
		if addrs := info.GetAdvertisedAddresses(); len(addrs) != 0 {
			return fmt.Sprintf("advertised addresses are %v, want none", addrs)
		}
		if !strings.Contains(info.GetStatusDetail(), limRefusedText) {
			return fmt.Sprintf("status_detail is %q, want the refused-list text", info.GetStatusDetail())
		}
		return ""
	})
	limWaitBrokerListDetail(t, b, fpA, limRefusedText)

	reconnect := limStartForwarder(t, aAddr)
	counter := limStartCounter(t)
	unreachable := b.FreeAddr(t)

	a.SetAdvertised(t, []fakePeerWireAddress{
		{Kind: "direct", Addr: reconnect.Addr()},
		{Kind: "direct", Addr: unreachable},
	}, 1)
	limWaitBroker(t, b, fpA, harness.EventTimeout, func(info *localpb.BrokerInfo) string {
		if addrs := info.GetAdvertisedAddresses(); len(addrs) != 2 {
			return fmt.Sprintf("advertised addresses are %v, want the 2 adopted items", addrs)
		}
		if !limHasAddress(info, reconnect.Addr()) || !limHasAddress(info, unreachable) {
			return fmt.Sprintf("advertised addresses are %v, want %s and %s", info.GetAdvertisedAddresses(), reconnect.Addr(), unreachable)
		}
		if strings.Contains(info.GetStatusDetail(), limRefusedText) {
			return "the refused-list text did not clear after an adopted list"
		}
		return ""
	})

	pairingRoute.StopListening()
	beforeRefusal := time.Now()
	a.SetAdvertised(t, limDirectAddrs(9, counter.Addr()), 1)
	limWaitBroker(t, b, fpA, harness.EventTimeout, func(info *localpb.BrokerInfo) string {
		if addrs := info.GetAdvertisedAddresses(); len(addrs) != 2 {
			return fmt.Sprintf("advertised addresses are %v, want the earlier 2 items", addrs)
		}
		if !limHasAddress(info, reconnect.Addr()) || !limHasAddress(info, unreachable) {
			return fmt.Sprintf("advertised addresses are %v, want the earlier 2 items", info.GetAdvertisedAddresses())
		}
		if !strings.Contains(info.GetStatusDetail(), limRefusedText) {
			return "status_detail does not state the refused list"
		}
		if info.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return fmt.Sprintf("status is %v, want CONNECTED while the list was refused", info.GetStatus())
		}
		return ""
	})
	limWaitBrokerListDetail(t, b, fpA, limRefusedText)
	for _, event := range limAudit(t, b, beforeRefusal) {
		if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_LINK_DOWN &&
			hex.EncodeToString(event.GetPeer().GetFingerprint()) == fpA {
			t.Fatal("B logged a link_down for A after refusing an update on the established link")
		}
	}

	const cardSeed = "limits-link-card"
	a.Records(t, limCard(t, cardSeed, "link-card", []fakerec.Addr{{Kind: "direct", Addr: "198.51.100.77:17443"}}, 1))
	fpCard := limFingerprintHex(fakerec.PublisherOf(cardSeed))
	limWaitBroker(t, b, fpCard, harness.EventTimeout, func(info *localpb.BrokerInfo) string {
		if info.GetIsPeer() {
			return "the card is listed as a peer"
		}
		return ""
	})

	// The audit read above covers the instant after the refusal. Read it again
	// after a frame crossed the link, and check that the adopted forwarder was
	// never dialed before the test cuts the link: a link_down would have made B
	// reconnect through it.
	for _, event := range limAudit(t, b, beforeRefusal) {
		if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_LINK_DOWN &&
			hex.EncodeToString(event.GetPeer().GetFingerprint()) == fpA {
			t.Fatal("B logged a link_down for A after the card crossed the refused link")
		}
	}
	if got := reconnect.Accepted(); got != 0 {
		t.Fatalf("B re-established the link through the adopted list %d times before the link was cut", got)
	}

	// REQ-broker-pairing-049: the refused update left the link able to carry a
	// message. Read the audit and the forwarder once more after the message, so
	// a link that broke and re-established around it cannot pass this.
	limCarryMessageAcross(t, b, a, "limits-link-topic", "link-card", "message after the refused update")
	for _, event := range limAudit(t, b, beforeRefusal) {
		if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_LINK_DOWN &&
			hex.EncodeToString(event.GetPeer().GetFingerprint()) == fpA {
			t.Fatal("B logged a link_down for A after the message crossed the refused link")
		}
	}
	if got := reconnect.Accepted(); got != 0 {
		t.Fatalf("B re-established the link through the adopted list %d times after the message crossed the refused link", got)
	}

	a.DropLink(t, peerB)
	limWait(t, harness.EventTimeout, "B reconnects to A through the adopted list", func() (bool, string) {
		if reconnect.Accepted() == 0 {
			return false, "B has not dialed the forwarder in the adopted list"
		}
		brokers, state := discList(t, b)
		if state != "" {
			return false, state
		}
		info, ok := discFindFingerprint(brokers, fpA)
		if !ok {
			return false, "the broker is not listed"
		}
		if info.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return false, fmt.Sprintf("status is %v, want CONNECTED after reconnecting", info.GetStatus())
		}
		return true, ""
	})
	if got := counter.DialCount(); got != 0 {
		t.Fatalf("B dialed the refused list's listener %d times", got)
	}

	// The relay cap is exercised beside the direct cases: 5 relay items are
	// refused whole in the handshake and on an established link, and nothing
	// dials them.
	t.Run("relay items over the relay cap", func(t *testing.T) {
		rb := limNode(t, "relay-limits-b")
		ra := startFakePeerWithKey(t, limStaticKeyTwo)
		raAddr := ra.Listen(t)

		ra.SetAdvertised(t, limDocRelay(5, 100), 0)
		out := limConnect(t, rb, raAddr, limStaticKeyTwo)
		fpRelay := out.Fingerprint
		ra.WaitLinked(t, harness.EventTimeout)

		limWaitBroker(t, rb, fpRelay, harness.EventTimeout, func(info *localpb.BrokerInfo) string {
			if info.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return fmt.Sprintf("status is %v, want CONNECTED", info.GetStatus())
			}
			if addrs := info.GetAdvertisedAddresses(); len(addrs) != 0 {
				return fmt.Sprintf("advertised addresses are %v, want none", addrs)
			}
			if !strings.Contains(info.GetStatusDetail(), limRefusedText) {
				return fmt.Sprintf("status_detail is %q, want the refused-list text", info.GetStatusDetail())
			}
			return ""
		})

		adopted := []fakePeerWireAddress{
			{Kind: "direct", Addr: "198.51.100.200:17443"},
			{Kind: "direct", Addr: "198.51.100.201:17443"},
		}
		ra.SetAdvertised(t, adopted, 1)
		limWaitBroker(t, rb, fpRelay, harness.EventTimeout, func(info *localpb.BrokerInfo) string {
			if addrs := info.GetAdvertisedAddresses(); len(addrs) != 2 {
				return fmt.Sprintf("advertised addresses are %v, want the 2 adopted items", addrs)
			}
			if strings.Contains(info.GetStatusDetail(), limRefusedText) {
				return "the refused-list text did not clear after an adopted list"
			}
			return ""
		})

		beforeRefusal := time.Now()
		ra.SetAdvertised(t, limDocRelay(5, 100), 1)
		limWaitBroker(t, rb, fpRelay, harness.EventTimeout, func(info *localpb.BrokerInfo) string {
			if addrs := info.GetAdvertisedAddresses(); len(addrs) != 2 {
				return fmt.Sprintf("advertised addresses are %v, want the earlier 2 items", addrs)
			}
			if !limHasAddress(info, adopted[0].Addr) || !limHasAddress(info, adopted[1].Addr) {
				return fmt.Sprintf("advertised addresses are %v, want the earlier 2 items", info.GetAdvertisedAddresses())
			}
			if !strings.Contains(info.GetStatusDetail(), limRefusedText) {
				return "status_detail does not state the refused list"
			}
			if info.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return fmt.Sprintf("status is %v, want CONNECTED while the list was refused", info.GetStatus())
			}
			return ""
		})
		limWaitBrokerListDetail(t, rb, fpRelay, limRefusedText)
		for _, event := range limAudit(t, rb, beforeRefusal) {
			if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_LINK_DOWN &&
				hex.EncodeToString(event.GetPeer().GetFingerprint()) == fpRelay {
				t.Fatal("B logged a link_down for A after refusing a relay-item update on the established link")
			}
		}

		const relayCardSeed = "relay-limits-link-card"
		ra.Records(t, limCard(t, relayCardSeed, "relay-link-card", []fakerec.Addr{{Kind: "direct", Addr: "198.51.100.210:17443"}}, 1))
		fpCard := limFingerprintHex(fakerec.PublisherOf(relayCardSeed))
		limWaitBroker(t, rb, fpCard, harness.EventTimeout, func(info *localpb.BrokerInfo) string {
			if info.GetIsPeer() {
				return "the card is listed as a peer"
			}
			return ""
		})

		// REQ-broker-pairing-049: the refused update left the link able to carry
		// a message. Read the audit once more after the message, so a link that
		// broke and re-established around it cannot pass this.
		limCarryMessageAcross(t, rb, ra, "relay-limits-link-topic", "relay-link-card", "message after the refused relay-item update")
		for _, event := range limAudit(t, rb, beforeRefusal) {
			if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_LINK_DOWN &&
				hex.EncodeToString(event.GetPeer().GetFingerprint()) == fpRelay {
				t.Fatal("B logged a link_down for A after the message crossed the refused relay-item link")
			}
		}
	})
}

// limCarryMessageAcross checks that the link still carries a message after the
// refused update: the fake peer publishes a member in topic, the Broker's agent
// joins that topic and sees the member, and a message to the member arrives at
// the fake peer with its text and target intact.
func limCarryMessageAcross(t *testing.T, b *discNode, f *fakePeer, topic, member, text string) {
	t.Helper()
	sender := discAgent(t, b, "limits-message-sender", t.TempDir())
	defer sender.End(t)
	harness.WaitConnected(t, sender, harness.EventTimeout)
	secJoin(t, sender, topic)
	digests := f.SendTopicDigests(t, topic)
	if len(digests.Sent) != 1 {
		t.Fatalf("the fake peer sent %d digests, want 1", len(digests.Sent))
	}
	// A Roster carries the sending side's own digest, the receiving Broker's
	// recv value, so it is the Sent entry rather than the Want one.
	f.SendRoster(t, digests.Sent[0], fakePeerWireMember{Name: member, Ref: "abcdef", Status: "idle"})
	var addr string
	harness.EventuallyPoll(t, harness.EventTimeout, "the peer's member is visible to the sender", func(deadline time.Time) (bool, string) {
		out, state := secListAgentsPoll(t, deadline, sender)
		if state != "" {
			return false, state
		}
		entry, ok := secFindAgent(out, member)
		if !ok {
			addrs := make([]string, 0, len(out.Agents))
			for _, a := range out.Agents {
				addrs = append(addrs, a.Address)
			}
			return false, member + " is not visible; agents: " + strings.Join(addrs, ", ")
		}
		addr = entry.UniqueAddress
		return true, ""
	})
	sender.CallUntilOK(t, harness.EventTimeout, "send_message", map[string]any{"to": addr, "message": text})
	delivered := f.WaitDelivered(t, harness.EventTimeout)
	if delivered.Message != text {
		t.Fatalf("the fake peer received %q, want %q", delivered.Message, text)
	}
	if delivered.Target != member {
		t.Fatalf("the fake peer received a message for %q, want %q", delivered.Target, member)
	}
}

// limWaitBrokerListDetail waits until peers broker list shows the peer whose
// FINGERPRINT is fpHex with want in its DETAIL cell, the text list_brokers
// carries in status_detail.
func limWaitBrokerListDetail(t *testing.T, d *discNode, fpHex, want string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "peers broker list states "+want, func() (bool, string) {
		header, rows := sdBrokerList(t, d)
		fpAt := sdColumnIndex(header, "FINGERPRINT")
		detailAt := sdColumnIndex(header, "DETAIL")
		if fpAt < 0 || detailAt < 0 {
			return false, fmt.Sprintf("the table has no FINGERPRINT or DETAIL column: %v", header)
		}
		for _, row := range rows {
			if row[fpAt] != fpHex {
				continue
			}
			return strings.Contains(row[detailAt], want), "DETAIL is " + row[detailAt]
		}
		return false, "the peer is not listed"
	})
}

// TestREQBrokerPairing050_RefusedListsMergeByPeer checks that the refusals of
// one peer's over-limit address lists merge into one audit record with a count,
// and that a second peer's single refusal gets its own record.
func TestREQBrokerPairing050_RefusedListsMergeByPeer(t *testing.T) {
	t.Parallel()

	b := limNode(t, "merge-b")

	a1 := startFakePeerWithKey(t, limStaticKeyOne)
	a1Addr := a1.Listen(t)
	out1 := limConnect(t, b, a1Addr, limStaticKeyOne)
	a1.WaitLinked(t, harness.EventTimeout)
	fpA1 := out1.Fingerprint

	nine := limDocDirect(9, 20)
	for i := 0; i < 100; i++ {
		a1.SetAdvertised(t, nine, 1)
	}
	limWait(t, harness.EventTimeout, "B merges A1's 100 refusals into one record", func() (bool, string) {
		records := limOfKind(limAudit(t, b, time.Time{}), localpb.AuditEventKind_AUDIT_EVENT_KIND_ADDRESS_LIST_REFUSED)
		if len(records) != 1 {
			return false, fmt.Sprintf("%d address_list_refused records", len(records))
		}
		event := limEventOf(records, fpA1)
		if event == nil {
			return false, "no record names A1"
		}
		if event.GetCount() != 100 {
			return false, fmt.Sprintf("the record counts %d refusals, want 100", event.GetCount())
		}
		if event.GetDetail() != limListDetail {
			return false, fmt.Sprintf("detail is %q, want %q", event.GetDetail(), limListDetail)
		}
		return true, ""
	})

	a2 := startFakePeerWithKey(t, limStaticKeyTwo)
	a2Addr := a2.Listen(t)
	a2.SetAdvertised(t, limDocDirect(9, 30), 0)
	out2 := limConnect(t, b, a2Addr, limStaticKeyTwo)
	fpA2 := out2.Fingerprint

	limWait(t, harness.EventTimeout, "B records A2's single refusal separately", func() (bool, string) {
		records := limOfKind(limAudit(t, b, time.Time{}), localpb.AuditEventKind_AUDIT_EVENT_KIND_ADDRESS_LIST_REFUSED)
		if len(records) != 2 {
			return false, fmt.Sprintf("%d address_list_refused records, want 2", len(records))
		}
		event := limEventOf(records, fpA2)
		if event == nil {
			return false, "no record names A2"
		}
		if event.GetCount() != 0 {
			return false, fmt.Sprintf("the single refusal counts %d, want no count", event.GetCount())
		}
		if event.GetDetail() != limListDetail {
			return false, fmt.Sprintf("detail is %q, want %q", event.GetDetail(), limListDetail)
		}
		return true, ""
	})
}

// TestREQBrokerDiscovery027_OverLimitCardInvalid checks that a card over the
// direct cap or the relay cap is neither stored nor forwarded nor listed on
// either Broker, while an in-cap card with direct and relay items reaches both.
func TestREQBrokerDiscovery027_OverLimitCardInvalid(t *testing.T) {
	t.Parallel()

	b := limNode(t, "card-limits-b")
	c := discNewNode(t, "card-limits-c", "", false)
	discPair(t, b, c)

	a := startFakePeer(t)
	a.Pair(t, b.addr, hostilePairKey(t, b))
	a.WaitLinked(t, harness.EventTimeout)

	const (
		p1Seed = "limits-card-over"
		p2Seed = "limits-card-relay"
		p3Seed = "limits-card-five-relays"
	)

	p1Addrs := make([]fakerec.Addr, 0, 9)
	for i := 0; i < 9; i++ {
		p1Addrs = append(p1Addrs, fakerec.Addr{Kind: "direct", Addr: fmt.Sprintf("198.51.100.%d:17443", 40+i)})
	}
	p2Addrs := make([]fakerec.Addr, 0, 12)
	for i := 0; i < 8; i++ {
		p2Addrs = append(p2Addrs, fakerec.Addr{Kind: "direct", Addr: fmt.Sprintf("198.51.100.%d:17443", 60+i)})
	}
	for i := 0; i < 4; i++ {
		p2Addrs = append(p2Addrs, fakerec.Addr{Kind: "relay", Addr: limRelayAddr(t, p2Seed, fmt.Sprintf("relay%d.example:17443", i))})
	}
	p3Addrs := make([]fakerec.Addr, 0, 5)
	for i := 0; i < 5; i++ {
		p3Addrs = append(p3Addrs, fakerec.Addr{Kind: "relay", Addr: limRelayAddr(t, p3Seed, fmt.Sprintf("relay%d.example:17443", 10+i))})
	}

	a.Records(t,
		limCard(t, p1Seed, "card-over", p1Addrs, 1),
		limCard(t, p2Seed, "card-relay", p2Addrs, 1),
		limCard(t, p3Seed, "card-five-relays", p3Addrs, 1),
	)

	fpP2 := limFingerprintHex(fakerec.PublisherOf(p2Seed))
	for _, node := range []*discNode{b, c} {
		limWaitBroker(t, node, fpP2, harness.EventTimeout, func(info *localpb.BrokerInfo) string {
			if info.GetIsPeer() {
				return "the card is listed as a peer"
			}
			addrs := info.GetAdvertisedAddresses()
			if len(addrs) != len(p2Addrs) {
				return fmt.Sprintf("advertised addresses are %v, want the card's 12 items", addrs)
			}
			for i, a := range addrs {
				if a.GetKind() != p2Addrs[i].Kind || a.GetAddr() != p2Addrs[i].Addr {
					return fmt.Sprintf("address %d is %s %q, want %s %q", i, a.GetKind(), a.GetAddr(), p2Addrs[i].Kind, p2Addrs[i].Addr)
				}
			}
			return ""
		})
	}

	fpP1 := limFingerprintHex(fakerec.PublisherOf(p1Seed))
	fpP3 := limFingerprintHex(fakerec.PublisherOf(p3Seed))
	for _, node := range []*discNode{b, c} {
		limHoldAbsent(t, node, discQuietBound(1), node.name+" keeps the over-cap cards unlisted", fpP1, fpP3)
	}

	limWait(t, harness.EventTimeout, "B audits the five-relay card as invalid", func() (bool, string) {
		event := limEventOf(limOfKind(limAudit(t, b, time.Time{}), localpb.AuditEventKind_AUDIT_EVENT_KIND_CARD_INVALID), fpP3)
		if event == nil {
			return false, "no card_invalid record names the five-relay publisher"
		}
		if event.GetDetail() != limCardDetail {
			return false, fmt.Sprintf("detail is %q, want %q", event.GetDetail(), limCardDetail)
		}
		return true, ""
	})
}

// TestREQBrokerDiscovery029_InvalidCardsMergeByPublisher checks that 100 invalid
// cards of one publisher merge into one audit record naming the publisher, and
// that another publisher's single invalid card gets its own record.
func TestREQBrokerDiscovery029_InvalidCardsMergeByPublisher(t *testing.T) {
	t.Parallel()

	b := limNode(t, "card-merge-b")
	a := startFakePeer(t)
	a.Pair(t, b.addr, hostilePairKey(t, b))
	a.WaitLinked(t, harness.EventTimeout)
	a.SetAnswerOnce(true)

	const pSeed = "limits-card-merged"
	pAddrs := make([]fakerec.Addr, 0, 9)
	for i := 0; i < 9; i++ {
		pAddrs = append(pAddrs, fakerec.Addr{Kind: "direct", Addr: fmt.Sprintf("198.51.100.%d:17443", 80+i)})
	}
	fpP := limFingerprintHex(fakerec.PublisherOf(pSeed))
	for version := uint64(1); version <= 100; version++ {
		a.Records(t, limCard(t, pSeed, "card-merged", pAddrs, version))
		served := a.WaitServed(t, fpP, harness.EventTimeout)
		if served.Version != version {
			t.Fatalf("A served version %d, want %d", served.Version, version)
		}
		// A serve event is emitted before the answer reaches B. A higher version
		// announced while that identifier's fetch is still in flight is not
		// queued again, and this test turns off the periodic reconciliation that
		// would pick it up, so wait for B to count the served card before
		// publishing the next version.
		limWaitInvalidCards(t, b, fpP, int(version))
	}
	if got := a.ServedCount(t, fpP); got != 100 {
		t.Fatalf("A served %d versions of the invalid card, want 100", got)
	}

	limWait(t, harness.EventTimeout, "B merges the 100 invalid cards of P", func() (bool, string) {
		records := limOfKind(limAudit(t, b, time.Time{}), localpb.AuditEventKind_AUDIT_EVENT_KIND_CARD_INVALID)
		if len(records) != 1 {
			return false, fmt.Sprintf("%d card_invalid records", len(records))
		}
		event := limEventOf(records, fpP)
		if event == nil {
			return false, "no record names P"
		}
		if event.GetCount() != 100 {
			return false, fmt.Sprintf("the record counts %d cards, want 100", event.GetCount())
		}
		if event.GetDetail() != limCardDetail {
			return false, fmt.Sprintf("detail is %q, want %q", event.GetDetail(), limCardDetail)
		}
		return true, ""
	})

	const qSeed = "limits-card-single"
	qAddrs := make([]fakerec.Addr, 0, 9)
	for i := 0; i < 9; i++ {
		qAddrs = append(qAddrs, fakerec.Addr{Kind: "direct", Addr: fmt.Sprintf("198.51.100.%d:17443", 90+i)})
	}
	fpQ := limFingerprintHex(fakerec.PublisherOf(qSeed))
	a.Records(t, limCard(t, qSeed, "card-single", qAddrs, 1))
	a.WaitServed(t, fpQ, harness.EventTimeout)

	limWait(t, harness.EventTimeout, "B records Q's single invalid card separately", func() (bool, string) {
		records := limOfKind(limAudit(t, b, time.Time{}), localpb.AuditEventKind_AUDIT_EVENT_KIND_CARD_INVALID)
		if len(records) != 2 {
			return false, fmt.Sprintf("%d card_invalid records, want 2", len(records))
		}
		event := limEventOf(records, fpQ)
		if event == nil {
			return false, "no record names Q"
		}
		if event.GetCount() != 0 {
			return false, fmt.Sprintf("the single card counts %d, want no count", event.GetCount())
		}
		if event.GetDetail() != limCardDetail {
			return false, fmt.Sprintf("detail is %q, want %q", event.GetDetail(), limCardDetail)
		}
		return true, ""
	})
}
