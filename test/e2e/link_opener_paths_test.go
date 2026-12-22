//go:build e2e

package e2e

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// lsopWaitRunLogPath waits until host's run log holds a file_transfer_finished
// line for offerID whose path is want.
func lsopWaitRunLogPath(t *testing.T, host *harness.Node, offerID, want string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the run log gives the transfer path "+want, func() (bool, string) {
		for _, line := range fileLimitsLogLines(t, host, "file_transfer_finished") {
			id, _ := line["offer_id"].(string)
			if id != offerID {
				continue
			}
			path, _ := line["path"].(string)
			if path != want {
				t.Fatalf("the run log line for %s gives path %q, want %q: %v", offerID, path, want, line)
			}
			return true, ""
		}
		return false, "no file_transfer_finished line for " + offerID
	})
}

// lsopTransfer sends data from sender to receiver over the link, accepts it,
// waits for the receiving agent's completed transfer, and checks the file
// arrived intact. It returns the offer id.
func lsopTransfer(t *testing.T, sender, receiver *harness.Session, receiverHost *harness.Node, to, path string, data []byte) string {
	t.Helper()
	offer := fileSendSend(t, sender, to, path, "")
	if offer.Delivery != "channel" {
		t.Fatalf("the 5 MiB offer uses delivery %q, want channel", offer.Delivery)
	}
	fileSendNoticeEvent(t, receiver, "offered")
	transfer, got := fileSendReceive(t, receiver, receiverHost, offer.OfferID)
	if transfer.State != "completed" {
		t.Fatalf("the transfer state is %q, want completed", transfer.State)
	}
	if transfer.Bytes != int64(len(data)) {
		t.Fatalf("the transfer reports %d bytes, want %d", transfer.Bytes, len(data))
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("the received file holds %d bytes with different content, want %d bytes intact", len(got), len(data))
	}
	// Drain the sender's own notices for this offer, so a later transfer in
	// the other direction on the same session does not read them as the
	// receiver's offer notice.
	for _, event := range []string{"offer_sent", "accepted", "completed"} {
		fileSendNoticeEvent(t, sender, event)
	}
	return offer.OfferID
}

// lsopListBrokersWithin calls list_brokers on s with a fixed bound for the
// local call and decodes its result.
func lsopListBrokersWithin(t *testing.T, s *harness.Session, bound time.Duration) (mcpserver.ListBrokersOut, error) {
	t.Helper()
	r, err := s.PollCallWithin(t, time.Now().Add(bound), bound, "list_brokers", nil)
	if err != nil {
		return mcpserver.ListBrokersOut{}, err
	}
	if r.IsError {
		return mcpserver.ListBrokersOut{}, fmt.Errorf("%s", r.Text)
	}
	out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
	if err != nil {
		return mcpserver.ListBrokersOut{}, fmt.Errorf("decoding list_brokers: %w", err)
	}
	return out, nil
}

// TestREQRelay136 checks REQ-relay-136: a relayed link opened by the acceptor
// moves to a direct connection within one direct probe interval once direct
// dials pass, the direct connection is opened by the acceptor, and the dialer
// makes no direct attempt.
func TestREQRelay136(t *testing.T) {
	t.Parallel()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	relay := lsdStartRelay(t, c, "hostA", "hostB")
	keyA := lsdRelayKey(t, relay, "alice")
	keyB := lsdRelayKey(t, relay, "bob")
	rsWaitKeys(t, relay, 2)

	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	configA := lsdConfig(lsdDefaultListen, "link:\n  direct_probe_interval: 1m\n")
	configB := lsdConfig(lsdDefaultListen, lsdTimersYAML(lsdGrace, lsdRedialFor))
	relaysA := harness.RelayEntriesYAML(relay.Entry("r", keyA, true))
	relaysB := harness.RelayEntriesYAML(relay.Entry("r", keyB, true))
	lsdStartBroker(t, aNode, configA, relaysA)
	lsdStartBroker(t, bNode, configB, relaysB)
	opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
	defer opB.End(t)
	rsWaitState(t, opA, "r", "registered")
	rsWaitState(t, opB, "r", "registered")

	aAddr := lsdAddr(c, "hostA")
	bAddr := lsdAddr(c, "hostB")
	proxyA, proxyB := c.DialProxy(t, "hostA"), c.DialProxy(t, "hostB")
	ruleA := proxyA.AddRule(harness.DialRule{Targets: []string{bAddr}, Action: "refuse"})
	ruleB := proxyB.AddRule(harness.DialRule{Targets: []string{aAddr}, Action: "refuse"})

	// B is the dialer and A's acceptor; B initiates pairing through R, and A
	// holds B's direct address from B's list.
	key := lsdCreateKey(t, opA)
	lsdConnect(t, opB, rstRelayAddress(t, key), key.Key).MustOK(t)
	rpkWaitPath(t, harness.EventTimeout, opB, lsdAlias("hostA"), "relayed", relay.Address())
	rpkWaitPath(t, harness.EventTimeout, opA, lsdAlias("hostB"), "relayed", relay.Address())
	lsdWaitAdvertised(t, harness.EventTimeout, opA, lsdAlias("hostB"), []string{
		"direct " + bAddr,
		"relay " + rpRelayURL(t, bNode, relay.Address()),
	})

	// Stop A until B shows it stopped, then start A: the startup dial through R
	// is opened by A.
	opA.End(t)
	lsdStopBroker(t, aNode)
	lsdWaitLinkState(t, 3*time.Minute, opB, lsdAlias("hostA"), lsdStateStopped)

	restartAt := time.Now()
	lsdStartBroker(t, aNode, configA, relaysA)
	opA = lsdOperator(t, aNode)
	rpkWaitPath(t, harness.EventTimeout, opA, lsdAlias("hostB"), "relayed", relay.Address())
	rpkWaitPath(t, harness.EventTimeout, opB, lsdAlias("hostA"), "relayed", relay.Address())
	relayedConn := lsdWaitOpenLink(t, 5*time.Second, proxyA, relay.Address(), lsdRelayDataPurpose)
	if relayedConn.State != "open" {
		t.Fatalf("A's relayed connection is not open")
	}

	// Remove the refusal: within one direct probe interval both listings show
	// the link direct, the dial proxy records the direct connection as opened
	// by A, and B makes no direct attempt.
	proxyA.RemoveRule(ruleA)
	proxyB.RemoveRule(ruleB)
	removeAt := time.Now()
	// The direct probe is armed when the relayed link is installed, before
	// removeAt, so it can fire just before one interval after removeAt. Poll
	// densely, and judge each side's list_brokers call by its own start: a
	// call that starts before listDeadline is given a fixed 2-second bound
	// for the local call, so the only margin beyond the interval is that
	// call's own latency, not the product timer and not ToolPollBound. A call
	// that would start after the deadline is not made. removeAt is taken
	// after both refusal rules are removed, when the action completes, and
	// the direct dial is compared with the interval strictly below.
	const listCallBound = 2 * time.Second
	listDeadline := removeAt.Add(time.Minute)
	var lastState string
	for {
		for _, attempt := range lsdProductAttemptsSince(proxyB, aAddr, removeAt) {
			t.Fatalf("B attempted A's direct address %s after the refusal was removed: %+v", aAddr, attempt)
		}
		lastState = ""
		for _, side := range []struct {
			name string
			op   *harness.Session
			peer string
		}{{"A", opA, lsdAlias("hostB")}, {"B", opB, lsdAlias("hostA")}} {
			callAt := time.Now()
			if !callAt.Before(listDeadline) {
				lastState = side.name + ": list_brokers call started after one interval"
				break
			}
			out, err := lsopListBrokersWithin(t, side.op, listCallBound)
			if err != nil {
				lastState = side.name + ": " + err.Error()
				break
			}
			peer, ok := lsdFindBroker(out, side.peer)
			if !ok {
				lastState = side.name + " does not list " + side.peer
				break
			}
			if peer.Status != lsdStatusConnected || peer.LinkPath != "direct" {
				lastState = side.name + " shows status " + peer.Status + " path " + peer.LinkPath
				break
			}
		}
		if lastState == "" {
			break
		}
		if !time.Now().Before(listDeadline) {
			t.Fatalf("both listings did not show the link direct within one interval: %s", lastState)
		}
		time.Sleep(5 * time.Millisecond)
	}
	directConn := lsdWaitOpenLink(t, 5*time.Second, proxyA, bAddr, "")
	if directConn.At.Sub(removeAt) > time.Minute {
		t.Fatalf("A's direct connection was dialed %s after the refusal was removed, want within one interval", directConn.At.Sub(removeAt))
	}
	lsdAssertNoOpenLink(t, proxyB, aAddr, "")
	lsdAssertNoOpenLink(t, proxyA, relay.Address(), lsdRelayDataPurpose)
	lsdAssertNoOpenLink(t, proxyB, relay.Address(), lsdRelayDataPurpose)
	for _, attempt := range lsdProductAttemptsSince(proxyB, aAddr, removeAt) {
		t.Fatalf("B attempted A's direct address %s after the refusal was removed: %+v", aAddr, attempt)
	}
	lsdAssertRelayedOpener(t, relay, restartAt, "alice", "bob")
}

// TestREQFileTransfer121 checks REQ-file-transfer-121: after A, not listening
// and registered at relay R, opens a direct link to B at startup, 5 MiB files
// cross the link both ways intact, the run logs give the path direct, and no
// connection of B reaches R during either transfer.
func TestREQFileTransfer121(t *testing.T) {
	t.Parallel()
	const size = 5 << 20
	c := harness.Up(t, harness.TopoRelay(2, 1))
	relay := lsdStartRelay(t, c, "hostA", "hostB")
	keyA := lsdRelayKey(t, relay, "alice")
	keyB := lsdRelayKey(t, relay, "bob")
	rsWaitKeys(t, relay, 2)

	aNode, bNode := c.Node("hostA"), c.Node("hostB")
	configA := lsdConfig("")
	configB := lsdConfig(lsdDefaultListen, lsdTimersYAML(lsdGrace, lsdRedialFor))
	relaysA := harness.RelayEntriesYAML(relay.Entry("r", keyA, true))
	relaysB := harness.RelayEntriesYAML(relay.Entry("r", keyB, false))
	lsdStartBroker(t, aNode, configA, relaysA)
	lsdStartBroker(t, bNode, configB, relaysB)
	opA, opB := lsdOperator(t, aNode), lsdOperator(t, bNode)
	defer opB.End(t)
	rsWaitState(t, opA, "r", "registered")

	// B is the dialer and A's acceptor; B pairs with A's relay address and A
	// records B's direct address from B's list.
	key := lsdCreateKey(t, opA)
	lsdConnect(t, opB, rstRelayAddress(t, key), key.Key).MustOK(t)
	rpkWaitPath(t, harness.EventTimeout, opB, lsdAlias("hostA"), "relayed", relay.Address())
	rpkWaitPath(t, harness.EventTimeout, opA, lsdAlias("hostB"), "relayed", relay.Address())
	bAddr := lsdAddr(c, "hostB")
	lsdWaitAdvertised(t, harness.EventTimeout, opA, lsdAlias("hostB"), []string{"direct " + bAddr})

	// Stop A until B shows it stopped, then start A: its startup dial
	// establishes the link to B's direct address.
	opA.End(t)
	lsdStopBroker(t, aNode)
	lsdWaitLinkState(t, 3*time.Minute, opB, lsdAlias("hostA"), lsdStateStopped)

	proxyA, proxyB := c.DialProxy(t, "hostA"), c.DialProxy(t, "hostB")
	lsdStartBroker(t, aNode, configA, relaysA)
	opA = lsdOperator(t, aNode)
	rpkWaitPath(t, harness.EventTimeout, opA, lsdAlias("hostB"), "direct", "")
	rpkWaitPath(t, harness.EventTimeout, opB, lsdAlias("hostA"), "direct", "")
	directConn := lsdWaitOpenLink(t, 5*time.Second, proxyA, bAddr, "")
	if directConn.State != "open" {
		t.Fatal("A's direct connection is not open")
	}
	lsdAssertNoOpenLink(t, proxyB, relay.Address(), lsdRelayDataPurpose)

	// One agent on each Broker, sharing the file topic.
	workA := fileSendWorkspace(t, aNode)
	workB := fileSendWorkspace(t, bNode)
	alpha, alphaOut := fileSendWorker(t, aNode, "alpha", workA, nil)
	defer alpha.End(t)
	beta, betaOut := fileSendWorker(t, bNode, "beta", workB, nil)
	defer beta.End(t)
	fileSendWaitMutualVisible(t, alpha, alphaOut, beta, betaOut)

	// No connection of B reaches R during either transfer.
	transferStart := time.Now()
	pathA := filepath.Join(workA, "from-a.bin")
	dataA := fileRecvPattern(size)
	aNode.WriteFile(t, pathA, dataA, 0o644)
	offerA := lsopTransfer(t, alpha, beta, bNode, betaOut.SelfUniqueAddress, pathA, dataA)
	pathB := filepath.Join(workB, "from-b.bin")
	dataB := fileRecvPattern(size)
	bNode.WriteFile(t, pathB, dataB, 0o644)
	offerB := lsopTransfer(t, beta, alpha, aNode, alphaOut.SelfUniqueAddress, pathB, dataB)
	transferEnd := time.Now()

	for _, host := range []*harness.Node{aNode, bNode} {
		lsopWaitRunLogPath(t, host, offerA, "direct")
		lsopWaitRunLogPath(t, host, offerB, "direct")
	}
	for _, attempt := range proxyB.Attempts() {
		if attempt.Origin != "product" || attempt.Target != relay.Address() {
			continue
		}
		if !attempt.At.Before(transferStart) && !attempt.At.After(transferEnd) {
			t.Fatalf("a connection of B reached the relay during the transfers: %+v", attempt)
		}
	}
	lsdAssertNoOpenLink(t, proxyB, relay.Address(), lsdRelayDataPurpose)
	// The link stays direct through both transfers.
	rpkWaitPath(t, harness.EventTimeout, opA, lsdAlias("hostB"), "direct", "")
	rpkWaitPath(t, harness.EventTimeout, opB, lsdAlias("hostA"), "direct", "")
}
