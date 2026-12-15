//go:build e2e

package e2e

// The file-transfer connection tests: the path a transfer takes, the caps on
// connections, interruptions and resume, the Broker's bandwidth, and the relay's
// per-connection limits by connection type.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// filePathNoticeBound bounds a wait for a file-transfer notice the product
// does not time itself.
const filePathNoticeBound = 3 * time.Minute

// filePathListWaitBound is harness.ToolWaitBound("list_transfers") spelled as a
// constant so the harness wait-bound guard can resolve it.
const filePathListWaitBound = 28 * time.Second

// filePathProxyEnv returns the environment that sends a test build's dials to a
// dial proxy socket.
func filePathProxyEnv(socket string) map[string]string {
	return map[string]string{"PEERS_TEST_DIAL_PROXY": socket}
}

// filePathProxyStart starts an in-process dial proxy under a temporary
// directory short enough for a Unix socket and returns it with its socket path.
func filePathProxyStart(t *testing.T, name string) (*node.DialProxy, string) {
	t.Helper()
	dir := socktest.DirRel(t, "file-path-"+name+"-", "p.sock")
	socket := filepath.Join(dir, "p.sock")
	proxy, err := node.StartDialProxy(socket)
	if err != nil {
		t.Fatalf("starting the dial proxy for %s: %v", name, err)
	}
	t.Cleanup(func() { _ = proxy.Close() })
	return proxy, socket
}

// filePathStartBroker starts a Broker on host with an alias, listen address,
// extra configuration and environment, and returns the address it used.
func filePathStartBroker(t *testing.T, host *harness.Node, alias, listen, extra string, env map[string]string) string {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{
		ConfigYAML: harness.ConfigYAML(chatConfig(alias, listen), extra),
		Env:        env,
	})
	if !start.Running {
		t.Fatalf("the Broker %s did not start: exit code %d: %s", alias, start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	return start.Address(listen)
}

// filePathLocal is one pair of host-local Brokers paired directly, each with
// its own dial proxy.
type filePathLocal struct {
	a, b             *harness.Node
	listenA, listenB string
	fpA, fpB         string
	proxyA, proxyB   *node.DialProxy
	socketA, socketB string
}

// filePathLocalUp starts two host-local Brokers with the given extra
// configuration, each dialing through its own in-process proxy, and pairs them
// directly.
func filePathLocalUp(t *testing.T, extraA, extraB string) *filePathLocal {
	t.Helper()
	p := &filePathLocal{
		a: harness.NewLocalHost(t, harness.LocalOptions{Name: "file-path-a"}),
		b: harness.NewLocalHost(t, harness.LocalOptions{Name: "file-path-b"}),
	}
	p.proxyA, p.socketA = filePathProxyStart(t, "a")
	p.proxyB, p.socketB = filePathProxyStart(t, "b")
	p.listenA = filePathStartBroker(t, p.a, "fileA", p.a.FreeAddr(t), extraA, filePathProxyEnv(p.socketA))
	p.listenB = filePathStartBroker(t, p.b, "fileB", p.b.FreeAddr(t), extraB, filePathProxyEnv(p.socketB))

	opA := chatOperator(t, p.a)
	opB := chatOperator(t, p.b)
	key := chatPairKey(t, opB)
	chatConnect(t, opA, p.listenB, key.Key)
	chatWaitPeer(t, p.a, "fileB")
	chatWaitPeer(t, p.b, "fileA")
	opA.End(t)
	opB.End(t)
	p.fpA = chatHostFingerprint(t, p.a)
	p.fpB = chatHostFingerprint(t, p.b)
	return p
}

// filePathAgent starts a session that is registered and has joined the file
// topic.
func filePathAgent(t *testing.T, host *harness.Node, name, workdir string, env map[string]string) (*harness.Session, mcpserver.ListAgentsOut) {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: name, StartMCP: true, Workdir: workdir, Env: env})
	out := chatWaitRegistered(t, s, name)
	chatJoinTopic(t, s, fileSendTopic)
	return s, out
}

// filePathCreateZeros writes size bytes of zeros at path on host.
func filePathCreateZeros(t *testing.T, host *harness.Node, path string, size int64) {
	t.Helper()
	res := host.Exec(t, []string{"sh", "-c", `head -c "$2" /dev/zero > "$1"`, "sh", path, strconv.FormatInt(size, 10)}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("creating %s: exit %d: %s", path, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
}

// filePathCreatePattern writes size bytes of marker repeated at path on host.
func filePathCreatePattern(t *testing.T, host *harness.Node, path string, size int64, marker string) {
	t.Helper()
	script := `awk -v m="$3" -v n="$2" 'BEGIN{ left=n; while (left>0) { k=length(m); if (k>left) k=left; printf "%s", substr(m,1,k); left-=k } }' > "$1"`
	res := host.Exec(t, []string{"sh", "-c", script, "sh", path, strconv.FormatInt(size, 10), marker}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("creating %s: exit %d: %s", path, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
}

// filePathSHA returns the hexadecimal SHA-256 of the file at path on host,
// computed by the node's own tools.
func filePathSHA(t *testing.T, host *harness.Node, path string) string {
	t.Helper()
	script := `if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi`
	res := host.Exec(t, []string{"sh", "-c", script, "sh", path}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("hashing %s: exit %d: %s", path, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	fields := strings.Fields(res.Stdout)
	if len(fields) == 0 {
		t.Fatalf("hashing %s printed nothing", path)
	}
	return fields[0]
}

// filePathWaitEvent waits for the next file-transfer notice with the given
// event, skipping other notices, and returns its decoded object.
func filePathWaitEvent(t *testing.T, s *harness.Session, want string, bound time.Duration) map[string]any {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		left := time.Until(deadline)
		if left <= 0 {
			t.Fatalf("the session received no %q file-transfer notice within %s", want, bound)
		}
		frame := s.WaitFrame(t, left)
		if frame.FromName != envelope.FileNoticeSender {
			continue
		}
		_, object := fileSendParseNotice(t, frame.Content)
		if event, _ := object["event"].(string); event == want {
			return object
		}
	}
}

// filePathOfferID returns the offer id a notice names.
func filePathOfferID(t *testing.T, object map[string]any) string {
	t.Helper()
	id, _ := object["offer_id"].(string)
	if id == "" {
		t.Fatalf("the notice names no offer id: %v", object)
	}
	return id
}

// filePathWaitCondition polls list_transfers until cond accepts the transfer,
// returning its last listing entry.
func filePathWaitCondition(t *testing.T, s *harness.Session, offerID string, bound time.Duration, what string, cond func(mcpserver.TransferOut) bool) mcpserver.TransferOut {
	t.Helper()
	var found mcpserver.TransferOut
	harness.EventuallyPoll(t, bound, what, func(deadline time.Time) (bool, string) {
		out, state := pollDecode[mcpserver.ListTransfersOut](t, deadline, s, "list_transfers", nil)
		if state != "" {
			return false, state
		}
		transfer, ok := fileSendFindTransfer(out, offerID)
		if !ok {
			return false, "the transfer is not listed"
		}
		found = transfer
		return cond(transfer), fmt.Sprintf("state %s, bytes %d", transfer.State, transfer.Bytes)
	})
	return found
}

// filePathSend sends one file and returns its result.
func filePathSend(t *testing.T, sender *harness.Session, to, path string) mcpserver.SendFileOut {
	t.Helper()
	return fileSendSend(t, sender, to, path, "")
}

// filePathAccept offers names the offer accepted, waiting for the receiver's
// next offered notice and accepting it.
func filePathAccept(t *testing.T, receiver *harness.Session) string {
	t.Helper()
	object := filePathWaitEvent(t, receiver, "offered", filePathNoticeBound)
	offerID := filePathOfferID(t, object)
	fileSendAccept(t, receiver, offerID)
	return offerID
}

// filePathAcceptOffers accepts the receiver's next offered offers until every
// offer id in want has been accepted, and fails on an offer outside want.
func filePathAcceptOffers(t *testing.T, receiver *harness.Session, want map[string]bool) {
	t.Helper()
	for len(want) > 0 {
		object := filePathWaitEvent(t, receiver, "offered", filePathNoticeBound)
		offerID := filePathOfferID(t, object)
		if !want[offerID] {
			t.Fatalf("the receiver was offered %s, which is not one of its transfers: %v", offerID, want)
		}
		delete(want, offerID)
		fileSendAccept(t, receiver, offerID)
	}
}

// filePathAwaitCompleted waits for the transfer to complete and returns its
// listing entry.
func filePathAwaitCompleted(t *testing.T, s *harness.Session, offerID string, bound time.Duration) mcpserver.TransferOut {
	t.Helper()
	return filePathWaitCondition(t, s, offerID, bound, "transfer "+offerID+" completes", func(transfer mcpserver.TransferOut) bool {
		return transfer.State == "completed"
	})
}

// filePathReceived verifies the received file against the source digest.
func filePathReceived(t *testing.T, host *harness.Node, transfer mcpserver.TransferOut, wantSHA string) {
	t.Helper()
	if transfer.LocalPath == "" {
		t.Fatalf("the completed transfer names no local path: %+v", transfer)
	}
	if got := filePathSHA(t, host, transfer.LocalPath); got != wantSHA {
		t.Fatalf("the received file %s has SHA-256 %s, want %s", transfer.LocalPath, got, wantSHA)
	}
}

// filePathFileConnections returns the number of file-transfer connections on
// proxy toward peer, subtracting the one link connection the pair holds.
func filePathFileConnections(t *testing.T, proxy *node.DialProxy, peer string) int {
	t.Helper()
	open := 0
	for _, conn := range proxy.Conns(peer, false, false) {
		if conn.State == "open" {
			open++
		}
	}
	if open == 0 {
		return 0
	}
	return open - 1
}

// filePathProductConns returns every connection the product made from proxy
// toward target, closed ones included.
func filePathProductConns(t *testing.T, proxy *node.DialProxy, target string) []node.DialConn {
	t.Helper()
	var out []node.DialConn
	for _, conn := range proxy.Conns(target, true, false) {
		if conn.Origin == "product" {
			out = append(out, conn)
		}
	}
	return out
}

// filePathConnByID returns the connection with id from conns.
func filePathConnByID(t *testing.T, conns []node.DialConn, id string) node.DialConn {
	t.Helper()
	for _, conn := range conns {
		if conn.ID == id {
			return conn
		}
	}
	t.Fatalf("no connection %s in the proxy record", id)
	return node.DialConn{}
}

// filePathRelayDataConnsAll returns every relay-data connection from proxy
// toward target, closed ones included.
func filePathRelayDataConnsAll(t *testing.T, proxy *harness.DialProxy, target string) []harness.DialConn {
	t.Helper()
	var conns []harness.DialConn
	for _, conn := range proxy.Conns(target, true) {
		if conn.Purpose == "relay-data" {
			conns = append(conns, conn)
		}
	}
	return conns
}

// filePathCut refuses every dial from one side to the other and resets the open
// connections, returning the function that restores the path.
func filePathCut(t *testing.T, proxyA *node.DialProxy, targetA string, proxyB *node.DialProxy, targetB string) func() {
	t.Helper()
	ruleA := proxyA.AddRule(node.DialRule{Targets: []string{targetA}, Action: "refuse"})
	ruleB := proxyB.AddRule(node.DialRule{Targets: []string{targetB}, Action: "refuse"})
	proxyA.Reset(node.ConnMatch{Target: targetA})
	proxyB.Reset(node.ConnMatch{Target: targetB})
	return func() {
		proxyA.RemoveRule(ruleA)
		proxyB.RemoveRule(ruleB)
	}
}

// TestREQFileTransfer089_InlineNotCounted checks that a 750 000-byte file
// arrives within 30 seconds of the accept with files.bandwidth at 1 KiB/s on
// both sides, because inline content does not count against the file-transfer
// bandwidth.
func TestREQFileTransfer089_InlineNotCounted(t *testing.T) {
	t.Parallel()
	const size = 750_000
	p := filePathLocalUp(t, "files:\n  bandwidth: 1024", "files:\n  bandwidth: 1024")
	sender, _ := filePathAgent(t, p.a, "alpha", p.a.Workspace(t, "plain", "", ""), nil)
	receiver, receiverOut := filePathAgent(t, p.b, "beta", p.b.Workspace(t, "plain", "", ""), nil)

	source := filepath.Join(p.a.AccountHome(), "inline.bin")
	filePathCreateZeros(t, p.a, source, size)
	sourceSHA := filePathSHA(t, p.a, source)

	offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
	if offer.Delivery != "inline" {
		t.Fatalf("a %d-byte file uses delivery %q, want inline", size, offer.Delivery)
	}
	object := filePathWaitEvent(t, receiver, "offered", filePathNoticeBound)
	if got := filePathOfferID(t, object); got != offer.OfferID {
		t.Fatalf("the offered notice names offer %q, want %q", got, offer.OfferID)
	}
	fileSendAccept(t, receiver, offer.OfferID)
	accepted := time.Now()
	filePathWaitEvent(t, receiver, "received", 30*time.Second)
	if elapsed := time.Since(accepted); elapsed > 30*time.Second {
		t.Fatalf("the inline file arrived after %s of the accept, want within 30s", elapsed)
	}
	filePathReceived(t, p.b, filePathAwaitCompleted(t, receiver, offer.OfferID, 30*time.Second), sourceSHA)
}

// TestREQFileTransfer087_BandwidthChangeApplies checks that raising
// files.bandwidth on both sides from 1 MiB/s to 16 MiB/s ten seconds into a
// 64 MiB transfer ends it within 20 seconds of the change, without a restart.
func TestREQFileTransfer087_BandwidthChangeApplies(t *testing.T) {
	t.Parallel()
	const size = 64 << 20
	p := filePathLocalUp(t, "files:\n  bandwidth: 1048576", "files:\n  bandwidth: 1048576")
	sender, _ := filePathAgent(t, p.a, "alpha", p.a.Workspace(t, "plain", "", ""), nil)
	receiver, receiverOut := filePathAgent(t, p.b, "beta", p.b.Workspace(t, "plain", "", ""), nil)

	source := filepath.Join(p.a.AccountHome(), "bandwidth-change.bin")
	filePathCreateZeros(t, p.a, source, size)
	sourceSHA := filePathSHA(t, p.a, source)

	// The link is the only connection to B before the transfer.
	link := filePathProductConns(t, p.proxyA, p.listenB)
	if len(link) != 1 {
		t.Fatalf("the pair holds %d product connections before the transfer, want the one link", len(link))
	}
	linkID := link[0].ID

	offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
	filePathAccept(t, receiver)
	accepted := time.Now()
	filePathWaitCondition(t, receiver, offer.OfferID, 30*time.Second, "the transfer moves at 1 MiB/s", func(transfer mcpserver.TransferOut) bool {
		return transfer.State == "transferring"
	})
	var fileConnID string
	harness.Eventually(t, harness.EventTimeout, "the file connection is open", func() (bool, string) {
		for _, conn := range filePathOpenProductConns(t, p.proxyA, p.listenB) {
			if conn.ID != linkID {
				fileConnID = conn.ID
				return true, ""
			}
		}
		return false, "no file connection is open"
	})
	time.Sleep(time.Until(accepted.Add(10 * time.Second)))
	running := filePathWaitCondition(t, receiver, offer.OfferID, filePathListWaitBound, "the transfer is still running after ten seconds", func(transfer mcpserver.TransferOut) bool {
		return transfer.State == "transferring"
	})
	if running.State != "transferring" {
		t.Fatalf("the 64 MiB transfer is %s before the change, want transferring", running.State)
	}

	changed := time.Now()
	for _, s := range []*harness.Session{sender, receiver} {
		s.Call(t, "set_config", map[string]any{"key": "files.bandwidth", "value": "16777216"}).MustOK(t)
	}
	transfer := filePathAwaitCompleted(t, receiver, offer.OfferID, 60*time.Second)
	if elapsed := time.Since(changed); elapsed > 20*time.Second {
		t.Fatalf("the transfer ended %s after the change, want within 20s", elapsed)
	}
	filePathReceived(t, p.b, transfer, sourceSHA)

	// The same connection carried the whole transfer: none opened after the
	// change and the connection open at the change is the one that finished.
	seen := 0
	for _, conn := range filePathProductConns(t, p.proxyA, p.listenB) {
		if conn.ID == linkID {
			continue
		}
		seen++
		if conn.ID != fileConnID {
			t.Fatalf("a different file connection %s exists, want the transfer to continue on %s", conn.ID, fileConnID)
		}
		if conn.Outcome != "connected" {
			t.Fatalf("the file connection %s did not connect: %+v", conn.ID, conn)
		}
		if !conn.ConnectedAt.Before(changed) {
			t.Fatalf("the file connection connected at %s, not before the change at %s", conn.ConnectedAt, changed)
		}
		if conn.State != "closed" {
			t.Fatalf("the file connection is %s after the transfer completed, want closed", conn.State)
		}
	}
	if seen != 1 {
		t.Fatalf("the proxy holds %d file connections, want the one that was open at the change", seen)
	}
}

// filePathMeasureRate transfers a file of size bytes and returns the elapsed
// time from the accept to completion.
func filePathMeasureRate(t *testing.T, sender, receiver *harness.Session, senderHost, receiverHost *harness.Node, to, source string, size int64) time.Duration {
	t.Helper()
	sourceSHA := filePathSHA(t, senderHost, source)
	offer := filePathSend(t, sender, to, source)
	filePathAccept(t, receiver)
	start := time.Now()
	transfer := filePathAwaitCompleted(t, receiver, offer.OfferID, 3*time.Minute)
	elapsed := time.Since(start)
	if transfer.Size != size {
		t.Fatalf("the transfer's size is %d, want %d", transfer.Size, size)
	}
	filePathReceived(t, receiverHost, transfer, sourceSHA)
	return elapsed
}

// TestREQFileTransfer063_BrokerBandwidth checks that each Broker limits every
// file-transfer connection it forwards between two Brokers to files.bandwidth
// from the sending side to the receiving side and to 64 KiB/s in the other
// direction, while two agents of one Broker are not limited.
func TestREQFileTransfer063_BrokerBandwidth(t *testing.T) {
	t.Parallel()
	const size = 64 << 20
	// The transfer runs at 1 MiB/s, so 64 MiB takes about 64 seconds.
	const least = 60 * time.Second

	t.Run("the sending Broker's limit", func(t *testing.T) {
		t.Parallel()
		p := filePathLocalUp(t, "files:\n  bandwidth: 1048576", "")
		sender, _ := filePathAgent(t, p.a, "alpha", p.a.Workspace(t, "plain", "", ""), nil)
		receiver, receiverOut := filePathAgent(t, p.b, "beta", p.b.Workspace(t, "plain", "", ""), nil)
		source := filepath.Join(p.a.AccountHome(), "bandwidth.bin")
		filePathCreateZeros(t, p.a, source, size)
		if elapsed := filePathMeasureRate(t, sender, receiver, p.a, p.b, receiverOut.SelfUniqueAddress, source, size); elapsed < least {
			t.Fatalf("the 64 MiB transfer took %s, want at least %s", elapsed, least)
		} else if elapsed > 90*time.Second {
			t.Fatalf("the 64 MiB transfer took %s, want at most 90s (64 MiB at 1 MiB/s permits about 64s, and the bound allows up to 40%% more)", elapsed)
		}
	})

	t.Run("the receiving Broker's limit", func(t *testing.T) {
		t.Parallel()
		p := filePathLocalUp(t, "", "files:\n  bandwidth: 1048576")
		sender, _ := filePathAgent(t, p.a, "alpha", p.a.Workspace(t, "plain", "", ""), nil)
		receiver, receiverOut := filePathAgent(t, p.b, "beta", p.b.Workspace(t, "plain", "", ""), nil)
		source := filepath.Join(p.a.AccountHome(), "bandwidth.bin")
		filePathCreateZeros(t, p.a, source, size)
		if elapsed := filePathMeasureRate(t, sender, receiver, p.a, p.b, receiverOut.SelfUniqueAddress, source, size); elapsed < least {
			t.Fatalf("the 64 MiB transfer took %s, want at least %s", elapsed, least)
		} else if elapsed > 90*time.Second {
			t.Fatalf("the 64 MiB transfer took %s, want at most 90s (64 MiB at 1 MiB/s permits about 64s, and the bound allows up to 40%% more)", elapsed)
		}
	})

	t.Run("two agents of one Broker are not limited", func(t *testing.T) {
		t.Parallel()
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-path-bandwidth-local"})
		filePathStartBroker(t, host, "fileLocal", host.FreeAddr(t), "files:\n  bandwidth: 65536", nil)
		sender, _ := filePathAgent(t, host, "alpha", host.Workspace(t, "plain", "", ""), nil)
		receiver, receiverOut := filePathAgent(t, host, "beta", host.Workspace(t, "plain", "", ""), nil)
		source := filepath.Join(host.AccountHome(), "local-bandwidth.bin")
		filePathCreateZeros(t, host, source, size)
		// At 64 KiB/s a metered 64 MiB transfer would take about 17 minutes;
		// a same-Broker transfer has no files.bandwidth limit.
		if elapsed := filePathMeasureRate(t, sender, receiver, host, host, receiverOut.SelfUniqueAddress, source, size); elapsed > 30*time.Second {
			t.Fatalf("the same-Broker transfer took %s with files.bandwidth 65536, want under 30s", elapsed)
		}
	})
}

// TestREQFileTransfer063_TestAdapterReverse checks that the Broker limits the
// direction from the receiving side toward the sending side to 64 KiB per
// second, after a first second, using the test sending and receiving adapter.
// filePathReverseBandwidthViolation returns the first second after the first
// whose incoming bytes exceed the reverse direction's 64 KiB per second limit.
func filePathReverseBandwidthViolation(buckets []int64) (int, int64, bool) {
	const limit = 64 << 10
	for i := 1; i < len(buckets); i++ {
		if buckets[i] > limit {
			return i, buckets[i], true
		}
	}
	return 0, 0, false
}

func TestREQFileTransfer063_TestAdapterReverse(t *testing.T) {
	t.Parallel()
	t.Run("one-second bucket check", func(t *testing.T) {
		if _, _, bad := filePathReverseBandwidthViolation([]int64{0, 128 << 10, 0}); !bad {
			t.Fatal("the bucket check accepted 128 KiB in one second followed by an empty second")
		}
		if _, _, bad := filePathReverseBandwidthViolation([]int64{65536, 64 << 10, 64 << 10}); bad {
			t.Fatal("the bucket check rejected at most 64 KiB per second after the first")
		}
	})
	p := filePathLocalUp(t, "", "")
	adapter := fileAgentStart(t, p.a, p.a.AccountHome(), nil)
	receiverAdapter := fileAgentStart(t, p.b, p.b.AccountHome(), nil)
	adapter.Register(t, "alpha", "alpha", fileSendTopic)
	beta := receiverAdapter.Register(t, "beta", "beta", fileSendTopic)
	betaAddress := eventString(beta, "unique_address")
	if betaAddress == "" {
		t.Fatal("the receiving agent registered without a unique address")
	}
	observer, _ := filePathAgent(t, p.a, "observer", p.a.Workspace(t, "plain", "", ""), nil)
	fileSendWaitVisible(t, observer, betaAddress)
	from := adapter.Mark()
	adapter.Send(t, map[string]any{
		"cmd": "offer", "agent": "alpha", "to": betaAddress,
		"file_name": "direction.bin", "size": 1 << 20, "sha256": fileAgentDigest([]byte("x")),
		"delivery": "channel", "media_type": "application/octet-stream",
		"plan": "record_incoming", "options": map[string]any{"duration_ms": 4000},
	})
	offerID := adapter.WaitOfferSent(t, from, "alpha", fileAgentBound)
	receiverAdapter.WaitOffer(t, 0, "beta", offerID, fileAgentBound)
	acceptFrom := receiverAdapter.Mark()
	receiverAdapter.Send(t, map[string]any{
		"cmd": "accept", "agent": "beta", "offer_id": offerID,
		"plan": "write_fast", "options": map[string]any{"duration_ms": 6000},
	})
	receiverAdapter.WaitEvent(t, acceptFrom, fileAgentBound, "accept_sent", func(event map[string]any) bool {
		return eventOf(event) == "accept_sent" && eventBool(event, "ok")
	})
	done := adapter.WaitPlanDone(t, from, "alpha", offerID, "record_incoming", 20*time.Second)
	if got := eventString(done, "outcome"); got != "completed" {
		t.Fatalf("record_incoming outcome is %q, want completed: %v", got, done)
	}
	raw, ok := done["arrivals_per_second"].([]any)
	if !ok || len(raw) < 2 {
		t.Fatalf("arrivals_per_second = %v, want at least two seconds", done["arrivals_per_second"])
	}
	buckets := make([]int64, len(raw))
	var total int64
	for i, value := range raw {
		n, _ := value.(float64)
		buckets[i] = int64(n)
		total += int64(n)
	}
	if total == 0 {
		t.Fatalf("the sending adapter recorded no bytes from the receiving side: %v", raw)
	}
	if second, got, bad := filePathReverseBandwidthViolation(buckets); bad {
		t.Fatalf("second %d received %d bytes, want at most 64 KiB after the first second (all: %v)", second, got, raw)
	}
}

// filePathCappedTransfer is one transfer of the connection-cap scenarios.
type filePathCappedTransfer struct {
	sender   *harness.Session
	receiver *harness.Session
	offerID  string
}

// filePathStartCapped starts five transfers to b1 and four to b2 from the two
// senders, accepts all nine and returns them.
func filePathStartCapped(t *testing.T, alpha, bravo, b1, b2 *harness.Session, b1Self, b2Self, source string) []filePathCappedTransfer {
	t.Helper()
	var transfers []filePathCappedTransfer
	b1Want := map[string]bool{}
	b2Want := map[string]bool{}
	for i := 0; i < 5; i++ {
		offer := filePathSend(t, alpha, b1Self, source)
		b1Want[offer.OfferID] = true
		transfers = append(transfers, filePathCappedTransfer{sender: alpha, receiver: b1, offerID: offer.OfferID})
	}
	for i := 0; i < 4; i++ {
		offer := filePathSend(t, bravo, b2Self, source)
		b2Want[offer.OfferID] = true
		transfers = append(transfers, filePathCappedTransfer{sender: bravo, receiver: b2, offerID: offer.OfferID})
	}
	filePathAcceptOffers(t, b1, b1Want)
	filePathAcceptOffers(t, b2, b2Want)
	return transfers
}

// filePathStates returns each transfer's state from the senders' listings.
func filePathStates(t *testing.T, transfers []filePathCappedTransfer) map[string]string {
	t.Helper()
	states := map[string]string{}
	lists := map[*harness.Session]mcpserver.ListTransfersOut{}
	for _, transfer := range transfers {
		out, ok := lists[transfer.sender]
		if !ok {
			r, err := transfer.sender.PollCallWithin(t, time.Now().Add(30*time.Second), harness.ToolPollBound("list_transfers"), "list_transfers", nil)
			if err != nil {
				t.Fatalf("listing transfers: %v", err)
			}
			if r.IsError {
				t.Fatalf("listing transfers: %s", r.Text)
			}
			out, err = harness.Decode[mcpserver.ListTransfersOut](string(r.Structured))
			if err != nil {
				t.Fatalf("decoding list_transfers: %v", err)
			}
			lists[transfer.sender] = out
		}
		entry, found := fileSendFindTransfer(out, transfer.offerID)
		if !found {
			states[transfer.offerID] = "missing"
			continue
		}
		states[transfer.offerID] = entry.State
	}
	return states
}

// filePathCancel cancels one transfer and requires the call to succeed.
func filePathCancel(t *testing.T, transfer filePathCappedTransfer) {
	t.Helper()
	transfer.sender.Call(t, "cancel_transfer", map[string]any{"offer_id": transfer.offerID}).MustOK(t)
}

// filePathRaiseBandwidth raises files.bandwidth on both Brokers.
func filePathRaiseBandwidth(t *testing.T, sessions ...*harness.Session) {
	t.Helper()
	for _, s := range sessions {
		s.Call(t, "set_config", map[string]any{"key": "files.bandwidth", "value": "16777216"}).MustOK(t)
	}
}

// TestREQFileTransfer040_ConnectionCap checks that at most 8 file-transfer
// connections between two Brokers are established at once and the 9th is
// refused, while its transfer keeps trying. At 64 KiB/s the 9th transfer could
// not finish within a shard's budget, so after the cap and the refusal are
// observed one of the first 8 is cancelled, the 9th is observed established, and
// both Brokers' files.bandwidth is raised through set_config (which applies to
// running transfers, REQ-file-transfer-087) so every transfer completes intact.
func TestREQFileTransfer040_ConnectionCap(t *testing.T) {
	t.Parallel()
	filePathCapTest(t, 50<<20, 65536, 2*time.Minute)
}

// TestREQFileTransfer098_RetryWhenFull checks that a transfer whose connection
// was refused because the Brokers held the most connections keeps trying and
// continues once a connection is free. It runs the cap with smaller files so
// the 9th transfer can be observed completing within a shard's budget.
func TestREQFileTransfer098_RetryWhenFull(t *testing.T) {
	t.Parallel()
	// The transfers last 128 seconds, longer than the retry backoff and the
	// refused dial, so the refused transfer's next attempt arrives while the
	// eight still transfer.
	filePathCapTest(t, 32<<20, 262144, 150*time.Second)
}

// filePathAcceptedFileConns returns the file connections of proxy toward peer
// that carried file data, excluding the link with linkID. A refused attempt
// carries only the TLS handshake and the data-open frame and stays below the
// threshold; an accepted connection carries file records.
func filePathAcceptedFileConns(t *testing.T, proxy *node.DialProxy, peer, linkID string) []node.DialConn {
	t.Helper()
	const dataThreshold = 32 << 10
	var out []node.DialConn
	for _, conn := range filePathProductConns(t, proxy, peer) {
		if conn.ID == linkID || conn.Outcome != "connected" || conn.BytesUp < dataThreshold {
			continue
		}
		out = append(out, conn)
	}
	return out
}

// filePathMaxConcurrent returns the largest number of connections open at once
// over their recorded intervals; a connection still open counts as open until
// until.
func filePathMaxConcurrent(conns []node.DialConn, until time.Time) int {
	type event struct {
		at    time.Time
		delta int
	}
	var events []event
	for _, conn := range conns {
		end := conn.ClosedAt
		if end.IsZero() || end.After(until) {
			end = until
		}
		events = append(events, event{conn.ConnectedAt, 1}, event{end, -1})
	}
	sort.Slice(events, func(i, j int) bool {
		if events[i].at.Equal(events[j].at) {
			return events[i].delta < events[j].delta
		}
		return events[i].at.Before(events[j].at)
	})
	most, cur := 0, 0
	for _, ev := range events {
		cur += ev.delta
		if cur > most {
			most = cur
		}
	}
	return most
}

// filePathCapTest runs the 9-transfer cap scenario with files of size bytes at
// rate bytes per second.
func filePathCapTest(t *testing.T, size int64, rate int, retryBound time.Duration) {
	t.Helper()
	config := fmt.Sprintf("files:\n  bandwidth: %d\n  resume_window: 30m", rate)
	p := filePathLocalUp(t, config, config)
	alpha, _ := filePathAgent(t, p.a, "alpha", p.a.Workspace(t, "plain", "", ""), nil)
	bravo, _ := filePathAgent(t, p.a, "bravo", p.a.Workspace(t, "plain", "", ""), nil)
	b1, b1Out := filePathAgent(t, p.b, "beta1", p.b.Workspace(t, "plain", "", ""), nil)
	b2, b2Out := filePathAgent(t, p.b, "beta2", p.b.Workspace(t, "plain", "", ""), nil)

	source := filepath.Join(p.a.AccountHome(), "cap.bin")
	filePathCreateZeros(t, p.a, source, size)
	sourceSHA := filePathSHA(t, p.a, source)

	before := filePathProductConns(t, p.proxyA, p.listenB)
	if len(before) != 1 {
		t.Fatalf("the pair holds %d product connections before the transfer, want the one link", len(before))
	}
	linkID := before[0].ID
	startedAt := time.Now()
	transfers := filePathStartCapped(t, alpha, bravo, b1, b2, b1Out.SelfUniqueAddress, b2Out.SelfUniqueAddress, source)

	// Eight connections establish; the ninth transfer cannot open its stream
	// and stays accepted while the eight hold every slot.
	var established filePathCappedTransfer
	harness.Eventually(t, filePathNoticeBound, "eight connections carry eight transfers and one waits", func() (bool, string) {
		conns := filePathFileConnections(t, p.proxyA, p.listenB)
		states := filePathStates(t, transfers)
		transferring, accepted := 0, 0
		established = filePathCappedTransfer{}
		for _, transfer := range transfers {
			switch states[transfer.offerID] {
			case "transferring":
				transferring++
				if established.offerID == "" {
					established = transfer
				}
			case "accepted":
				accepted++
			}
		}
		return conns == 8 && transferring == 8 && accepted == 1,
			fmt.Sprintf("connections %d, transferring %d, accepted %d", conns, transferring, accepted)
	})
	// Only connections that carry file data count as established: a refused
	// attempt carries the TLS handshake and the data-open frame and closes
	// again. A lingering closed connection at the proxy does not count.
	harness.Consistently(t, 3*time.Second, "at most 8 accepted file-transfer connections", func() (bool, string) {
		if accepted := filePathAcceptedFileConns(t, p.proxyA, p.listenB, linkID); len(accepted) > 8 {
			return false, fmt.Sprintf("%d accepted file-transfer connections", len(accepted))
		}
		states := filePathStates(t, transfers)
		transferring, waiting := 0, 0
		for _, transfer := range transfers {
			switch states[transfer.offerID] {
			case "transferring":
				transferring++
			case "accepted":
				waiting++
			}
		}
		return transferring == 8 && waiting == 1, fmt.Sprintf("%d transferring and %d accepted", transferring, waiting)
	})
	// While the eight were open, the ninth transfer's connection was refused and
	// closed within about a second without carrying file data. The Broker's
	// attempt bucket refills one token per ten seconds, so the refused dial can
	// arrive up to a retry backoff later.
	harness.Eventually(t, 75*time.Second, "the ninth transfer's connection attempt is refused while eight hold every slot", func() (bool, string) {
		states := filePathStates(t, transfers)
		transferring, waiting := 0, 0
		for _, transfer := range transfers {
			switch states[transfer.offerID] {
			case "transferring":
				transferring++
			case "accepted":
				waiting++
			}
		}
		if transferring != 8 || waiting != 1 {
			return false, fmt.Sprintf("%d transferring and %d accepted", transferring, waiting)
		}
		for _, conn := range filePathProductConns(t, p.proxyA, p.listenB) {
			if conn.ID == linkID || conn.Outcome != "connected" || conn.BytesUp >= 32<<10 {
				continue
			}
			if !conn.ClosedAt.After(startedAt) {
				continue
			}
			if conn.ClosedAt.Sub(conn.ConnectedAt) <= time.Second {
				return true, ""
			}
		}
		return false, "no refused file-transfer connection attempt recorded yet"
	})

	// Free one slot: the refused transfer's connection establishes once one of
	// the first eight ends.
	filePathCancel(t, established)
	harness.Eventually(t, retryBound, "the refused transfer gets its connection", func() (bool, string) {
		conns := filePathFileConnections(t, p.proxyA, p.listenB)
		states := filePathStates(t, transfers)
		transferring, accepted := 0, 0
		for _, transfer := range transfers {
			switch states[transfer.offerID] {
			case "transferring":
				transferring++
			case "accepted":
				accepted++
			}
		}
		return conns == 8 && transferring == 8 && accepted == 0,
			fmt.Sprintf("connections %d, transferring %d, accepted %d", conns, transferring, accepted)
	})

	// Finish every transfer within the shard's budget.
	filePathRaiseBandwidth(t, alpha, b1, bravo, b2)
	for _, transfer := range transfers {
		if transfer.offerID == established.offerID {
			continue
		}
		done := filePathAwaitCompleted(t, transfer.receiver, transfer.offerID, 5*time.Minute)
		filePathReceived(t, p.b, done, sourceSHA)
	}
	// The largest number of accepted file-transfer connections open at once over
	// the whole run.
	all := filePathAcceptedFileConns(t, p.proxyA, p.listenB, linkID)
	if max := filePathMaxConcurrent(all, time.Now()); max > 8 {
		t.Fatalf("%d accepted file-transfer connections were open at once, want at most 8", max)
	}
}

// filePathNoticeArrival is one file-transfer notice a goroutine delivered,
// with the time it arrived.
type filePathNoticeArrival struct {
	object map[string]any
	at     time.Time
	err    error
}

// filePathParseNotice parses a delivered file-transfer notice's JSON object
// without failing the test, so a goroutine may call it.
func filePathParseNotice(content string) (map[string]any, error) {
	openEnd := strings.Index(content, ">\n")
	if openEnd < 0 {
		return nil, fmt.Errorf("the delivered content has no envelope opening line: %.80q", content)
	}
	body := content[openEnd+2:]
	const closing = "\n</cross-session-message>"
	if !strings.HasSuffix(body, closing) {
		return nil, fmt.Errorf("the delivered content has no envelope closing tag: %.80q", content)
	}
	body = strings.TrimSuffix(body, closing)
	index := strings.Index(body, "\n{")
	if index < 0 {
		return nil, fmt.Errorf("a file-transfer notice has no JSON object: %.160q", body)
	}
	var object map[string]any
	if err := json.Unmarshal([]byte(body[index+1:]), &object); err != nil {
		return nil, fmt.Errorf("decoding a file-transfer notice: %v; body %.200q", err, body)
	}
	return object, nil
}

// filePathWaitNoticeAsync waits for the next file-transfer notice with the
// given event on s in a goroutine and sends its arrival on the returned
// channel. It never fails the test in the goroutine.
func filePathWaitNoticeAsync(s *harness.Session, want string, bound time.Duration) chan filePathNoticeArrival {
	ch := make(chan filePathNoticeArrival, 1)
	go func() {
		deadline := time.Now().Add(bound)
		for {
			left := time.Until(deadline)
			if left <= 0 {
				ch <- filePathNoticeArrival{err: fmt.Errorf("no %q notice within %s", want, bound)}
				return
			}
			frame, ok := s.Fake().WaitFrame(left)
			if !ok {
				ch <- filePathNoticeArrival{err: fmt.Errorf("no %q notice within %s", want, bound)}
				return
			}
			at := time.Now()
			if frame.FromName != envelope.FileNoticeSender {
				continue
			}
			object, err := filePathParseNotice(frame.Content)
			if err != nil {
				ch <- filePathNoticeArrival{at: at, err: err}
				return
			}
			if event, _ := object["event"].(string); event == want {
				ch <- filePathNoticeArrival{object: object, at: at}
				return
			}
		}
	}()
	return ch
}

// filePathOpenProductConns returns the open connections the product made from
// proxy toward target.
func filePathOpenProductConns(t *testing.T, proxy *node.DialProxy, target string) []node.DialConn {
	t.Helper()
	var open []node.DialConn
	for _, conn := range proxy.Conns(target, false, false) {
		if conn.State == "open" {
			open = append(open, conn)
		}
	}
	return open
}

// TestREQFileTransfer043_ResumeAfterDrop checks that a 200 MiB transfer cut at
// about half resumes from the verified bytes once the path is restored after 60
// seconds: the file arrives intact and the bytes forwarded after the
// restoration are fewer than the bytes missing at the cut plus 4 MiB.
func TestREQFileTransfer043_ResumeAfterDrop(t *testing.T) {
	t.Parallel()
	const size = 200 << 20
	p := filePathLocalUp(t, "", "")
	sender, _ := filePathAgent(t, p.a, "alpha", p.a.Workspace(t, "plain", "", ""), nil)
	receiver, receiverOut := filePathAgent(t, p.b, "beta", p.b.Workspace(t, "plain", "", ""), nil)

	source := filepath.Join(p.a.AccountHome(), "resume.bin")
	filePathCreateZeros(t, p.a, source, size)
	sourceSHA := filePathSHA(t, p.a, source)

	// The link is the only connection to B before the transfer.
	before := filePathOpenProductConns(t, p.proxyA, p.listenB)
	if len(before) != 1 {
		t.Fatalf("the pair holds %d open connections before the transfer, want the one link", len(before))
	}
	linkID := before[0].ID

	offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
	filePathAccept(t, receiver)

	var fileConnID string
	harness.Eventually(t, filePathNoticeBound, "the file connection forwards half of the file", func() (bool, string) {
		for _, conn := range filePathOpenProductConns(t, p.proxyA, p.listenB) {
			if conn.ID == linkID {
				continue
			}
			fileConnID = conn.ID
			if conn.BytesUp >= size/2 {
				return true, ""
			}
			return false, fmt.Sprintf("the file connection forwarded %d of %d bytes", conn.BytesUp, size/2)
		}
		return false, "no file connection is open"
	})
	restore := filePathCut(t, p.proxyA, p.listenB, p.proxyB, p.listenA)
	// The reset may let a few bytes already in flight leave the proxy; once the
	// connection is closed its byte count is final.
	harness.Eventually(t, 5*time.Second, "the cut file connection closes", func() (bool, string) {
		conn := filePathConnByID(t, filePathProductConns(t, p.proxyA, p.listenB), fileConnID)
		return conn.State == "closed", "the cut file connection is " + conn.State
	})
	atCut := filePathConnByID(t, filePathProductConns(t, p.proxyA, p.listenB), fileConnID).BytesUp
	if atCut < int64(size/2) {
		t.Fatalf("the file connection forwarded %d bytes at the cut, want at least %d", atCut, size/2)
	}
	// While the path is cut the proxy forwards no byte on the cut connection.
	harness.Consistently(t, 60*time.Second, "the cut path forwards no byte", func() (bool, string) {
		conn := filePathConnByID(t, filePathProductConns(t, p.proxyA, p.listenB), fileConnID)
		if conn.BytesUp != atCut {
			return false, fmt.Sprintf("the cut file connection forwarded %d bytes, want the %d at the cut", conn.BytesUp, atCut)
		}
		return true, ""
	})
	// The transfer has not completed while the path is cut.
	state := filePathWaitCondition(t, receiver, offer.OfferID, filePathListWaitBound, "the transfer is still running when the path returns", func(transfer mcpserver.TransferOut) bool {
		return transfer.State != "completed" && transfer.State != "failed"
	})
	if state.State == "completed" || state.State == "failed" {
		t.Fatalf("the transfer ended %s while the path was cut", state.State)
	}

	restore()
	restoredAt := time.Now()
	transfer := filePathAwaitCompleted(t, receiver, offer.OfferID, 3*time.Minute)
	filePathReceived(t, p.b, transfer, sourceSHA)

	// The cut connection carried nothing after the cut, and the bytes forwarded
	// after the restoration are fewer than those missing at the cut plus 4 MiB.
	finalOld := filePathConnByID(t, filePathProductConns(t, p.proxyA, p.listenB), fileConnID)
	if finalOld.BytesUp != atCut {
		t.Fatalf("the cut file connection forwarded %d bytes in all, want the %d at the cut", finalOld.BytesUp, atCut)
	}
	var after int64
	for _, conn := range filePathProductConns(t, p.proxyA, p.listenB) {
		if conn.Outcome != "connected" || conn.ConnectedAt.Before(restoredAt) {
			continue
		}
		after += conn.BytesUp
	}
	missing := int64(size) - finalOld.BytesUp
	if after >= missing+4<<20 {
		t.Fatalf("the proxy forwarded %d bytes after the restoration, want fewer than the %d bytes missing at the cut plus 4 MiB", after, missing)
	}
	if after == 0 {
		t.Fatal("the proxy forwarded no bytes on a connection opened after the restoration")
	}
}

// TestREQFileTransfer044_ResumeWindowExpires checks that with files.resume_window
// at 1 minute a path kept cut makes both agents receive a failure notice with
// connection_lost no earlier than the window and within 70 seconds after the
// cut, and leaves B's receiving directory with no file of the transfer; and
// that with files.stall_timeout at 10 minutes a test adapter that reconnects
// every 20 seconds without verifying more does not extend the window.
func TestREQFileTransfer044_ResumeWindowExpires(t *testing.T) {
	t.Parallel()
	const size = 64 << 20
	config := "files:\n  bandwidth: 1048576\n  resume_window: 1m"
	p := filePathLocalUp(t, config, config)
	sender, _ := filePathAgent(t, p.a, "alpha", p.a.Workspace(t, "plain", "", ""), nil)
	receiverWorkdir := p.b.Workspace(t, "plain", "", "")
	receiver, receiverOut := filePathAgent(t, p.b, "beta", receiverWorkdir, nil)

	source := filepath.Join(p.a.AccountHome(), "window.bin")
	filePathCreateZeros(t, p.a, source, size)

	before := filePathOpenProductConns(t, p.proxyA, p.listenB)
	if len(before) != 1 {
		t.Fatalf("the pair holds %d open connections before the transfer, want the one link", len(before))
	}
	linkID := before[0].ID

	offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
	offered := filePathWaitEvent(t, receiver, "offered", filePathNoticeBound)
	if got := filePathOfferID(t, offered); got != offer.OfferID {
		t.Fatalf("the offered notice names offer %q, want %q", got, offer.OfferID)
	}
	// The anchor precedes the accept tool call, so the sender's resume window,
	// which starts at its accept, starts after the anchor.
	acceptedAt := time.Now()
	fileSendAccept(t, receiver, offer.OfferID)
	harness.Eventually(t, filePathNoticeBound, "the file connection carries bytes", func() (bool, string) {
		for _, conn := range filePathOpenProductConns(t, p.proxyA, p.listenB) {
			if conn.ID == linkID {
				continue
			}
			return conn.BytesUp > 1<<20, fmt.Sprintf("the file connection forwarded %d bytes", conn.BytesUp)
		}
		return false, "no file connection is open"
	})

	// The partial data exists in the receiving directory before the cut.
	dir := filepath.Join(receiverWorkdir, ".peers-received")
	list := func() string {
		res := p.b.Exec(t, []string{"sh", "-c", `ls -A "$1" 2>/dev/null || true`, "sh", dir}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("listing %s: exit %d: %s", dir, res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		return strings.TrimSpace(res.Stdout)
	}
	if entries := list(); !strings.Contains(entries, ".peers-part-") {
		t.Fatalf("the receiving directory holds %q before the cut, want a part file", entries)
	}

	filePathCut(t, p.proxyA, p.listenB, p.proxyB, p.listenA)
	cutAt := time.Now()

	receiverCh := filePathWaitNoticeAsync(receiver, "failed", 90*time.Second)
	senderCh := filePathWaitNoticeAsync(sender, "failed", 90*time.Second)
	for _, side := range []struct {
		name   string
		ch     chan filePathNoticeArrival
		sender bool
	}{
		{"the receiver", receiverCh, false},
		{"the sender", senderCh, true},
	} {
		select {
		case got := <-side.ch:
			if got.err != nil {
				t.Fatalf("%s: %v", side.name, got.err)
			}
			reason, _ := got.object["reason"].(string)
			if reason != "connection_lost" {
				t.Fatalf("%s's failure reason is %q, want connection_lost", side.name, reason)
			}
			if id := filePathOfferID(t, got.object); id != offer.OfferID {
				t.Fatalf("%s's failure notice names offer %q, want %q", side.name, id, offer.OfferID)
			}
			// The sender's progress before its first 4 MiB Ack is its accept, so
			// its resume window runs from the accept and it fails between 60 and
			// 70 seconds after the accept. The receiver's last verified progress
			// lies between the accept and the cut, so its failure is bounded
			// from the cut, not from the accept.
			if side.sender {
				fromAccept := got.at.Sub(acceptedAt)
				if fromAccept < 60*time.Second || fromAccept > 70*time.Second {
					t.Fatalf("%s failed %s after the accept, want between 60 and 70 seconds", side.name, fromAccept)
				}
			}
			if fromCut := got.at.Sub(cutAt); fromCut > 70*time.Second {
				t.Fatalf("%s failed %s after the cut, want within 70 seconds", side.name, fromCut)
			}
		case <-time.After(100 * time.Second):
			t.Fatalf("%s: no failure notice within 100s", side.name)
		}
	}

	// The partial data is deleted: the receiving directory still exists and
	// holds nothing.
	exists := p.b.Exec(t, []string{"sh", "-c", `test -d "$1"`, "sh", dir}, nil)
	if exists.ExitCode != 0 {
		t.Fatalf("the receiving directory %s no longer exists after the failure", dir)
	}
	if entries := list(); entries != "" {
		t.Fatalf("the receiving directory holds %q after the failure, want no file of the transfer", entries)
	}

}

// TestREQFileTransfer044_TestAdapterReconnect checks the test-adapter cases of
// REQ-file-transfer-044: with files.stall_timeout at 10 minutes, an adapter
// that takes 1 MiB and reconnects every 20 seconds without verifying more does
// not restart the resume window, on either side of the transfer.
func TestREQFileTransfer044_TestAdapterReconnect(t *testing.T) {
	t.Parallel()
	t.Run("the test adapter reconnects every 20 seconds", func(t *testing.T) {
		const size = 4 << 20
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-path-resume-adapter"})
		filePathStartBroker(t, host, "fileResume", host.FreeAddr(t), "files:\n  resume_window: 1m\n  stall_timeout: 10m", nil)
		sender, _ := filePathAgent(t, host, "alpha", host.Workspace(t, "plain", "", ""), nil)
		adapter := fileAgentStart(t, host, host.AccountHome(), nil)
		beta := adapter.Register(t, "beta", "beta", fileSendTopic)
		betaAddress := eventString(beta, "unique_address")
		if betaAddress == "" {
			t.Fatal("the receiving agent registered without a unique address")
		}
		source := filepath.Join(host.AccountHome(), "adapter-resume.bin")
		filePathCreateZeros(t, host, source, size)
		from := adapter.Mark()
		offer := filePathSend(t, sender, betaAddress, source)
		adapter.WaitOffer(t, from, "beta", offer.OfferID, fileAgentBound)

		failCh := filePathWaitNoticeAsync(sender, "failed", 90*time.Second)
		acceptFrom := adapter.Mark()
		adapter.Send(t, map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offer.OfferID, "plan": "drop_reopen_20s"})
		adapter.WaitEvent(t, acceptFrom, fileAgentBound, "accept_sent", func(event map[string]any) bool {
			return eventOf(event) == "accept_sent" && eventBool(event, "ok")
		})
		ackEvent := adapter.WaitEvent(t, from, 30*time.Second, "ack", func(event map[string]any) bool {
			return eventOf(event) == "ack" && eventString(event, "offer_id") == offer.OfferID && eventNumber(event, "offset") >= float64(1<<20)
		})
		ackedAt := time.UnixMilli(int64(eventNumber(ackEvent, "at_unix_ms")))

		var got filePathNoticeArrival
		select {
		case got = <-failCh:
		case <-time.After(90 * time.Second):
			t.Fatal("the sender received no failure notice within 90s")
		}
		if got.err != nil {
			t.Fatalf("the sender's failure notice: %v", got.err)
		}
		if reason, _ := got.object["reason"].(string); reason != "connection_lost" {
			t.Fatalf("the sender's failure reason is %q, want connection_lost", reason)
		}
		if id := filePathOfferID(t, got.object); id != offer.OfferID {
			t.Fatalf("the failure notice names offer %q, want %q", id, offer.OfferID)
		}
		if elapsed := got.at.Sub(ackedAt); elapsed < 60*time.Second || elapsed > 70*time.Second {
			t.Fatalf("the sender failed %s after the last acknowledged byte, want between 60 and 70 seconds", elapsed)
		}
		done := adapter.WaitPlanDone(t, from, "beta", offer.OfferID, "drop_reopen_20s", 10*time.Second)
		if got := eventString(done, "reason"); got != "connection_lost" {
			t.Fatalf("the test adapter's plan_done reason is %q, want connection_lost: %v", got, done)
		}
	})

	t.Run("the test adapter sends and B fails", func(t *testing.T) {
		const size = 4 << 20
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-path-resume-adapter-send"})
		filePathStartBroker(t, host, "fileResumeSend", host.FreeAddr(t), "files:\n  resume_window: 1m\n  stall_timeout: 10m", nil)
		receiverWorkdir := host.Workspace(t, "plain", "", "")
		receiver, receiverOut := filePathAgent(t, host, "beta", receiverWorkdir, nil)
		adapter := fileAgentStart(t, host, host.AccountHome(), nil)
		alpha := adapter.Register(t, "alpha", "alpha", fileSendTopic)
		alphaAddress := eventString(alpha, "unique_address")
		if alphaAddress == "" {
			t.Fatal("the sending agent registered without a unique address")
		}
		source := filepath.Join(host.AccountHome(), "adapter-send-resume.bin")
		filePathCreateZeros(t, host, source, size)
		from := adapter.Mark()
		adapter.Send(t, map[string]any{
			"cmd": "offer", "agent": "alpha", "to": receiverOut.SelfUniqueAddress,
			"file_name": "adapter-send-resume.bin", "size": size, "sha256": filePathSHA(t, host, source),
			"delivery": "channel", "media_type": "application/octet-stream",
			"path": source, "real_path": source, "source": source,
			"plan": "drop_reopen_20s",
		})
		offerID := adapter.WaitOfferSent(t, from, "alpha", fileAgentBound)
		filePathWaitEvent(t, receiver, "offered", filePathNoticeBound)
		failCh := filePathWaitNoticeAsync(receiver, "failed", 90*time.Second)
		fileSendAccept(t, receiver, offerID)
		// data_sent carries the time before the last 1 MiB block that B can
		// verify, so the window is anchored at B's last verifiable byte.
		sentEvent := adapter.WaitEvent(t, from, 30*time.Second, "data sent", func(event map[string]any) bool {
			return eventOf(event) == "data_sent" && eventString(event, "offer_id") == offerID
		})
		sentAt := time.UnixMilli(int64(eventNumber(sentEvent, "at_unix_ms")))
		adapter.WaitEvent(t, from, 60*time.Second, "ack", func(event map[string]any) bool {
			return eventOf(event) == "ack" && eventString(event, "offer_id") == offerID && eventNumber(event, "offset") >= float64(1<<20)
		})

		var got filePathNoticeArrival
		select {
		case got = <-failCh:
		case <-time.After(90 * time.Second):
			t.Fatal("B received no failure notice within 90s")
		}
		if got.err != nil {
			t.Fatalf("B's failure notice: %v", got.err)
		}
		if reason, _ := got.object["reason"].(string); reason != "connection_lost" {
			t.Fatalf("B's failure reason is %q, want connection_lost", reason)
		}
		if id := filePathOfferID(t, got.object); id != offerID {
			t.Fatalf("B's failure notice names offer %q, want %q", id, offerID)
		}
		if elapsed := got.at.Sub(sentAt); elapsed < 60*time.Second || elapsed > 70*time.Second {
			t.Fatalf("B failed %s after the last byte it could verify, want between 60 and 70 seconds", elapsed)
		}
		done := adapter.WaitPlanDone(t, from, "alpha", offerID, "drop_reopen_20s", 10*time.Second)
		if eventString(done, "outcome") != "failed" || eventString(done, "reason") != "connection_lost" {
			t.Fatalf("the sending adapter's plan_done = %v, want failed connection_lost", done)
		}
		dir := filepath.Join(receiverWorkdir, ".peers-received")
		exists := host.Exec(t, []string{"sh", "-c", `test -d "$1"`, "sh", dir}, nil)
		if exists.ExitCode != 0 {
			t.Fatalf("B's receiving directory %s no longer exists after the failure", dir)
		}
		res := host.Exec(t, []string{"sh", "-c", `ls -A "$1" 2>/dev/null || true`, "sh", dir}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("listing %s: exit %d: %s", dir, res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if entries := strings.TrimSpace(res.Stdout); entries != "" {
			t.Fatalf("B's receiving directory holds %q after the failure, want nothing", entries)
		}
	})
}

// filePathRelayEnvUp starts a compose topology of brokers Brokers and one
// product relay, trusting the cluster CA on every node, and returns them.
func filePathRelayEnvUp(t *testing.T, brokers int, relayConfig string, gatewayRecordLimit ...int) (*harness.Cluster, *harness.RelayNode) {
	t.Helper()
	c := harness.Up(t, harness.TopoRelay(brokers, 1))
	ca := c.CA(t)
	names := []string{"hostA", "hostB"}
	if brokers >= 3 {
		names = append(names, "hostC")
	}
	if brokers >= 4 {
		names = append(names, "hostD")
	}
	for _, name := range names {
		c.TrustCA(t, name, ca.CertPEM())
	}
	spec := harness.RelayNodeSpec{ConfigYAML: relayConfig}
	if len(gatewayRecordLimit) > 0 {
		spec.GatewayRecordLimit = gatewayRecordLimit[0]
	}
	relay := c.StartRelayNode(t, "relay1", spec)
	return c, relay
}

// filePathRelayUser adds a relay user and issues its key.
func filePathRelayUser(t *testing.T, relay *harness.RelayNode, user string) string {
	t.Helper()
	relay.AddUser(t, user)
	key, _ := relay.IssueKey(t, user)
	return key
}

// filePathRelayWait waits until the relay reports at least want keys or want
// registrations, chosen by registrations.
func filePathRelayWait(t *testing.T, relay *harness.RelayNode, want int, registrations bool) {
	t.Helper()
	what := fmt.Sprintf("%d relay keys", want)
	if registrations {
		what = fmt.Sprintf("%d relay registrations", want)
	}
	harness.Eventually(t, harness.EventTimeout, "the relay reports "+what, func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		if registrations {
			return status.Registrations >= want, fmt.Sprintf("%d registrations", status.Registrations)
		}
		return status.Keys >= want, fmt.Sprintf("%d keys", status.Keys)
	})
}

// filePathStartRelayBroker starts a Broker that uses one relay entry on a
// container node, listening on the default address, and returns its handle's
// address. listen, when non-empty, sets broker.listen for a local node.
func filePathStartRelayBroker(t *testing.T, host *harness.Node, alias, listen, extra string, relay *harness.RelayNode, entryName, key string, register bool) string {
	t.Helper()
	return filePathStartBrokerWithEntry(t, host, alias, listen, extra, relay.Entry(entryName, key, register))
}

// filePathStartBrokerWithEntry starts a Broker on container host with one
// explicit relay entry and returns its handle's address.
func filePathStartBrokerWithEntry(t *testing.T, host *harness.Node, alias, listen, extra string, entry harness.RelayEntry) string {
	t.Helper()
	return filePathStartBrokerWithEntryEnv(t, host, alias, listen, extra, entry, nil)
}

// filePathStartBrokerWithEntryEnv is filePathStartBrokerWithEntry with extra
// environment values.
func filePathStartBrokerWithEntryEnv(t *testing.T, host *harness.Node, alias, listen, extra string, entry harness.RelayEntry, env map[string]string) string {
	t.Helper()
	config := harness.ConfigYAML(harness.FastTimers, "broker:\n  alias: "+yamlString(alias), extra)
	if listen != "" {
		config = harness.ConfigYAML(chatConfig(alias, listen), extra)
	}
	start := host.StartBroker(t, harness.BrokerSpec{
		ConfigYAML: config,
		RelaysYAML: harness.RelayEntriesYAML(entry),
		Env:        env,
	})
	if !start.Running {
		t.Fatalf("the Broker %s did not start: exit code %d: %s", alias, start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	return start.Address(listen)
}

// filePathPairViaRelay pairs dialer with responder by having dialer connect to
// responder's relay pairing address.
func filePathPairViaRelay(t *testing.T, dialer, responder *harness.Node, dialerAlias, responderAlias string) {
	t.Helper()
	opResponder := chatOperator(t, responder)
	key := chatPairKey(t, opResponder)
	address := rcjRelayAddress(t, key)
	opDialer := chatOperator(t, dialer)
	chatConnect(t, opDialer, address, key.Key)
	chatWaitPeer(t, dialer, responderAlias)
	chatWaitPeer(t, responder, dialerAlias)
	opResponder.End(t)
	opDialer.End(t)
}

// filePathMessageDuring sends a text message from sender to receiver while the
// transfer is running, requires it delivered before the transfer ends, and
// requires the transfer still running when it arrives.
func filePathMessageDuring(t *testing.T, sender, receiver *harness.Session, to, offerID string) {
	t.Helper()
	filePathWaitCondition(t, receiver, offerID, 30*time.Second, "the transfer runs", func(transfer mcpserver.TransferOut) bool {
		return transfer.State == "transferring"
	})
	message := "during-transfer-" + offerID
	r := sender.Call(t, "send_message", map[string]any{"to": to, "message": message})
	r.MustOK(t)
	frame := receiver.WaitFrame(t, 10*time.Second)
	if !strings.Contains(frame.Content, message) {
		t.Fatalf("the receiver got %q while the transfer ran, want the message %q", frame.Content, message)
	}
	transfer := filePathWaitCondition(t, receiver, offerID, filePathListWaitBound, "the transfer is listed", func(transfer mcpserver.TransferOut) bool {
		return transfer.State != "completed" && transfer.State != "failed"
	})
	if transfer.State == "completed" || transfer.State == "failed" {
		t.Fatalf("the transfer ended (%s) before the message arrived", transfer.State)
	}
}

// filePathRunLogPath requires the Broker's run log to hold the
// file_transfer_finished line of offerID with the given path.
func filePathRunLogPath(t *testing.T, host *harness.Node, offerID, want string) {
	t.Helper()
	for _, line := range strings.Split(string(host.BrokerLog(t)), "\n") {
		if !strings.Contains(line, `"event":"file_transfer_finished"`) || !strings.Contains(line, offerID) {
			continue
		}
		var record struct {
			Path string `json:"path"`
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &record); err != nil {
			t.Fatalf("decoding the file_transfer_finished line: %v: %s", err, line)
		}
		if record.Path != want {
			t.Fatalf("the run log gives the path %q, want %q", record.Path, want)
		}
		return
	}
	t.Fatalf("the Broker run log holds no file_transfer_finished line for %s", offerID)
}

// TestREQFileTransfer035_PathFollowsLink checks that a 50 MiB file arrives
// intact directly and through a relay, that the run log names the path, that a
// text message sent during each transfer arrives before it ends, and that a
// peer's extra advertised direct addresses receive no connection when the
// transfer's path is the relay and the relay refuses the file-transfer dial.
func TestREQFileTransfer035_PathFollowsLink(t *testing.T) {
	t.Parallel()
	const size = 50 << 20
	// 2 MiB/s makes each 50 MiB transfer last about 25 seconds, so the text
	// message sent during it has a long window to arrive before the end.
	const rate = "files:\n  bandwidth: 2097152"
	const least = 20 * time.Second

	t.Run("direct", func(t *testing.T) {
		t.Parallel()
		p := filePathLocalUp(t, rate, rate)
		sender, _ := filePathAgent(t, p.a, "alpha", p.a.Workspace(t, "plain", "", ""), nil)
		receiver, receiverOut := filePathAgent(t, p.b, "beta", p.b.Workspace(t, "plain", "", ""), nil)
		source := filepath.Join(p.a.AccountHome(), "direct-50.bin")
		filePathCreateZeros(t, p.a, source, size)
		sourceSHA := filePathSHA(t, p.a, source)
		offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
		filePathAccept(t, receiver)
		start := time.Now()
		filePathMessageDuring(t, sender, receiver, receiverOut.SelfUniqueAddress, offer.OfferID)
		filePathWaitEvent(t, receiver, "received", filePathNoticeBound)
		transfer := filePathAwaitCompleted(t, receiver, offer.OfferID, filePathNoticeBound)
		if elapsed := time.Since(start); elapsed < least {
			t.Fatalf("the direct 50 MiB transfer took %s, want at least %s", elapsed, least)
		}
		filePathReceived(t, p.b, transfer, sourceSHA)
		filePathRunLogPath(t, p.a, offer.OfferID, "direct")
	})

	t.Run("relayed", func(t *testing.T) {
		t.Parallel()
		relayConfig := "limits:\n  bandwidth: 268435456\n  link_connection_bandwidth: 67108864\n  file_connection_bandwidth: 67108864\nrelay:\n  bandwidth: 268435456"
		p := filePathRelayPairUp(t, relayConfig, rate, rate, "b")
		sender, _ := filePathAgent(t, p.a, "alpha", p.a.Workspace(t, "plain", "", ""), nil)
		receiver, receiverOut := filePathAgent(t, p.b, "beta", p.b.Workspace(t, "plain", "", ""), nil)
		source := filepath.Join(p.a.AccountHome(), "relayed-50.bin")
		filePathCreateZeros(t, p.a, source, size)
		sourceSHA := filePathSHA(t, p.a, source)
		offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
		filePathAccept(t, receiver)
		start := time.Now()
		filePathMessageDuring(t, sender, receiver, receiverOut.SelfUniqueAddress, offer.OfferID)
		filePathWaitEvent(t, receiver, "received", filePathNoticeBound)
		transfer := filePathAwaitCompleted(t, receiver, offer.OfferID, filePathNoticeBound)
		if elapsed := time.Since(start); elapsed < least {
			t.Fatalf("the relayed 50 MiB transfer took %s, want at least %s", elapsed, least)
		}
		filePathReceived(t, p.b, transfer, sourceSHA)
		filePathRunLogPath(t, p.a, offer.OfferID, "relayed")
	})

	t.Run("no other advertised address", func(t *testing.T) {
		t.Parallel()
		const port = "17445"
		// The relay refuses the file-transfer dial because the dialer's only
		// relayed connection slot is its link.
		c, relay := filePathRelayEnvUp(t, 3, "limits:\n  relayed_connections: 1")
		keyA := filePathRelayUser(t, relay, "alice")
		keyB := filePathRelayUser(t, relay, "bob")
		filePathRelayWait(t, relay, 2, false)

		listener := net.JoinHostPort(c.Addr("hostC", "net"), port)
		c.HoldPort(t, "hostC", ":"+port)
		extra := fmt.Sprintf("broker:\n  advertise_extra: [%q]", listener)

		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		filePathStartRelayBroker(t, hostA, "fileA", "", extra, relay, "r", keyA, true)
		filePathStartRelayBroker(t, hostB, "fileB", "", "", relay, "r", keyB, false)
		filePathRelayWait(t, relay, 1, true)
		c.BlockPair(t, "hostA", "hostB")
		filePathPairViaRelay(t, hostB, hostA, "fileB", "fileA")

		// Positive control: B knows the extra address from A's card, and the
		// listener is reachable from B, so a dial to it would arrive.
		harness.Eventually(t, harness.EventTimeout, "B knows A's extra advertised address", func() (bool, string) {
			resp, detail := hostB.Oracle().ListBrokers(t)
			if detail != nil {
				return false, detail.GetMessage()
			}
			for _, broker := range resp.GetBrokers() {
				if broker.GetAlias() != "fileA" {
					continue
				}
				for _, address := range broker.GetAdvertisedAddresses() {
					if address.GetAddr() == listener {
						return true, ""
					}
				}
			}
			return false, "the extra address is not among A's advertised addresses on B"
		})
		if !c.TCPReachable(t, "hostB", listener, harness.EventTimeout) {
			t.Fatalf("the extra advertised listener %s is not reachable from B", listener)
		}

		sender, _ := filePathAgent(t, hostA, "alpha", hostA.Workspace(t, "plain", "", ""), nil)
		receiver, receiverOut := filePathAgent(t, hostB, "beta", hostB.Workspace(t, "plain", "", ""), nil)
		source := filepath.Join(hostA.AccountHome(), "extra.bin")
		filePathCreateZeros(t, hostA, source, 4<<20)
		offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
		filePathAccept(t, receiver)

		harness.Eventually(t, harness.EventTimeout, "the relay refuses the file-transfer dial", func() (bool, string) {
			records, _ := relay.ConnLog(t)
			for _, record := range records {
				if record.Kind == "refused" && record.Code == "user_limit" && record.Limit == "relayed_connections" {
					return true, ""
				}
			}
			return false, "no user_limit refusal at the relay"
		})
		proxyB := c.DialProxy(t, "hostB")
		harness.Consistently(t, 3*time.Second, "no connection is dialed to the peer's extra advertised address", func() (bool, string) {
			for _, conn := range proxyB.ConnsIncludingAgent(listener, true) {
				if conn.Origin == "product" {
					return false, fmt.Sprintf("the Broker dialed the extra address: %+v", conn)
				}
			}
			return true, ""
		})
		if transfer := filePathWaitCondition(t, receiver, offer.OfferID, filePathListWaitBound, "the refused transfer does not complete", func(transfer mcpserver.TransferOut) bool {
			return true
		}); transfer.State == "completed" {
			t.Fatal("the transfer completed although the relay refused its file-transfer dial")
		}
		sender.Call(t, "cancel_transfer", map[string]any{"offer_id": offer.OfferID}).MustOK(t)
	})
}

// TestREQFileTransfer038_Confidentiality checks that a 5 MiB file of a known
// pattern through a relay behind a test gateway leaves no part of the pattern
// in the bytes either Broker writes, in the relay's forwarded bytes, or in the
// run logs of both Brokers and the relay.
func TestREQFileTransfer038_Confidentiality(t *testing.T) {
	t.Parallel()
	const size = 5 << 20
	const marker = "peers-file-pattern-038-K3x9Qm2Vw7Lp4Rt8Yz1Hn6Bc0Df5Gj"
	const recordLimit = 16 << 20
	const linkRecordEnv = "PEERS_TEST_LINK_RECORD_FILE"

	relayConfig := "limits:\n  bandwidth: 268435456\n  link_connection_bandwidth: 67108864\n  file_connection_bandwidth: 67108864\nrelay:\n  bandwidth: 268435456"
	c, relay := filePathRelayEnvUp(t, 2, relayConfig, recordLimit)
	keyA := filePathRelayUser(t, relay, "alice")
	keyB := filePathRelayUser(t, relay, "bob")
	filePathRelayWait(t, relay, 2, false)

	proxies := map[string]*harness.DialProxy{}
	for _, name := range []string{"hostA", "hostB"} {
		proxy := c.DialProxy(t, name)
		proxy.Record(relay.Address(), recordLimit)
		proxies[name] = proxy
	}

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	recordA := filepath.Join(hostA.AccountHome(), "link-record.bin")
	recordB := filepath.Join(hostB.AccountHome(), "link-record.bin")
	filePathStartBrokerWithEntryEnv(t, hostA, "fileA", "", "files:\n  bandwidth: 8388608",
		harness.RelayEntry{Name: "r", Address: relay.Address(), APIKey: keyA, Register: true},
		map[string]string{linkRecordEnv: recordA})
	filePathStartBrokerWithEntryEnv(t, hostB, "fileB", "", "files:\n  bandwidth: 8388608",
		harness.RelayEntry{Name: "r", Address: relay.Address(), APIKey: keyB, Register: false},
		map[string]string{linkRecordEnv: recordB})
	filePathRelayWait(t, relay, 1, true)
	c.BlockPair(t, "hostA", "hostB")
	filePathPairViaRelay(t, hostB, hostA, "fileB", "fileA")

	sender, _ := filePathAgent(t, hostA, "alpha", hostA.Workspace(t, "plain", "", ""), nil)
	receiver, receiverOut := filePathAgent(t, hostB, "beta", hostB.Workspace(t, "plain", "", ""), nil)

	// Positive control: the same text sent as an inline file rides the link as
	// a message body inside the Brokers' TLS, so the Broker TLS recording holds
	// it. Truncate the recordings afterwards.
	inlinePath := filepath.Join(hostA.AccountHome(), "inline-marker.txt")
	filePathCreatePattern(t, hostA, inlinePath, int64(len(marker)), marker)
	inline := filePathSend(t, sender, receiverOut.SelfUniqueAddress, inlinePath)
	if inline.Delivery != "inline" {
		t.Fatalf("the marker file uses delivery %q, want inline", inline.Delivery)
	}
	filePathAccept(t, receiver)
	inlineDone := filePathAwaitCompleted(t, receiver, inline.OfferID, filePathNoticeBound)
	filePathReceived(t, hostB, inlineDone, filePathSHA(t, hostA, inlinePath))
	for name, host := range map[string]*harness.Node{"hostA": hostA, "hostB": hostB} {
		path := recordA
		if name == "hostB" {
			path = recordB
		}
		if !strings.Contains(string(host.ReadFile(t, path)), marker) {
			t.Fatalf("%s's Broker TLS record does not hold the inline file's marker, so the tap would not see plaintext", name)
		}
	}
	for _, host := range []*harness.Node{hostA, hostB} {
		path := recordA
		if host == hostB {
			path = recordB
		}
		res := host.Exec(t, []string{"sh", "-c", `: > "$1"`, "sh", path}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("truncating %s: exit %d: %s", path, res.ExitCode, strings.TrimSpace(res.Stderr))
		}
	}

	source := filepath.Join(hostA.AccountHome(), "pattern.bin")
	filePathCreatePattern(t, hostA, source, size, marker)
	sourceSHA := filePathSHA(t, hostA, source)
	offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
	filePathAccept(t, receiver)
	transfer := filePathAwaitCompleted(t, receiver, offer.OfferID, filePathNoticeBound)
	filePathReceived(t, hostB, transfer, sourceSHA)

	// Inside the Brokers' TLS the file transfer is sealed: the pattern is in
	// neither Broker's recording, though the recording carries the transfer.
	for name, host := range map[string]*harness.Node{"hostA": hostA, "hostB": hostB} {
		path := recordA
		if name == "hostB" {
			path = recordB
		}
		recorded := host.ReadFile(t, path)
		if len(recorded) < 1<<20 {
			t.Fatalf("%s's Broker TLS record holds %d bytes during the transfer, want the transfer's bytes recorded", name, len(recorded))
		}
		if bytes.Contains(recorded, []byte(marker)) {
			t.Fatalf("%s's Broker TLS record holds the file pattern", name)
		}
	}
	needles := [][]byte{[]byte(marker)}
	for name, proxy := range proxies {
		var carried int64
		for _, conn := range proxy.Conns(relay.Address(), true) {
			if conn.Outcome != "connected" {
				continue
			}
			carried += conn.BytesUp + conn.BytesDown
			for i, found := range proxy.Scan(conn.ID, needles) {
				if found {
					t.Fatalf("%s's recording of connection %s holds the file pattern at needle %d", name, conn.ID, i)
				}
			}
			if conn.BytesUp >= recordLimit || conn.BytesDown >= recordLimit {
				t.Fatalf("%s's recording of connection %s reached the %d-byte limit and may be truncated", name, conn.ID, recordLimit)
			}
		}
		if carried == 0 {
			t.Fatalf("%s's recording of the relay carried no bytes", name)
		}
	}
	for name, host := range map[string]*harness.Node{"hostA": hostA, "hostB": hostB} {
		if strings.Contains(string(host.BrokerLog(t)), marker) {
			t.Fatalf("%s's run log holds the file pattern", name)
		}
	}
	if strings.Contains(string(relay.Log(t)), marker) {
		t.Fatal("the relay's log holds the file pattern")
	}
	gw := relay.Gateway()
	if gw == nil {
		t.Fatal("the relay runs without a test gateway")
	}
	upstreamBytes, truncated, found := gw.UpstreamWebSocketScan(t, []string{"/v2/", marker})
	if truncated {
		t.Fatal("the gateway's recording reached its limit, so a scan over it may miss the pattern")
	}
	if upstreamBytes == 0 || !found[0] {
		t.Fatal("the gateway recorded no plaintext control-plane bytes, so its scan would not discriminate")
	}
	if found[1] {
		t.Fatal("the relay's forwarded bytes at the gateway hold the file pattern")
	}
}

// filePathRelayPair is a directly paired pair reached only through a relay.
type filePathRelayPair struct {
	c      *harness.Cluster
	relay  *harness.RelayNode
	a, b   *harness.Node
	fpA    string
	fpB    string
	proxyA *harness.DialProxy
	proxyB *harness.DialProxy
}

// filePathRelayPairUp starts two Brokers reached only through a new relay and
// pairs them, with dialer naming the Broker that dials the link ("a" or "b").
func filePathRelayPairUp(t *testing.T, relayConfig, extraA, extraB, dialer string) *filePathRelayPair {
	t.Helper()
	c, relay := filePathRelayEnvUp(t, 2, relayConfig)
	keyA := filePathRelayUser(t, relay, "alice")
	keyB := filePathRelayUser(t, relay, "bob")
	filePathRelayWait(t, relay, 2, false)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	registerA := dialer == "b"
	registerB := dialer == "a"
	filePathStartRelayBroker(t, hostA, "fileA", "", extraA, relay, "r", keyA, registerA)
	filePathStartRelayBroker(t, hostB, "fileB", "", extraB, relay, "r", keyB, registerB)
	filePathRelayWait(t, relay, 1, true)
	c.BlockPair(t, "hostA", "hostB")
	if dialer == "a" {
		filePathPairViaRelay(t, hostA, hostB, "fileA", "fileB")
	} else {
		filePathPairViaRelay(t, hostB, hostA, "fileB", "fileA")
	}
	return &filePathRelayPair{
		c: c, relay: relay, a: hostA, b: hostB,
		fpA: chatHostFingerprint(t, hostA), fpB: chatHostFingerprint(t, hostB),
		proxyA: c.DialProxy(t, "hostA"), proxyB: c.DialProxy(t, "hostB"),
	}
}

// filePathRelayDataConns returns the open relay-data connections from proxy
// toward target.
func filePathRelayDataConns(t *testing.T, proxy *harness.DialProxy, target string) []harness.DialConn {
	t.Helper()
	var conns []harness.DialConn
	for _, conn := range proxy.Conns(target, false) {
		if conn.State == "open" && conn.Purpose == "relay-data" {
			conns = append(conns, conn)
		}
	}
	return conns
}

// TestREQFileTransfer041_RelayedCap checks that a Broker's relayed
// file-transfer connections through one relay never exceed half its relay
// user's relayed connections limit, rounded down and at least 1; that every
// link stays established; and that inbound relayed file-transfer connections
// that stall before authentication do not count against the cap.
func TestREQFileTransfer041_RelayedCap(t *testing.T) {
	t.Parallel()

	t.Run("three peers", func(t *testing.T) {
		t.Parallel()
		relayConfig := "limits:\n  relayed_connections: 6\n  bandwidth: 16777216\n  link_connection_bandwidth: 1048576\n  file_connection_bandwidth: 65536\nrelay:\n  bandwidth: 67108864"
		c, relay := filePathRelayEnvUp(t, 4, relayConfig)
		keyA := filePathRelayUser(t, relay, "alice")
		keyB := filePathRelayUser(t, relay, "bob1")
		keyC := filePathRelayUser(t, relay, "bob2")
		keyD := filePathRelayUser(t, relay, "bob3")
		filePathRelayWait(t, relay, 4, false)

		hostA := c.Node("hostA")
		peers := []struct {
			name, alias, key string
			node             *harness.Node
		}{
			{"hostB", "fileB", keyB, c.Node("hostB")},
			{"hostC", "fileC", keyC, c.Node("hostC")},
			{"hostD", "fileD", keyD, c.Node("hostD")},
		}
		startedAt := time.Now()
		filePathStartRelayBroker(t, hostA, "fileA", "", "", relay, "r", keyA, false)
		for _, peer := range peers {
			filePathStartRelayBroker(t, peer.node, peer.alias, "", "", relay, "r", peer.key, true)
		}
		filePathRelayWait(t, relay, 3, true)
		for _, peer := range peers {
			c.BlockPair(t, "hostA", peer.name)
		}
		for _, peer := range peers {
			filePathPairViaRelay(t, hostA, peer.node, "fileA", peer.alias)
		}

		sender, _ := filePathAgent(t, hostA, "alpha", hostA.Workspace(t, "plain", "", ""), nil)
		source := filepath.Join(hostA.AccountHome(), "relay-cap.bin")
		filePathCreateZeros(t, hostA, source, 2<<20)

		var offers []string
		for i, peer := range peers {
			receiver, receiverOut := filePathAgent(t, peer.node, fmt.Sprintf("beta%d", i+1), peer.node.Workspace(t, "plain", "", ""), nil)
			want := map[string]bool{}
			for j := 0; j < 2; j++ {
				offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
				offers = append(offers, offer.OfferID)
				want[offer.OfferID] = true
			}
			filePathAcceptOffers(t, receiver, want)
		}

		harness.Eventually(t, harness.EventTimeout, "the relay holds the three links and three file-transfer connections", func() (bool, string) {
			status, ok := relay.Status(t)
			if !ok {
				return false, "no status record"
			}
			return status.RelayedConnections == 6, fmt.Sprintf("%d relayed connections", status.RelayedConnections)
		})
		harness.Consistently(t, 5*time.Second, "at most 3 relayed file-transfer connections and every link established", func() (bool, string) {
			status, ok := relay.Status(t)
			if !ok {
				return false, "no status record"
			}
			if status.RelayedConnections > 6 {
				return false, fmt.Sprintf("%d relayed connections", status.RelayedConnections)
			}
			files := len(filePathRelayDataConns(t, c.DialProxy(t, "hostA"), relay.Address())) - 3
			if files > 3 {
				return false, fmt.Sprintf("%d file-transfer connections", files)
			}
			resp, detail := hostA.Oracle().ListBrokers(t)
			if detail != nil {
				return false, detail.GetMessage()
			}
			connected := 0
			for _, br := range resp.GetBrokers() {
				if br.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
					connected++
				}
			}
			if connected != 3 {
				return false, fmt.Sprintf("%d links connected, want 3", connected)
			}
			return true, ""
		})
		// The relay's own user limit was never reached: the Broker's cap of half
		// the limit held the file-transfer connections at three, since a fourth
		// dial would have been refused at the relay.
		records, _ := relay.ConnLog(t)
		for _, record := range records {
			if record.Kind == "refused" && record.Code == "user_limit" && record.Time.After(startedAt) {
				t.Fatalf("the relay refused a dial after the start (%s, limit %q), so the Broker's own cap did not hold the transfers", record.Code, record.Limit)
			}
		}
		for _, offerID := range offers {
			sender.Call(t, "cancel_transfer", map[string]any{"offer_id": offerID}).MustOK(t)
		}
	})

	t.Run("stalled inbound file connections", func(t *testing.T) {
		t.Parallel()
		relayConfig := "limits:\n  relayed_connections: 16\n  bandwidth: 16777216\n  link_connection_bandwidth: 1048576\n  file_connection_bandwidth: 262144\nrelay:\n  bandwidth: 67108864"
		c, relay := filePathRelayEnvUp(t, 2, relayConfig)
		keyA := filePathRelayUser(t, relay, "alice")
		keyB := filePathRelayUser(t, relay, "bob")
		keyM := filePathRelayUser(t, relay, "mallory")
		filePathRelayWait(t, relay, 3, false)

		hostA, hostB := c.Node("hostA"), c.Node("hostB")
		filePathStartRelayBroker(t, hostA, "fileA", "", "", relay, "r", keyA, true)
		filePathStartRelayBroker(t, hostB, "fileB", "", "", relay, "r", keyB, false)
		filePathRelayWait(t, relay, 1, true)
		c.BlockPair(t, "hostA", "hostB")
		filePathPairViaRelay(t, hostB, hostA, "fileB", "fileA")

		sender, _ := filePathAgent(t, hostA, "alpha", hostA.Workspace(t, "plain", "", ""), nil)
		receiver, receiverOut := filePathAgent(t, hostB, "beta", hostB.Workspace(t, "plain", "", ""), nil)
		source := filepath.Join(hostA.AccountHome(), "still-served.bin")
		filePathCreateZeros(t, hostA, source, 1<<20)
		sourceSHA := filePathSHA(t, hostA, source)

		// The offer is pending, then Mallory holds eight relayed connections to A
		// declared as file-transfer connections, each stalled before its TLS
		// handshake. They open after the sessions and the offer and just before
		// the accept, so the first-frame timeout does not close them first.
		offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
		object := filePathWaitEvent(t, receiver, "offered", filePathNoticeBound)
		if got := filePathOfferID(t, object); got != offer.OfferID {
			t.Fatalf("the offered notice names offer %q, want %q", got, offer.OfferID)
		}
		targetID := relayInfraRendezvousID(t, relay.Address(), chatHostFingerprint(t, hostA))
		openedAt := time.Now()
		var legs []string
		for i := 0; i < 8; i++ {
			leg := c.RelayClientOpen(t, "hostB", harness.RelayClientLegSpec{
				Addr:    relay.Address(),
				Kind:    "dial",
				APIKey:  keyM,
				DialID:  targetID,
				Purpose: "file",
				Bound:   15 * time.Second,
			})
			if leg.Answer.Kind != "joined" {
				t.Fatalf("stalled dial %d answered %q (%s), want joined", i, leg.Answer.Kind, leg.Answer.Reason)
			}
			legs = append(legs, leg.Leg)
		}

		fileSendAccept(t, receiver, offer.OfferID)
		// The transfer's file-transfer connection is admitted while Mallory's
		// eight legs are still open.
		filePathWaitCondition(t, receiver, offer.OfferID, 30*time.Second, "the transfer runs while the stalled legs are open", func(transfer mcpserver.TransferOut) bool {
			return transfer.State == "transferring"
		})
		for i, leg := range legs {
			if events := c.RelayClientEvents(t, "hostB", leg); events.Closed {
				t.Fatalf("stalled leg %d closed before the transfer's connection was admitted", i)
			}
		}
		// The target declined no dial.
		records, _ := relay.ConnLog(t)
		for _, record := range records {
			if record.Time.After(openedAt) && (record.Kind == "refused" || record.Kind == "dial_failed") {
				t.Fatalf("the relay recorded a refused or failed dial after the stalled legs opened: %+v", record)
			}
		}

		done := filePathAwaitCompleted(t, receiver, offer.OfferID, filePathNoticeBound)
		filePathReceived(t, hostB, done, sourceSHA)
	})
}

// TestREQFileTransfer042_RelinkClosesNewest checks that when the relay refuses
// to re-establish a relayed link because the relay user's connections are all
// in use, the Broker closes its newest relayed file-transfer connection, the
// link comes back and the interrupted transfer completes intact.
func TestREQFileTransfer042_RelinkClosesNewest(t *testing.T) {
	t.Parallel()
	// A real relay releases a cut connection's slot before any redial can
	// arrive, so the refusal itself is scripted with the faulty relay: its dial
	// answer reports the user limit the acceptance names. The Broker's behavior
	// on that refusal, closing its newest relayed file-transfer connection and
	// resuming once the link returns, is what this test checks.
	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net"), "relay1"}})
	if err != nil {
		t.Fatalf("issuing the faulty relay certificate: %v", err)
	}
	faultyAddr := net.JoinHostPort(c.Addr("relay1", "net"), "17444")
	faulty := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
		Listen:  ":17444",
		Address: faultyAddr,
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	filePathStartBrokerWithEntry(t, hostA, "fileA", "", "files:\n  bandwidth: 1048576", harness.RelayEntry{Name: "faulty", Address: faultyAddr, APIKey: relayInfraFaultyKey, Register: true})
	filePathStartBrokerWithEntry(t, hostB, "fileB", "", "files:\n  bandwidth: 1048576", harness.RelayEntry{Name: "faulty", Address: faultyAddr, APIKey: relayInfraFaultyKey, Register: false})
	harness.Eventually(t, harness.EventTimeout, "the Broker registers at the faulty relay", func() (bool, string) {
		return faulty.Registered(t, relayInfraRendezvousID(t, faultyAddr, chatHostFingerprint(t, hostA))), "not registered"
	})
	c.BlockPair(t, "hostA", "hostB")
	filePathPairViaRelay(t, hostB, hostA, "fileB", "fileA")

	sender, _ := filePathAgent(t, hostA, "alpha", hostA.Workspace(t, "plain", "", ""), nil)
	receiver, receiverOut := filePathAgent(t, hostB, "beta", hostB.Workspace(t, "plain", "", ""), nil)
	const size = 32 << 20
	source := filepath.Join(hostA.AccountHome(), "relink.bin")
	filePathCreateZeros(t, hostA, source, size)
	sourceSHA := filePathSHA(t, hostA, source)

	// The link is the only relay-data connection before the transfers.
	var linkConn harness.DialConn
	harness.Eventually(t, harness.EventTimeout, "the relayed link holds a data connection", func() (bool, string) {
		conns := filePathRelayDataConns(t, c.DialProxy(t, "hostA"), faultyAddr)
		if len(conns) != 1 {
			return false, fmt.Sprintf("%d relay-data connections", len(conns))
		}
		linkConn = conns[0]
		return true, ""
	})

	// Open the two file-transfer connections in order: the second is the newer.
	openTransfer := func(wantConns int) (string, harness.DialConn) {
		t.Helper()
		offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
		object := filePathWaitEvent(t, receiver, "offered", filePathNoticeBound)
		if got := filePathOfferID(t, object); got != offer.OfferID {
			t.Fatalf("the offered notice names offer %q, want %q", got, offer.OfferID)
		}
		fileSendAccept(t, receiver, offer.OfferID)
		var conn harness.DialConn
		harness.Eventually(t, harness.EventTimeout, "the file-transfer connection joins the link", func() (bool, string) {
			conns := filePathRelayDataConns(t, c.DialProxy(t, "hostA"), faultyAddr)
			if len(conns) != wantConns {
				return false, fmt.Sprintf("%d relay-data connections", len(conns))
			}
			for _, candidate := range conns {
				if candidate.ID != linkConn.ID {
					conn = candidate
				}
			}
			return true, ""
		})
		filePathWaitCondition(t, receiver, offer.OfferID, 30*time.Second, "the relayed transfer runs", func(transfer mcpserver.TransferOut) bool {
			return transfer.State == "transferring"
		})
		return offer.OfferID, conn
	}
	firstOffer, firstConn := openTransfer(2)
	secondOffer, secondConn := openTransfer(3)
	if !secondConn.ConnectedAt.After(firstConn.ConnectedAt) {
		t.Fatalf("the second file-transfer connection connected at %s, not after the first at %s", secondConn.ConnectedAt, firstConn.ConnectedAt)
	}

	// Refuse every dial as the relay user's limit, and cut the link.
	faulty.RefuseEndpoint(t, "dials", harness.FaultyRefusal{
		Code:   "user_limit",
		Limit:  "relayed_connections",
		Status: 429,
	})
	c.DialProxy(t, "hostA").Reset(harness.DialMatch{Local: linkConn.Local, Remote: linkConn.Remote})

	// The Broker closes its newest file-transfer connection; the older one stays
	// open.
	harness.Eventually(t, harness.EventTimeout, "the Broker closes the newer file-transfer connection", func() (bool, string) {
		for _, conn := range filePathRelayDataConnsAll(t, c.DialProxy(t, "hostA"), faultyAddr) {
			if conn.ID == secondConn.ID {
				return conn.State == "closed", "the newer file-transfer connection is " + conn.State
			}
		}
		return false, "the newer file-transfer connection is not listed"
	})
	for _, conn := range filePathRelayDataConnsAll(t, c.DialProxy(t, "hostA"), faultyAddr) {
		if conn.ID == firstConn.ID && conn.State != "open" {
			t.Fatalf("the older file-transfer connection is %s, want it left open", conn.State)
		}
	}
	filePathWaitCondition(t, receiver, firstOffer, filePathListWaitBound, "the older transfer is still running", func(transfer mcpserver.TransferOut) bool {
		return transfer.State == "transferring" && transfer.Bytes < int64(size)
	})

	// Once the relay stops refusing, the link returns and both transfers finish.
	faulty.RefuseEndpoint(t, "dials", harness.FaultyRefusal{})
	harness.Eventually(t, harness.EventTimeout, "the link is re-established", func() (bool, string) {
		if !rdcLists(t, hostA, chatHostFingerprint(t, hostB)) {
			return false, "the peer is not connected"
		}
		for _, conn := range filePathRelayDataConns(t, c.DialProxy(t, "hostA"), faultyAddr) {
			if conn.ID != linkConn.ID && conn.ID != firstConn.ID && conn.ID != secondConn.ID {
				return true, ""
			}
		}
		return false, "no new link connection is open"
	})
	for _, offerID := range []string{firstOffer, secondOffer} {
		done := filePathAwaitCompleted(t, receiver, offerID, 3*time.Minute)
		filePathReceived(t, hostB, done, sourceSHA)
	}
}

// TestREQRelay134_FileConnectionBandwidth checks that the relay limits each
// file-type connection to limits.file_connection_bandwidth in each direction
// while the relayed link keeps carrying a message, and that without
// configuration two relayed transfers of one relay user together stay within
// the relay user's 1 MiB/s bandwidth.
func TestREQRelay134_FileConnectionBandwidth(t *testing.T) {
	t.Parallel()

	t.Run("file connection limit and link message", func(t *testing.T) {
		t.Parallel()
		relayConfig := "limits:\n  bandwidth: 4194304\n  link_connection_bandwidth: 1048576\n  file_connection_bandwidth: 262144\nrelay:\n  bandwidth: 4194304"
		p := filePathRelayPairUp(t, relayConfig, "", "", "b")
		sender, _ := filePathAgent(t, p.a, "alpha", p.a.Workspace(t, "plain", "", ""), nil)
		receiver, receiverOut := filePathAgent(t, p.b, "beta", p.b.Workspace(t, "plain", "", ""), nil)
		source := filepath.Join(p.a.AccountHome(), "relay-134.bin")
		filePathCreateZeros(t, p.a, source, 16<<20)
		sourceSHA := filePathSHA(t, p.a, source)
		offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
		filePathAccept(t, receiver)
		accepted := time.Now()
		filePathWaitCondition(t, receiver, offer.OfferID, 30*time.Second, "the transfer runs", func(transfer mcpserver.TransferOut) bool {
			return transfer.State == "transferring"
		})
		message := "message-during-relayed-transfer"
		messageAt := time.Now()
		sender.Call(t, "send_message", map[string]any{"to": receiverOut.SelfUniqueAddress, "message": message}).MustOK(t)
		frame := receiver.WaitFrame(t, 15*time.Second)
		if !strings.Contains(frame.Content, message) {
			t.Fatalf("the receiver got %q, want the link message %q", frame.Content, message)
		}
		if elapsed := time.Since(messageAt); elapsed > 10*time.Second {
			t.Fatalf("the link message took %s while the file transfer ran, want within 10s", elapsed)
		}
		done := filePathAwaitCompleted(t, receiver, offer.OfferID, 3*time.Minute)
		if elapsed := time.Since(accepted); elapsed < 60*time.Second {
			t.Fatalf("the 16 MiB relayed transfer took %s, want at least 60s", elapsed)
		} else if elapsed > 90*time.Second {
			t.Fatalf("the 16 MiB relayed transfer took %s, want at most 90s (16 MiB at 256 KiB/s permits about 64s, and the bound allows up to 40%% more)", elapsed)
		}
		filePathReceived(t, p.b, done, sourceSHA)
	})

	t.Run("two transfers share the user bandwidth", func(t *testing.T) {
		t.Parallel()
		p := filePathRelayPairUp(t, "", "", "", "b")
		sender, _ := filePathAgent(t, p.a, "alpha", p.a.Workspace(t, "plain", "", ""), nil)
		receiver, receiverOut := filePathAgent(t, p.b, "beta", p.b.Workspace(t, "plain", "", ""), nil)
		source := filepath.Join(p.a.AccountHome(), "relay-134-shared.bin")
		filePathCreateZeros(t, p.a, source, 16<<20)

		var linkID string
		harness.Eventually(t, harness.EventTimeout, "the relayed link holds a data connection", func() (bool, string) {
			conns := filePathRelayDataConns(t, p.proxyA, p.relay.Address())
			if len(conns) != 1 {
				return false, fmt.Sprintf("%d relay-data connections", len(conns))
			}
			linkID = conns[0].ID
			return true, ""
		})
		want := map[string]bool{}
		for i := 0; i < 2; i++ {
			offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
			want[offer.OfferID] = true
		}
		filePathAcceptOffers(t, receiver, want)

		var ids []string
		harness.Eventually(t, harness.EventTimeout, "two file-transfer connections carry data", func() (bool, string) {
			ids = ids[:0]
			for _, conn := range filePathRelayDataConns(t, p.proxyA, p.relay.Address()) {
				if conn.ID == linkID {
					continue
				}
				if conn.BytesUp < 1<<20 {
					return false, fmt.Sprintf("file connection %s forwarded %d bytes", conn.ID, conn.BytesUp)
				}
				ids = append(ids, conn.ID)
			}
			return len(ids) == 2, fmt.Sprintf("%d file-transfer connections", len(ids))
		})
		sample := func() map[string]int64 {
			got := map[string]int64{}
			for _, conn := range filePathRelayDataConns(t, p.proxyA, p.relay.Address()) {
				if conn.ID != linkID {
					got[conn.ID] = conn.BytesUp
				}
			}
			return got
		}
		sampled := func() (map[string]int64, time.Time) {
			from := time.Now()
			counts := sample()
			to := time.Now()
			return counts, from.Add(to.Sub(from) / 2)
		}
		before, beforeAt := sampled()
		time.Sleep(10 * time.Second)
		after, afterAt := sampled()
		elapsed := afterAt.Sub(beforeAt)
		// The default per-connection file rate is 512 KiB/s and the default user
		// bandwidth is 1 MiB/s, so the two 512 KiB/s limits and the user limit
		// coincide. The rates are measured over a 10-second steady-state window
		// after each connection forwarded 1 MiB; the relay's token bucket allows
		// a bounded burst and rounds at window edges, so each rate may lie
		// within 15% of 512 KiB/s.
		const perConn = 512 * 1024
		var total float64
		for _, id := range ids {
			delta := after[id] - before[id]
			rate := float64(delta) / elapsed.Seconds()
			total += rate
			if rate < 0.85*perConn || rate > 1.15*perConn {
				t.Fatalf("file connection %s forwarded at %.0f bytes per second, want within 15%% of the 512 KiB/s default (%.0f to %.0f)",
					id, rate, 0.85*perConn, 1.15*perConn)
			}
		}
		if total > 1.15*1024*1024 {
			t.Fatalf("the two relayed transfers forwarded at %.0f bytes per second together, want no more than 1.15 times the relay user's 1 MiB/s", total)
		}
	})
}

// TestREQRelay135_ConnectionType checks that a relayed link and a relayed file
// transfer are each held to the per-connection limit of their declared type, and
// that a dial request without a connection type is refused as invalid without
// notifying the target, while the target's record names the declared type.
func TestREQRelay135_ConnectionType(t *testing.T) {
	t.Parallel()
	relayConfig := "limits:\n  bandwidth: 8388608\n  link_connection_bandwidth: 1048576\n  file_connection_bandwidth: 65536\nrelay:\n  bandwidth: 67108864"
	p := filePathRelayPairUp(t, relayConfig, "", "", "b")

	sender, _ := filePathAgent(t, p.a, "alpha", p.a.Workspace(t, "plain", "", ""), nil)
	receiver, receiverOut := filePathAgent(t, p.b, "beta", p.b.Workspace(t, "plain", "", ""), nil)
	source := filepath.Join(p.a.AccountHome(), "relay-135.bin")
	filePathCreateZeros(t, p.a, source, 1<<20)
	sourceSHA := filePathSHA(t, p.a, source)
	offer := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
	filePathAccept(t, receiver)
	accepted := time.Now()
	filePathWaitCondition(t, receiver, offer.OfferID, 30*time.Second, "the transfer runs", func(transfer mcpserver.TransferOut) bool {
		return transfer.State == "transferring"
	})
	message := "message-over-the-link"
	messageAt := time.Now()
	sender.Call(t, "send_message", map[string]any{"to": receiverOut.SelfUniqueAddress, "message": message}).MustOK(t)
	frame := receiver.WaitFrame(t, 15*time.Second)
	if !strings.Contains(frame.Content, message) {
		t.Fatalf("the receiver got %q, want the link message %q", frame.Content, message)
	}
	if elapsed := time.Since(messageAt); elapsed > 10*time.Second {
		t.Fatalf("the link message took %s under the 1 MiB/s link limit, want within 10s", elapsed)
	}
	done := filePathAwaitCompleted(t, receiver, offer.OfferID, 3*time.Minute)
	if elapsed := time.Since(accepted); elapsed < 14*time.Second {
		t.Fatalf("the 1 MiB file transfer took %s at the 64 KiB/s file limit, want at least 14s", elapsed)
	} else if elapsed > 30*time.Second {
		t.Fatalf("the 1 MiB file transfer took %s, want at most 30s for 16s of data", elapsed)
	}
	filePathReceived(t, p.b, done, sourceSHA)

	// A 750 000-byte inline file rides the link, which holds it to its link
	// limit of 1 MiB/s rather than the 64 KiB/s file limit: it arrives within
	// 5 seconds of the accept, where 64 KiB/s would need about 12 seconds.
	inlinePath := filepath.Join(p.a.AccountHome(), "inline-over-link.bin")
	filePathCreateZeros(t, p.a, inlinePath, 750_000)
	inlineSHA := filePathSHA(t, p.a, inlinePath)
	inline := filePathSend(t, sender, receiverOut.SelfUniqueAddress, inlinePath)
	if inline.Delivery != "inline" {
		t.Fatalf("the 750000-byte file uses delivery %q, want inline", inline.Delivery)
	}
	object := filePathWaitEvent(t, receiver, "offered", filePathNoticeBound)
	if got := filePathOfferID(t, object); got != inline.OfferID {
		t.Fatalf("the offered notice names offer %q, want %q", got, inline.OfferID)
	}
	fileSendAccept(t, receiver, inline.OfferID)
	inlineAccepted := time.Now()
	filePathWaitEvent(t, receiver, "received", 30*time.Second)
	if elapsed := time.Since(inlineAccepted); elapsed > 5*time.Second {
		t.Fatalf("the 750000-byte inline file took %s over the 1 MiB/s link, want within 5s (64 KiB/s would need about 12s)", elapsed)
	}
	inlineDone := filePathAwaitCompleted(t, receiver, inline.OfferID, filePathListWaitBound)
	filePathReceived(t, p.b, inlineDone, inlineSHA)

	// The scripted target records each dial notification's declared type; a
	// request without a type is refused and notifies nobody.
	fingerprint := p.c.RelayClientIdentity(t, "hostB", "purpose-target")
	targetID := relayInfraRendezvousID(t, p.relay.Address(), fingerprint)
	keyTarget := filePathRelayUser(t, p.relay, "target-user")
	keyDialer := filePathRelayUser(t, p.relay, "dialer-user")
	filePathRelayWait(t, p.relay, 4, false)
	registration := p.c.RelayClientOpen(t, "hostB", harness.RelayClientLegSpec{
		Identity:   "purpose-target",
		Addr:       p.relay.Address(),
		Kind:       "register",
		APIKey:     keyTarget,
		ClaimedID:  targetID,
		AutoAccept: true,
		Bound:      15 * time.Second,
	})
	if registration.Answer.Kind != "registered" {
		t.Fatalf("the scripted target registration answered %q (%s), want registered", registration.Answer.Kind, registration.Answer.Reason)
	}
	for _, declared := range []string{"file", "link"} {
		dial := p.c.RelayClientOpen(t, "hostB", harness.RelayClientLegSpec{
			Addr:    p.relay.Address(),
			Kind:    "dial",
			APIKey:  keyDialer,
			DialID:  targetID,
			Purpose: declared,
			Bound:   15 * time.Second,
		})
		if dial.Answer.Kind != "joined" {
			t.Fatalf("the %s-purpose dial answered %q (%s), want joined", declared, dial.Answer.Kind, dial.Answer.Reason)
		}
		harness.Eventually(t, harness.EventTimeout, "the target records the "+declared+" dial's declared type", func() (bool, string) {
			for _, event := range p.c.RelayClientEvents(t, "hostB", registration.Leg).Events {
				if event.Kind == "dial" && event.DialID == dial.Answer.DialID {
					return event.Purpose == declared, "the recorded purpose is " + event.Purpose
				}
			}
			return false, "no dial event recorded"
		})
	}

	before := 0
	for _, event := range p.c.RelayClientEvents(t, "hostB", registration.Leg).Events {
		if event.Kind == "dial" {
			before++
		}
	}
	invalid := p.c.RelayClientOpen(t, "hostB", harness.RelayClientLegSpec{
		Addr:      p.relay.Address(),
		Kind:      "dial",
		APIKey:    keyDialer,
		DialID:    targetID,
		NoPurpose: true,
		Bound:     15 * time.Second,
	})
	if invalid.Answer.Kind != "refused" || invalid.Answer.Reason != "bad_request" {
		t.Fatalf("a dial without a connection type answered %q (%s), want refused bad_request", invalid.Answer.Kind, invalid.Answer.Reason)
	}
	harness.Consistently(t, time.Second, "no dial notification reaches the target", func() (bool, string) {
		n := 0
		for _, event := range p.c.RelayClientEvents(t, "hostB", registration.Leg).Events {
			if event.Kind == "dial" {
				n++
			}
		}
		return n == before, fmt.Sprintf("%d dial events, want %d", n, before)
	})
}
