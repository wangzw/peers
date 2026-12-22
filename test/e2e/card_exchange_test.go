//go:build e2e

package e2e

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/directory"
	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// ceExportCard runs peers broker card on a local node and returns the card text.
func ceExportCard(t *testing.T, d *discNode) string {
	t.Helper()
	res := sdRun(t, d, "broker", "card")
	if res.ExitCode != 0 {
		t.Fatalf("%s: peers broker card exited %d\nstdout: %s\nstderr: %s", d.name, res.ExitCode, res.Stdout, res.Stderr)
	}
	card := strings.TrimSpace(res.Stdout)
	if card == "" || strings.Contains(card, "\n") || !strings.HasPrefix(card, "pcard1.") {
		t.Fatalf("%s: peers broker card printed %q, want one pcard1 card", d.name, res.Stdout)
	}
	return card
}

func ceAddCard(t *testing.T, d *discNode, card, role string, extra ...string) harness.ExecResult {
	t.Helper()
	args := []string{"broker", "add", card, "--role", role}
	args = append(args, extra...)
	return sdRun(t, d, args...)
}

func ceMustAdd(t *testing.T, d *discNode, card, role string, extra ...string) harness.ExecResult {
	t.Helper()
	res := ceAddCard(t, d, card, role, extra...)
	if res.ExitCode != 0 {
		t.Fatalf("%s: peers broker add --role %s exited %d\nstdout: %s\nstderr: %s", d.name, role, res.ExitCode, res.Stdout, res.Stderr)
	}
	return res
}

func ceParseCard(t *testing.T, card string) pairing.CardInfo {
	t.Helper()
	info, err := directory.ParseCard(card)
	if err != nil {
		t.Fatalf("parsing the exported card: %v", err)
	}
	return info
}

func ceBrokerListJSON(t *testing.T, d *discNode) string {
	t.Helper()
	res := sdRun(t, d, "broker", "list", "--json")
	if res.ExitCode != 0 {
		t.Fatalf("%s: peers broker list --json exited %d\nstdout: %s\nstderr: %s", d.name, res.ExitCode, res.Stdout, res.Stderr)
	}
	return res.Stdout
}

func ceBrokerDetail(t *testing.T, d *discNode, alias string) string {
	t.Helper()
	res := sdRun(t, d, "broker", "list")
	if res.ExitCode != 0 {
		t.Fatalf("%s: peers broker list exited %d\nstdout: %s\nstderr: %s", d.name, res.ExitCode, res.Stdout, res.Stderr)
	}
	header, rows, ok := sdSplitTable(res.Stdout)
	if !ok {
		t.Fatalf("%s: peers broker list did not print a table:\n%s", d.name, res.Stdout)
	}
	detailColumn := sdColumnIndex(header, "DETAIL")
	if detailColumn < 0 {
		t.Fatalf("%s: peers broker list has no DETAIL column: %v", d.name, header)
	}
	row := sdRowByAlias(header, rows, alias)
	if row == nil {
		t.Fatalf("%s: peers broker list has no row for %s:\n%s", d.name, alias, res.Stdout)
	}
	return row[detailColumn]
}

func ceCardParts(t *testing.T, card string) (string, string, string) {
	t.Helper()
	parts := strings.Split(card, ".")
	if len(parts) != 3 {
		t.Fatalf("card has %d parts, want 3", len(parts))
	}
	return parts[0], parts[1], parts[2]
}

func ceChangedSignatureCard(t *testing.T, card string) string {
	t.Helper()
	prefix, raw, sig := ceCardParts(t, card)
	changed := []byte(sig)
	if changed[0] == 'A' {
		changed[0] = 'B'
	} else {
		changed[0] = 'A'
	}
	return prefix + "." + raw + "." + string(changed)
}

func ceChangedAliasCard(t *testing.T, card, alias string) string {
	t.Helper()
	prefix, rawEnc, sig := ceCardParts(t, card)
	raw, err := base64.RawURLEncoding.DecodeString(rawEnc)
	if err != nil {
		t.Fatalf("decoding card raw bytes: %v", err)
	}
	body := new(directorypb.RecordBody)
	if err := proto.Unmarshal(raw, body); err != nil {
		t.Fatalf("decoding card record body: %v", err)
	}
	if body.GetBrokerCard() == nil {
		t.Fatal("card carries no BrokerCard payload")
	}
	body.GetBrokerCard().Alias = alias
	raw, err = proto.MarshalOptions{Deterministic: true}.Marshal(body)
	if err != nil {
		t.Fatalf("encoding changed card body: %v", err)
	}
	return prefix + "." + base64.RawURLEncoding.EncodeToString(raw) + "." + sig
}

func ceFindPeer(brokers []*localpb.BrokerInfo, fpHex string) (*localpb.BrokerInfo, int) {
	var found *localpb.BrokerInfo
	count := 0
	for _, broker := range brokers {
		if hex.EncodeToString(broker.GetFingerprint()) == fpHex {
			count++
			found = broker
		}
	}
	return found, count
}

type cePeerAddJSON struct {
	Format      int    `json:"format"`
	Fingerprint string `json:"fingerprint"`
	Alias       string `json:"alias"`
	Role        string `json:"role"`
	OtherRole   string `json:"other_role"`
	Replaced    bool   `json:"replaced"`
	Usable      bool   `json:"usable"`
}

func ceAddJSON(t *testing.T, d *discNode, card, role string) (cePeerAddJSON, harness.ExecResult) {
	t.Helper()
	res := ceAddCard(t, d, card, role, "--json")
	if res.ExitCode != 0 {
		t.Fatalf("%s: peers broker add --json exited %d\nstdout: %s\nstderr: %s", d.name, res.ExitCode, res.Stdout, res.Stderr)
	}
	doc := decodeOneLineJSON[cePeerAddJSON](t, "peers broker add --json", res.Stdout)
	return doc, res
}

// TestCardExchange covers card exchange on user Brokers without a relay:
// adding a peer from a card links both sides, adding a dialer's card first stops
// until both hold each other's cards, replacing a peer changes its role, an
// ephemeral peer becomes persistent when its card is added, refused cards change
// nothing, and the JSON output reports the documented members.
func TestCardExchange(t *testing.T) {
	t.Parallel()

	t.Run("REQ-broker-pairing-076", func(t *testing.T) {
		t.Run("acceptor adds first then dialer links", func(t *testing.T) {
			b := discNewNode(t, "card-076-b1", "", false)
			c := discNewNode(t, "card-076-c1", "", false)
			cardB := ceExportCard(t, b)
			cardC := ceExportCard(t, c)
			infoB, infoC := ceParseCard(t, cardB), ceParseCard(t, cardC)

			ceMustAdd(t, c, cardB, "acceptor")
			ceMustAdd(t, b, cardC, "dialer")

			discWaitConnected(t, b, infoC.Alias, localpb.PeerRole_PEER_ROLE_DIALER, time.Minute)
			discWaitConnected(t, c, infoB.Alias, localpb.PeerRole_PEER_ROLE_ACCEPTOR, time.Minute)
		})

		t.Run("dialer added first is refused and stops", func(t *testing.T) {
			a := discNewNode(t, "card-076-a2", "", false)
			b := discNewNode(t, "card-076-b2", "", false)
			cardA := ceExportCard(t, a)
			cardB := ceExportCard(t, b)
			infoA, infoB := ceParseCard(t, cardA), ceParseCard(t, cardB)

			ceMustAdd(t, b, cardA, "dialer")

			wantDetail := infoA.Alias + " does not hold this Broker as its peer: it has not added this Broker's card, or it removed it; redialing has stopped; after it adds this Broker's card with --role acceptor, add its card here again or run peers broker connect " + infoA.Alias
			discWaitBroker(t, b, infoA.Fingerprint.String(), time.Minute, func(broker *localpb.BrokerInfo) string {
				if !broker.GetIsPeer() {
					return "the peer is not listed as a peer"
				}
				if broker.GetStatusDetail() != wantDetail {
					return fmt.Sprintf("status_detail is %q, want %q", broker.GetStatusDetail(), wantDetail)
				}
				return ""
			})
			if got := ceBrokerDetail(t, b, infoA.Alias); got != wantDetail {
				t.Fatalf("peers broker list DETAIL for %s is %q, want %q", infoA.Alias, got, wantDetail)
			}

			ceMustAdd(t, a, cardB, "acceptor")
			res := ceMustAdd(t, b, cardA, "dialer")
			if !strings.Contains(res.Stdout, "Replaced the peer ") {
				t.Errorf("peers broker add output = %q, want the replaced line", res.Stdout)
			}

			discWaitConnected(t, b, infoA.Alias, localpb.PeerRole_PEER_ROLE_DIALER, time.Minute)
			discWaitConnected(t, a, infoB.Alias, localpb.PeerRole_PEER_ROLE_ACCEPTOR, time.Minute)
		})
	})

	t.Run("REQ-broker-pairing-062 card-added peer that never links", func(t *testing.T) {
		a := discNewNode(t, "card-062-a", "", false)
		b := discNewNode(t, "card-062-b", "", false)
		cardA := ceExportCard(t, a)
		infoA := ceParseCard(t, cardA)
		s := srSession(t, b.Node, "b1")
		defer s.End(t)

		addedAt := time.Now()
		ceMustAdd(t, b, cardA, "acceptor")

		// list_brokers reports the never-linked state and detail.
		r := s.Call(t, "list_brokers", nil)
		r.MustOK(t)
		out, err := harness.Decode[mcpserver.ListBrokersOut](string(r.Structured))
		if err != nil {
			t.Fatalf("decoding list_brokers: %v", err)
		}
		entry, ok := findBrokerOut(out.Brokers, infoA.Alias)
		if !ok {
			t.Fatalf("list_brokers does not list %s: %+v", infoA.Alias, out.Brokers)
		}
		if !entry.IsPeer || entry.LocalRole != "acceptor" || entry.LinkState != "waiting" {
			t.Errorf("list_brokers entry = %+v, want peer with role acceptor and link_state waiting", entry)
		}
		if entry.Reachability != "unreachable" {
			t.Errorf("list_brokers reachability = %q (detail %q), want unreachable", entry.Reachability, entry.StatusDetail)
		}
		if entry.StatusDetail != prStartupReason {
			t.Errorf("list_brokers status_detail = %q, want %q", entry.StatusDetail, prStartupReason)
		}
		if entry.ReachabilitySince == "" {
			t.Error("list_brokers reachability_since is empty")
		} else if since, err := time.Parse(time.RFC3339, entry.ReachabilitySince); err != nil {
			t.Errorf("list_brokers reachability_since is not RFC 3339: %q", entry.ReachabilitySince)
		} else if since.Before(addedAt.Truncate(time.Second).Add(-time.Second)) {
			t.Errorf("list_brokers reachability_since %s is earlier than the add at %s", entry.ReachabilitySince, addedAt)
		}

		// peers broker list shows the same reachability, since time and detail.
		header, rows := sdBrokerList(t, b)
		reachAt, sinceAt, detailAt := sdColumnIndex(header, "REACHABILITY"), sdColumnIndex(header, "SINCE"), sdColumnIndex(header, "DETAIL")
		if reachAt < 0 || sinceAt < 0 || detailAt < 0 {
			t.Fatalf("peers broker list has no REACHABILITY, SINCE or DETAIL column: %v", header)
		}
		row := sdRowByAlias(header, rows, infoA.Alias)
		if row == nil {
			t.Fatalf("peers broker list has no row for %s", infoA.Alias)
		}
		if row[reachAt] != "unreachable" {
			t.Errorf("peers broker list REACHABILITY = %q (DETAIL %q), want unreachable", row[reachAt], row[detailAt])
		}
		if row[detailAt] != prStartupReason {
			t.Errorf("peers broker list DETAIL = %q, want %q", row[detailAt], prStartupReason)
		}
		if row[sinceAt] != entry.ReachabilitySince {
			t.Errorf("peers broker list SINCE = %q, want %q", row[sinceAt], entry.ReachabilitySince)
		}

		// A send to the peer states the same reason at once.
		res, _ := srSendWithin(t, s, "a1@"+infoA.Alias, srMark("card-never-linked-"))
		res.MustCode(t, "peer_unreachable")
		if !strings.Contains(res.Text, "latest reason: "+prStartupReason) {
			t.Errorf("send error %q does not state latest reason %q", res.Text, prStartupReason)
		}
	})

	t.Run("REQ-broker-pairing-073", func(t *testing.T) {
		t.Run("replaces a dialer with an acceptor", func(t *testing.T) {
			a := discNewNode(t, "card-073-a", "", false)
			b := discNewNode(t, "card-073-b", "", false)
			cardA := ceExportCard(t, a)
			cardB := ceExportCard(t, b)
			infoA := ceParseCard(t, cardA)
			infoB := ceParseCard(t, cardB)

			ceMustAdd(t, a, cardB, "acceptor")
			ceMustAdd(t, b, cardA, "dialer")
			discWaitConnected(t, b, infoA.Alias, localpb.PeerRole_PEER_ROLE_DIALER, time.Minute)
			discWaitConnected(t, a, infoB.Alias, localpb.PeerRole_PEER_ROLE_ACCEPTOR, time.Minute)

			res := ceMustAdd(t, b, cardA, "acceptor")
			if !strings.Contains(res.Stdout, "Replaced the peer "+infoA.Alias) {
				t.Errorf("peers broker add output = %q, want Replaced for %s", res.Stdout, infoA.Alias)
			}
			if !strings.Contains(res.Stdout, "this side is the acceptor.") {
				t.Errorf("peers broker add output = %q, want the acceptor role", res.Stdout)
			}

			harness.Eventually(t, time.Minute, "B lists A once as its acceptor", func() (bool, string) {
				brokers, state := discList(t, b)
				if state != "" {
					return false, state
				}
				entry, count := ceFindPeer(brokers, infoA.Fingerprint.String())
				if count != 1 {
					return false, fmt.Sprintf("B lists A %d times, want once", count)
				}
				if entry.GetRole() != localpb.PeerRole_PEER_ROLE_ACCEPTOR {
					return false, fmt.Sprintf("B's role is %v, want ACCEPTOR", entry.GetRole())
				}
				if entry.GetLinkState() != localpb.LinkState_LINK_STATE_WAITING {
					return false, fmt.Sprintf("link_state is %v, want WAITING", entry.GetLinkState())
				}
				return true, ""
			})

			harness.Consistently(t, 3*time.Second, "B makes no further connection to A", func() (bool, string) {
				brokers, state := discList(t, b)
				if state != "" {
					return false, state
				}
				entry, count := ceFindPeer(brokers, infoA.Fingerprint.String())
				if count != 1 {
					return false, fmt.Sprintf("B lists A %d times, want once", count)
				}
				if entry.GetRole() != localpb.PeerRole_PEER_ROLE_ACCEPTOR {
					return false, fmt.Sprintf("B's role is %v, want ACCEPTOR", entry.GetRole())
				}
				if entry.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
					return false, "B is connected to A"
				}
				if entry.GetLinkState() != localpb.LinkState_LINK_STATE_WAITING {
					return false, fmt.Sprintf("link_state is %v, want WAITING", entry.GetLinkState())
				}
				return true, ""
			})
		})

		t.Run("an ephemeral peer becomes persistent from its card", func(t *testing.T) {
			b := discNewNode(t, "card-073e-b", "", false)
			ephemeral := startEphemeralFakePeer(t)
			ephemeral.Pair(t, b.addr, hostilePairKey(t, b))
			ephemeral.WaitLinked(t, harness.EventTimeout)

			discWaitBroker(t, b, ephemeral.fingerprint, time.Minute, func(broker *localpb.BrokerInfo) string {
				if !broker.GetIsPeer() {
					return "the ephemeral peer is not listed as a peer"
				}
				if !broker.GetEphemeral() {
					return "the peer is not marked ephemeral before its card is added"
				}
				return ""
			})

			card := ephemeral.Card(t)
			info := ceParseCard(t, card)
			if info.Fingerprint.String() != ephemeral.fingerprint {
				t.Fatalf("the card fingerprint is %s, want %s", info.Fingerprint.String(), ephemeral.fingerprint)
			}
			res := ceMustAdd(t, b, card, "acceptor")
			if !strings.Contains(res.Stdout, "Replaced the peer ") {
				t.Errorf("peers broker add output = %q, want the replaced line", res.Stdout)
			}

			discWaitBroker(t, b, ephemeral.fingerprint, time.Minute, func(broker *localpb.BrokerInfo) string {
				if !broker.GetIsPeer() {
					return "the peer is not listed as a peer after its card is added"
				}
				if broker.GetEphemeral() {
					return "the peer is still ephemeral after its card is added"
				}
				return ""
			})

			b.StopBroker(t, syscall.SIGTERM)
			b.start(t)
			discWaitBroker(t, b, ephemeral.fingerprint, time.Minute, func(broker *localpb.BrokerInfo) string {
				if !broker.GetIsPeer() {
					return "the peer is not listed as a peer after the restart"
				}
				if broker.GetEphemeral() {
					return "the peer is ephemeral after the restart"
				}
				return ""
			})
		})
	})

	t.Run("REQ-broker-pairing-074", func(t *testing.T) {
		a := discNewNode(t, "card-074-a", "", false)
		b := discNewNode(t, "card-074-b", "", false)
		good := ceExportCard(t, a)
		own := ceExportCard(t, b)
		before := ceBrokerListJSON(t, b)

		cases := []struct {
			name string
			card string
			want string
		}{
			{"a character of the signature changed", ceChangedSignatureCard(t, good), "signature"},
			{"alias altered after signing", ceChangedAliasCard(t, good, "tampered-alias"), "signature"},
			{"truncated card", good[:len(good)/2], "invalid card"},
			{"arbitrary text", "not a broker card", "invalid card"},
			{"this Broker's own card", own, "own card"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				res := ceAddCard(t, b, tc.card, "acceptor")
				if res.ExitCode != 1 {
					t.Fatalf("peers broker add exited %d, want 1\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
				}
				if res.Stdout != "" {
					t.Errorf("refused add wrote to standard output: %q", res.Stdout)
				}
				if strings.TrimSpace(res.Stderr) == "" {
					t.Error("refused add wrote no reason to standard error")
				}
				if !strings.Contains(res.Stderr, tc.want) {
					t.Errorf("standard error %q does not contain %q", res.Stderr, tc.want)
				}
				if after := ceBrokerListJSON(t, b); after != before {
					t.Fatalf("peers broker list changed after the refused card:\nbefore: %s\nafter:  %s", before, after)
				}
			})
		}
	})

	t.Run("REQ-broker-pairing-079", func(t *testing.T) {
		b := discNewNode(t, "card-079-b", "", false)
		c := discNewNode(t, "card-079-c", "", false)
		cardC := ceExportCard(t, c)
		infoC := ceParseCard(t, cardC)

		doc, _ := ceAddJSON(t, b, cardC, "dialer")
		if doc.Format != 1 || doc.Fingerprint != infoC.Fingerprint.String() || doc.Alias != infoC.Alias ||
			doc.Role != "dialer" || doc.OtherRole != "acceptor" || doc.Replaced || !doc.Usable {
			t.Fatalf("first add JSON = %+v, want format 1, fingerprint %s, alias %s, dialer/acceptor, replaced false, usable true",
				doc, infoC.Fingerprint.String(), infoC.Alias)
		}

		doc, _ = ceAddJSON(t, b, cardC, "acceptor")
		if doc.Role != "acceptor" || doc.OtherRole != "dialer" || !doc.Replaced || !doc.Usable {
			t.Fatalf("second add JSON = %+v, want acceptor/dialer, replaced true, usable true", doc)
		}

		noAddress := startFakePeer(t)
		noAddressCard := noAddress.Card(t)
		infoNoAddress := ceParseCard(t, noAddressCard)
		doc, _ = ceAddJSON(t, b, noAddressCard, "dialer")
		if doc.Format != 1 || doc.Fingerprint != infoNoAddress.Fingerprint.String() ||
			doc.Role != "dialer" || doc.OtherRole != "acceptor" || doc.Replaced || doc.Usable {
			t.Fatalf("add of a card with no address as dialer JSON = %+v, want dialer/acceptor, replaced false, usable false", doc)
		}
		doc, _ = ceAddJSON(t, b, noAddressCard, "acceptor")
		if doc.Role != "acceptor" || doc.OtherRole != "dialer" || !doc.Replaced || doc.Usable {
			t.Fatalf("add of a card with no address as acceptor JSON = %+v, want acceptor/dialer, replaced true, usable false", doc)
		}

		res := ceAddCard(t, b, "not a broker card", "dialer", "--json")
		if res.ExitCode != 1 {
			t.Fatalf("refused card --json exited %d, want 1\nstdout: %s\nstderr: %s", res.ExitCode, res.Stdout, res.Stderr)
		}
		if res.Stdout != "" {
			t.Errorf("refused card --json wrote to standard output: %q", res.Stdout)
		}
		lines := strings.Split(strings.TrimSpace(res.Stderr), "\n")
		if len(lines) != 1 || strings.TrimSpace(lines[0]) == "" {
			t.Errorf("refused card --json standard error = %q, want one reason line", res.Stderr)
		}
	})
}

func ceNodeRun(t *testing.T, host *harness.Node, args ...string) harness.ExecResult {
	t.Helper()
	return host.Exec(t, append([]string{"/usr/local/bin/peers"}, args...), nil)
}

// TestCardExchangeThroughRelay covers adding a dialer card whose only address
// is a relay address this side has no entry for, and the link coming up after
// the relay entry is added with no second peers broker add.
func TestCardExchangeThroughRelay(t *testing.T) {
	t.Parallel()

	const canonicalRelay = "relay1:17444"

	c := harness.Up(t, harness.TopoRelay(2, 1))
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{Address: canonicalRelay})
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay.AddUser(t, "alice")
	keyA, _ := rcaIssueKey(t, relay, "alice")
	relay.AddUser(t, "bob")
	keyB, _ := rcaIssueKey(t, relay, "bob")
	rsWaitKeys(t, relay, 2)

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	configA := harness.ConfigYAML(harness.FastTimers, "broker:\n  listen: \"\"\n  alias: card-relay-a")
	relaysA := harness.RelayEntriesYAML(harness.RelayEntry{
		Name: "r", Address: canonicalRelay, APIKey: keyA, Register: true,
	})
	rcjStartBroker(t, hostA, configA, relaysA)
	rcjStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, "broker:\n  alias: card-relay-b"))
	rcjWaitRegistered(t, relay)

	cardA := ceNodeRun(t, hostA, "broker", "card")
	if cardA.ExitCode != 0 {
		t.Fatalf("peers broker card on hostA exited %d: %s%s", cardA.ExitCode, cardA.Stdout, cardA.Stderr)
	}
	cardB := ceNodeRun(t, hostB, "broker", "card")
	if cardB.ExitCode != 0 {
		t.Fatalf("peers broker card on hostB exited %d: %s%s", cardB.ExitCode, cardB.Stdout, cardB.Stderr)
	}
	textA, textB := strings.TrimSpace(cardA.Stdout), strings.TrimSpace(cardB.Stdout)
	infoA, infoB := ceParseCard(t, textA), ceParseCard(t, textB)
	if len(infoA.Addresses) != 1 || !strings.HasPrefix(infoA.Addresses[0].Addr, "relay://"+canonicalRelay+"/") {
		t.Fatalf("hostA's card addresses = %+v, want only a relay address at %s", infoA.Addresses, canonicalRelay)
	}

	res := ceNodeRun(t, hostA, "broker", "add", textB, "--role", "acceptor")
	if res.ExitCode != 0 {
		t.Fatalf("peers broker add on hostA exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	res = ceNodeRun(t, hostB, "broker", "add", textA, "--role", "dialer")
	if res.ExitCode != 0 {
		t.Fatalf("peers broker add on hostB exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	wantLine := "No address in the card is usable from this side: its relay addresses are at relays this side has no relay entry for; add a relay entry for " + canonicalRelay + " or the link cannot be dialed."
	if !strings.Contains(res.Stdout, wantLine) {
		t.Fatalf("peers broker add output = %q, want line %q", res.Stdout, wantLine)
	}
	brokers, detail := hostB.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("hostB ListBrokers: %s", detail.GetMessage())
	}
	found := false
	for _, broker := range brokers.GetBrokers() {
		if broker.GetAlias() == infoA.Alias && broker.GetIsPeer() {
			found = true
		}
	}
	if !found {
		t.Fatalf("hostB does not record %s as a peer after the add", infoA.Alias)
	}

	keyFile := filepath.Join(hostB.AccountHome(), "relay.key")
	reoWriteKeyFile(t, hostB, keyFile, keyB)
	res = ceNodeRun(t, hostB, "relay", "add", "r", "--address", canonicalRelay, "--key-file", keyFile)
	if res.ExitCode != 0 {
		t.Fatalf("peers relay add on hostB exited %d: %s%s", res.ExitCode, res.Stdout, res.Stderr)
	}

	rcjWaitConnected(t, hostA, infoB.Alias)
	rcjWaitConnected(t, hostB, infoA.Alias)
}

// TestREQBrokerPairing095_AcceptorCardWithoutUsableAddress covers adding as
// acceptor a card whose only address is a relay address at a relay with no
// relay entry here: the peer is recorded, the acceptor's line names that relay
// and says the link returns only when the peer dials this side, and --json
// reports usable false. A card with a direct address and a card whose relay
// address is at a relay with an entry here print no such line and report
// usable true. With --dir P, a persistence directory without a relay entry
// reports the same and records the peer.
func TestREQBrokerPairing095_AcceptorCardWithoutUsableAddress(t *testing.T) {
	t.Parallel()

	const canonicalRelay = "relay1:17444"
	const noUsablePrefix = "No address in the card is usable from this side:"

	c := harness.Up(t, harness.TopoRelay(3, 1))
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{Address: canonicalRelay})
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB", "hostC"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay.AddUser(t, "alice")
	keyA, _ := rcaIssueKey(t, relay, "alice")
	relay.AddUser(t, "bob")
	keyB, _ := rcaIssueKey(t, relay, "bob")
	rsWaitKeys(t, relay, 2)

	hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
	rcjStartBroker(t, hostA,
		harness.ConfigYAML(harness.FastTimers, "broker:\n  listen: \"\"\n  alias: card-095-a"),
		harness.RelayEntriesYAML(harness.RelayEntry{Name: "r", Address: canonicalRelay, APIKey: keyA, Register: true}))
	rcjStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, "broker:\n  alias: card-095-b"))
	rcjStartBroker(t, hostC,
		harness.ConfigYAML(harness.FastTimers, "broker:\n  alias: card-095-c"),
		harness.RelayEntriesYAML(harness.RelayEntry{Name: "r", Address: canonicalRelay, APIKey: keyB, Register: false}))
	rsWaitRegistered(t, relay, 1)

	exportCard := func(host *harness.Node, name string) (string, pairing.CardInfo) {
		res := ceNodeRun(t, host, "broker", "card")
		if res.ExitCode != 0 {
			t.Fatalf("peers broker card on %s exited %d: %s%s", name, res.ExitCode, res.Stdout, res.Stderr)
		}
		text := strings.TrimSpace(res.Stdout)
		return text, ceParseCard(t, text)
	}
	cardA, infoA := exportCard(hostA, "hostA")
	if len(infoA.Addresses) != 1 || !strings.HasPrefix(infoA.Addresses[0].Addr, "relay://"+canonicalRelay+"/") {
		t.Fatalf("hostA's card addresses = %+v, want only a relay address at %s", infoA.Addresses, canonicalRelay)
	}
	cardC, infoC := exportCard(hostC, "hostC")
	hasDirect := false
	for _, addr := range infoC.Addresses {
		if !strings.HasPrefix(addr.Addr, "relay://") {
			hasDirect = true
		}
	}
	if !hasDirect {
		t.Fatalf("hostC's card addresses = %+v, want a direct address", infoC.Addresses)
	}

	runAdd := func(host *harness.Node, name, card, role string, extra ...string) harness.ExecResult {
		args := append([]string{"broker", "add", card, "--role", role}, extra...)
		res := ceNodeRun(t, host, args...)
		if res.ExitCode != 0 {
			t.Fatalf("peers broker add on %s exited %d: %s%s", name, res.ExitCode, res.Stdout, res.Stderr)
		}
		return res
	}

	res := runAdd(hostB, "hostB", cardA, "acceptor")
	wantLine := "No address in the card is usable from this side: its relay addresses are at relays this side has no relay entry for; add a relay entry for " +
		canonicalRelay + ", or this side cannot dial " + infoA.Alias + " and the link returns only when " + infoA.Alias + " dials this side."
	if !strings.Contains(res.Stdout, wantLine) {
		t.Fatalf("peers broker add output = %q, want line %q", res.Stdout, wantLine)
	}

	list := ceNodeRun(t, hostB, "broker", "list", "--json")
	if list.ExitCode != 0 {
		t.Fatalf("peers broker list on hostB exited %d: %s%s", list.ExitCode, list.Stdout, list.Stderr)
	}
	listDoc := decodeOneLineJSON[brokerListJSONDoc](t, "peers broker list --json", list.Stdout)
	entry, ok := findBrokerOut(listDoc.Brokers, infoA.Alias)
	if !ok || !entry.IsPeer || entry.Fingerprint != infoA.Fingerprint.String() || entry.LocalRole != "acceptor" {
		t.Fatalf("peers broker list on hostB = %+v, want %s as a peer with this side the acceptor", listDoc.Brokers, infoA.Alias)
	}
	listText := ceNodeRun(t, hostB, "broker", "list")
	if listText.ExitCode != 0 {
		t.Fatalf("peers broker list on hostB exited %d: %s%s", listText.ExitCode, listText.Stdout, listText.Stderr)
	}
	header, rows, tableOK := sdSplitTable(listText.Stdout)
	if !tableOK {
		t.Fatalf("peers broker list on hostB did not print a table:\n%s", listText.Stdout)
	}
	row := sdRowByAlias(header, rows, infoA.Alias)
	peerColumn, directionColumn := sdColumnIndex(header, "PEER"), sdColumnIndex(header, "DIRECTION")
	if row == nil || peerColumn < 0 || directionColumn < 0 || row[peerColumn] != "yes" || row[directionColumn] != "acceptor" {
		t.Fatalf("peers broker list on hostB row for %s = %v, want PEER yes and DIRECTION acceptor:\n%s", infoA.Alias, row, listText.Stdout)
	}

	jsonRes := runAdd(hostB, "hostB", cardA, "acceptor", "--json")
	doc := decodeOneLineJSON[cePeerAddJSON](t, "peers broker add --json", jsonRes.Stdout)
	if doc.Role != "acceptor" || doc.OtherRole != "dialer" || !doc.Replaced || doc.Usable {
		t.Fatalf("acceptor add JSON = %+v, want acceptor/dialer, replaced true, usable false", doc)
	}

	directRes := runAdd(hostB, "hostB", cardC, "acceptor")
	if strings.Contains(directRes.Stdout, noUsablePrefix) {
		t.Fatalf("peers broker add of a direct-address card output = %q, want no usable-address line", directRes.Stdout)
	}
	directJSON := runAdd(hostB, "hostB", cardC, "acceptor", "--json")
	directDoc := decodeOneLineJSON[cePeerAddJSON](t, "peers broker add --json", directJSON.Stdout)
	if directDoc.Role != "acceptor" || !directDoc.Usable {
		t.Fatalf("acceptor add of a direct-address card JSON = %+v, want acceptor and usable true", directDoc)
	}

	entryRes := runAdd(hostC, "hostC", cardA, "acceptor")
	if strings.Contains(entryRes.Stdout, noUsablePrefix) {
		t.Fatalf("peers broker add of a relay card at a relay with an entry output = %q, want no usable-address line", entryRes.Stdout)
	}
	entryJSON := runAdd(hostC, "hostC", cardA, "acceptor", "--json")
	entryDoc := decodeOneLineJSON[cePeerAddJSON](t, "peers broker add --json", entryJSON.Stdout)
	if entryDoc.Role != "acceptor" || !entryDoc.Usable {
		t.Fatalf("acceptor add of a relay card at a relay with an entry JSON = %+v, want acceptor and usable true", entryDoc)
	}

	persist := filepath.Join(hostB.AccountHome(), "card-095-persist")
	initRes := hostB.Exec(t, []string{"/usr/local/bin/peers-broker", "init", "--dir", persist, "--alias", "card-095-p"}, nil)
	if initRes.ExitCode != 0 {
		t.Fatalf("peers-broker init --dir %s exited %d: %s%s", persist, initRes.ExitCode, initRes.Stdout, initRes.Stderr)
	}
	dirRes := runAdd(hostB, "hostB", cardA, "acceptor", "--dir", persist)
	wantDirHead := "Added " + infoA.Alias + " (" + infoA.Fingerprint.String() + ") as a peer of the Broker of persistence directory " + persist + "; this side is the acceptor.\n"
	if !strings.HasPrefix(dirRes.Stdout, wantDirHead) || !strings.Contains(dirRes.Stdout, wantLine) {
		t.Fatalf("peers broker add --dir %s output = %q, want first line %q and line %q", persist, dirRes.Stdout, wantDirHead, wantLine)
	}
	dirList := ceNodeRun(t, hostB, "broker", "list", "--dir", persist, "--json")
	if dirList.ExitCode != 0 {
		t.Fatalf("peers broker list --dir %s exited %d: %s%s", persist, dirList.ExitCode, dirList.Stdout, dirList.Stderr)
	}
	dirListDoc := decodeOneLineJSON[brokerListJSONDoc](t, "peers broker list --dir --json", dirList.Stdout)
	dirEntry, ok := findBrokerOut(dirListDoc.Brokers, infoA.Alias)
	if !ok || !dirEntry.IsPeer || dirEntry.Fingerprint != infoA.Fingerprint.String() || dirEntry.LocalRole != "acceptor" {
		t.Fatalf("peers broker list --dir %s = %+v, want %s recorded as a peer with this side the acceptor", persist, dirListDoc.Brokers, infoA.Alias)
	}
	dirJSONRes := runAdd(hostB, "hostB", cardA, "acceptor", "--dir", persist, "--json")
	dirDoc := decodeOneLineJSON[cePeerAddJSON](t, "peers broker add --dir --json", dirJSONRes.Stdout)
	if dirDoc.Role != "acceptor" || dirDoc.OtherRole != "dialer" || !dirDoc.Replaced || dirDoc.Usable {
		t.Fatalf("acceptor add --dir JSON = %+v, want acceptor/dialer, replaced true, usable false", dirDoc)
	}
}
