//go:build e2e

package e2e

import (
	"encoding/hex"
	"fmt"
	"regexp"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

// sdCellSeparator splits a table line written by writeTable: cells are padded
// to two or more spaces, and no cell value holds two consecutive spaces.
var sdCellSeparator = regexp.MustCompile(`\s{2,}`)

// TestStatusAndBrokerListDivision checks the division between the two terminal
// commands on local hosts: `peers-broker status` describes this Broker and
// `peers broker list` describes the others.
func TestStatusAndBrokerListDivision(t *testing.T) {
	t.Parallel()

	// REQ-broker-config-109: a broker list entry of a peer carries the list that
	// peer advertised, and this Broker's status shows the same identity.
	t.Run("REQ-broker-config-109 status shows this Broker's identity", func(t *testing.T) {
		b := discNewNode(t, "b109", "", false)
		a := discNewNode(t, "a109", "", false)
		discPair(t, b, a)

		peer := sdWaitPeer(t, a, b.alias, harness.EventTimeout)
		if got := len(peer.GetAdvertisedAddresses()); got == 0 {
			t.Fatalf("A's list_brokers entry for B carries no advertised address")
		}

		status := sdStatus(t, b)
		if got, want := sdStatusValue(t, status, "  alias:        "), peer.GetAlias(); got != want {
			t.Errorf("status alias = %q, want %q from A's list_brokers", got, want)
		}
		if got, want := sdStatusValue(t, status, "  fingerprint:  "), hex.EncodeToString(peer.GetFingerprint()); got != want {
			t.Errorf("status fingerprint = %q, want %q from A's list_brokers", got, want)
		}
		if got, want := sdStatusValue(t, status, "  addresses:    "), sdFormatAddresses(peer.GetAdvertisedAddresses()); got != want {
			t.Errorf("status addresses = %q, want %q from A's list_brokers", got, want)
		}
	})

	// REQ-broker-config-110: this Broker's status names no other Broker, while
	// broker list names all of them.
	t.Run("REQ-broker-config-110 status lists no other Broker", func(t *testing.T) {
		b := discNewNode(t, "b110", "", false)
		a1 := discNewNode(t, "a110a", "", false)
		a2 := discNewNode(t, "a110b", "", false)
		pub := discNewNode(t, "p110", "", true)

		discPair(t, a1, b)
		discPair(t, a2, b)
		pubKey := discPair(t, pub, a1)
		connected := sdWaitPeer(t, b, a1.alias, harness.EventTimeout)
		down := sdWaitPeer(t, b, a2.alias, harness.EventTimeout)
		if code := a2.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping A2's Broker exited %d", code)
		}
		card := discWaitBroker(t, b, pubKey.Fingerprint, discBound(2), func(broker *localpb.BrokerInfo) string {
			if broker.GetIsPeer() {
				return "the public Broker is listed as a peer"
			}
			return ""
		})

		status := sdStatus(t, b)
		for _, broker := range []*localpb.BrokerInfo{connected, down, card} {
			if alias := broker.GetAlias(); strings.Contains(status, alias) {
				t.Errorf("peers-broker status names another Broker's alias %q:\n%s", alias, status)
			}
			if fp := hex.EncodeToString(broker.GetFingerprint()); strings.Contains(status, fp) {
				t.Errorf("peers-broker status names another Broker's fingerprint %q:\n%s", fp, status)
			}
		}

		header, rows := sdBrokerList(t, b)
		for _, broker := range []*localpb.BrokerInfo{connected, down, card} {
			if !sdHasAlias(header, rows, broker.GetAlias()) {
				t.Errorf("peers broker list does not list %q:\n%s", broker.GetAlias(), sdTableText(header, rows))
			}
		}
		if sdHasAlias(header, rows, b.alias) {
			t.Errorf("peers broker list prints a line about this Broker %q", b.alias)
		}
	})

	// REQ-broker-discovery-030: each peer's LINK equals its link_state in
	// list_brokers read at the same time.
	t.Run("REQ-broker-discovery-030 broker list shows each peer's link state", func(t *testing.T) {
		b := discNewNode(t, "b030", "", false)
		a1 := discNewNode(t, "a030a", "", false)
		a2 := discNewNode(t, "a030b", "", false)
		a3 := discNewNode(t, "a030c", "", false)

		// B dials A1 and A2; A3 dials B.
		discPair(t, a1, b)
		discPair(t, a2, b)
		discPair(t, b, a3)
		for _, peer := range []*discNode{a1, a2, a3} {
			sdWaitPeer(t, b, peer.alias, harness.EventTimeout)
		}
		if code := a2.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping A2's Broker exited %d", code)
		}
		if code := a3.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("stopping A3's Broker exited %d", code)
		}

		want := map[string]localpb.LinkState{
			a1.alias: localpb.LinkState_LINK_STATE_ESTABLISHED,
			a2.alias: localpb.LinkState_LINK_STATE_BACKOFF,
			a3.alias: localpb.LinkState_LINK_STATE_WAITING,
		}
		harness.Eventually(t, 20*time.Second, "broker list matches list_brokers for every peer", func() (bool, string) {
			res := sdRun(t, b, "broker", "list")
			if res.ExitCode != 0 {
				return false, fmt.Sprintf("peers broker list exited %d: %s", res.ExitCode, res.Stderr)
			}
			header, rows, ok := sdSplitTable(res.Stdout)
			if !ok {
				return false, "the output is not a table"
			}
			linkColumn := sdColumnIndex(header, "LINK")
			if linkColumn < 0 {
				return false, fmt.Sprintf("the table has no LINK column: %v", header)
			}
			brokers, state := discList(t, b)
			if state != "" {
				return false, state
			}
			listed := make(map[string]*localpb.BrokerInfo, len(brokers))
			for _, broker := range brokers {
				listed[broker.GetAlias()] = broker
			}
			for alias, wantState := range want {
				broker, ok := listed[alias]
				if !ok {
					return false, alias + " is not listed"
				}
				row := sdRowByAlias(header, rows, alias)
				if row == nil {
					return false, "broker list has no row for " + alias
				}
				if broker.GetLinkState() != wantState {
					return false, fmt.Sprintf("%s: list_brokers has %s, want %s", alias, broker.GetLinkState(), wantState)
				}
				if got, expected := row[linkColumn], sdLinkWord(wantState); got != expected {
					return false, fmt.Sprintf("%s: LINK is %q, list_brokers says %q", alias, got, expected)
				}
			}
			return true, ""
		})
	})

	// REQ-broker-discovery-032 (the non-relay case): DETAIL repeats the peer's
	// status_detail and is "-" when that is empty.
	t.Run("REQ-broker-discovery-032 broker list shows each peer's status detail", func(t *testing.T) {
		b := discNewNode(t, "b032", "", false)
		a1 := discNewNode(t, "a032a", "", false)
		a2 := discNewNode(t, "a032b", "", false)

		discPair(t, a1, b)
		discPair(t, a2, b)
		sdWaitPeer(t, b, a1.alias, harness.EventTimeout)
		sdWaitPeer(t, b, a2.alias, harness.EventTimeout)

		// A2 unpaired B; B's next redial is rejected and marked unpaired.
		op := discOperator(t, a2)
		defer op.End(t)
		op.Call(t, "disconnect_broker", map[string]any{"broker": b.alias}).MustOK(t)

		harness.Eventually(t, discBound(2), "B marks the peer as unpaired", func() (bool, string) {
			brokers, state := discList(t, b)
			if state != "" {
				return false, state
			}
			for _, broker := range brokers {
				if broker.GetAlias() != a2.alias {
					continue
				}
				if broker.GetLinkState() != localpb.LinkState_LINK_STATE_REJECTED {
					return false, "link_state is " + broker.GetLinkState().String()
				}
				if !strings.Contains(broker.GetStatusDetail(), "unpaired") {
					return false, fmt.Sprintf("status_detail is %q", broker.GetStatusDetail())
				}
				return true, ""
			}
			return false, a2.alias + " is not listed"
		})

		harness.Eventually(t, 20*time.Second, "broker list repeats each peer's status_detail", func() (bool, string) {
			res := sdRun(t, b, "broker", "list")
			if res.ExitCode != 0 {
				return false, fmt.Sprintf("peers broker list exited %d: %s", res.ExitCode, res.Stderr)
			}
			header, rows, ok := sdSplitTable(res.Stdout)
			if !ok {
				return false, "the output is not a table"
			}
			detailColumn := sdColumnIndex(header, "DETAIL")
			if detailColumn < 0 {
				return false, fmt.Sprintf("the table has no DETAIL column: %v", header)
			}
			brokers, state := discList(t, b)
			if state != "" {
				return false, state
			}
			for _, broker := range brokers {
				row := sdRowByAlias(header, rows, broker.GetAlias())
				if row == nil {
					return false, "broker list has no row for " + broker.GetAlias()
				}
				want := broker.GetStatusDetail()
				if want == "" {
					want = "-"
				}
				if got := row[detailColumn]; got != want {
					return false, fmt.Sprintf("%s: DETAIL is %q, list_brokers says %q", broker.GetAlias(), got, want)
				}
			}
			return true, ""
		})
	})
}

// sdBinary is the peers binary the local nodes run.
func sdBinary(t *testing.T) string {
	t.Helper()
	return harness.BuildBinary(t, runtime.GOOS, runtime.GOARCH, "peers_testenv")
}

// sdRun runs one peers command on d.
func sdRun(t *testing.T, d *discNode, args ...string) harness.ExecResult {
	t.Helper()
	return d.Exec(t, append([]string{sdBinary(t)}, args...), nil)
}

// sdRunProgram runs one command under program on d.
func sdRunProgram(t *testing.T, d *discNode, program string, args ...string) harness.ExecResult {
	t.Helper()
	return d.ExecProgram(t, append([]string{sdBinary(t)}, args...), program, nil)
}

// sdStatus runs peers-broker status and returns its standard output.
func sdStatus(t *testing.T, d *discNode) string {
	t.Helper()
	res := sdRunProgram(t, d, progname.Broker, "status")
	if res.ExitCode != 0 {
		t.Fatalf("%s: peers-broker status exited %d\nstdout: %s\nstderr: %s", d.name, res.ExitCode, res.Stdout, res.Stderr)
	}
	return res.Stdout
}

// sdBrokerList runs peers broker list and returns its table.
func sdBrokerList(t *testing.T, d *discNode) ([]string, [][]string) {
	t.Helper()
	res := sdRun(t, d, "broker", "list")
	if res.ExitCode != 0 {
		t.Fatalf("%s: peers broker list exited %d\nstdout: %s\nstderr: %s", d.name, res.ExitCode, res.Stdout, res.Stderr)
	}
	header, rows, ok := sdSplitTable(res.Stdout)
	if !ok {
		t.Fatalf("%s: peers broker list did not print a table:\n%s", d.name, res.Stdout)
	}
	return header, rows
}

// sdWaitPeer waits until d lists alias as a peer and returns its entry.
func sdWaitPeer(t *testing.T, d *discNode, alias string, bound time.Duration) *localpb.BrokerInfo {
	t.Helper()
	var found *localpb.BrokerInfo
	harness.Eventually(t, bound, fmt.Sprintf("%s lists %s as a peer", d.name, alias), func() (bool, string) {
		brokers, state := discList(t, d)
		if state != "" {
			return false, state
		}
		for _, broker := range brokers {
			if broker.GetAlias() == alias && broker.GetIsPeer() {
				found = broker
				return true, ""
			}
		}
		return false, "the peer is not listed"
	})
	return found
}

// sdStatusValue returns the value of the status line that starts with label.
func sdStatusValue(t *testing.T, status, label string) string {
	t.Helper()
	for _, line := range strings.Split(status, "\n") {
		if strings.HasPrefix(line, label) {
			return strings.TrimPrefix(line, label)
		}
	}
	t.Fatalf("peers-broker status has no %q line:\n%s", label, status)
	return ""
}

// sdFormatAddresses renders addresses as the status and list commands write
// them.
func sdFormatAddresses(addresses []*localpb.AdvertisedAddress) string {
	if len(addresses) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(addresses))
	for _, address := range addresses {
		parts = append(parts, address.GetKind()+" "+address.GetAddr())
	}
	return strings.Join(parts, ", ")
}

// sdLinkWord is the word the terminal writes for a link state.
func sdLinkWord(state localpb.LinkState) string {
	return strings.ToLower(strings.TrimPrefix(state.String(), "LINK_STATE_"))
}

// sdSplitTable splits a writeTable output into its header and rows. It reports
// false when a line does not have the header's cell count.
func sdSplitTable(out string) ([]string, [][]string, bool) {
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	if len(lines) == 0 || strings.TrimSpace(lines[0]) == "" {
		return nil, nil, false
	}
	header := sdCellSeparator.Split(strings.TrimSpace(lines[0]), -1)
	var rows [][]string
	for _, line := range lines[1:] {
		if strings.TrimSpace(line) == "" {
			continue
		}
		cells := sdCellSeparator.Split(strings.TrimSpace(line), -1)
		if len(cells) != len(header) {
			return nil, nil, false
		}
		rows = append(rows, cells)
	}
	return header, rows, true
}

// sdColumnIndex returns the index of the named column, or -1.
func sdColumnIndex(header []string, name string) int {
	for i, column := range header {
		if column == name {
			return i
		}
	}
	return -1
}

// sdRowByAlias returns the row whose ALIAS cell is alias, or nil.
func sdRowByAlias(header []string, rows [][]string, alias string) []string {
	aliasColumn := sdColumnIndex(header, "ALIAS")
	if aliasColumn < 0 {
		return nil
	}
	for _, row := range rows {
		if row[aliasColumn] == alias {
			return row
		}
	}
	return nil
}

// sdHasAlias reports whether the table lists alias.
func sdHasAlias(header []string, rows [][]string, alias string) bool {
	return sdRowByAlias(header, rows, alias) != nil
}

// sdTableText renders a parsed table for an error message.
func sdTableText(header []string, rows [][]string) string {
	var b strings.Builder
	b.WriteString(strings.Join(header, " | "))
	for _, row := range rows {
		b.WriteString("\n")
		b.WriteString(strings.Join(row, " | "))
	}
	return b.String()
}
