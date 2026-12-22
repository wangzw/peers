package termcmd

import (
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"
	"unicode/utf8"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/mcpserver/pairingprompt"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

const (
	tableMinWidth = 0
	tableTabWidth = 8
	tablePadding  = 2
)

const emptyCell = "-"

const brokerOfflineLine = "Broker: offline; messages from other hosts are refused. Run peers-broker online to accept them.\n"

// WriteStatus writes resp as the status command's terminal output: the header
// with the Broker's level and identity, the degraded and offline lines when they
// apply, the agents and relays tables and the update hint when a newer release
// is known. A Broker running diagnostics only gets the header and the degraded
// lines.
func WriteStatus(w io.Writer, level localpb.ServiceLevel, resp *localpb.StatusResponse) error {
	if err := writeStatusHeader(w, level, resp); err != nil {
		return err
	}

	done, err := writeBrokerStateLines(w, resp.GetDegraded(), resp.GetOffline())
	if err != nil {
		return err
	}
	if done {
		return nil
	}

	if _, err := io.WriteString(w, "\n"); err != nil {
		return err
	}
	if err := writeAgents(w, resp); err != nil {
		return err
	}

	if _, err := io.WriteString(w, "\n"); err != nil {
		return err
	}
	if err := writeRelays(w, resp); err != nil {
		return err
	}
	if err := writeObsoleteKeys(w, resp); err != nil {
		return err
	}
	if err := writeIgnoredRelaysSection(w, resp); err != nil {
		return err
	}

	if resp.GetFileSecurityEvents() != nil {
		if _, err := io.WriteString(w, "\n"); err != nil {
			return err
		}
		if err := writeFileSecurityLine(w, resp); err != nil {
			return err
		}
	}

	if available := resp.GetAvailableVersion(); available != "" {
		if _, err := io.WriteString(w, "\n"); err != nil {
			return err
		}
		prefix := ""
		if level == localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM {
			prefix = "sudo "
		}
		if _, err := fmt.Fprintf(w, "Update: %s available (running %s); run %speers update\n",
			sanitizeText(available), sanitizeText(resp.GetCurrentVersion()), prefix); err != nil {
			return err
		}
	}

	return nil
}

// writeStatusHeader writes the level, version, alias, fingerprint and advertised
// addresses lines.
func writeStatusHeader(w io.Writer, level localpb.ServiceLevel, resp *localpb.StatusResponse) error {
	if name := levelName(level); name != "" {
		if _, err := fmt.Fprintf(w, "Broker service, %s level\n", name); err != nil {
			return err
		}
	} else if _, err := io.WriteString(w, "Broker service\n"); err != nil {
		return err
	}

	lines := []struct{ label, value string }{
		{"  version:      peers ", sanitizeText(resp.GetCurrentVersion())},
		{"  alias:        ", cell(resp.GetAlias())},
		{"  fingerprint:  ", cell(fingerprintHex(resp.GetFingerprint()))},
		{"  addresses:    ", formatAddresses(resp.GetAdvertisedAddresses())},
	}
	for _, line := range lines {
		if _, err := io.WriteString(w, line.label+line.value+"\n"); err != nil {
			return err
		}
	}
	return nil
}

// writeAgents writes the agents section: the heading and its table, or
// "Agents: none".
func writeAgents(w io.Writer, resp *localpb.StatusResponse) error {
	agents := statusEntries(resp)
	if len(agents) == 0 {
		_, err := io.WriteString(w, "Agents: none\n")
		return err
	}
	if _, err := fmt.Fprintf(w, "Agents (%d):\n", len(agents)); err != nil {
		return err
	}
	rows := make([][]string, 0, len(agents))
	for _, a := range agents {
		rows = append(rows, []string{
			cell(a.GetAddress()),
			cell(a.GetAccount()),
			agentStatusName(a.GetStatus()),
			cell(strings.Join(sortedTopics(a.GetTopics()), ",")),
			cell(a.GetPreviousName()),
		})
	}
	header := []string{"ADDRESS", "ACCOUNT", "STATUS", "TOPICS", "PREVIOUS NAME"}
	return writeTable(w, header, rows)
}

// writeRelays writes the relays section: the heading and its table, or
// "Relays: none", then one line for each relay reached through an HTTP proxy,
// then one line for each relay that refused a dial to this Broker within the
// last hour.
func writeRelays(w io.Writer, resp *localpb.StatusResponse) error {
	relays := resp.GetRelays()
	if len(relays) == 0 {
		_, err := io.WriteString(w, "Relays: none\n")
		return err
	}
	if _, err := fmt.Fprintf(w, "Relays (%d):\n", len(relays)); err != nil {
		return err
	}
	rows := make([][]string, 0, len(relays))
	for _, r := range relays {
		user, connections, sent := emptyCell, emptyCell, emptyCell
		if u := r.GetRelayUser(); u != nil {
			user = RelayUserCell(u.GetName())
			connections = RelayConnectionsCell(true, u.GetUsage().GetRelayedConnections(), u.GetLimits().GetRelayedConnections())
			sent = formatBytes(u.GetUsage().GetBytesSent())
		}
		rows = append(rows, []string{
			cell(r.GetName()),
			cell(relayaddr.Display(r.GetAddress())),
			cell(localpb.RelayStateName(r.GetState())),
			user,
			connections,
			sent,
			cell(r.GetDetail()),
		})
	}
	header := []string{"NAME", "ADDRESS", "STATE", "USER", "CONNECTIONS", "SENT", "DETAIL"}
	if err := writeTable(w, header, rows); err != nil {
		return err
	}
	for _, r := range relays {
		if proxy := r.GetProxy(); proxy != "" {
			if _, err := fmt.Fprintf(w, "relay %s: reached through proxy %s\n", cell(r.GetName()), sanitizeText(proxy)); err != nil {
				return err
			}
		}
	}
	for _, r := range relays {
		if notice := r.GetNotice(); notice != "" {
			if _, err := fmt.Fprintf(w, "relay %s: %s\n", cell(r.GetName()), sanitizeText(notice)); err != nil {
				return err
			}
		}
	}
	return nil
}

// byteUnits are the IEC units a byte count is written in, largest last.
var byteUnits = []string{"B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}

// formatBytes writes a byte count: in bytes below 1 KiB, otherwise with one
// decimal in the largest IEC unit in which it is at least 1, moving up a unit
// when the value would print as 1024.0.
func formatBytes(n int64) string {
	if n < 1024 {
		return strconv.FormatInt(n, 10) + " B"
	}
	value := float64(n)
	unit := 0
	for value >= 1024 && unit < len(byteUnits)-1 {
		value /= 1024
		unit++
	}
	if math.Round(value*10)/10 >= 1024 && unit < len(byteUnits)-1 {
		value /= 1024
		unit++
	}
	return fmt.Sprintf("%.1f %s", value, byteUnits[unit])
}

// writeObsoleteKeys writes one ignored line per obsolete relay key, right after
// the relays section, in the reply's order.
func writeObsoleteKeys(w io.Writer, resp *localpb.StatusResponse) error {
	for _, key := range resp.GetObsoleteKeys() {
		name := obsoleteKeyName(key)
		if _, err := fmt.Fprintf(w, "ignored: %s is no longer used; remove it with peers relay change %s\n",
			sanitizeText(key), sanitizeText(name)); err != nil {
			return err
		}
	}
	return nil
}

// writeIgnoredRelaysSection writes the line for a relays section left in the
// configuration file, after the obsolete-key lines; it writes nothing when the
// Broker reports none.
func writeIgnoredRelaysSection(w io.Writer, resp *localpb.StatusResponse) error {
	config := resp.GetIgnoredRelaysSection()
	if config == "" {
		return nil
	}
	relays := filepath.Join(filepath.Dir(config), "relays.yaml")
	_, err := fmt.Fprintf(w, "ignored: the relays section of %s; relay entries are read only from %s; move the entries there and remove the section from %s\n",
		sanitizeText(config), sanitizeText(relays), sanitizeText(config))
	return err
}

// writeFileSecurityLine writes the count of file security events and the
// ending that says where to read them: the audit log for a caller with read
// permission on the configuration file, the administrator otherwise.
func writeFileSecurityLine(w io.Writer, resp *localpb.StatusResponse) error {
	events := resp.GetFileSecurityEvents()
	ending := "; ask the Broker's administrator for the audit records"
	if events.GetAllAccounts() {
		ending = "; see peers-broker audit"
	}
	_, err := fmt.Fprintf(w, "file transfer: %d security events in the last 24 hours%s\n", events.GetCount(), ending)
	return err
}

// obsoleteKeyName returns the entry name inside a relay key of the grammar
// relays.<name>.<field>, or the empty string for any other key.
func obsoleteKeyName(key string) string {
	rest, ok := strings.CutPrefix(key, "relays.")
	if !ok {
		return ""
	}
	name, _, ok := strings.Cut(rest, ".")
	if !ok {
		return ""
	}
	return name
}

// DegradedLevel is the wire enum WriteDegraded prints.
type DegradedLevel = localpb.DegradedLevel

// WriteDegraded writes the two lines that say why the Broker runs degraded: the
// level and cause on the first line and the repair on the second.
func WriteDegraded(w io.Writer, level localpb.DegradedLevel, reason, fix string) error {
	if _, err := fmt.Fprintf(w, "Broker: degraded (%s): %s\n",
		localpb.DegradedLevelLabel(level), sanitizeText(reason)); err != nil {
		return err
	}
	_, err := fmt.Fprintf(w, "Fix: %s\n", sanitizeText(fix))
	return err
}

// writeBrokerStateLines writes the degraded and offline lines of the status
// output; done reports that the Broker runs diagnostics only, so the caller
// writes nothing else.
func writeBrokerStateLines(w io.Writer, degraded *localpb.DegradedState, offline bool) (done bool, err error) {
	if degraded != nil {
		if err := WriteDegraded(w, degraded.GetLevel(), degraded.GetReason(), degraded.GetFix()); err != nil {
			return false, err
		}
		if degraded.GetLevel() == localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY {
			return true, nil
		}
	}
	if offline {
		if _, err := io.WriteString(w, brokerOfflineLine); err != nil {
			return false, err
		}
	}
	return false, nil
}

// WriteAuditEvent writes ev as one line: the event time, the event name and the
// non-empty fields, in a fixed order. Events arrive in time order from the
// server and are written in arrival order.
func WriteAuditEvent(w io.Writer, ev *localpb.AuditEvent) error {
	if ev == nil {
		ev = &localpb.AuditEvent{}
	}

	var b strings.Builder
	b.WriteString(auditTime(ev.GetTime()))
	b.WriteByte(' ')
	b.WriteString(auditEventName(ev.GetEvent()))

	appendField(&b, "actor", ev.GetActor())
	appendField(&b, "account", ev.GetAccount())
	if peer := formatPeerRef(ev.GetPeer()); peer != "" {
		appendField(&b, "peer", peer)
	}
	if target := formatTargetRef(ev.GetTarget()); target != "" {
		appendField(&b, "target", target)
	}
	appendField(&b, "key", ev.GetKey())
	if v := FormatConfigValue(ev.GetOldValue()); v != "" {
		b.WriteString(" old=")
		b.WriteString(quoteValue(v))
	}
	if v := FormatConfigValue(ev.GetNewValue()); v != "" {
		b.WriteString(" new=")
		b.WriteString(quoteValue(v))
	}
	if ev.GetCount() != 0 {
		b.WriteString(" count=")
		b.WriteString(strconv.FormatUint(ev.GetCount(), 10))
	}
	appendField(&b, "detail", ev.GetDetail())
	b.WriteByte('\n')

	_, err := io.WriteString(w, b.String())
	return err
}

// WriteConfigEntries writes one entry per configuration item, sorted by key, as
// its "<key> = <value>" line followed by the key's description indented four
// spaces when doc returns one; a key with no description writes its value line
// only. A secret entry shows only whether it is set.
func WriteConfigEntries(w io.Writer, entries []*localpb.ConfigEntry, doc KeyDoc) error {
	sorted := append([]*localpb.ConfigEntry(nil), entries...)
	sort.SliceStable(sorted, func(i, j int) bool {
		return sorted[i].GetKey() < sorted[j].GetKey()
	})
	for _, e := range sorted {
		if _, err := fmt.Fprintf(w, "%s = %s\n", e.GetKey(), configValueText(e.GetValue())); err != nil {
			return err
		}
		if doc == nil {
			continue
		}
		if description := doc(e.GetKey()); description != "" {
			if _, err := fmt.Fprintf(w, "    %s\n", description); err != nil {
				return err
			}
		}
	}
	return nil
}

// levelName is the word every output line uses for a level; it is empty when
// Hello named none, a value this binary does not know, or the embedded level,
// whose text is brokerLabel's phrase and whose JSON level is left out.
func levelName(level localpb.ServiceLevel) string {
	switch level {
	case localpb.ServiceLevel_SERVICE_LEVEL_USER:
		return "user"
	case localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM:
		return "system"
	default:
		return ""
	}
}

// brokerLabel is the Broker a command acted on: Hello's level and the socket
// path that reached it.
type brokerLabel struct {
	level      localpb.ServiceLevel
	socketPath string
}

// phrase names the Broker a command acted on: "<level>-level Broker" for the
// user and system levels, "Broker" when Hello named no level, and "Broker of
// persistence directory <socket path>" for the embedded level.
func (b brokerLabel) phrase() string {
	if b.level == localpb.ServiceLevel_SERVICE_LEVEL_EMBEDDED && b.socketPath != "" {
		return "Broker of persistence directory " + sanitizeText(b.socketPath)
	}
	if name := levelName(b.level); name != "" {
		return name + "-level Broker"
	}
	return "Broker"
}

// writeConfigChange writes the line shown after one configuration change:
// "Changed <key> on the <level>-level Broker: <old> -> <new>".
func writeConfigChange(w io.Writer, label brokerLabel, key string, oldValue, newValue *localpb.ConfigValue) error {
	_, err := fmt.Fprintf(w, "Changed %s on the %s: %s -> %s\n",
		key, label.phrase(), configValueText(oldValue), configValueText(newValue))
	return err
}

// FormatStringList renders a string list the way config get does; an entry that
// YAML would otherwise read as an alias or another type is quoted, so the text
// parses back to the same list.
func FormatStringList(values []string) string {
	return mcpserver.RenderStringList(values)
}

// configValueText renders a configuration value for the terminal; a secret value
// shows only "set" or "unset" and never its contents.
func configValueText(v *localpb.ConfigValue) string {
	if secret, ok := v.GetValue().(*localpb.ConfigValue_SecretIsSet); ok {
		if secret.SecretIsSet {
			return "set"
		}
		return "unset"
	}
	return cell(FormatConfigValue(v))
}

// writePairingKey writes a new one-time pairing key: the Broker's level, the key,
// its expiry as RFC 3339 in UTC, the addresses the other Broker can dial (each
// indented by two spaces), and then the paste-ready connect prompt shared with
// the MCP tool. A Broker with no address shows no prompt.
func writePairingKey(w io.Writer, label brokerLabel, resp *localpb.CreatePairingKeyResponse) error {
	if resp == nil {
		resp = &localpb.CreatePairingKeyResponse{}
	}
	if _, err := fmt.Fprintf(w, "One-time pairing key of the %s:\n", label.phrase()); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "Key: %s\n", cell(resp.GetKey())); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "Expires: %s\n", auditTime(resp.GetExpiresAt())); err != nil {
		return err
	}
	if _, err := io.WriteString(w, "Addresses:\n"); err != nil {
		return err
	}
	for _, addr := range resp.GetShownAddresses() {
		if _, err := fmt.Fprintf(w, "  %s\n", sanitizeText(addr)); err != nil {
			return err
		}
	}
	if prompt := pairingprompt.ConnectPrompt(resp.GetShownAddresses(), resp.GetKey()); prompt != "" {
		if _, err := fmt.Fprintf(w, "\n%s\n", prompt); err != nil {
			return err
		}
	}
	return nil
}

// WriteBrokerList writes brokers as a table in the order given, one row per
// Broker with its peer and ephemeral flags, status, reachability, direction,
// link, path, addresses and status detail; with no Brokers it writes
// "Brokers: none".
func WriteBrokerList(w io.Writer, brokers []*localpb.BrokerInfo) error {
	if len(brokers) == 0 {
		_, err := io.WriteString(w, "Brokers: none\n")
		return err
	}

	rows := make([][]string, 0, len(brokers))
	for _, b := range brokers {
		link := linkStateName(b.GetLinkState())
		if !b.GetIsPeer() {
			link = emptyCell
		}
		ephemeral := emptyCell
		if b.GetIsPeer() {
			ephemeral = yesNo(b.GetEphemeral())
		}
		reachability, since := emptyCell, emptyCell
		if b.GetIsPeer() {
			if name := localpb.PeerReachabilityName(b.GetReachability()); name != "" {
				reachability = name
				since = auditTime(b.GetReachabilitySince())
			}
		}
		rows = append(rows, []string{
			cell(b.GetAlias()),
			cell(fingerprintHex(b.GetFingerprint())),
			yesNo(b.GetIsPeer()),
			ephemeral,
			brokerStatusName(b.GetStatus()),
			reachability,
			since,
			peerRoleName(b.GetRole()),
			link,
			brokerPath(b),
			formatAddresses(b.GetAdvertisedAddresses()),
			cell(b.GetStatusDetail()),
		})
	}
	header := []string{"ALIAS", "FINGERPRINT", "PEER", "EPHEMERAL", "STATUS", "REACHABILITY", "SINCE", "DIRECTION", "LINK", "PATH", "ADDRESSES", "DETAIL"}
	return writeTable(w, header, rows)
}

// brokerPath renders the PATH cell: direct, the relay a peer link goes through,
// or "-" when no link is established.
func brokerPath(b *localpb.BrokerInfo) string {
	switch b.GetLinkPath() {
	case localpb.LinkPath_LINK_PATH_DIRECT:
		return "direct"
	case localpb.LinkPath_LINK_PATH_RELAYED:
		return "relay " + cell(relayaddr.Display(b.GetRelayAddress()))
	default:
		return emptyCell
	}
}

// WriteCardText writes a broker card as one line.
func WriteCardText(w io.Writer, card string) error {
	_, err := fmt.Fprintln(w, sanitizeText(card))
	return err
}

// The lines `peers broker add` prints after the first, built in one place so
// each is extended in one spot.
const (
	peerAddDialerLine   = "On the other side, add this side's card with --role acceptor before this side first dials it; a dial it refuses stops this side's dialing, and adding its card here again or running peers broker connect %s dials it again."
	peerAddAcceptorLine = "On the other side, add this side's card with --role dialer."
	// peerAddNoUsableRelayReason names why no relay address is usable.
	peerAddNoUsableRelayReason = "its relay addresses are at relays this side has no relay entry for"
)

// peerAddNoUsableRelaysLine renders the line for a card whose relay addresses
// are all at relays this side has no relay entry for, ending for the role this
// side takes.
func peerAddNoUsableRelaysLine(role, alias string, relays []string) string {
	shown := make([]string, len(relays))
	for i, r := range relays {
		shown[i] = sanitizeText(r)
	}
	prefix := fmt.Sprintf("No address in the card is usable from this side: %s; add a relay entry for %s",
		peerAddNoUsableRelayReason, strings.Join(shown, ", "))
	if role == peerRoleAcceptor {
		return fmt.Sprintf("%s, or this side cannot dial %s and the link returns only when %s dials this side.", prefix, alias, alias)
	}
	return prefix + " or the link cannot be dialed."
}

// peerAddNoUsableNoneLine renders the line for a card that holds no address, in
// either role.
func peerAddNoUsableNoneLine(alias string) string {
	return fmt.Sprintf("No address in the card is usable from this side: the card holds none; this side cannot dial %s until it learns an address of %s, from a card of it added here or when %s dials this side.",
		alias, alias, alias)
}

// writePeerAdd writes the lines shown after `peers broker add`: the first line
// names the peer, this side's role and whether an earlier entry was replaced;
// the second names the role the other side takes; and when the reply reports no
// usable address, whichever the role, a line stating so and naming the relays
// of the card's relay addresses without a relay entry, or the card holding none.
func writePeerAdd(w io.Writer, label brokerLabel, resp *localpb.AddPeerResponse, role, broker string) error {
	if resp == nil {
		resp = &localpb.AddPeerResponse{}
	}
	alias := cell(resp.GetAlias())
	fingerprint := cell(resp.GetFingerprint())
	roleText := sanitizeText(role)
	if resp.GetReplaced() {
		if _, err := fmt.Fprintf(w, "Replaced the peer %s (%s) as a peer of the %s; this side is the %s.\n",
			alias, fingerprint, label.phrase(), roleText); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintf(w, "Added %s (%s) as a peer of the %s; this side is the %s.\n",
			alias, fingerprint, label.phrase(), roleText); err != nil {
			return err
		}
	}
	var next string
	if role == peerRoleAcceptor {
		next = peerAddAcceptorLine
	} else {
		if broker == "" {
			broker = resp.GetAlias()
		}
		next = fmt.Sprintf(peerAddDialerLine, sanitizeText(broker))
	}
	if _, err := fmt.Fprintln(w, next); err != nil {
		return err
	}
	if resp.GetUsable() || (role != peerRoleDialer && role != peerRoleAcceptor) {
		return nil
	}
	line := peerAddNoUsableNoneLine(alias)
	if relays := resp.GetRelaysWithoutEntry(); len(relays) > 0 {
		line = peerAddNoUsableRelaysLine(role, alias, relays)
	}
	_, err := fmt.Fprintln(w, line)
	return err
}

// writePairingResult writes the lines shown after a successful pairing:
// "Paired the <level>-level Broker with <alias> (<fingerprint>)." and, when the
// reply reports a link outcome, one line stating it.
func writePairingResult(w io.Writer, label brokerLabel, resp *localpb.ConnectResponse) error {
	if resp == nil {
		resp = &localpb.ConnectResponse{}
	}
	if _, err := fmt.Fprintf(w, "Paired the %s with %s (%s).\n",
		label.phrase(), cell(resp.GetAlias()), cell(fingerprintHex(resp.GetFingerprint()))); err != nil {
		return err
	}

	var line string
	switch resp.GetLinkOutcome() {
	case localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED:
		if resp.GetLinkPath() == localpb.LinkPath_LINK_PATH_RELAYED {
			line = fmt.Sprintf("Link established through relay %s.", cell(relayaddr.Display(resp.GetRelayAddress())))
		} else {
			line = "Link established, direct."
		}
	case localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED:
		if detail := sanitizeText(resp.GetStatusDetail()); detail != "" {
			line = fmt.Sprintf("Link failed: %s.", detail)
		} else {
			line = "Link failed."
		}
	case localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED:
		if detail := sanitizeText(resp.GetStatusDetail()); detail != "" {
			line = fmt.Sprintf("Link not established yet: %s; this Broker keeps trying, and peers broker list shows when it is up.", detail)
		} else {
			line = "Link not established yet; this Broker keeps trying, and peers broker list shows when it is up."
		}
	default:
		return nil
	}
	_, err := fmt.Fprintln(w, line)
	return err
}

// WriteRedialResult writes the line shown after a Redial reply: the pairing
// result's link line, except that the not-established line names whether this
// Broker is the dialer or the acceptor.
func WriteRedialResult(w io.Writer, resp *localpb.RedialResponse) error {
	if resp == nil {
		resp = &localpb.RedialResponse{}
	}

	var line string
	switch resp.GetLinkOutcome() {
	case localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED:
		if resp.GetLinkPath() == localpb.LinkPath_LINK_PATH_RELAYED {
			line = fmt.Sprintf("Link established through relay %s.", cell(relayaddr.Display(resp.GetRelayAddress())))
		} else {
			line = "Link established, direct."
		}
	case localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED:
		if detail := sanitizeText(resp.GetStatusDetail()); detail != "" {
			line = fmt.Sprintf("Link failed: %s.", detail)
		} else {
			line = "Link failed."
		}
	case localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED:
		detail := sanitizeText(resp.GetStatusDetail())
		if resp.GetRole() == localpb.PeerRole_PEER_ROLE_ACCEPTOR {
			if detail != "" {
				line = fmt.Sprintf("Link not established yet: %s; this Broker tries twice more within 2 minutes, and the link returns when the peer connects.", detail)
			} else {
				line = "Link not established yet; this Broker tries twice more within 2 minutes, and the link returns when the peer connects."
			}
		} else if detail != "" {
			line = fmt.Sprintf("Link not established yet: %s; this Broker keeps trying, and peers broker list shows when it is up.", detail)
		} else {
			line = "Link not established yet; this Broker keeps trying, and peers broker list shows when it is up."
		}
	default:
		return nil
	}
	_, err := fmt.Fprintln(w, line)
	return err
}

// FormatConfigValue renders one configuration value for the terminal. A nil
// value and a ConfigValue with no oneof member set render as the empty string,
// which makes the caller omit the field.
func FormatConfigValue(v *localpb.ConfigValue) string {
	if v == nil {
		return ""
	}
	switch value := v.GetValue().(type) {
	case *localpb.ConfigValue_StringValue:
		return value.StringValue
	case *localpb.ConfigValue_BoolValue:
		return strconv.FormatBool(value.BoolValue)
	case *localpb.ConfigValue_IntValue:
		return strconv.FormatInt(value.IntValue, 10)
	case *localpb.ConfigValue_DurationValue:
		if value.DurationValue == nil {
			return ""
		}
		return value.DurationValue.AsDuration().String()
	case *localpb.ConfigValue_StringListValue:
		if value.StringListValue == nil {
			return ""
		}
		return FormatStringList(value.StringListValue.GetValues())
	case *localpb.ConfigValue_SecretIsSet:
		if value.SecretIsSet {
			return "<set>"
		}
		return "<unset>"
	default:
		return ""
	}
}

func statusEntries(resp *localpb.StatusResponse) []*localpb.AgentStatusEntry {
	if resp == nil {
		return nil
	}
	agents := append([]*localpb.AgentStatusEntry(nil), resp.GetAgents()...)
	sort.SliceStable(agents, func(i, j int) bool {
		if agents[i].GetAddress() != agents[j].GetAddress() {
			return agents[i].GetAddress() < agents[j].GetAddress()
		}
		return agents[i].GetAgentId() < agents[j].GetAgentId()
	})
	return agents
}

func writeTable(w io.Writer, header []string, rows [][]string) error {
	tw := tabwriter.NewWriter(w, tableMinWidth, tableTabWidth, tablePadding, ' ', 0)
	if _, err := fmt.Fprintf(tw, "  %s\n", strings.Join(header, "\t")); err != nil {
		return err
	}
	for _, row := range rows {
		if _, err := fmt.Fprintf(tw, "  %s\n", strings.Join(row, "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func cell(v string) string {
	if v == "" {
		return emptyCell
	}
	return sanitizeText(v)
}

// RelayUserCell renders the USER cell of one relay entry's user: the user's
// name, or "-" when the relay reported no name.
func RelayUserCell(name string) string {
	return cell(name)
}

// RelayConnectionsCell renders the CONNECTIONS cell of one relay entry: its
// user's relayed connections and their limit as used/limit, or "-" when the
// relay has not answered.
func RelayConnectionsCell(answered bool, used, limit int64) string {
	if !answered {
		return emptyCell
	}
	return fmt.Sprintf("%d/%d", used, limit)
}

func yesNo(v bool) string {
	if v {
		return "yes"
	}
	return "no"
}

func sortedTopics(topics []string) []string {
	out := append([]string(nil), topics...)
	sort.Strings(out)
	return out
}

func fingerprintHex(fp []byte) string {
	return hex.EncodeToString(fp)
}

func formatAddresses(addresses []*localpb.AdvertisedAddress) string {
	parts := make([]string, 0, len(addresses))
	for _, a := range addresses {
		if a == nil {
			continue
		}
		kind, addr := sanitizeText(a.GetKind()), sanitizeText(a.GetAddr())
		switch {
		case kind == "" && addr == "":
			continue
		case kind == "":
			parts = append(parts, addr)
		case addr == "":
			parts = append(parts, kind)
		default:
			parts = append(parts, kind+" "+addr)
		}
	}
	if len(parts) == 0 {
		return emptyCell
	}
	return strings.Join(parts, ", ")
}

// SanitizeText renders text the Broker supplies so it occupies one terminal
// line, with the rule reference/cli.md states: a tab, a line break, a line
// separator or a paragraph separator becomes a space, and any other control or
// Unicode format character is shown as an escape by its code point.
func SanitizeText(s string) string {
	return sanitizeText(s)
}

func sanitizeText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			fmt.Fprintf(&b, `\x%02x`, s[i])
			i++
			continue
		}
		switch {
		case r == '\t' || r == '\n' || r == '\r' || r == 0x2028 || r == 0x2029:
			b.WriteByte(' ')
		case unicode.IsControl(r) || unicode.Is(unicode.Cf, r):
			switch {
			case r < 0x100:
				fmt.Fprintf(&b, `\x%02x`, r)
			case r <= 0xFFFF:
				fmt.Fprintf(&b, `\u%04x`, r)
			default:
				fmt.Fprintf(&b, `\U%08x`, r)
			}
		default:
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}

func formatPeerRef(p *localpb.PeerRef) string {
	if p == nil {
		return ""
	}
	alias := p.GetAlias()
	fp := fingerprintHex(p.GetFingerprint())
	switch {
	case alias != "" && fp != "":
		return alias + "(" + fp + ")"
	case alias != "":
		return alias
	default:
		return fp
	}
}

// formatTargetRef renders a file event's local agent as
// <unique address>(<account>), either part alone when the other is empty.
func formatTargetRef(t *localpb.TargetRef) string {
	if t == nil {
		return ""
	}
	address, account := t.GetAddress(), t.GetAccount()
	switch {
	case address != "" && account != "":
		return address + "(" + account + ")"
	case address != "":
		return address
	default:
		return account
	}
}

func appendField(b *strings.Builder, name, value string) {
	if value == "" {
		return
	}
	b.WriteByte(' ')
	b.WriteString(name)
	b.WriteByte('=')
	b.WriteString(quoteValue(value))
}

func quoteValue(v string) string {
	if v == "" || strings.ContainsAny(v, " \"=\n\r\t") {
		return strconv.Quote(v)
	}
	return sanitizeText(v)
}

func auditTime(ts *timestamppb.Timestamp) string {
	if ts == nil {
		return emptyCell
	}
	return ts.AsTime().UTC().Format(time.RFC3339)
}

func enumLabel(names map[int32]string, prefix string, v int32) string {
	if name, ok := names[v]; ok {
		return strings.ToLower(strings.TrimPrefix(name, prefix))
	}
	return strconv.Itoa(int(v))
}

func agentStatusName(v localpb.AgentStatus) string {
	if v == localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED {
		return emptyCell
	}
	return enumLabel(localpb.AgentStatus_name, "AGENT_STATUS_", int32(v))
}

func brokerStatusName(v localpb.BrokerStatus) string {
	if v == localpb.BrokerStatus_BROKER_STATUS_UNSPECIFIED {
		return emptyCell
	}
	if name := localpb.BrokerStatusName(v); name != "" {
		return name
	}
	return strconv.Itoa(int(v))
}

func peerRoleName(v localpb.PeerRole) string {
	if v == localpb.PeerRole_PEER_ROLE_UNSPECIFIED {
		return emptyCell
	}
	if name := localpb.PeerRoleName(v); name != "" {
		return name
	}
	return strconv.Itoa(int(v))
}

func linkStateName(v localpb.LinkState) string {
	if v == localpb.LinkState_LINK_STATE_UNSPECIFIED {
		return emptyCell
	}
	if name := localpb.LinkStateName(v); name != "" {
		return name
	}
	return strconv.Itoa(int(v))
}

func auditEventName(v localpb.AuditEventKind) string {
	return enumLabel(localpb.AuditEventKind_name, "AUDIT_EVENT_KIND_", int32(v))
}
