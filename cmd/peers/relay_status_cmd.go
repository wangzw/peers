package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// describeRelayFn is the seam replacing the relay status read.
var describeRelayFn = service.DescribeRelay

// relayServiceStatus prints the relay service of the caller's level. It writes
// the text lines, or the JSON document when asJSON is set, and exits 0 for a
// running or starting relay and 1 otherwise.
func (a *app) relayServiceStatus(asJSON bool) error {
	level := service.LevelOf(a.deps.euid())
	opts, err := relayServiceOptions(level)
	if err != nil {
		return err
	}
	view, err := describeRelayFn(opts)
	if err != nil {
		return err
	}
	if asJSON {
		if err := writeRelayStatusDocument(a.stdout, view, level); err != nil {
			return err
		}
		if view.Condition == service.RelayRunning || view.Condition == service.RelayStarting {
			return nil
		}
		return commandResult(exitFailure)
	}
	if view.Condition == service.RelayNotInstalled {
		_, _ = fmt.Fprintf(a.stdout, "No relay service is installed at the %s level; install one with %speers-relay install.\n", level, sudoPrefix(level))
		return commandResult(exitFailure)
	}
	a.printRelayServiceStatus(view, level)
	if view.Condition == service.RelayRunning || view.Condition == service.RelayStarting {
		return nil
	}
	return commandResult(exitFailure)
}

func (a *app) printRelayServiceStatus(view service.RelayView, level service.Level) {
	_, _ = fmt.Fprintf(a.stdout, "Relay service, %s level\n", level)
	switch view.Condition {
	case service.RelayRunning, service.RelayHolding:
		record := view.Record
		state := fmt.Sprintf("running (pid %d)", view.PID)
		if view.Condition == service.RelayHolding {
			state += ", not serving"
		}
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "state:", state)
		if view.Stale {
			_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "note:", "the relay has not updated its status since "+formatRelayTime(record.UpdatedAt))
		}
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "version:", "peers "+escapeRelayText(record.Version))
		if view.Condition == service.RelayRunning {
			if record.Address != "" {
				_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "address:", escapeRelayText(relayaddr.Display(record.Address)))
			}
			if record.TLS != "" {
				_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "tls:", relayTLSLine(record))
			}
			_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "listen:", escapeRelayText(record.Listen))
			if record.DataDir != "" {
				_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "data dir:", escapeRelayText(record.DataDir))
			}
		}
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "started:", formatRelayTime(record.StartedAt))
		if view.Condition == service.RelayRunning {
			_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "users:", fmt.Sprintf("%d (%d API keys)", record.Users, record.Keys))
			_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "connections:", fmt.Sprintf("%d (%d unauthenticated; %d evicted since start)", record.Connections, record.Unauthenticated, record.Evictions))
			_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "registrations:", fmt.Sprintf("%d", record.Registrations))
			_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "pending dials:", fmt.Sprintf("%d", record.PendingDials))
			_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "relayed connections:", fmt.Sprintf("%d of %d (%d waiting for bandwidth, %d of them for the relay-wide limit)", record.RelayedConnections, record.MaxRelayedConnections, record.ThrottledConnections, record.RelayThrottledConnections))
			_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "bytes forwarded:", relay.FormatBytes(record.BytesForwarded))
			_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "memory:", fmt.Sprintf("%s per relayed connection", relay.FormatBytes(record.Memory.PerRelayedConnection)))
			if len(record.PendingRestart) > 0 {
				keys := make([]string, len(record.PendingRestart))
				for i, key := range record.PendingRestart {
					keys[i] = escapeRelayText(key)
				}
				_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "pending restart:", strings.Join(keys, ", ")+" (take effect at the next start)")
			}
		}
		a.printRelayWarnings(record.Warnings)
		if view.Condition == service.RelayRunning {
			a.printRelayUsage(record.Usage)
		}
		if record.AvailableVersion != "" {
			_, _ = fmt.Fprintln(a.stdout)
			_, _ = fmt.Fprintf(a.stdout, "Update: %s available (running %s); run %speers update\n", escapeRelayText(record.AvailableVersion), escapeRelayText(record.Version), sudoPrefix(level))
		}
	case service.RelayRecordUnreadable:
		reason := ""
		if view.ReadError != nil {
			reason = escapeRelayText(view.ReadError.Error())
		}
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "state:", fmt.Sprintf("running (pid %d); its status record cannot be read: %s", view.PID, reason))
	case service.RelayStarting:
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "state:", "starting")
	case service.RelayNotRunning:
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "state:", fmt.Sprintf("not running; start it with %speers-relay start", sudoPrefix(level)))
	}
}

// printRelayWarnings prints the Warnings block when the record carries warnings.
func (a *app) printRelayWarnings(warnings []service.RelayWarning) {
	if len(warnings) == 0 {
		return
	}
	_, _ = fmt.Fprintln(a.stdout)
	_, _ = fmt.Fprintln(a.stdout, "Warnings:")
	for _, warning := range warnings {
		_, _ = fmt.Fprintf(a.stdout, "  %s\n", escapeRelayText(warning.Message))
	}
}

// printRelayUsage prints the Usage section: one row per relay user in the
// record's order, or "Usage: none" when the record lists no relay user.
func (a *app) printRelayUsage(usage []service.RelayUserUsage) {
	_, _ = fmt.Fprintln(a.stdout)
	if len(usage) == 0 {
		_, _ = fmt.Fprintln(a.stdout, "Usage: none")
		return
	}
	_, _ = fmt.Fprintf(a.stdout, "Usage (%d):\n", len(usage))
	rows := make([][]string, len(usage))
	for i, u := range usage {
		quota := "-"
		if u.Quota > 0 {
			quota = relay.FormatBytes(u.QuotaUsed) + " / " + relay.FormatBytes(u.Quota)
		}
		rows[i] = []string{
			escapeRelayText(u.User),
			strconv.Itoa(u.Registrations),
			strconv.Itoa(u.RelayedConnections),
			relay.FormatBytes(u.BytesSent),
			quota,
		}
	}
	_ = writeRelayTable(a.stdout, []string{"USER", "REGISTRATIONS", "CONNECTIONS", "SENT", "QUOTA"}, rows)
}

// relayTLSLine renders the tls line: the deployment mode, with the validity of
// the generated certificate only in self_signed mode when the record carries a
// date.
func relayTLSLine(record service.RelayStatus) string {
	line := escapeRelayText(record.TLS)
	if record.TLS == "self_signed" && !record.SelfSignedNotAfter.IsZero() {
		return fmt.Sprintf("%s (self-signed certificate valid until %s)", line, formatRelayTime(record.SelfSignedNotAfter))
	}
	return line
}

// escapeRelayText renders text the relay supplies so it occupies one terminal
// line, applying the rule reference/cli.md states for text the Broker supplies:
// a tab, a line break, a line separator or a paragraph separator becomes a
// space, and any other control or Unicode format character is shown as an escape
// by its code point. At the system level the record is written by the relay
// account and read by root, so a compromised relay process cannot write terminal
// control sequences into root's terminal.
func escapeRelayText(s string) string {
	return termcmd.SanitizeText(s)
}

func formatRelayTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

func sudoPrefix(level service.Level) string {
	if level == service.LevelSystem {
		return "sudo "
	}
	return ""
}
