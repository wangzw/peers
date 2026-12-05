package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/service"
)

// describeRelayFn is the seam replacing the relay status read.
var describeRelayFn = service.DescribeRelay

// relayServiceStatus prints the relay service of the caller's level. It exits 0
// for a running or starting relay and 1 otherwise.
func (a *app) relayServiceStatus() error {
	level := service.LevelOf(a.deps.euid())
	opts, err := relayServiceOptions(level)
	if err != nil {
		return err
	}
	view, err := describeRelayFn(opts)
	if err != nil {
		return err
	}
	if view.Condition == service.RelayNotInstalled {
		_, _ = fmt.Fprintf(a.stdout, "No relay service is installed at the %s level; install one with %speers service install --relay.\n", level, sudoPrefix(level))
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
	case service.RelayRunning:
		record := view.Record
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "state:", fmt.Sprintf("running (pid %d)", view.PID))
		if view.Stale {
			_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "note:", "the relay has not updated its status since "+formatRelayTime(record.UpdatedAt))
		}
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "version:", "peers "+record.Version)
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "listen:", record.Listen)
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "certificate:", fmt.Sprintf("%s (expires %s)", record.CertificateFingerprint, formatRelayTime(record.CertificateNotAfter)))
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "started:", formatRelayTime(record.StartedAt))
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "users:", fmt.Sprintf("%d (%d API keys)", record.Users, record.Keys))
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "registrations:", fmt.Sprintf("%d", record.Registrations))
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "relayed connections:", fmt.Sprintf("%d (%d held to a bandwidth limit)", record.RelayedConnections, record.ThrottledConnections))
		if record.UsersWatch != "" && record.UsersWatch != "ok" {
			reason := strings.TrimPrefix(record.UsersWatch, "failed: ")
			_, _ = fmt.Fprintln(a.stdout)
			_, _ = fmt.Fprintln(a.stdout, "Warnings:")
			_, _ = fmt.Fprintf(a.stdout, "  watching the users and keys file has failed since %s: %s; the relay reads the file every 2 seconds\n",
				formatRelayTime(record.UsersWatchFailedSince), reason)
		}
		if record.AvailableVersion != "" {
			_, _ = fmt.Fprintln(a.stdout)
			_, _ = fmt.Fprintf(a.stdout, "Update: %s available (running %s); run %speers update\n", record.AvailableVersion, record.Version, sudoPrefix(level))
		}
	case service.RelayStarting:
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "state:", "starting")
	case service.RelayNotRunning:
		_, _ = fmt.Fprintf(a.stdout, "  %-13s %s\n", "state:", fmt.Sprintf("not running; start it with %speers service start --relay", sudoPrefix(level)))
	}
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
