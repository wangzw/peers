//go:build e2e

package e2e

import (
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/directory"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// TestREQBrokerConfig176_AddPeerNeedsConfigWritePermission checks that adding
// a peer from a card on the system Broker requires write permission on its
// configuration file, leaves the peers unchanged when refused, and succeeds
// after the administrator grants write permission to the account's group.
func TestREQBrokerConfig176_AddPeerNeedsConfigWritePermission(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")
	syscontainer.StartUserBroker(t, "peer", "--listen", ":17444")

	exported := syscontainer.RunAs(t, "peer", nil, "broker", "card")
	if exported.ExitCode != 0 {
		t.Fatalf("peers broker card as peer exited %d\nstdout: %s\nstderr: %s", exported.ExitCode, exported.Stdout, exported.Stderr)
	}
	card := strings.TrimSpace(exported.Stdout)
	info, err := directory.ParseCard(card)
	if err != nil {
		t.Fatalf("peers broker card as peer printed an invalid card: %v", err)
	}
	fp := info.Fingerprint.String()

	before := syscontainer.RunAs(t, "root", nil, "broker", "list", "--json")
	if before.ExitCode != 0 {
		t.Fatalf("peers broker list --json as root exited %d: %s%s", before.ExitCode, before.Stdout, before.Stderr)
	}
	if strings.Contains(before.Stdout, fp) {
		t.Fatalf("the system Broker already lists %s before the add:\n%s", fp, before.Stdout)
	}

	denied := syscontainer.RunAs(t, "adminmember", nil, "broker", "add", card, "--role", "acceptor")
	if denied.ExitCode == 0 {
		t.Fatalf("peers broker add as adminmember without write permission succeeded:\n%s", denied.Stdout)
	}
	if denied.Stdout != "" {
		t.Errorf("the refused add wrote to standard output: %q", denied.Stdout)
	}
	if !strings.Contains(denied.Stderr, "permission_denied") {
		t.Errorf("the refused add standard error = %q, want permission_denied", denied.Stderr)
	}
	afterRefusal := syscontainer.RunAs(t, "root", nil, "broker", "list", "--json")
	if afterRefusal.ExitCode != 0 {
		t.Fatalf("peers broker list --json as root after the refusal exited %d: %s%s", afterRefusal.ExitCode, afterRefusal.Stdout, afterRefusal.Stderr)
	}
	if afterRefusal.Stdout != before.Stdout {
		t.Errorf("the refused add changed the Broker's peers:\nbefore: %s\nafter:  %s", before.Stdout, afterRefusal.Stdout)
	}

	permGrantAdmins(t, "0660")

	allowed := syscontainer.RunAs(t, "adminmember", nil, "broker", "add", card, "--role", "acceptor")
	if allowed.ExitCode != 0 {
		t.Fatalf("peers broker add as adminmember after the grant exited %d\nstdout: %s\nstderr: %s", allowed.ExitCode, allowed.Stdout, allowed.Stderr)
	}
	if !strings.Contains(allowed.Stdout, "as a peer of the system-level Broker; this side is the acceptor.") {
		t.Errorf("peers broker add after the grant printed %q, want the added acceptor line", allowed.Stdout)
	}
	afterGrant := syscontainer.RunAs(t, "root", nil, "broker", "list", "--json")
	if afterGrant.ExitCode != 0 {
		t.Fatalf("peers broker list --json as root after the grant exited %d: %s%s", afterGrant.ExitCode, afterGrant.Stdout, afterGrant.Stderr)
	}
	if !strings.Contains(afterGrant.Stdout, fp) {
		t.Errorf("peers broker list --json after the grant does not list %s:\n%s", fp, afterGrant.Stdout)
	}
}

// TestREQBrokerConfig177_ExportCardNeedsConfigReadPermission checks that
// exporting the system Broker's card requires read permission on its
// configuration file: an account without it gets insufficient permission and
// no card, and an account with read permission gets the card.
func TestREQBrokerConfig177_ExportCardNeedsConfigReadPermission(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")

	denied := syscontainer.RunAs(t, "adminmember", nil, "broker", "card")
	if denied.ExitCode == 0 {
		t.Fatalf("peers broker card as adminmember without read permission succeeded:\n%s", denied.Stdout)
	}
	if denied.Stdout != "" {
		t.Errorf("peers broker card without read permission printed to standard output: %q", denied.Stdout)
	}
	if !strings.Contains(denied.Stderr, "permission_denied") {
		t.Errorf("peers broker card without read permission standard error = %q, want permission_denied", denied.Stderr)
	}

	permGrantAdmins(t, "0640")

	allowed := syscontainer.RunAs(t, "adminmember", nil, "broker", "card")
	if allowed.ExitCode != 0 {
		t.Fatalf("peers broker card as adminmember after the grant exited %d\nstdout: %s\nstderr: %s", allowed.ExitCode, allowed.Stdout, allowed.Stderr)
	}
	card := strings.TrimSpace(allowed.Stdout)
	if strings.Contains(card, "\n") || !strings.HasPrefix(card, "pcard1.") {
		t.Fatalf("peers broker card after the grant printed %q, want one pcard1 card", allowed.Stdout)
	}
	info, err := directory.ParseCard(card)
	if err != nil {
		t.Fatalf("peers broker card after the grant printed an invalid card: %v", err)
	}
	if info.Alias != "sys" {
		t.Errorf("the exported card's alias is %q, want sys", info.Alias)
	}
}
