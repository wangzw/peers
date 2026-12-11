//go:build e2e

package e2e

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// claudeRegistration is one account's MCP registration of peers, as the fake
// claude stores it and reports it.
type claudeRegistration struct {
	command string
	args    string
	report  string
}

// TestREQUpdate026_ClaudeRegistrationsUnchanged checks that peers update leaves
// the Claude Code MCP registration of every account byte for byte unchanged, at
// the user level and at the system level, including the updating account's and
// one registered without --agent-type.
func TestREQUpdate026_ClaudeRegistrationsUnchanged(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageHostAssets(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}
	updateRequireFeature(t)

	fake := updateTerminalNextRelease(t)
	target, userEnv := selfUpdateSetupUserServiceFrom(t, "peer", postUpdateOldArtifact)

	resetImageClaudeState(t)
	// peer runs the user-level update, other holds a registration without
	// --agent-type, and root runs the system-level update.
	registerClaudeFor(t, "peer", target, "mcp", "--agent-type", "claude-code")
	registerClaudeFor(t, "other", target, "mcp")
	registerClaudeFor(t, "root", target, "mcp", "--agent-type", "claude-code")
	accounts := []string{"peer", "other", "root"}
	before := snapshotClaudeRegistrations(t, accounts)

	env := append(append([]string(nil), userEnv...), "PEERS_TEST_UPDATE_API="+fake.URL())
	res := runWithEnv(t, "peer", env, target, "update", "--yes")
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes as peer: exit %d\nstdout:\n%s\nstderr:\n%s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	assertClaudeRegistrationsUnchanged(t, "the user-level update", accounts, before)

	// The system installation's own registration path is out of scope here: the
	// registrations planted above stand for what accounts held before it.
	selfUpdateInstallSystemServiceFrom(t, fake, postUpdateOldArtifact, postUpdateOldVersion)
	before = snapshotClaudeRegistrations(t, accounts)

	res = syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
	if res.ExitCode != 0 {
		t.Fatalf("peers update --yes as root: exit %d\nstdout:\n%s\nstderr:\n%s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	assertClaudeRegistrationsUnchanged(t, "the system-level update", accounts, before)
}

// registerClaudeFor adds the peers MCP registration through the fake claude as
// account; args are the ones after the binary, for example mcp --agent-type
// claude-code.
func registerClaudeFor(t *testing.T, account, command string, args ...string) {
	t.Helper()
	argv := append([]string{"mcp", "add", "--scope", "user", "peer", "--", command}, args...)
	res := runWithEnv(t, account, nil, imageClaudeBinary, argv...)
	if res.ExitCode != 0 {
		t.Fatalf("claude mcp add as %s: exit %d\nstdout: %s\nstderr: %s",
			account, res.ExitCode, res.Stdout, res.Stderr)
	}
}

// imageClaudeAccountPath is the fake claude's file for the account with uid;
// suffix is "" for the command and "-args" for the arguments.
func imageClaudeAccountPath(uid uint32, suffix string) string {
	return filepath.Join(imageClaudeState, "registered-peer-"+strconv.FormatUint(uint64(uid), 10)+suffix)
}

// readClaudeRegistration reads the fake claude's stored registration of
// account and what claude mcp get peer reports for it.
func readClaudeRegistration(t *testing.T, account string) claudeRegistration {
	t.Helper()
	uid := syscontainer.AccountUID(t, account)
	command, err := os.ReadFile(imageClaudeAccountPath(uid, ""))
	if err != nil {
		t.Fatalf("reading %s's registration command: %v", account, err)
	}
	args, err := os.ReadFile(imageClaudeAccountPath(uid, "-args"))
	if err != nil {
		t.Fatalf("reading %s's registration arguments: %v", account, err)
	}
	res := runWithEnv(t, account, nil, imageClaudeBinary, "mcp", "get", "peer")
	if res.ExitCode != 0 {
		t.Fatalf("claude mcp get peer as %s: exit %d\nstdout: %s\nstderr: %s",
			account, res.ExitCode, res.Stdout, res.Stderr)
	}
	return claudeRegistration{command: string(command), args: string(args), report: res.Stdout}
}

func snapshotClaudeRegistrations(t *testing.T, accounts []string) map[string]claudeRegistration {
	t.Helper()
	snapshots := make(map[string]claudeRegistration, len(accounts))
	for _, account := range accounts {
		snapshots[account] = readClaudeRegistration(t, account)
	}
	return snapshots
}

// assertClaudeRegistrationsUnchanged fails unless every account's stored
// registration and the report claude mcp get peer gives are what they were
// before step.
func assertClaudeRegistrationsUnchanged(t *testing.T, step string, accounts []string, before map[string]claudeRegistration) {
	t.Helper()
	for _, account := range accounts {
		after := readClaudeRegistration(t, account)
		want := before[account]
		if after.command != want.command {
			t.Errorf("%s changed %s's registration command from %q to %q",
				step, account, want.command, after.command)
		}
		if after.args != want.args {
			t.Errorf("%s changed %s's registration arguments from %q to %q",
				step, account, want.args, after.args)
		}
		if after.report != want.report {
			t.Errorf("%s changed what claude mcp get peer reports for %s:\nbefore:\n%s\nafter:\n%s",
				step, account, want.report, after.report)
		}
	}
}
