//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	// imageClaudeBinary is the fake claude the image installs, and
	// imageClaudeLink is the path the fixed account PATH resolves.
	imageClaudeBinary = "/usr/local/bin/claude"
	imageClaudeLink   = "/usr/bin/claude"
	// imageClaudeState is the state directory every account may write.
	imageClaudeState = "/var/lib/peers-claude-state"
	// imageCodexBinary is the fake codex the image installs. It sits in
	// /usr/local/bin, which the login shell PATH the install script resolves
	// through contains.
	imageCodexBinary = "/usr/local/bin/codex"
	// imageCodexState is the fake codex's state directory, which every account
	// may write.
	imageCodexState = "/var/lib/peers-codex-state"
	// imageCoverSudoers is the drop-in that keeps GOCOVERDIR across sudo.
	imageCoverSudoers = "/etc/sudoers.d/e2e-cover"
	// imageSudoers is the drop-in that gives diruser passwordless sudo with the
	// secure_path a root command reproduces.
	imageSudoers = "/etc/sudoers.d/e2e-sudo"
	// imageUserManagerRestart is the drop-in that makes a killed user manager
	// come back, so a test can simulate a login without root.
	imageUserManagerRestart     = "/etc/systemd/system/user@.service.d/restart.conf"
	imageUserManagerRestartBody = "[Service]\nRestart=always\nRestartSec=1s"
	// imageLingerDir holds one file per account whose user manager linger
	// starts at boot.
	imageLingerDir = "/var/lib/systemd/linger"
	// imageShared is the mount point of the pair-shared volume.
	imageShared = "/shared"
	// imageAddedFile and imageRemovedFile coordinate the two accounts' halves of
	// the one shared claude registration.
	imageAddedFile   = "image-presets-added"
	imageRemovedFile = "image-presets-removed"
)

// TestHarnessSystemImagePresets checks that the system image carries the linger
// files, the fake claude with its world-writable state directory, the sudoers
// drop-ins (by owner and mode; the content is checked by visudo at build time),
// the user-manager restart drop-in, the accounts and groups a scenario needs,
// and the world-writable /shared directory. It runs as peer on role A and as
// other on role B and runs no command as root.
func TestHarnessSystemImagePresets(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.RunAccountPair(t, syscontainer.Systemd, e2ePairOptions,
			syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsUser("peer")),
			syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("other")))
		return
	}
	switch syscontainer.PairRole() {
	case syscontainer.RoleA:
		imagePresetsHostA(t)
	case syscontainer.RoleB:
		imagePresetsHostB(t)
	default:
		t.Fatalf("the pair test runs in a pair container as role A or B")
	}
}

// imagePresetsHostA checks the presets either account can read and drives the
// one shared claude registration: it adds it as peer, then lets other read and
// remove it.
func imagePresetsHostA(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	t.Run("linger starts the user managers", func(t *testing.T) {
		for _, account := range []string{"peer", "other", "diruser"} {
			uid, gid, mode := fileOwnerAndMode(t, imageLingerDir+"/"+account)
			if uid != 0 || gid != 0 || mode != 0o644 {
				t.Errorf("%s/%s owner uid=%d gid=%d mode=%#o, want root:root 0644", imageLingerDir, account, uid, gid, mode)
			}
		}
		// Each role waits for its own user manager; this role's is peer's.
		waitUserManager(t, syscontainer.AccountUID(t, "peer"))
		// diruser's manager is checked without root: an ordinary account may ask
		// the system manager whether the account's user unit is active. Linger
		// starts it asynchronously at boot, so wait for it rather than reading a
		// single time that may land before the manager came up.
		harness.Eventually(t, harness.EventTimeout, "diruser's user manager to be active", func() (bool, string) {
			res := runCommandAs(t, "peer", "systemctl", "is-active", "user@2100.service")
			state := strings.TrimSpace(res.Stdout)
			return res.ExitCode == 0 && state == "active",
				fmt.Sprintf("systemctl is-active user@2100.service = %q (exit %d): %s",
					state, res.ExitCode, strings.TrimSpace(res.Stderr))
		})
	})

	t.Run("claude is on the account PATH", func(t *testing.T) {
		res := runCommandAs(t, "peer", "sh", "-c", "command -v claude")
		if res.ExitCode != 0 {
			t.Fatalf("command -v claude as peer: exit %d\nstderr: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if got := strings.TrimSpace(res.Stdout); got != imageClaudeLink {
			t.Errorf("command -v claude as peer = %q, want %q", got, imageClaudeLink)
		}
	})

	t.Run("codex is on the login shell PATH", func(t *testing.T) {
		res := runCommandAs(t, "peer", "sh", "-lc", "command -v codex")
		if res.ExitCode != 0 {
			t.Fatalf("command -v codex as peer in a login shell: exit %d\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if got := strings.TrimSpace(res.Stdout); got != imageCodexBinary {
			t.Errorf("command -v codex as peer = %q, want %q", got, imageCodexBinary)
		}
	})

	t.Run("claude keeps one registration per host", func(t *testing.T) {
		defer syscontainer.PairGuard(t)()

		if res := runWithEnv(t, "peer", nil, imageClaudeLink, "mcp", "get", "peer"); res.ExitCode != 1 ||
			!strings.Contains(res.Stderr, "No MCP server found with name: peer") {
			t.Fatalf("mcp get peer on a fresh state: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		add := runWithEnv(t, "peer", nil, imageClaudeLink,
			"mcp", "add", "--scope", "user", "peer", "--",
			"/usr/local/bin/peers", "mcp", "--agent-type", "claude-code")
		if add.ExitCode != 0 {
			t.Fatalf("mcp add as peer: exit %d\nstdout: %s\nstderr: %s",
				add.ExitCode, strings.TrimSpace(add.Stdout), strings.TrimSpace(add.Stderr))
		}

		// Let other read and remove the registration peer added.
		syscontainer.PairWrite(t, imageAddedFile, []byte("added\n"))
		syscontainer.PairAwait(t, imageRemovedFile, harness.EventTimeout)

		if res := runWithEnv(t, "peer", nil, imageClaudeLink, "mcp", "get", "peer"); res.ExitCode != 1 {
			t.Fatalf("mcp get peer after other removed it: exit %d, want 1\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}

		records := readImageClaudeRecords(t)
		if len(records) < 5 {
			t.Fatalf("the fake claude recorded %d calls, want at least 5:\n%s", len(records), strings.Join(records, "\n"))
		}
		sawAdd, sawRemove := false, false
		for _, record := range records {
			fields := strings.Split(record, "\t")
			if len(fields) != 6 {
				t.Errorf("record %q has %d fields, want 6", record, len(fields))
				continue
			}
			if _, err := strconv.ParseUint(fields[0], 10, 32); err != nil {
				t.Errorf("record %q has a non-numeric uid %q", record, fields[0])
			}
			sawAdd = sawAdd || strings.HasPrefix(fields[5], "mcp add ")
			sawRemove = sawRemove || strings.HasPrefix(fields[5], "mcp remove ")
		}
		if !sawAdd || !sawRemove {
			t.Errorf("the records miss the mcp add (%t) or mcp remove (%t) call:\n%s",
				sawAdd, sawRemove, strings.Join(records, "\n"))
		}
	})

	t.Run("presets carry their owners and modes", func(t *testing.T) {
		for _, want := range []struct {
			path string
			uid  uint32
			gid  uint32
			mode os.FileMode
		}{
			{imageClaudeBinary, 0, 0, 0o755},
			{imageClaudeState, 0, 0, 0o777},
			{imageCodexBinary, 0, 0, 0o755},
			{imageCodexState, 0, 0, 0o777},
			{imageCoverSudoers, 0, 0, 0o440},
			{imageSudoers, 0, 0, 0o440},
			{imageUserManagerRestart, 0, 0, 0o644},
			{imageShared, 0, 0, 0o777},
		} {
			uid, gid, mode := fileOwnerAndMode(t, want.path)
			if uid != want.uid || gid != want.gid || mode != want.mode {
				t.Errorf("%s owner uid=%d gid=%d mode=%#o, want root:root %#o",
					want.path, uid, gid, mode, want.mode)
			}
		}

		shared, err := os.Stat(imageShared)
		if err != nil {
			t.Fatalf("stat %s: %v", imageShared, err)
		}
		if shared.Mode()&os.ModeSticky == 0 {
			t.Errorf("%s has no sticky bit, want the world-writable directory sticky", imageShared)
		}
		// The state directory is world-writable without the sticky bit so one
		// account can replace what another wrote.
		for _, dir := range []string{imageClaudeState, imageCodexState} {
			state, err := os.Stat(dir)
			if err != nil {
				t.Fatalf("stat %s: %v", dir, err)
			}
			if state.Mode()&os.ModeSticky != 0 {
				t.Errorf("%s carries the sticky bit", dir)
			}
		}

		link, err := os.Readlink(imageClaudeLink)
		if err != nil {
			t.Fatalf("readlink %s: %v", imageClaudeLink, err)
		}
		if link != imageClaudeBinary {
			t.Errorf("%s points at %q, want %q", imageClaudeLink, link, imageClaudeBinary)
		}

		restart, err := os.ReadFile(imageUserManagerRestart)
		if err != nil {
			t.Fatalf("reading %s: %v", imageUserManagerRestart, err)
		}
		if got := strings.TrimSuffix(string(restart), "\n"); got != imageUserManagerRestartBody {
			t.Errorf("%s content = %q, want %q", imageUserManagerRestart, got, imageUserManagerRestartBody)
		}
	})

	t.Run("the scenarios' accounts and groups come from the image", func(t *testing.T) {
		admins := runCommandAs(t, "peer", "getent", "group", "peers-admins")
		if admins.ExitCode != 0 || !strings.Contains(admins.Stdout, "adminmember") {
			t.Errorf("peers-admins does not list adminmember: exit %d\n%s", admins.ExitCode, admins.Stdout)
		}
		alice := runCommandAs(t, "peer", "getent", "passwd", "alice")
		if alice.ExitCode != 0 || !strings.Contains(alice.Stdout, "/home/alice") {
			t.Errorf("the image has no alice account with /home/alice: exit %d\n%s", alice.ExitCode, alice.Stdout)
		}
		journal := runCommandAs(t, "peer", "getent", "group", "systemd-journal")
		if journal.ExitCode != 0 || !strings.Contains(journal.Stdout, "e2elog") {
			t.Errorf("systemd-journal does not list e2elog: exit %d\n%s", journal.ExitCode, journal.Stdout)
		}
	})
}

// imagePresetsHostB checks that other sees the registration peer added and
// removes it, so the one shared state directory serves both accounts.
func imagePresetsHostB(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	// Each role waits for its own user manager; this role's is other's.
	waitUserManager(t, syscontainer.AccountUID(t, "other"))

	syscontainer.PairAwait(t, imageAddedFile, harness.EventTimeout)

	got := runWithEnv(t, "other", nil, imageClaudeLink, "mcp", "get", "peer")
	if got.ExitCode != 0 {
		t.Fatalf("mcp get peer as other after peer added it: exit %d\nstdout: %s\nstderr: %s",
			got.ExitCode, strings.TrimSpace(got.Stdout), strings.TrimSpace(got.Stderr))
	}
	for _, want := range []string{
		"peer:",
		"Scope: user",
		"Command: /usr/local/bin/peers",
		"Args: mcp --agent-type claude-code",
	} {
		if !strings.Contains(got.Stdout, want) {
			t.Errorf("mcp get peer as other does not contain %q:\n%s", want, got.Stdout)
		}
	}

	remove := runWithEnv(t, "other", nil, imageClaudeLink, "mcp", "remove", "-s", "user", "peer")
	if remove.ExitCode != 0 {
		t.Fatalf("mcp remove as other: exit %d\nstdout: %s\nstderr: %s",
			remove.ExitCode, strings.TrimSpace(remove.Stdout), strings.TrimSpace(remove.Stderr))
	}
	syscontainer.PairWrite(t, imageRemovedFile, []byte("removed\n"))
}

// readImageClaudeRecords returns the fake claude's records, one per call.
func readImageClaudeRecords(t *testing.T) []string {
	t.Helper()

	data, err := os.ReadFile(imageClaudeState + "/invocations")
	if err != nil {
		t.Fatalf("reading the fake claude's records: %v", err)
	}
	return strings.Split(strings.TrimRight(string(data), "\n"), "\n")
}
