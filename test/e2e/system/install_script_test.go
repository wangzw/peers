//go:build e2e

package e2e

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	// installAccount exists only through NSS, so the script, sudo and the user
	// manager reach it. docker resolves -u against /etc/passwd only and so cannot
	// resolve this name, so the seven user-install tests below run it as
	// "2100:2100", the numeric uid:gid docker accepts.
	installAccount = "diruser"
	installUID     = uint32(2100)
	installHome    = "/home/diruser"

	installUserPrefix   = installHome + "/.local/bin/peers"
	installSystemPrefix = "/usr/local/bin/peers"

	// installPrefixDir is the directory a system installation made with
	// --prefix uses in the reinstall test; the test creates it as root, and the
	// reinstall without --prefix must keep the binary there.
	installPrefixDir    = "/opt/peers/bin"
	installPrefixBinary = installPrefixDir + "/peers"

	// installArchiveDir is world-writable through /tmp so a run as root and a run
	// as diruser can both build the release archive the install script reads.
	installArchiveDir = "/tmp/peers-install-archive"

	// installPath includes /usr/local/bin, which syscontainer.Command's default
	// account PATH omits.
	installPath = "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"

	// installServiceStartBound bounds the wait for the Broker that the freshly
	// installed service starts; service install returns after starting it, so the
	// wait only covers systemd dispatching the unit.
	installServiceStartBound = 10 * time.Second

	installStagedDir = "install-script-e2e"

	// installExpectedVersion is the version harness.BuildBinary stamps into the
	// image's binary.
	installExpectedVersion = "peers e2e"

	// These paths are the state a refused install must leave untouched.
	installUserConfigDir   = installHome + "/.peers"
	installSystemConfigDir = "/etc/peers"
	installUserUnitPath    = installHome + "/.config/systemd/user/peers.service"
	installSystemUnitPath  = "/etc/systemd/system/peers.service"

	installSystemBashCompletion = "/usr/local/share/bash-completion/completions/peers"
	installSystemZshCompletion  = "/usr/local/share/zsh/site-functions/_peers"
	installSystemManPage        = "/usr/local/share/man/man1/peers.1"
	installSystemUpdateManPage  = "/usr/local/share/man/man1/peers-update.1"

	installLevelPrompt   = "Install for every account on this host? [y/N]"
	installUpgradePrompt = "Upgrade the system installation? [Y/n]"
)

const (
	installManPage       = ".TH PEERS 1\n.SH NAME\npeers - test stub\n"
	installUpdateManPage = ".TH PEERS-UPDATE 1\n.SH NAME\npeers-update - test stub\n"
)

const installArchiveReadme = "peers release archive for the install-script end-to-end test.\n"

// TestREQBrokerConfig041_UserInstallScript checks that a user install places the
// binary at the user default path, starts the user service, registers the MCP
// server once, and stays idempotent on a second run.
func TestREQBrokerConfig041_UserInstallScript(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("2100:2100"))
		return
	}

	assertInstallImageHasShells(t)
	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	startInstallUserManager(t)

	t.Run("REQ-broker-config-041 user install", func(t *testing.T) {
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh")
		assertUserInstall(t)
		assertUserInstallCompletions(t, res.Stdout+res.Stderr)
		assertInstallMCPAdd(t, 1, installUserPrefix, installUID, installHome)
		assertInstallMCPGet(t, 1, installUID, installHome)
	})

	t.Run("REQ-broker-config-041 second user install is idempotent", func(t *testing.T) {
		runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh")
		assertUserInstall(t)
		assertUserInstallCompletions(t, "")
		assertInstallMCPAdd(t, 1, installUserPrefix, installUID, installHome)
		assertInstallMCPGet(t, 2, installUID, installHome)
	})
}

// TestREQBrokerConfig041_SystemInstallScript checks that a system install through
// sudo runs the system service, leaves a root-owned binary, registers the MCP
// server once for the account sudo ran as, and stays idempotent on a second run.
func TestREQBrokerConfig041_SystemInstallScript(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	assertInstallImageHasShells(t)
	installFakeClaude(t)
	installFakeCodex(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)

	t.Run("REQ-broker-config-041 root user install is refused", func(t *testing.T) {
		assertInstallScriptRefusesRoot(t, archive)
	})

	t.Run("REQ-broker-config-041 system install", func(t *testing.T) {
		runSystemInstallScript(t, archive)
		assertSystemInstall(t)
		assertSystemInstallCompletionsAndMan(t)
		assertInstallMCPAdd(t, 1, installSystemPrefix, installUID, installHome)
		assertInstallMCPGet(t, 1, installUID, installHome)
	})

	t.Run("REQ-broker-config-041 second system install is idempotent", func(t *testing.T) {
		runSystemInstallScript(t, archive)
		assertSystemInstall(t)
		assertSystemInstallCompletionsAndMan(t)
		assertInstallMCPAdd(t, 1, installSystemPrefix, installUID, installHome)
		assertInstallMCPGet(t, 2, installUID, installHome)
	})
}

// TestREQBrokerConfig083_UserInstallRegistersAgentType checks that a user
// installation registers the MCP adapter with --agent-type claude-code, that a
// rerun leaves that one registration in place, and that a registration removed
// between runs is written again in the same form.
func TestREQBrokerConfig083_UserInstallRegistersAgentType(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("2100:2100"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	startInstallUserManager(t)

	t.Run("REQ-broker-config-083 user install registers the adapter", func(t *testing.T) {
		runUserInstallScript(t, archive)
		assertInstallMCPRegistration(t, installAccount, installUserEnv(), installUserPrefix)
		assertInstallMCPAdd(t, 1, installUserPrefix, installUID, installHome)
	})

	t.Run("REQ-broker-config-083 a rerun leaves the one registration", func(t *testing.T) {
		runUserInstallScript(t, archive)
		assertInstallMCPRegistration(t, installAccount, installUserEnv(), installUserPrefix)
		assertInstallMCPAdd(t, 1, installUserPrefix, installUID, installHome)
	})

	t.Run("REQ-broker-config-083 a removed registration is written again", func(t *testing.T) {
		res := runWithEnv(t, installAccount, installUserEnv(), imageClaudeBinary, "mcp", "remove", "-s", "user", "peer")
		if res.ExitCode != 0 {
			t.Fatalf("claude mcp remove as %s: exit %d\nstdout: %s\nstderr: %s",
				installAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		runUserInstallScript(t, archive)
		assertInstallMCPRegistration(t, installAccount, installUserEnv(), installUserPrefix)
		assertInstallMCPAdd(t, 2, installUserPrefix, installUID, installHome)
	})

	t.Run("REQ-broker-config-083 a new session registers as an agent", func(t *testing.T) {
		runUserInstallScript(t, archive)
		assertUserInstall(t)
		assertInstallNewSessionRegisters(t, installAccount, installUserEnv())
	})
}

// TestREQBrokerConfig083_SystemInstallRegistersAgentType checks the same for a
// system installation, which registers for the account that ran sudo.
func TestREQBrokerConfig083_SystemInstallRegistersAgentType(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)

	t.Run("REQ-broker-config-083 system install registers the adapter", func(t *testing.T) {
		runSystemInstallScript(t, archive)
		assertInstallMCPRegistration(t, installAccount, installUserEnv(), installSystemPrefix)
		assertInstallMCPAdd(t, 1, installSystemPrefix, installUID, installHome)
	})

	t.Run("REQ-broker-config-083 a rerun leaves the one registration", func(t *testing.T) {
		runSystemInstallScript(t, archive)
		assertInstallMCPRegistration(t, installAccount, installUserEnv(), installSystemPrefix)
		assertInstallMCPAdd(t, 1, installSystemPrefix, installUID, installHome)
	})

	t.Run("REQ-broker-config-083 a removed registration is written again", func(t *testing.T) {
		res := runWithEnv(t, installAccount, installUserEnv(), imageClaudeBinary, "mcp", "remove", "-s", "user", "peer")
		if res.ExitCode != 0 {
			t.Fatalf("claude mcp remove as %s: exit %d\nstdout: %s\nstderr: %s",
				installAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		runSystemInstallScript(t, archive)
		assertInstallMCPRegistration(t, installAccount, installUserEnv(), installSystemPrefix)
		assertInstallMCPAdd(t, 2, installSystemPrefix, installUID, installHome)
	})

	t.Run("REQ-broker-config-083 a new session registers as an agent", func(t *testing.T) {
		runSystemInstallScript(t, archive)
		assertSystemInstall(t)
		assertInstallNewSessionRegisters(t, installAccount, installUserEnv())
	})
}

// The opencode registration the install script makes for the install account.
const (
	opencodeUserConfigDir = installHome + "/.config/opencode"
	opencodeUserConfig    = opencodeUserConfigDir + "/opencode.json"
	opencodeUserConfigc   = opencodeUserConfigDir + "/opencode.jsonc"

	opencodeNewSessionLine = "New opencode sessions get peers without restarting the background service."
)

// installProgram is one agent program the install script registers the peer MCP
// server with, together with the lines the script prints for it.
type installProgram struct {
	name string
	// unchanged is the exact notice printed when the program already holds the
	// registration the run would write.
	unchanged string
	// skipNoAccount is the state reported when the script runs as root with no
	// account to register for.
	skipNoAccount string
	// manualCommand returns the command printed for the account to register by
	// hand.
	manualCommand func(prefix string) string
}

// installPrograms lists every agent program the install script registers, so a
// program the script learns to register is added here once.
var installPrograms = []installProgram{
	{
		name:          "Claude Code",
		unchanged:     "install.sh: the peer MCP server is already registered; leaving it unchanged.",
		skipNoAccount: "skipped (no account to register for)",
		manualCommand: func(prefix string) string {
			return "claude mcp add --scope user peer -- " + prefix + " mcp --agent-type claude-code"
		},
	},
	{
		name:          "Codex CLI",
		unchanged:     "install.sh: the peer MCP server is already registered with Codex CLI; leaving it unchanged.",
		skipNoAccount: "skipped (no account to register for)",
		manualCommand: func(prefix string) string {
			return "codex mcp add peer -- " + prefix + " mcp --agent-type codex"
		},
	},
	{
		name:          "opencode",
		unchanged:     "install.sh: the peer MCP server is already registered with opencode; leaving it unchanged.",
		skipNoAccount: "skipped (no account to register for)",
		manualCommand: func(prefix string) string {
			return "opencode mcp add --global peer -- " + prefix + " mcp --agent-type opencode"
		},
	},
}

// TestREQBrokerConfig162_UserInstallRegistersOpencode checks that a user
// installation registers the peer server in the account's global opencode
// configuration, leaves an existing entry unchanged, notes a different command,
// writes a removed entry again and prints the command for a file with a
// comment.
func TestREQBrokerConfig162_UserInstallRegistersOpencode(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("2100:2100"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	startInstallUserManager(t)

	t.Run("REQ-broker-config-162 user install registers the peer server", func(t *testing.T) {
		resetOpencodeUserConfig(t)
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh")
		if res.ExitCode != 0 {
			t.Fatalf("sh ./install.sh as %s: exit %d\nstdout: %s\nstderr: %s",
				installAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		assertOpencodePeer(t, opencodeUserConfig, installUserPrefix)
		if !strings.Contains(res.Stdout, opencodeNewSessionLine) {
			t.Errorf("output does not state that new opencode sessions get peers:\n%s", res.Stdout)
		}
	})

	t.Run("REQ-broker-config-162 a rerun leaves the one entry unchanged", func(t *testing.T) {
		before := readOpencodeConfig(t, opencodeUserConfig)
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh")
		if res.ExitCode != 0 {
			t.Fatalf("second sh ./install.sh: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if after := readOpencodeConfig(t, opencodeUserConfig); !bytes.Equal(after, before) {
			t.Errorf("the configuration changed on a rerun:\nbefore:\n%s\nafter:\n%s", before, after)
		}
		assertOpencodePeer(t, opencodeUserConfig, installUserPrefix)
		if !strings.Contains(res.Stdout, "already registered with opencode") {
			t.Errorf("output does not say the server was already registered:\n%s", res.Stdout)
		}
	})

	t.Run("REQ-broker-config-162 a different command is left unchanged and noted", func(t *testing.T) {
		resetOpencodeUserConfig(t)
		content := `{"mcp": {"servers": {"peer": {"type": "local", "command": ["/opt/elsewhere/peers", "mcp", "--agent-type", "opencode"]}}}}`
		writeOpencodeUserConfig(t, opencodeUserConfig, content)
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh")
		if res.ExitCode != 0 {
			t.Fatalf("sh ./install.sh with another command: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if after := readOpencodeConfig(t, opencodeUserConfig); string(after) != content {
			t.Errorf("the configuration changed:\n%s", after)
		}
		for _, want := range []string{"different command", "/opt/elsewhere/peers"} {
			if !strings.Contains(res.Stdout, want) {
				t.Errorf("output does not contain %q:\n%s", want, res.Stdout)
			}
		}
	})

	t.Run("REQ-broker-config-162 a removed entry is written again", func(t *testing.T) {
		resetOpencodeUserConfig(t)
		writeOpencodeUserConfig(t, opencodeUserConfig, `{"theme": "dark", "mcp": {"servers": {}}}`)
		if res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh"); res.ExitCode != 0 {
			t.Fatalf("sh ./install.sh without the entry: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		assertOpencodePeer(t, opencodeUserConfig, installUserPrefix)
		if got := readOpencodeConfig(t, opencodeUserConfig); !strings.Contains(string(got), `"theme": "dark"`) {
			t.Errorf("the other member was lost:\n%s", got)
		}
	})

	t.Run("REQ-broker-config-162 a file with a comment prints the command", func(t *testing.T) {
		resetOpencodeUserConfig(t)
		content := "{\n  // keep this note\n  \"theme\": \"dark\"\n}\n"
		writeOpencodeUserConfig(t, opencodeUserConfig, content)
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh")
		if res.ExitCode != 0 {
			t.Fatalf("sh ./install.sh with a comment: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if after := readOpencodeConfig(t, opencodeUserConfig); string(after) != content {
			t.Errorf("the configuration changed:\n%s", after)
		}
		want := "opencode mcp add --global peer -- " + installUserPrefix + " mcp --agent-type opencode"
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("output does not print the command %q:\n%s", want, res.Stdout)
		}
	})

	t.Run("REQ-broker-config-162 invalid JSON without comments prints the command", func(t *testing.T) {
		resetOpencodeUserConfig(t)
		content := `{"theme": "dark", "mcp": {"servers": {"peer": }}}`
		writeOpencodeUserConfig(t, opencodeUserConfig, content)
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh")
		if res.ExitCode != 0 {
			t.Fatalf("sh ./install.sh with invalid JSON: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if after := readOpencodeConfig(t, opencodeUserConfig); string(after) != content {
			t.Errorf("the configuration changed:\n%s", after)
		}
		want := "opencode mcp add --global peer -- " + installUserPrefix + " mcp --agent-type opencode"
		for _, text := range []string{"not valid JSON", want} {
			if !strings.Contains(res.Stdout, text) {
				t.Errorf("output does not contain %q:\n%s", text, res.Stdout)
			}
		}
	})

	t.Run("REQ-broker-config-162 a failing opencode mcp add fails the install", func(t *testing.T) {
		resetOpencodeUserConfig(t)
		t.Cleanup(func() { resetOpencodeUserConfig(t) })
		// A configuration the account can read but not rewrite makes the
		// fake opencode's mcp add fail, as a real one fails on a read-only
		// file.
		writeOpencodeUserConfig(t, opencodeUserConfig, `{"theme": "dark"}`)
		if err := os.Chmod(opencodeUserConfig, 0o444); err != nil {
			t.Fatal(err)
		}
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh")
		if res.ExitCode == 0 {
			t.Fatalf("sh ./install.sh with a failing opencode mcp add exited 0\nstdout: %s\nstderr: %s",
				strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if !strings.Contains(res.Stdout+res.Stderr, "cannot register the opencode MCP server") {
			t.Errorf("output does not report the failed registration:\nstdout: %s\nstderr: %s", res.Stdout, res.Stderr)
		}
	})
}

// TestREQBrokerConfig162_SystemInstallRegistersOpencode checks the same for a
// system installation, which registers for the account that ran sudo.
func TestREQBrokerConfig162_SystemInstallRegistersOpencode(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)

	t.Run("REQ-broker-config-162 system install registers the peer server", func(t *testing.T) {
		resetOpencodeUserConfig(t)
		res := runSystemInstallScriptOutput(t, archive)
		assertOpencodePeer(t, opencodeUserConfig, installSystemPrefix)
		if !strings.Contains(res, opencodeNewSessionLine) {
			t.Errorf("output does not state that new opencode sessions get peers:\n%s", res)
		}
	})

	t.Run("REQ-broker-config-162 a rerun leaves the one entry unchanged", func(t *testing.T) {
		before := readOpencodeConfig(t, opencodeUserConfig)
		runSystemInstallScriptOutput(t, archive)
		if after := readOpencodeConfig(t, opencodeUserConfig); !bytes.Equal(after, before) {
			t.Errorf("the configuration changed on a rerun:\nbefore:\n%s\nafter:\n%s", before, after)
		}
	})

	t.Run("REQ-broker-config-162 a different command is left unchanged and noted", func(t *testing.T) {
		resetOpencodeUserConfig(t)
		content := `{"mcp": {"servers": {"peer": {"type": "local", "command": ["/opt/elsewhere/peers", "mcp", "--agent-type", "opencode"]}}}}`
		writeOpencodeUserConfig(t, opencodeUserConfig, content)
		res := runSystemInstallScriptOutput(t, archive)
		if after := readOpencodeConfig(t, opencodeUserConfig); string(after) != content {
			t.Errorf("the configuration changed:\n%s", after)
		}
		for _, want := range []string{"different command", "/opt/elsewhere/peers"} {
			if !strings.Contains(res, want) {
				t.Errorf("output does not contain %q:\n%s", want, res)
			}
		}
	})

	t.Run("REQ-broker-config-162 a file with a comment prints the command", func(t *testing.T) {
		resetOpencodeUserConfig(t)
		content := "{\n  // keep this note\n  \"theme\": \"dark\"\n}\n"
		writeOpencodeUserConfig(t, opencodeUserConfig, content)
		res := runSystemInstallScriptOutput(t, archive)
		if after := readOpencodeConfig(t, opencodeUserConfig); string(after) != content {
			t.Errorf("the configuration changed:\n%s", after)
		}
		want := "opencode mcp add --global peer -- " + installSystemPrefix + " mcp --agent-type opencode"
		if !strings.Contains(res, want) {
			t.Errorf("output does not print the command %q:\n%s", want, res)
		}
	})
}

// TestREQBrokerConfig162_NoMCPMakesNoRegistration checks that --no-mcp skips
// every agent program's registration.
func TestREQBrokerConfig162_NoMCPMakesNoRegistration(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("2100:2100"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	startInstallUserManager(t)
	resetOpencodeUserConfig(t)

	res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh", "--no-mcp")
	if res.ExitCode != 0 {
		t.Fatalf("sh ./install.sh --no-mcp: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	assertInstallMCPAdd(t, 0, installUserPrefix, installUID, installHome)
	for _, path := range []string{opencodeUserConfig, opencodeUserConfigc} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("--no-mcp wrote %s: %v", path, err)
		}
	}
	if !strings.Contains(res.Stdout, "skipped (--no-mcp)") {
		t.Errorf("output does not report the skip:\n%s", res.Stdout)
	}
}

// TestREQBrokerConfig162_WithoutOpencode checks that an installation without an
// opencode command completes and prints that opencode was not found.
func TestREQBrokerConfig162_WithoutOpencode(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("2100:2100"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	startInstallUserManager(t)
	resetOpencodeUserConfig(t)

	// The fake opencode lives only under /usr/local/bin; a PATH without it
	// hides the command while the rest of the image stays available.
	env := []string{
		"PATH=/usr/bin:/bin:/usr/sbin:/sbin",
		"XDG_RUNTIME_DIR=/run/user/" + strconv.FormatUint(uint64(installUID), 10),
		"DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/" + strconv.FormatUint(uint64(installUID), 10) + "/bus",
	}
	res := runInstallScriptAs(t, installAccount, env, archive, "sh", "./install.sh")
	if res.ExitCode != 0 {
		t.Fatalf("sh ./install.sh without opencode: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	want := "opencode mcp add --global peer -- " + installUserPrefix + " mcp --agent-type opencode"
	for _, text := range []string{"opencode was not found", want} {
		if !strings.Contains(res.Stdout, text) {
			t.Errorf("output does not contain %q:\n%s", text, res.Stdout)
		}
	}
	for _, path := range []string{opencodeUserConfig, opencodeUserConfigc} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("an installation without opencode wrote %s: %v", path, err)
		}
	}
}

// resetOpencodeUserConfig removes the install account's opencode configuration,
// so a subtest starts without a registration.
func resetOpencodeUserConfig(t *testing.T) {
	t.Helper()
	for _, path := range []string{opencodeUserConfig, opencodeUserConfigc} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("removing %s: %v", path, err)
		}
	}
}

// writeOpencodeUserConfig plants the install account's opencode configuration,
// owned by that account so the fake opencode can rewrite it.
func writeOpencodeUserConfig(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("creating %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
	if os.Geteuid() == 0 {
		if err := os.Chown(filepath.Dir(path), int(installUID), int(installUID)); err != nil {
			t.Fatalf("chown %s: %v", filepath.Dir(path), err)
		}
		if err := os.Chown(path, int(installUID), int(installUID)); err != nil {
			t.Fatalf("chown %s: %v", path, err)
		}
	}
}

func readOpencodeConfig(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return data
}

// assertOpencodePeer checks that the configuration holds exactly one peer
// server, local and running binary with mcp --agent-type opencode.
func assertOpencodePeer(t *testing.T, path, binary string) {
	t.Helper()
	var doc struct {
		MCP struct {
			Servers map[string]struct {
				Type    string   `json:"type"`
				Command []string `json:"command"`
			} `json:"servers"`
		} `json:"mcp"`
	}
	if err := json.Unmarshal(readOpencodeConfig(t, path), &doc); err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	peer, ok := doc.MCP.Servers["peer"]
	if !ok {
		t.Fatalf("%s has no peer server:\n%s", path, readOpencodeConfig(t, path))
	}
	if peer.Type != "local" {
		t.Errorf("peer type = %q, want local", peer.Type)
	}
	want := []string{binary, "mcp", "--agent-type", "opencode"}
	if !slices.Equal(peer.Command, want) {
		t.Errorf("peer command = %q, want %q", peer.Command, want)
	}
	if len(doc.MCP.Servers) != 1 {
		t.Errorf("%s holds %d servers, want 1: %v", path, len(doc.MCP.Servers), doc.MCP.Servers)
	}
}

// runSystemInstallScriptOutput runs a system installation and returns its
// combined output, failing unless it exits 0.
func runSystemInstallScriptOutput(t *testing.T, archive string) string {
	t.Helper()
	res := runInstallScriptAs(t, "root", syscontainer.SudoEnv(t, installAccount), archive, "sh", "./install.sh", "--system")
	if res.ExitCode != 0 {
		t.Fatalf("sudo sh ./install.sh --system as %s: exit %d\nstdout: %s\nstderr: %s",
			installAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	return res.Stdout + res.Stderr
}

// TestREQBrokerConfig041_SystemInstallIntoAccountOwnedDirectory checks that a
// system install into a binary directory an ordinary account owns and its group
// can write succeeds when the script re-execs through sudo, and leaves that
// directory's owner and mode unchanged.
func TestREQBrokerConfig041_SystemInstallIntoAccountOwnedDirectory(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	assertInstallImageHasShells(t)
	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)

	dir := filepath.Dir(installSystemPrefix)
	mustRun(t, "root", nil, "chown", "2100:2100", dir)
	mustRun(t, "root", nil, "chmod", "0775", dir)

	// Running the script as the ordinary account makes it re-exec through sudo
	// itself, the path the default install takes.
	res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh", "--system")
	if res.ExitCode != 0 {
		t.Fatalf("sh ./install.sh --system as %s: exit %d\nstdout: %s\nstderr: %s",
			installAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}

	assertSystemInstall(t)
	assertInstallMCPAdd(t, 1, installSystemPrefix, installUID, installHome)

	uid, gid, mode := fileOwnerAndMode(t, dir)
	if uid != installUID || gid != installUID {
		t.Errorf("%s owner = %d:%d, want %d:%d; the install changed the directory's owner",
			dir, uid, gid, installUID, installUID)
	}
	if mode != 0o775 {
		t.Errorf("%s mode = %#o, want 0775; the install changed the directory's mode", dir, mode)
	}
}

// TestREQBrokerConfig041_SystemInstallCreatesMissingDirectory checks that a
// system install creates a missing binary directory owned by root with mode
// 0755.
func TestREQBrokerConfig041_SystemInstallCreatesMissingDirectory(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	assertInstallImageHasShells(t)
	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)

	// The fake claude lives in this directory; --no-mcp keeps the install from
	// needing it after the removal.
	dir := filepath.Dir(installSystemPrefix)
	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("removing %s: %v", dir, err)
	}

	res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh", "--system", "--no-mcp")
	if res.ExitCode != 0 {
		t.Fatalf("sh ./install.sh --system --no-mcp as %s: exit %d\nstdout: %s\nstderr: %s",
			installAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}

	uid, gid, mode := fileOwnerAndMode(t, dir)
	if uid != 0 || gid != 0 {
		t.Errorf("%s owner = %d:%d, want 0:0", dir, uid, gid)
	}
	if mode != 0o755 {
		t.Errorf("%s mode = %#o, want 0755", dir, mode)
	}
	assertSystemInstall(t)
}

// TestREQBrokerConfig041_SystemInstallWritesIntoForeignCompletionDirectory checks
// that a system install writes the completions and man pages even when
// /usr/local/share is writable by its group and the zsh completion directory is
// owned by another account and writable by its group, warns about none of them,
// and leaves that directory's owner and mode unchanged.
func TestREQBrokerConfig041_SystemInstallWritesIntoForeignCompletionDirectory(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	assertInstallImageHasShells(t)
	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)

	// 65534 is neither root nor the account that ran sudo; the install writes the
	// zsh completion there as root and leaves the directory's owner and mode alone.
	zshDir := filepath.Dir(installSystemZshCompletion)
	mustRun(t, "root", nil, "mkdir", "-p", zshDir)
	mustRun(t, "root", nil, "chown", "65534:65534", zshDir)
	mustRun(t, "root", nil, "chmod", "0775", zshDir)

	// A group-writable share directory must not make the install skip the
	// completions and man pages written below it.
	shareDir := filepath.Dir(filepath.Dir(zshDir))
	mustRun(t, "root", nil, "chmod", "g+w", shareDir)

	res := runInstallScriptAs(t, "root", syscontainer.SudoEnv(t, installAccount), archive, "sh", "./install.sh", "--system")
	if res.ExitCode != 0 {
		t.Fatalf("the install failed: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}

	output := res.Stdout + res.Stderr
	for _, unwanted := range []string{"skipped the", "could not write"} {
		if strings.Contains(output, unwanted) {
			t.Errorf("output contains %q, want the install to write every completion and man page:\n%s", unwanted, output)
		}
	}

	uid, gid, mode := fileOwnerAndMode(t, installSystemZshCompletion)
	if uid != 0 || gid != 0 {
		t.Errorf("%s owner = %d:%d, want 0:0", installSystemZshCompletion, uid, gid)
	}
	if mode != 0o644 {
		t.Errorf("%s mode = %#o, want 0644", installSystemZshCompletion, mode)
	}
	for _, path := range []string{installSystemBashCompletion, installSystemManPage, installSystemUpdateManPage} {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("the install skipped %s: %v", path, err)
		}
	}

	uid, gid, mode = fileOwnerAndMode(t, zshDir)
	if uid != 65534 || gid != 65534 {
		t.Errorf("%s owner = %d:%d, want 65534:65534; the install changed the directory's owner", zshDir, uid, gid)
	}
	if mode != 0o775 {
		t.Errorf("%s mode = %#o, want 0775; the install changed the directory's mode", zshDir, mode)
	}
}

// TestREQBrokerConfig041_SystemInstallWritesIntoTheSudoUsersDirectory checks that a
// system install into a completion directory owned by the sudo user writes the
// file as that account, not as root.
func TestREQBrokerConfig041_SystemInstallWritesIntoTheSudoUsersDirectory(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	assertInstallImageHasShells(t)
	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)

	for _, dir := range []string{
		filepath.Dir(installSystemZshCompletion),
		filepath.Dir(installSystemManPage),
	} {
		mustRun(t, "root", nil, "mkdir", "-p", dir)
		mustRun(t, "root", nil, "chown", "2100:2100", dir)
		mustRun(t, "root", nil, "chmod", "0755", dir)
	}

	res := runInstallScriptAs(t, "root", syscontainer.SudoEnv(t, installAccount), archive, "sh", "./install.sh", "--system")
	if res.ExitCode != 0 {
		t.Fatalf("the install failed: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	for _, path := range []string{installSystemZshCompletion, installSystemManPage} {
		uid, gid, _ := fileOwnerAndMode(t, path)
		if uid != installUID || gid != installUID {
			t.Errorf("%s owner = %d:%d, want %d:%d; root created it instead of %s",
				path, uid, gid, installUID, installUID, installAccount)
		}
	}
}

// TestREQBrokerConfig041_InstallScriptFilesRemovedByUninstall checks that
// uninstall removes both levels' completion files and the system man pages.
func TestREQBrokerConfig041_InstallScriptFilesRemovedByUninstall(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	assertInstallImageHasShells(t)
	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	startInstallUserManager(t)

	t.Run("REQ-broker-config-041 user files are removed", func(t *testing.T) {
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh", "--user")
		if res.ExitCode != 0 {
			t.Fatalf("user install: exit %d\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		assertUserInstallCompletions(t, res.Stdout+res.Stderr)

		env := append(installUserEnv(), "PATH="+installHome+"/.local/bin:"+installPath)
		res = runInstallScriptAs(t, installAccount, env, "/", installUserPrefix, "uninstall", "--yes")
		if res.ExitCode != 0 {
			t.Fatalf("user uninstall: exit %d\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		assertUserInstallCompletionsRemoved(t)
	})

	t.Run("REQ-broker-config-041 system files are removed", func(t *testing.T) {
		removePreinstalledSystemBinary(t)
		runSystemInstallScript(t, archive)
		assertSystemInstallCompletionsAndMan(t)

		res := runInstallScriptAs(t, "root", nil, "/", installSystemPrefix, "uninstall", "--purge", "--yes")
		if res.ExitCode != 0 {
			t.Fatalf("system uninstall: exit %d\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		assertSystemInstallCompletionsAndManRemoved(t)
	})
}

// TestREQBrokerConfig153_Completions checks that the install script writes a
// completion for each of peers, peers-broker and peers-relay for every shell it
// supports, that each completion completes its own program's tree, and that
// peers uninstall removes them.
//
// The image has bash, zsh and fish. A user installation writes bash and fish
// completions and no zsh one, because a user file becomes active only after the
// account adds it to fpath; a system installation writes all three.
func TestREQBrokerConfig153_Completions(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	assertInstallImageHasShells(t)
	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	startInstallUserManager(t)

	t.Run("REQ-broker-config-153 user installation", func(t *testing.T) {
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh", "--user")
		if res.ExitCode != 0 {
			t.Fatalf("user install: exit %d\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		assertUserInstallCompletions(t, res.Stdout+res.Stderr)
		for _, file := range installUserCompletionFiles() {
			assertCompletionIsForProgram(t, file.path, file.shell, file.program)
		}
		assertCompletionCandidates(t, installAccount, installUserEnv(), installHome+"/.local/bin")

		env := append(installUserEnv(), "PATH="+installHome+"/.local/bin:"+installPath)
		res = runInstallScriptAs(t, installAccount, env, "/", installUserPrefix, "uninstall", "--yes")
		if res.ExitCode != 0 {
			t.Fatalf("user uninstall: exit %d\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		assertUserInstallCompletionsRemoved(t)
	})

	t.Run("REQ-broker-config-153 system installation", func(t *testing.T) {
		removePreinstalledSystemBinary(t)
		runSystemInstallScript(t, archive)
		assertSystemInstallCompletionsAndMan(t)
		for _, file := range installSystemCompletionFiles() {
			assertCompletionIsForProgram(t, file.path, file.shell, file.program)
		}
		assertCompletionCandidates(t, "root", nil, "/usr/local/bin")

		res := runInstallScriptAs(t, "root", nil, "/", installSystemPrefix, "uninstall", "--purge", "--yes")
		if res.ExitCode != 0 {
			t.Fatalf("system uninstall: exit %d\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		assertSystemInstallCompletionsAndManRemoved(t)
	})
}

// TestREQBrokerConfig070_ReinstallKeepsPrefixDirectory checks that a system
// install made with --prefix, run again without --prefix, keeps the binary in the
// prefix directory: the service unit keeps running it, the MCP registration is
// left alone, and nothing appears in the default system directory.
func TestREQBrokerConfig070_ReinstallKeepsPrefixDirectory(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)

	// The first run passes --prefix; the test creates that directory as root
	// beforehand, and the second run without --prefix must keep the binary in it.
	if err := os.MkdirAll(installPrefixDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", installPrefixDir, err)
	}
	if err := os.Chmod(installPrefixDir, 0o755); err != nil {
		t.Fatalf("chmod %s: %v", installPrefixDir, err)
	}

	t.Run("REQ-broker-config-070 system install with a prefix", func(t *testing.T) {
		res := runInstallScriptAs(t, "root", syscontainer.SudoEnv(t, installAccount), archive,
			"sh", "./install.sh", "--system", "--prefix", installPrefixDir)
		if res.ExitCode != 0 {
			t.Fatalf("sudo sh ./install.sh --system --prefix %s as %s: exit %d\nstdout: %s\nstderr: %s",
				installPrefixDir, installAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		assertInstallBinary(t, installPrefixBinary, 0)
		assertInstallMCPAdd(t, 1, installPrefixBinary, installUID, installHome)
	})

	t.Run("REQ-broker-config-070 reinstall without a prefix keeps the directory", func(t *testing.T) {
		res := runInstallScriptAs(t, "root", syscontainer.SudoEnv(t, installAccount), archive,
			"sh", "./install.sh", "--system")
		if res.ExitCode != 0 {
			t.Fatalf("sudo sh ./install.sh --system as %s after the prefix install: exit %d\nstdout: %s\nstderr: %s",
				installAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}

		if _, err := os.Stat(installSystemPrefix); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the reinstall without --prefix wrote %s; want it to keep %s: %v",
				installSystemPrefix, installPrefixBinary, err)
		}
		if _, err := os.Stat(installPrefixBinary); err != nil {
			t.Errorf("the reinstall removed or replaced the binary %s: %v", installPrefixBinary, err)
		}

		unit, err := os.ReadFile(installSystemUnitPath)
		if err != nil {
			t.Fatalf("reading the system unit %s: %v", installSystemUnitPath, err)
		}
		if want := "ExecStart=" + installPrefixDir + "/peers-broker run --allow-degraded"; !strings.Contains(string(unit), want) {
			t.Errorf("the system unit does not run the Broker through its link; want %q in:\n%s", want, unit)
		}

		waitInstallSocket(t, "/run/peers/broker.sock")
		waitInstallUnitState(t, "root", nil, "active")
		if procs := systemBrokerProcs(); len(procs) == 0 {
			t.Fatalf("no system Broker process is running")
		}

		registration, err := os.ReadFile(filepath.Join(imageClaudeState, "registered-peer"))
		if err != nil {
			t.Fatalf("reading the fake claude's registration: %v", err)
		}
		if got := strings.TrimSpace(string(registration)); got != installPrefixBinary {
			t.Errorf("the MCP registration names %q, want %q", got, installPrefixBinary)
		}
		assertInstallMCPAdd(t, 1, installPrefixBinary, installUID, installHome)

		// Every program reports an existing registration it leaves alone, each
		// with its own notice. A notice that appends a command names a different
		// binary, which means this run tried to register one.
		output := res.Stdout + res.Stderr
		for _, program := range installPrograms {
			if !strings.Contains(output, program.unchanged) {
				t.Errorf("the second run's output does not contain %s's notice %q:\n%s",
					program.name, program.unchanged, output)
			}
		}
		for _, line := range strings.Split(output, "\n") {
			if !strings.Contains(line, "already registered with ") {
				continue
			}
			known := false
			for _, program := range installPrograms {
				if line == program.unchanged {
					known = true
					break
				}
			}
			if !known {
				t.Errorf("the second run's output has %q, want the registration left as it was:\n%s", line, output)
			}
		}
	})
}

// TestREQBrokerConfig044_InstallScriptLevelPromptAcceptsSystemLevel checks that
// answering the level question with y gives the ordinary account a system install
// with its MCP registration.
func TestREQBrokerConfig044_InstallScriptLevelPromptAcceptsSystemLevel(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)

	t.Run("REQ-broker-config-044 y installs for every account", func(t *testing.T) {
		res := runInstallScriptWithTerminal(t, installAccount, installUserEnv(), archive, "y\n", "sh", "./install.sh")
		if res.ExitCode != 0 {
			t.Fatalf("install with y on the terminal: exit %d\n%s", res.ExitCode, res.Output)
		}
		if !strings.Contains(res.Output, installLevelPrompt) {
			t.Errorf("the terminal did not show %q:\n%s", installLevelPrompt, res.Output)
		}
		assertSystemInstall(t)
		assertInstallMCPAdd(t, 1, installSystemPrefix, installUID, installHome)

		again := runInstallScriptWithTerminal(t, installAccount, installUserEnv(), archive, "y\n", "sh", "./install.sh")
		if again.ExitCode != 0 {
			t.Fatalf("second install with y on the terminal: exit %d\n%s", again.ExitCode, again.Output)
		}
		if !strings.Contains(again.Output, installUpgradePrompt) {
			t.Errorf("the terminal did not show %q:\n%s", installUpgradePrompt, again.Output)
		}
		assertSystemInstall(t)
		assertInstallMCPAdd(t, 1, installSystemPrefix, installUID, installHome)
		assertInstallMCPGet(t, 2, installUID, installHome)
	})
}

// TestREQBrokerConfig044_InstallScriptLevelPromptDefaultsToUser checks that pressing
// Enter at the level question gives the account a user install.
func TestREQBrokerConfig044_InstallScriptLevelPromptDefaultsToUser(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("2100:2100"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	startInstallUserManager(t)

	t.Run("REQ-broker-config-044 enter installs for this account", func(t *testing.T) {
		res := runInstallScriptWithTerminal(t, installAccount, installUserEnv(), archive, "\n", "sh", "./install.sh")
		if res.ExitCode != 0 {
			t.Fatalf("install with Enter on the terminal: exit %d\n%s", res.ExitCode, res.Output)
		}
		if !strings.Contains(res.Output, installLevelPrompt) {
			t.Errorf("the terminal did not show %q:\n%s", installLevelPrompt, res.Output)
		}
		assertUserInstall(t)
		assertInstallMCPAdd(t, 1, installUserPrefix, installUID, installHome)
		if _, err := os.Stat(installSystemUnitPath); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the user install left the system unit %s behind: %v", installSystemUnitPath, err)
		}
		if procs := systemBrokerProcs(); len(procs) != 0 {
			t.Errorf("the user install started a system Broker: %v", procs)
		}
	})
}

// TestREQBrokerConfig045_InstallScriptRootDoesNotAsk checks that the script run as
// root installs for every account without a level question.
func TestREQBrokerConfig045_InstallScriptRootDoesNotAsk(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-045"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)

	t.Run("REQ-broker-config-045 root installs for every account without asking", func(t *testing.T) {
		res := runInstallScriptAs(t, "root", nil, archive, "sh", "./install.sh")
		if res.ExitCode != 0 {
			t.Fatalf("root install: exit %d\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		combined := res.Stdout + res.Stderr
		for _, prompt := range []string{installLevelPrompt, installUpgradePrompt} {
			if strings.Contains(combined, prompt) {
				t.Errorf("the root install asked %q:\n%s", prompt, combined)
			}
		}
		assertSystemInstall(t)
		if _, err := os.Stat(installUserUnitPath); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the root install left a user unit at %s: %v", installUserUnitPath, err)
		}
	})
}

// TestREQBrokerConfig046_InstallScriptWithoutTerminal checks that the script without
// a controlling terminal installs for this account without waiting for input.
func TestREQBrokerConfig046_InstallScriptWithoutTerminal(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("2100:2100"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	startInstallUserManager(t)

	t.Run("REQ-broker-config-046 no terminal installs for this account", func(t *testing.T) {
		// The command starts in a new session with stdin from /dev/null, so it
		// sees no controlling terminal.
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh")
		if res.ExitCode != 0 {
			t.Fatalf("no-terminal install: exit %d\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		combined := res.Stdout + res.Stderr
		if strings.Contains(combined, installLevelPrompt) {
			t.Errorf("the no-terminal install asked the level question:\n%s", combined)
		}
		assertUserInstall(t)
		if _, err := os.Stat(installSystemUnitPath); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the no-terminal install left the system unit %s behind: %v", installSystemUnitPath, err)
		}
	})
}

// TestREQBrokerConfig047_InstallScriptUpgradePrompt checks that Enter upgrades the
// system install and keeps its configuration while n leaves everything unchanged.
func TestREQBrokerConfig047_InstallScriptUpgradePrompt(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)
	runSystemInstallScript(t, archive)
	assertSystemInstall(t)

	configPath := filepath.Join(installSystemConfigDir, "config.yaml")
	configBefore := readFile(t, configPath)

	t.Run("REQ-broker-config-047 enter upgrades the system install", func(t *testing.T) {
		res := runInstallScriptWithTerminal(t, installAccount, installUserEnv(), archive, "\n", "sh", "./install.sh")
		if res.ExitCode != 0 {
			t.Fatalf("upgrade with Enter on the terminal: exit %d\n%s", res.ExitCode, res.Output)
		}
		if !strings.Contains(res.Output, installUpgradePrompt) {
			t.Errorf("the terminal did not show %q:\n%s", installUpgradePrompt, res.Output)
		}
		if strings.Contains(res.Output, installLevelPrompt) {
			t.Errorf("the terminal showed the install question instead of the upgrade question:\n%s", res.Output)
		}
		// Both binaries are the same build, so the script reports a reinstall
		// rather than a replacement.
		reinstalled := "Reinstalled " + installExpectedVersion + "."
		if !strings.Contains(res.Output, reinstalled) {
			t.Errorf("the upgrade run did not report the reinstalled version %q:\n%s", reinstalled, res.Output)
		}
		assertSystemInstall(t)
		if got := readFile(t, configPath); got != configBefore {
			t.Errorf("the upgrade changed the configuration:\n got: %q\nwant: %q", got, configBefore)
		}
		assertInstallMCPAdd(t, 1, installSystemPrefix, installUID, installHome)
	})

	t.Run("REQ-broker-config-047 n leaves the installation unchanged", func(t *testing.T) {
		beforeHash := sha256.Sum256([]byte(readFile(t, installSystemPrefix)))
		res := runInstallScriptWithTerminal(t, installAccount, installUserEnv(), archive, "n\n", "sh", "./install.sh")
		if res.ExitCode != 0 {
			t.Fatalf("declining the upgrade: exit %d\n%s", res.ExitCode, res.Output)
		}
		if !strings.Contains(res.Output, installUpgradePrompt) {
			t.Errorf("the terminal did not show %q:\n%s", installUpgradePrompt, res.Output)
		}
		if !strings.Contains(res.Output, "install.sh: the system installation was left unchanged.") {
			t.Errorf("declining the upgrade did not say the system installation was unchanged:\n%s", res.Output)
		}
		if strings.Contains(res.Output, "--user") {
			t.Errorf("declining the upgrade suggested --user, which would bind the same default port:\n%s", res.Output)
		}
		if got := readFile(t, configPath); got != configBefore {
			t.Errorf("declining the upgrade changed the configuration:\n got: %q\nwant: %q", got, configBefore)
		}
		if afterHash := sha256.Sum256([]byte(readFile(t, installSystemPrefix))); afterHash != beforeHash {
			t.Errorf("declining the upgrade replaced the system binary")
		}
		waitInstallUnitState(t, "root", nil, "active")
	})
}

// TestREQBrokerConfig048_InstallScriptUserFlag checks that --user skips the level
// question and installs for the account.
func TestREQBrokerConfig048_InstallScriptUserFlag(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("2100:2100"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	startInstallUserManager(t)

	t.Run("REQ-broker-config-048 --user skips the question", func(t *testing.T) {
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive,
			"sh", "./install.sh", "--user")
		if res.ExitCode != 0 {
			t.Fatalf("--user: exit %d\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		if combined := res.Stdout + res.Stderr; strings.Contains(combined, installLevelPrompt) {
			t.Errorf("--user asked the level question:\n%s", combined)
		}
		assertUserInstall(t)
		assertInstallMCPAdd(t, 1, installUserPrefix, installUID, installHome)
	})
}

// TestREQBrokerConfig048_InstallScriptSystemFlag checks that --system skips the
// level question and installs for every account.
func TestREQBrokerConfig048_InstallScriptSystemFlag(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)

	t.Run("REQ-broker-config-048 --system skips the question", func(t *testing.T) {
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive,
			"sh", "./install.sh", "--system")
		if res.ExitCode != 0 {
			t.Fatalf("--system: exit %d\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		if combined := res.Stdout + res.Stderr; strings.Contains(combined, installLevelPrompt) {
			t.Errorf("--system asked the level question:\n%s", combined)
		}
		assertSystemInstall(t)
		assertInstallMCPAdd(t, 1, installSystemPrefix, installUID, installHome)
	})
}

// TestREQBrokerConfig050_InstallScriptUserSummary checks the summary a user install
// prints and that the commands it prints run.
func TestREQBrokerConfig050_InstallScriptUserSummary(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("2100:2100"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	startInstallUserManager(t)

	t.Run("REQ-broker-config-050 user summary", func(t *testing.T) {
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive,
			"sh", "./install.sh", "--user")
		if res.ExitCode != 0 {
			t.Fatalf("user install: exit %d\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		assertInstallScriptSummary(t, res.Stdout, "user", "login", map[string]string{
			"binary:":    installUserPrefix,
			"config:":    installHome + "/.peers/config.yaml (generated)",
			"run log:":   "journalctl --user -u peers.service",
			"audit log:": installHome + "/.peers/state/audit.log",
			"start:":     "peers-broker start",
			"stop:":      "peers-broker stop",
			"restart:":   "peers-broker restart",
			"uninstall:": "peers uninstall",
		})
		assertInstallScriptCommandsRun(t, res.Stdout, installAccount,
			append(installUserEnv(), "PATH="+installHome+"/.local/bin:"+installPath), installHome,
			filepath.Dir(installUserPrefix))
	})
}

// TestREQBrokerConfig050_InstallScriptSystemSummary checks the same summary for a
// system install.
func TestREQBrokerConfig050_InstallScriptSystemSummary(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	installFakeClaude(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)

	t.Run("REQ-broker-config-050 system summary", func(t *testing.T) {
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive,
			"sh", "./install.sh", "--system")
		if res.ExitCode != 0 {
			t.Fatalf("system install: exit %d\nstdout:\n%s\nstderr:\n%s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		assertInstallScriptSummary(t, res.Stdout, "system", "boot", map[string]string{
			"binary:":    installSystemPrefix,
			"config:":    installSystemConfigDir + "/config.yaml (generated)",
			"run log:":   "journalctl -u peers.service",
			"audit log:": systemAuditPath,
			"start:":     "sudo peers-broker start",
			"stop:":      "sudo peers-broker stop",
			"restart:":   "sudo peers-broker restart",
			"uninstall:": "sudo peers uninstall",
		})
		assertInstallScriptCommandsRun(t, res.Stdout, "root", nil, "/", filepath.Dir(installSystemPrefix))
	})
}

// assertInstallScriptSummary checks the summary the install script printed and that
// every path it names exists.
func assertInstallScriptSummary(t *testing.T, output, level, start string, wants map[string]string) {
	t.Helper()
	assertInstallSummary(t, output, level, start, false, wants)
	for _, label := range []string{"binary:", "config:", "audit log:"} {
		path := strings.Fields(summaryValue(t, output, label))[0]
		if _, err := os.Stat(path); err != nil {
			t.Errorf("the summary prints %s, but it does not exist: %v", path, err)
		}
	}
}

// assertInstallScriptCommandsRun runs each command the summary printed from the
// installation's own directory, which is where a person copies and runs it.
func assertInstallScriptCommandsRun(t *testing.T, output, account string, env []string, dir, progDir string) {
	t.Helper()
	for _, label := range []string{"start:", "stop:", "restart:", "uninstall:"} {
		prog, args := printedCommandArgs(t, summaryValue(t, output, label))
		// The summary prints "peers uninstall" for a person at a terminal; the
		// test passes --yes to skip the data question.
		if label == "uninstall:" {
			args = append(args, "--yes")
		}
		res := runInstallScriptAs(t, account, env, dir, filepath.Join(progDir, prog), args...)
		if res.ExitCode != 0 {
			t.Errorf("%s %s from the summary: exit %d\nstdout:\n%s\nstderr:\n%s",
				prog, strings.Join(args, " "), res.ExitCode, res.Stdout, res.Stderr)
		}
	}
}

type installClaudeCall struct {
	UID      uint32
	User     string
	Home     string
	SudoUser string
	Args     string
}

func stageInstallArchive(t *testing.T) {
	t.Helper()

	rel := stagedArchiveRel(t)
	for _, file := range []struct {
		name   string
		source string
		mode   os.FileMode
	}{
		{"install.sh", "scripts/install.sh", 0o755},
		{"LICENSE", "LICENSE", 0o644},
	} {
		data := readRepositoryFile(t, filepath.Join("..", "..", "..", file.source))
		syscontainer.StageArtifact(t, filepath.Join(rel, file.name), data, file.mode)
	}
	syscontainer.StageArtifact(t, filepath.Join(rel, "README.md"), []byte(installArchiveReadme), 0o644)
	syscontainer.StageArtifact(t, filepath.Join(rel, "man", "peers.1"), []byte(installManPage), 0o644)
	syscontainer.StageArtifact(t, filepath.Join(rel, "man", "peers-update.1"), []byte(installUpdateManPage), 0o644)
}

func readRepositoryFile(t *testing.T, rel string) []byte {
	t.Helper()

	path, err := filepath.Abs(rel)
	if err != nil {
		t.Fatalf("resolving %s: %v", rel, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s for the release archive: %v", path, err)
	}
	return data
}

func stagedArchiveRel(t *testing.T) string {
	t.Helper()

	var b strings.Builder
	for _, r := range strings.ToLower(t.Name()) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '-', r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	return filepath.Join(installStagedDir, b.String())
}

func installUserEnv() []string {
	uid := strconv.FormatUint(uint64(installUID), 10)
	return []string{
		"PATH=" + installPath,
		"XDG_RUNTIME_DIR=/run/user/" + uid,
		"DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/" + uid + "/bus",
	}
}

func prepareInstallArchive(t *testing.T) string {
	t.Helper()

	if err := os.RemoveAll(installArchiveDir); err != nil {
		t.Fatalf("clearing the archive directory %s: %v", installArchiveDir, err)
	}
	//tmp:allow a container path the root and account runs share
	if err := os.MkdirAll(installArchiveDir, 0o755); err != nil {
		t.Fatalf("creating the archive directory %s: %v", installArchiveDir, err)
	}

	staged := syscontainer.ArtifactPath(stagedArchiveRel(t))
	files := []struct {
		source string
		name   string
		mode   os.FileMode
	}{
		{installSystemPrefix, "peers", 0o755},
		{filepath.Join(staged, "install.sh"), "install.sh", 0o755},
		{filepath.Join(staged, "LICENSE"), "LICENSE", 0o644},
		{filepath.Join(staged, "README.md"), "README.md", 0o644},
		{filepath.Join(staged, "man", "peers.1"), filepath.Join("man", "peers.1"), 0o644},
		{filepath.Join(staged, "man", "peers-update.1"), filepath.Join("man", "peers-update.1"), 0o644},
	}
	for _, file := range files {
		if err := copyInstallFile(file.source, filepath.Join(installArchiveDir, file.name), file.mode); err != nil {
			t.Fatalf("building the release archive: %v", err)
		}
	}
	return installArchiveDir
}

func copyInstallFile(src, dst string, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return fmt.Errorf("creating %s: %w", filepath.Dir(dst), err)
	}
	data, err := os.ReadFile(src)
	if err != nil {
		return fmt.Errorf("reading %s: %w", src, err)
	}
	//tmp:allow a container path the root and account runs share
	if err := os.WriteFile(dst, data, mode); err != nil {
		return fmt.Errorf("writing %s: %w", dst, err)
	}
	if err := os.Chmod(dst, mode); err != nil {
		return fmt.Errorf("chmod %s: %w", dst, err)
	}
	return nil
}

func installFakeClaude(t *testing.T) {
	t.Helper()

	resetImageClaudeState(t)
}

func removePreinstalledSystemBinary(t *testing.T) {
	t.Helper()

	if err := os.Remove(installSystemPrefix); err != nil {
		t.Fatalf("removing the image's built-in %s: %v", installSystemPrefix, err)
	}
	if _, err := os.Stat(installSystemPrefix); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s still exists after its removal: %v", installSystemPrefix, err)
	}
}

func startInstallUserManager(t *testing.T) {
	t.Helper()

	waitUserManager(t, installUID)
}

func assertInstallScriptRefusesRoot(t *testing.T, archive string) {
	t.Helper()

	res := runInstallScriptAs(t, "root", syscontainer.SudoEnv(t, installAccount), archive, "sh", "./install.sh", "--user")
	if res.ExitCode == 0 {
		t.Fatalf("sudo sh ./install.sh --user as %s exited 0, want a refusal\nstdout: %s\nstderr: %s",
			installAccount, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	combined := res.Stdout + res.Stderr
	for _, want := range []string{"must not run as root", "drop --user"} {
		if !strings.Contains(combined, want) {
			t.Errorf("output = %q, want it to contain %q", combined, want)
		}
	}

	for _, path := range []string{
		installUserPrefix,
		installSystemPrefix,
		installUserUnitPath,
		installSystemUnitPath,
		installUserConfigDir,
		installSystemConfigDir,
	} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("a refused install left %s behind: %v", path, err)
		}
	}

	for _, program := range []struct {
		name string
		dir  string
	}{
		{"claude", imageClaudeState},
		{"codex", imageCodexState},
	} {
		invocations := filepath.Join(program.dir, "invocations")
		data, err := os.ReadFile(invocations)
		if err == nil {
			for _, line := range strings.Split(string(data), "\n") {
				if strings.Contains(line, "\tmcp add") {
					t.Errorf("a refused install registered the MCP server with %s: %q", program.name, line)
				}
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("reading the fake %s's invocation log %s: %v", program.name, invocations, err)
		}
	}
}

func runSystemInstallScript(t *testing.T, archive string) {
	t.Helper()

	res := runInstallScriptAs(t, "root", syscontainer.SudoEnv(t, installAccount), archive, "sh", "./install.sh", "--system")
	if res.ExitCode != 0 {
		t.Fatalf("sudo sh ./install.sh --system as %s: exit %d\nstdout: %s\nstderr: %s",
			installAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
}

// runUserInstallScript runs a user installation as installAccount and fails the
// test unless it exits 0.
func runUserInstallScript(t *testing.T, archive string) {
	t.Helper()

	res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh")
	if res.ExitCode != 0 {
		t.Fatalf("sh ./install.sh as %s: exit %d\nstdout: %s\nstderr: %s",
			installAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
}

func runInstallScriptAs(t *testing.T, account string, env []string, dir, name string, args ...string) syscontainer.Result {
	t.Helper()

	cmd := syscontainer.Command(account, env, name, args...)
	cmd.Dir = dir
	// A new session has no controlling terminal, so a run without --system or
	// --user exercises the no-terminal level choice.
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setsid = true
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	res := syscontainer.Result{Stdout: stdout.String(), Stderr: stderr.String()}
	if err == nil {
		return res
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running %s %s as %s: %v", name, strings.Join(args, " "), account, err)
	}
	res.ExitCode = exitErr.ExitCode()
	return res
}

type installTerminalResult struct {
	Output   string
	ExitCode int
}

// runInstallScriptWithTerminal runs name under script(1) so the install script can
// read /dev/tty, typing answer on that terminal while the command's own stdin is
// /dev/null.
func runInstallScriptWithTerminal(t *testing.T, account string, env []string, dir, answer, name string, args ...string) installTerminalResult {
	t.Helper()

	if _, err := exec.LookPath("script"); err != nil {
		t.Fatalf("script(1) is required to run the level prompt: %v", err)
	}
	inner := name
	for _, arg := range args {
		inner += " " + installShellQuote(arg)
	}
	inner += " </dev/null"

	cmd := syscontainer.Command(account, env, "script", "-q", "-e", "-c", inner, "/dev/null")
	cmd.Dir = dir
	cmd.Stdin = strings.NewReader(answer)
	var output strings.Builder
	cmd.Stdout = &output
	cmd.Stderr = &output
	err := cmd.Run()
	res := installTerminalResult{Output: output.String()}
	if err == nil {
		return res
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running %s under a terminal as %s: %v", name, account, err)
	}
	res.ExitCode = exitErr.ExitCode()
	return res
}

func installShellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", `'\''`) + "'"
}

// assertInstallImageHasShells fails unless the image carries the shells the
// completion acceptance names, so each level's completions can be checked.
func assertInstallImageHasShells(t *testing.T) {
	t.Helper()
	for _, shell := range []string{"bash", "zsh", "fish"} {
		if _, err := exec.LookPath(shell); err != nil {
			t.Fatalf("the e2e image has no %s (%v); the completion assertions need bash, zsh and fish", shell, err)
		}
	}
}

// installCompletionPrograms are the program names the install script writes a
// completion for.
var installCompletionPrograms = []string{progname.Client, progname.Broker, progname.Relay}

// installCompletionFile is one completion the install script writes: its
// shell, the program whose tree it completes, and its path.
type installCompletionFile struct {
	shell   string
	program string
	path    string
}

// installUserCompletionFiles lists the completions a user installation writes:
// bash and fish for each program name. It writes no zsh completion, because a
// user file becomes active only after the account adds it to fpath, which the
// script tells the account how to do.
func installUserCompletionFiles() []installCompletionFile {
	files := make([]installCompletionFile, 0, 2*len(installCompletionPrograms))
	for _, program := range installCompletionPrograms {
		files = append(files,
			installCompletionFile{shell: "bash", program: program,
				path: filepath.Join(installHome, ".local", "share", "bash-completion", "completions", program)},
			installCompletionFile{shell: "fish", program: program,
				path: filepath.Join(installHome, ".config", "fish", "completions", program+".fish")})
	}
	return files
}

// installSystemCompletionFiles lists the completions a system installation
// writes: bash, zsh and fish for each program name.
func installSystemCompletionFiles() []installCompletionFile {
	files := make([]installCompletionFile, 0, 3*len(installCompletionPrograms))
	for _, program := range installCompletionPrograms {
		files = append(files,
			installCompletionFile{shell: "bash", program: program,
				path: filepath.Join("/usr/local/share/bash-completion/completions", program)},
			installCompletionFile{shell: "zsh", program: program,
				path: filepath.Join("/usr/local/share/zsh/site-functions", "_"+program)},
			installCompletionFile{shell: "fish", program: program,
				path: filepath.Join("/usr/local/share/fish/vendor_completions.d", program+".fish")})
	}
	return files
}

// installUserZshCompletionPaths lists the zsh completions a user installation
// must not write.
func installUserZshCompletionPaths() []string {
	paths := make([]string, 0, len(installCompletionPrograms))
	for _, program := range installCompletionPrograms {
		paths = append(paths, filepath.Join(installHome, ".local", "share", "zsh", "site-functions", "_"+program))
	}
	return paths
}

// completionPaths returns the paths of files.
func completionPaths(files []installCompletionFile) []string {
	paths := make([]string, 0, len(files))
	for _, file := range files {
		paths = append(paths, file.path)
	}
	return paths
}

// completionHeader is the first line each shell's generated script starts with,
// which names the program the tree belongs to.
func completionHeader(shell, program string) string {
	switch shell {
	case "zsh":
		return "#compdef " + program + "\n"
	case "fish":
		return fmt.Sprintf("# fish completion for %-36s", program)
	}
	return fmt.Sprintf("# bash completion V2 for %-36s", program)
}

// assertCompletionIsForProgram fails unless the completion at path is the one
// the named program generated for shell: its header names that program and no
// other program's header appears in it.
func assertCompletionIsForProgram(t *testing.T, path, shell, program string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Errorf("reading the %s completion %s: %v", shell, path, err)
		return
	}
	content := string(data)
	if want := completionHeader(shell, program); !strings.Contains(content, want) {
		t.Errorf("%s is not the %s completion of %s: it does not contain %q", path, shell, program, want)
	}
	for _, other := range installCompletionPrograms {
		if other == program {
			continue
		}
		if unwanted := completionHeader(shell, other); strings.Contains(content, unwanted) {
			t.Errorf("%s is the %s completion of %s: it contains %s's header %q", path, shell, program, other, unwanted)
		}
	}
}

// assertCompletionCandidates runs each program name in dir with the hidden
// __complete command and fails unless it offers its own tree and none of the
// other programs' commands.
func assertCompletionCandidates(t *testing.T, account string, env []string, dir string) {
	t.Helper()
	cases := []struct {
		program string
		own     []string
		foreign []string
	}{
		{
			program: progname.Client,
			own:     []string{"broker", "chat", "key", "relay", "uninstall", "update"},
			foreign: []string{"audit", "config", "install", "offline", "online", "remove", "restart", "run", "start", "status", "stop", "user"},
		},
		{
			program: progname.Broker,
			own:     []string{"audit", "config", "install", "offline", "online", "remove", "restart", "run", "start", "status", "stop"},
			foreign: []string{"broker", "chat", "key", "relay", "uninstall", "update", "user"},
		},
		{
			program: progname.Relay,
			own:     []string{"config", "install", "key", "remove", "restart", "run", "start", "status", "stop", "user"},
			foreign: []string{"audit", "broker", "chat", "offline", "online", "uninstall", "update"},
		},
	}
	for _, tc := range cases {
		candidates := completionCandidates(t, account, env, filepath.Join(dir, tc.program))
		for _, want := range tc.own {
			if !candidates[want] {
				t.Errorf("%s __complete does not offer its own command %q", tc.program, want)
			}
		}
		for _, unwanted := range tc.foreign {
			if candidates[unwanted] {
				t.Errorf("%s __complete offers %q, which belongs to another program's tree", tc.program, unwanted)
			}
		}
	}
}

// completionCandidates returns the command names the program at path offers for
// an empty completion request, skipping cobra's trailing directive line.
func completionCandidates(t *testing.T, account string, env []string, path string) map[string]bool {
	t.Helper()
	res := runWithEnv(t, account, env, path, "__complete", "")
	if res.ExitCode != 0 {
		t.Fatalf("%s __complete exited %d\nstdout: %s\nstderr: %s", path, res.ExitCode, res.Stdout, res.Stderr)
	}
	candidates := map[string]bool{}
	for _, line := range strings.Split(res.Stdout, "\n") {
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		name, _, _ := strings.Cut(line, "\t")
		candidates[name] = true
	}
	return candidates
}

func assertUserInstallCompletions(t *testing.T, output string) {
	t.Helper()
	for _, file := range installUserCompletionFiles() {
		if _, err := os.Stat(file.path); err != nil {
			t.Errorf("the user %s completion %s is missing: %v", file.shell, file.path, err)
		}
	}
	for _, path := range installUserZshCompletionPaths() {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the user install wrote the zsh completion %s: %v", path, err)
		}
	}
	if output != "" {
		for _, want := range []string{"the zsh completion was not installed", "completion zsh"} {
			if !strings.Contains(output, want) {
				t.Errorf("output does not contain %q:\n%s", want, output)
			}
		}
	}
}

func assertSystemInstallCompletionsAndMan(t *testing.T) {
	t.Helper()
	paths := append(completionPaths(installSystemCompletionFiles()), installSystemManPage, installSystemUpdateManPage)
	for _, path := range paths {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("the system installation file %s is missing: %v", path, err)
		}
	}
}

func assertUserInstallCompletionsRemoved(t *testing.T) {
	t.Helper()
	paths := append(completionPaths(installUserCompletionFiles()), installUserZshCompletionPaths()...)
	for _, path := range paths {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the user completion %s still exists: %v", path, err)
		}
	}
}

func assertSystemInstallCompletionsAndManRemoved(t *testing.T) {
	t.Helper()
	paths := append(completionPaths(installSystemCompletionFiles()), installSystemManPage, installSystemUpdateManPage)
	for _, path := range paths {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the system installation file %s still exists: %v", path, err)
		}
	}
}

func assertUserInstall(t *testing.T) {
	t.Helper()

	assertInstallBinary(t, installUserPrefix, installUID)
	assertInstallVersion(t, installAccount, installUserEnv(), installUserPrefix)
	waitInstallSocket(t, "/tmp/peers-"+strconv.FormatUint(uint64(installUID), 10)+"/broker.sock")
	waitInstallUnitState(t, installAccount, installUserEnv(), "active", "--user")

	found := false
	for _, proc := range syscontainer.Pids(brokerProgram, "run") {
		if proc.UID == installUID {
			found = true
		}
	}
	if !found {
		t.Fatalf("no Broker process runs as uid %d: %v", installUID, syscontainer.Pids(brokerProgram, "run"))
	}
}

func assertSystemInstall(t *testing.T) {
	t.Helper()

	uid, gid, mode := fileOwnerAndMode(t, installSystemPrefix)
	if uid != 0 || gid != 0 {
		t.Errorf("%s owner = %d:%d, want 0:0", installSystemPrefix, uid, gid)
	}
	if mode != 0o755 {
		t.Errorf("%s mode = %#o, want 0755", installSystemPrefix, mode)
	}
	if mode&0o022 != 0 {
		t.Errorf("%s mode = %#o, want no group or other write permission", installSystemPrefix, mode)
	}
	assertInstallVersion(t, "root", nil, installSystemPrefix)
	waitInstallSocket(t, "/run/peers/broker.sock")
	waitInstallUnitState(t, "root", nil, "active")

	if procs := systemBrokerProcs(); len(procs) == 0 {
		t.Fatalf("no system Broker process is running")
	}
}

func assertInstallBinary(t *testing.T, path string, wantUID uint32) {
	t.Helper()

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if !info.Mode().IsRegular() {
		t.Fatalf("%s is not a regular file: %v", path, info.Mode())
	}
	if got := info.Mode().Perm(); got != 0o755 {
		t.Errorf("%s mode = %#o, want 0755", path, got)
	}
	uid, _, _ := fileOwnerAndMode(t, path)
	if uid != wantUID {
		t.Errorf("%s owner = %d, want %d", path, uid, wantUID)
	}
}

func assertInstallVersion(t *testing.T, account string, env []string, binary string) {
	t.Helper()

	res := runWithEnv(t, account, env, binary, "--version")
	if res.ExitCode != 0 {
		t.Fatalf("%s --version as %s: exit %d\nstdout: %s\nstderr: %s",
			binary, account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	if out := strings.TrimSpace(res.Stdout); out != installExpectedVersion {
		t.Errorf("%s --version as %s = %q, want %q", binary, account, out, installExpectedVersion)
	}
}

func waitInstallSocket(t *testing.T, socket string) {
	t.Helper()

	harness.Eventually(t, installServiceStartBound, "the Broker socket "+socket, func() (bool, string) {
		if _, err := os.Stat(socket); err != nil {
			return false, err.Error()
		}
		return true, ""
	})
}

// waitInstallUnitState waits until systemctl reports want; scopeArgs selects the
// user manager ("--user") or the system manager.
func waitInstallUnitState(t *testing.T, account string, env []string, want string, scopeArgs ...string) {
	t.Helper()

	args := append(append([]string{}, scopeArgs...), "is-active", "peers.service")
	harness.Eventually(t, installServiceStartBound, "peers.service to be "+want, func() (bool, string) {
		res := runWithEnv(t, account, env, "systemctl", args...)
		state := strings.TrimSpace(res.Stdout)
		return state == want, fmt.Sprintf("is-active = %q (exit %d, stderr %s)",
			state, res.ExitCode, strings.TrimSpace(res.Stderr))
	})
}

// assertInstallMCPAdd checks that the fake claude received exactly want mcp add
// calls, all as wantUID with wantHome, each naming binary.
func assertInstallMCPAdd(t *testing.T, want int, binary string, wantUID uint32, wantHome string) {
	t.Helper()

	wantArgs := " -- " + binary + " mcp --agent-type claude-code"
	calls := installMCPAddCalls(t)
	if len(calls) != want {
		t.Fatalf("fake claude saw %d mcp add calls, want %d; invocations:\n%s",
			len(calls), want, installClaudeLog(t))
	}
	for _, call := range calls {
		if !strings.HasSuffix(call.Args, wantArgs) {
			t.Errorf("mcp add call %q does not end with %q", call.Args, wantArgs)
		}
		if call.UID != wantUID {
			t.Errorf("%q ran as uid %d, want %d", call.Args, call.UID, wantUID)
		}
		if call.Home != wantHome {
			t.Errorf("%q ran with HOME %q, want %q", call.Args, call.Home, wantHome)
		}
	}
}

func installMCPAddCalls(t *testing.T) []installClaudeCall {
	t.Helper()

	var matching []installClaudeCall
	for _, call := range readInstallClaudeCalls(t) {
		if strings.HasPrefix(call.Args, "mcp add") {
			matching = append(matching, call)
		}
	}
	return matching
}

// assertInstallMCPGet checks that the fake claude received exactly want mcp get
// calls, all as wantUID with wantHome.
func assertInstallMCPGet(t *testing.T, want int, wantUID uint32, wantHome string) {
	t.Helper()

	const wantArgs = "mcp get peer"
	calls := installMCPCalls(t, wantArgs)
	if len(calls) != want {
		t.Fatalf("fake claude saw %q %d times, want %d; invocations:\n%s",
			wantArgs, len(calls), want, installClaudeLog(t))
	}
	for _, call := range calls {
		if call.UID != wantUID {
			t.Errorf("%q ran as uid %d, want %d", wantArgs, call.UID, wantUID)
		}
		if call.Home != wantHome {
			t.Errorf("%q ran with HOME %q, want %q", wantArgs, call.Home, wantHome)
		}
	}
}

func installMCPCalls(t *testing.T, args string) []installClaudeCall {
	t.Helper()

	var matching []installClaudeCall
	for _, call := range readInstallClaudeCalls(t) {
		if call.Args == args {
			matching = append(matching, call)
		}
	}
	return matching
}

// assertInstallMCPRegistration checks the registration claude mcp get peer
// reports for account: binary followed by mcp --agent-type claude-code.
func assertInstallMCPRegistration(t *testing.T, account string, env []string, binary string) {
	t.Helper()

	res := runWithEnv(t, account, env, imageClaudeBinary, "mcp", "get", "peer")
	if res.ExitCode != 0 {
		t.Fatalf("claude mcp get peer as %s: exit %d\nstdout: %s\nstderr: %s",
			account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	command, args := installMCPRegistration(t, res.Stdout)
	if command != binary {
		t.Errorf("registration command = %q, want %q", command, binary)
	}
	if want := "mcp --agent-type claude-code"; args != want {
		t.Errorf("registration args = %q, want %q", args, want)
	}
}

// assertInstallNewSessionRegisters starts a fake session with the exact command
// line claude mcp get peer reports for the account, then a second one, and
// waits until the second session lists the first as an agent in a shared topic.
func assertInstallNewSessionRegisters(t *testing.T, account string, env []string) {
	t.Helper()

	res := runWithEnv(t, account, env, imageClaudeBinary, "mcp", "get", "peer")
	if res.ExitCode != 0 {
		t.Fatalf("claude mcp get peer as %s: exit %d\nstdout: %s\nstderr: %s",
			account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	command, args := installMCPRegistration(t, res.Stdout)
	if command == "" || args == "" {
		t.Fatalf("claude mcp get peer reports command %q and args %q:\n%s", command, args, res.Stdout)
	}
	argv := strings.Fields(args)

	const (
		topic     = "install-new-session"
		newName   = "new-session"
		checkName = "observer"
	)
	newSession := syscontainer.NewSession(t, account, newName, syscontainer.WithMCPServer(command, argv...))
	observer := syscontainer.NewSession(t, account, checkName, syscontainer.WithMCPServer(command, argv...))

	for _, s := range []struct {
		name    string
		session *syscontainer.Session
	}{
		{newName, newSession},
		{checkName, observer},
	} {
		s := s
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "session "+s.name+" to register", func(deadline time.Time) (bool, string) {
			out, state := sysPollDecode[caListOut](t, deadline, s.session, "list_agents", map[string]any{})
			if state != "" {
				return false, state
			}
			return out.Self != "", "self_address is empty"
		})
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "session "+s.name+" to join "+topic, func(deadline time.Time) (bool, string) {
			text, isError, err := s.session.PollCall(t, deadline, "join_topic", map[string]any{"name": topic})
			if err != nil {
				return false, err.Error()
			}
			if isError {
				return false, text
			}
			return true, ""
		})
	}

	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the new session appears in list_agents", func(deadline time.Time) (bool, string) {
		out, state := sysPollDecode[caListOut](t, deadline, observer, "list_agents", map[string]any{})
		if state != "" {
			return false, state
		}
		for _, a := range out.Agents {
			if strings.HasPrefix(a.Address, newName+"@") {
				return true, ""
			}
		}
		return false, fmt.Sprintf("%d agents listed, self_address %q", len(out.Agents), out.Self)
	})
}

// installMCPRegistration returns the Command and Args lines of claude mcp get
// output.
func installMCPRegistration(t *testing.T, output string) (command, args string) {
	t.Helper()

	for _, line := range strings.Split(output, "\n") {
		line = strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(line, "Command:"):
			command = strings.TrimSpace(strings.TrimPrefix(line, "Command:"))
		case strings.HasPrefix(line, "Args:"):
			args = strings.TrimSpace(strings.TrimPrefix(line, "Args:"))
		}
	}
	return command, args
}

func readInstallClaudeCalls(t *testing.T) []installClaudeCall {
	t.Helper()

	var calls []installClaudeCall
	for _, call := range imageClaudeCalls(t) {
		calls = append(calls, installClaudeCall{
			UID:      call.UID,
			User:     call.User,
			Home:     call.Home,
			SudoUser: call.SudoUser,
			Args:     call.Args,
		})
	}
	return calls
}

// imageClaudeCall is one call the image's fake claude recorded.
type imageClaudeCall struct {
	UID      uint32
	User     string // id -un
	EnvUser  string // USER
	Home     string // HOME
	SudoUser string // SUDO_USER
	Args     string
}

// resetImageClaudeState deletes the fake claude's recorded calls and
// registration but keeps the state directory, whose parent belongs to root.
func resetImageClaudeState(t *testing.T) {
	t.Helper()

	entries, err := os.ReadDir(imageClaudeState)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		t.Fatalf("reading the fake claude's state directory %s: %v", imageClaudeState, err)
	}
	for _, entry := range entries {
		if err := os.RemoveAll(filepath.Join(imageClaudeState, entry.Name())); err != nil {
			t.Fatalf("removing %s from the fake claude's state directory: %v", entry.Name(), err)
		}
	}
}

// writeImageClaudeRegistration plants the peer registration the image's fake
// claude reports, as an earlier mcp add would have left it.
func writeImageClaudeRegistration(t *testing.T, command string, args ...string) {
	t.Helper()

	writeImageClaudeFile(t, "registered-peer", command+"\n")
	writeImageClaudeFile(t, "registered-peer-args", strings.Join(args, " ")+"\n")
}

func writeImageClaudeFile(t *testing.T, name, content string) {
	t.Helper()

	path := filepath.Join(imageClaudeState, name)
	if err := os.WriteFile(path, []byte(content), 0o666); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	if err := os.Chmod(path, 0o666); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

// imageClaudeCalls returns every call the image's fake claude recorded, or nil
// when it has run none.
func imageClaudeCalls(t *testing.T) []imageClaudeCall {
	t.Helper()

	path := filepath.Join(imageClaudeState, "invocations")
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("reading the fake claude's invocation log %s: %v", path, err)
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	calls := make([]imageClaudeCall, 0, len(lines))
	for i, line := range lines {
		if line == "" {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) != 6 {
			t.Fatalf("invocation %d has %d fields, want 6: %q", i+1, len(fields), line)
		}
		uid, err := strconv.ParseUint(fields[0], 10, 32)
		if err != nil {
			t.Fatalf("invocation %d has a non-numeric uid %q: %v", i+1, fields[0], err)
		}
		calls = append(calls, imageClaudeCall{
			UID:      uint32(uid),
			User:     fields[1],
			EnvUser:  fields[2],
			Home:     fields[3],
			SudoUser: fields[4],
			Args:     fields[5],
		})
	}
	return calls
}

func installClaudeLog(t *testing.T) string {
	t.Helper()

	calls := readInstallClaudeCalls(t)
	var b strings.Builder
	for _, call := range calls {
		fmt.Fprintf(&b, "uid=%d user=%q home=%q sudo_user=%q args=%q\n",
			call.UID, call.User, call.Home, call.SudoUser, call.Args)
	}
	return b.String()
}

// TestREQBrokerConfig160_UserInstallRegistersCodex checks that a user
// installation registers the MCP adapter with Codex CLI, that a rerun leaves
// that one registration, that a removed registration is written again, that a
// missing codex is reported with the command to register later, that a user
// installation whose environment sets CODEX_HOME records it, and that --no-mcp
// registers with neither Claude Code nor Codex CLI.
func TestREQBrokerConfig160_UserInstallRegistersCodex(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("2100:2100"))
		return
	}

	installFakeClaude(t)
	installFakeCodex(t)
	archive := prepareInstallArchive(t)
	startInstallUserManager(t)

	t.Run("REQ-broker-config-160 user install registers the adapter with Codex CLI", func(t *testing.T) {
		runUserInstallScript(t, archive)
		assertInstallCodexRegistration(t, installAccount, installUserEnv(), installUserPrefix)
		assertCodexInstallMCPAdd(t, 1, installUserPrefix, installUID, installHome)
	})

	t.Run("REQ-broker-config-160 a rerun leaves the one registration", func(t *testing.T) {
		runUserInstallScript(t, archive)
		assertInstallCodexRegistration(t, installAccount, installUserEnv(), installUserPrefix)
		assertCodexInstallMCPAdd(t, 1, installUserPrefix, installUID, installHome)
	})

	t.Run("REQ-broker-config-160 a removed registration is written again", func(t *testing.T) {
		res := runWithEnv(t, installAccount, installUserEnv(), imageCodexBinary, "mcp", "remove", "peer")
		if res.ExitCode != 0 {
			t.Fatalf("codex mcp remove as %s: exit %d\nstdout: %s\nstderr: %s",
				installAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		runUserInstallScript(t, archive)
		assertInstallCodexRegistration(t, installAccount, installUserEnv(), installUserPrefix)
		assertCodexInstallMCPAdd(t, 2, installUserPrefix, installUID, installHome)
	})

	t.Run("REQ-broker-config-160 without codex it says how to register later", func(t *testing.T) {
		resetImageClaudeState(t)
		resetImageCodexState(t)
		// A PATH without /usr/local/bin hides the fake codex but keeps claude,
		// the image's /usr/bin/claude link, so only codex is missing.
		uid := strconv.FormatUint(uint64(installUID), 10)
		env := []string{
			"PATH=/usr/bin:/bin:/usr/sbin:/sbin",
			"XDG_RUNTIME_DIR=/run/user/" + uid,
			"DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/" + uid + "/bus",
		}
		res := runInstallScriptAs(t, installAccount, env, archive, "sh", "./install.sh", "--user")
		if res.ExitCode != 0 {
			t.Fatalf("sh ./install.sh --user without codex: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		output := res.Stdout + res.Stderr
		for _, want := range []string{
			"codex was not found",
			"codex mcp add peer -- " + installUserPrefix + " mcp --agent-type codex",
		} {
			if !strings.Contains(output, want) {
				t.Errorf("output does not contain %q:\n%s", want, output)
			}
		}
		if calls := installCodexMCPAddCalls(t); len(calls) != 0 {
			t.Errorf("the install registered with Codex CLI although codex was not found: %v", calls)
		}
	})

	t.Run("REQ-broker-config-160 a user install passes CODEX_HOME", func(t *testing.T) {
		resetImageCodexState(t)
		const codexHome = "/home/diruser/.codex-alt"
		env := append(installUserEnv(), "CODEX_HOME="+codexHome)
		runInstallScriptAs(t, installAccount, env, archive, "sh", "./install.sh", "--user")
		calls := installCodexMCPAddCalls(t)
		if len(calls) != 1 {
			t.Fatalf("fake codex saw %d mcp add calls, want 1; invocations:\n%s", len(calls), installCodexLog(t))
		}
		if want := "--env CODEX_HOME=" + codexHome + " -- " + installUserPrefix + " mcp --agent-type codex"; !strings.HasSuffix(calls[0].Args, want) {
			t.Errorf("mcp add call %q does not end with %q", calls[0].Args, want)
		}
	})

	t.Run("REQ-broker-config-160 an existing registration for another command is kept", func(t *testing.T) {
		resetImageClaudeState(t)
		resetImageCodexState(t)
		const foreign = "/opt/other/peers"
		writeImageCodexRegistration(t, foreign, "mcp", "--agent-type", "codex")

		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh", "--user")
		if res.ExitCode != 0 {
			t.Fatalf("sh ./install.sh --user with a foreign Codex registration: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		output := res.Stdout + res.Stderr
		for _, want := range []string{
			"already registered with Codex CLI as " + foreign,
			"leaving it unchanged",
		} {
			if !strings.Contains(output, want) {
				t.Errorf("output does not contain %q:\n%s", want, output)
			}
		}
		command, args, ok := readImageCodexRegistration(t)
		if !ok {
			t.Fatalf("the install removed the existing Codex registration")
		}
		if command != foreign {
			t.Errorf("registration command = %q, want %q", command, foreign)
		}
		if want := "mcp --agent-type codex"; args != want {
			t.Errorf("registration args = %q, want %q", args, want)
		}
		if calls := installCodexMCPAddCalls(t); len(calls) != 0 {
			t.Errorf("the install registered with Codex CLI although a registration existed: %v", calls)
		}
	})

	t.Run("REQ-broker-config-160 a failed registration stops the install", func(t *testing.T) {
		resetImageClaudeState(t)
		resetImageCodexState(t)
		writeImageCodexFailAdd(t)

		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh", "--user")
		if res.ExitCode != 1 {
			t.Fatalf("sh ./install.sh --user with a failing codex mcp add: exit %d, want 1\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		output := res.Stdout + res.Stderr
		if want := "cannot register the MCP server with Codex CLI"; !strings.Contains(output, want) {
			t.Errorf("output does not contain %q:\n%s", want, output)
		}
		// The failure comes after the service and the Claude Code registration,
		// as Claude Code's own add failure does.
		assertInstallMCPAdd(t, 1, installUserPrefix, installUID, installHome)
		assertUserInstall(t)
		if _, err := os.Stat(filepath.Join(imageCodexState, "peer.command")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the failed registration left a Codex registration: %v", err)
		}
	})

	t.Run("REQ-broker-config-160 --no-mcp registers with neither Claude Code nor Codex CLI", func(t *testing.T) {
		resetImageClaudeState(t)
		resetImageCodexState(t)
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh", "--user", "--no-mcp")
		if res.ExitCode != 0 {
			t.Fatalf("sh ./install.sh --user --no-mcp: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		if calls := installMCPAddCalls(t); len(calls) != 0 {
			t.Errorf("--no-mcp registered with Claude Code: %v", calls)
		}
		if calls := installCodexMCPAddCalls(t); len(calls) != 0 {
			t.Errorf("--no-mcp registered with Codex CLI: %v", calls)
		}
	})
}

// TestREQBrokerConfig160_SystemInstallRegistersCodex checks the same for a
// system installation, which registers for the account that ran sudo.
func TestREQBrokerConfig160_SystemInstallRegistersCodex(t *testing.T) {
	if !syscontainer.InContainer() {
		stageInstallArchive(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	installFakeClaude(t)
	installFakeCodex(t)
	archive := prepareInstallArchive(t)
	removePreinstalledSystemBinary(t)

	t.Run("REQ-broker-config-160 system install registers the adapter with Codex CLI", func(t *testing.T) {
		runSystemInstallScript(t, archive)
		assertInstallCodexRegistration(t, installAccount, installUserEnv(), installSystemPrefix)
		assertCodexInstallMCPAdd(t, 1, installSystemPrefix, installUID, installHome)
	})

	t.Run("REQ-broker-config-160 a rerun leaves the one registration", func(t *testing.T) {
		runSystemInstallScript(t, archive)
		assertInstallCodexRegistration(t, installAccount, installUserEnv(), installSystemPrefix)
		assertCodexInstallMCPAdd(t, 1, installSystemPrefix, installUID, installHome)
	})

	t.Run("REQ-broker-config-160 a removed registration is written again", func(t *testing.T) {
		res := runWithEnv(t, installAccount, installUserEnv(), imageCodexBinary, "mcp", "remove", "peer")
		if res.ExitCode != 0 {
			t.Fatalf("codex mcp remove as %s: exit %d\nstdout: %s\nstderr: %s",
				installAccount, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		runSystemInstallScript(t, archive)
		assertInstallCodexRegistration(t, installAccount, installUserEnv(), installSystemPrefix)
		assertCodexInstallMCPAdd(t, 2, installSystemPrefix, installUID, installHome)
	})

	t.Run("REQ-broker-config-160 a failed registration stops the system install", func(t *testing.T) {
		resetImageClaudeState(t)
		resetImageCodexState(t)
		writeImageCodexFailAdd(t)

		// The ordinary account makes the script re-exec through sudo itself, so
		// the inner failure maps to status 4 and the outer run reports it as 1.
		res := runInstallScriptAs(t, installAccount, installUserEnv(), archive, "sh", "./install.sh", "--system")
		if res.ExitCode != 1 {
			t.Fatalf("sh ./install.sh --system with a failing codex mcp add: exit %d, want 1\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		output := res.Stdout + res.Stderr
		for _, want := range []string{
			"cannot register the MCP server with Codex CLI for " + installAccount,
			"the system installation did not complete",
		} {
			if !strings.Contains(output, want) {
				t.Errorf("output does not contain %q:\n%s", want, output)
			}
		}
		// The service and the Claude Code registration were made before the
		// failed step.
		assertInstallMCPAdd(t, 1, installSystemPrefix, installUID, installHome)
		assertSystemInstall(t)
		if _, err := os.Stat(filepath.Join(imageCodexState, "peer.command")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the failed registration left a Codex registration: %v", err)
		}
	})

	t.Run("REQ-broker-config-160 root without an account skips every program alike", func(t *testing.T) {
		resetImageClaudeState(t)
		resetImageCodexState(t)

		// A root run without sudo has no SUDO_USER, so there is no account to
		// register for; every program must skip it for the same reason and print
		// its manual command.
		res := runInstallScriptAs(t, "root", nil, archive, "sh", "./install.sh", "--system")
		if res.ExitCode != 0 {
			t.Fatalf("root system install without an account: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
		}
		output := res.Stdout + res.Stderr
		wantSkips := map[string]int{}
		for _, program := range installPrograms {
			wantSkips[program.skipNoAccount]++
		}
		for skip, want := range wantSkips {
			if got := strings.Count(output, skip); got != want {
				t.Errorf("output states %q %d times, want once for each of %d programs:\n%s",
					skip, got, want, output)
			}
		}
		for _, program := range installPrograms {
			want := program.manualCommand(installSystemPrefix)
			if !strings.Contains(output, want) {
				t.Errorf("output does not contain %s's manual command %q:\n%s",
					program.name, want, output)
			}
		}
		if calls := installMCPAddCalls(t); len(calls) != 0 {
			t.Errorf("the install registered with Claude Code without an account: %v", calls)
		}
		if calls := installCodexMCPAddCalls(t); len(calls) != 0 {
			t.Errorf("the install registered with Codex CLI without an account: %v", calls)
		}
	})
}

// installCodexCall is one call the image's fake codex recorded.
type installCodexCall struct {
	UID  uint32
	Home string
	Args string
}

func installFakeCodex(t *testing.T) {
	t.Helper()

	resetImageCodexState(t)
}

// resetImageCodexState deletes the fake codex's recorded calls and
// registrations but keeps the state directory, whose parent belongs to root.
func resetImageCodexState(t *testing.T) {
	t.Helper()

	entries, err := os.ReadDir(imageCodexState)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		t.Fatalf("reading the fake codex's state directory %s: %v", imageCodexState, err)
	}
	for _, entry := range entries {
		if err := os.RemoveAll(filepath.Join(imageCodexState, entry.Name())); err != nil {
			t.Fatalf("removing %s from the fake codex's state directory: %v", entry.Name(), err)
		}
	}
}

// installCodexCalls returns every call the image's fake codex recorded, or nil
// when it has run none.
func installCodexCalls(t *testing.T) []installCodexCall {
	t.Helper()

	path := filepath.Join(imageCodexState, "invocations")
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("reading the fake codex's invocation log %s: %v", path, err)
	}
	var calls []installCodexCall
	for i, line := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
		if line == "" {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) != 6 {
			t.Fatalf("invocation %d has %d fields, want 6: %q", i+1, len(fields), line)
		}
		uid, err := strconv.ParseUint(fields[0], 10, 32)
		if err != nil {
			t.Fatalf("invocation %d has a non-numeric uid %q: %v", i+1, fields[0], err)
		}
		calls = append(calls, installCodexCall{UID: uint32(uid), Home: fields[3], Args: fields[5]})
	}
	return calls
}

func installCodexMCPAddCalls(t *testing.T) []installCodexCall {
	t.Helper()

	var matching []installCodexCall
	for _, call := range installCodexCalls(t) {
		if strings.HasPrefix(call.Args, "mcp add peer ") {
			matching = append(matching, call)
		}
	}
	return matching
}

// assertCodexInstallMCPAdd checks that the fake codex received exactly want mcp
// add calls, all as wantUID with wantHome, each naming binary with
// mcp --agent-type codex.
func assertCodexInstallMCPAdd(t *testing.T, want int, binary string, wantUID uint32, wantHome string) {
	t.Helper()

	wantSuffix := "-- " + binary + " mcp --agent-type codex"
	calls := installCodexMCPAddCalls(t)
	if len(calls) != want {
		t.Fatalf("fake codex saw %d mcp add calls, want %d; invocations:\n%s",
			len(calls), want, installCodexLog(t))
	}
	for _, call := range calls {
		if !strings.HasSuffix(call.Args, wantSuffix) {
			t.Errorf("mcp add call %q does not end with %q", call.Args, wantSuffix)
		}
		if call.UID != wantUID {
			t.Errorf("%q ran as uid %d, want %d", call.Args, call.UID, wantUID)
		}
		if call.Home != wantHome {
			t.Errorf("%q ran with HOME %q, want %q", call.Args, call.Home, wantHome)
		}
	}
}

// assertInstallCodexRegistration checks the registration codex mcp get peer
// reports for account: binary followed by mcp --agent-type codex.
func assertInstallCodexRegistration(t *testing.T, account string, env []string, binary string) {
	t.Helper()

	res := runWithEnv(t, account, env, imageCodexBinary, "mcp", "get", "peer")
	if res.ExitCode != 0 {
		t.Fatalf("codex mcp get peer as %s: exit %d\nstdout: %s\nstderr: %s",
			account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	command, args := installCodexRegistration(t, res.Stdout)
	if command != binary {
		t.Errorf("registration command = %q, want %q", command, binary)
	}
	if want := "mcp --agent-type codex"; args != want {
		t.Errorf("registration args = %q, want %q", args, want)
	}
}

// installCodexRegistration returns the command and args lines of codex mcp get
// output.
func installCodexRegistration(t *testing.T, output string) (command, args string) {
	t.Helper()

	for _, line := range strings.Split(output, "\n") {
		line = strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(line, "command:"):
			command = strings.TrimSpace(strings.TrimPrefix(line, "command:"))
		case strings.HasPrefix(line, "args:"):
			args = strings.TrimSpace(strings.TrimPrefix(line, "args:"))
		}
	}
	return command, args
}

func installCodexLog(t *testing.T) string {
	t.Helper()

	calls := installCodexCalls(t)
	var b strings.Builder
	for _, call := range calls {
		fmt.Fprintf(&b, "uid=%d home=%q args=%q\n", call.UID, call.Home, call.Args)
	}
	return b.String()
}

// writeImageCodexRegistration plants the peer registration the image's fake
// codex reports, as an earlier mcp add would have left it.
func writeImageCodexRegistration(t *testing.T, command string, args ...string) {
	t.Helper()

	writeImageCodexFile(t, "peer.command", command+"\n")
	writeImageCodexFile(t, "peer.args", strings.Join(args, " ")+"\n")
}

// writeImageCodexFile writes one file of the fake codex's state directory,
// world-writable so root and the accounts can replace it.
func writeImageCodexFile(t *testing.T, name, content string) {
	t.Helper()

	path := filepath.Join(imageCodexState, name)
	if err := os.WriteFile(path, []byte(content), 0o666); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	if err := os.Chmod(path, 0o666); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

// readImageCodexRegistration reads the command and args the fake codex holds
// for peer; ok is false when there is no registration.
func readImageCodexRegistration(t *testing.T) (command, args string, ok bool) {
	t.Helper()

	commandData, err := os.ReadFile(filepath.Join(imageCodexState, "peer.command"))
	if errors.Is(err, os.ErrNotExist) {
		return "", "", false
	}
	if err != nil {
		t.Fatalf("reading the fake codex's registration: %v", err)
	}
	argsData, err := os.ReadFile(filepath.Join(imageCodexState, "peer.args"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reading the fake codex's registration args: %v", err)
	}
	return strings.TrimSpace(string(commandData)), strings.TrimSpace(string(argsData)), true
}

// writeImageCodexFailAdd makes the fake codex fail every `mcp add`.
func writeImageCodexFailAdd(t *testing.T) {
	t.Helper()

	writeImageCodexFile(t, "fail-add", "fail\n")
}
