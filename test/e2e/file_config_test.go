//go:build e2e

package e2e

import (
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

// fileConfigNeverSend and fileConfigNoWriteDirs are the default lists
// REQ-file-transfer-008 and REQ-file-transfer-050 name, copied here so the test
// stays independent of the implementation.
var (
	fileConfigNeverSend = []string{
		"/proc", "/sys", "/dev", "~/.ssh", "~/.gnupg", "~/.aws", "~/.azure",
		"~/.kube", "~/.docker/config.json", "~/.config/gcloud", "~/.config/gh",
		"~/.config/op", "~/.netrc", "~/.git-credentials", "~/.npmrc",
		"~/.pypirc", "~/.cargo/credentials.toml", "~/.password-store",
		"~/.local/share/keyrings", "~/.peers", "~/.claude/.credentials.json",
		"~/.codex/auth.json", "/etc/peers", "/var/lib/peers", "/etc/shadow",
		"/etc/ssh",
	}
	fileConfigNoWriteDirs = []string{
		"/etc", "/usr", "/bin", "/sbin", "/lib", "/lib32", "/lib64", "/boot",
		"/System", "/Library", "/private/etc", "~/.ssh", "~/.gnupg", "~/.aws",
		"~/.config", "~/.local", "~/.bashrc.d", "~/.zshrc.d", "~/.ipython",
		"~/.mozilla", "~/.vscode", "~/.cursor", "~/.peers", "~/.claude",
		"~/.codex", "~/Library/LaunchAgents", ".git", ".claude", ".github",
		"site-packages",
	}
)

// fileConfigBroker starts a fresh user Broker and returns it for a config
// command.
func fileConfigBroker(t *testing.T, name string) *harness.Node {
	t.Helper()
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: name})
	listen := host.FreeAddr(t)
	ctStartBroker(t, host, harness.BrokerSpec{
		ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
	})
	return host
}

func fileConfigList(values []string) string {
	return "[" + strings.Join(values, ", ") + "]"
}

func fileConfigDuration(t *testing.T, host *harness.Node, key string) time.Duration {
	t.Helper()
	text := ctConfigGetValue(t, host, key)
	value, err := time.ParseDuration(text)
	if err != nil {
		t.Fatalf("config get %s = %q is not a duration: %v", key, text, err)
	}
	return value
}

// TestREQFileTransfer008_NeverSendDefault checks that files.never_send defaults
// to the list REQ-file-transfer-008 gives.
func TestREQFileTransfer008_NeverSendDefault(t *testing.T) {
	t.Parallel()
	host := fileConfigBroker(t, "file-config-never-send")
	if got, want := ctConfigGetValue(t, host, "files.never_send"), fileConfigList(fileConfigNeverSend); got != want {
		t.Fatalf("files.never_send = %q, want %q", got, want)
	}
}

// TestREQFileTransfer050_NoWriteDirsDefault checks that files.no_write_dirs
// defaults to the list REQ-file-transfer-050 gives.
func TestREQFileTransfer050_NoWriteDirsDefault(t *testing.T) {
	t.Parallel()
	host := fileConfigBroker(t, "file-config-no-write")
	if got, want := ctConfigGetValue(t, host, "files.no_write_dirs"), fileConfigList(fileConfigNoWriteDirs); got != want {
		t.Fatalf("files.no_write_dirs = %q, want %q", got, want)
	}
}

// TestREQFileTransfer080_OfferLifetimeDefault checks that files.offer_lifetime
// defaults to 30 minutes.
func TestREQFileTransfer080_OfferLifetimeDefault(t *testing.T) {
	t.Parallel()
	host := fileConfigBroker(t, "file-config-offer-lifetime")
	if got := fileConfigDuration(t, host, "files.offer_lifetime"); got != 30*time.Minute {
		t.Fatalf("files.offer_lifetime = %s, want 30m", got)
	}
}

// TestREQFileTransfer081_ResumeWindowDefault checks that files.resume_window
// defaults to 5 minutes.
func TestREQFileTransfer081_ResumeWindowDefault(t *testing.T) {
	t.Parallel()
	host := fileConfigBroker(t, "file-config-resume-window")
	if got := fileConfigDuration(t, host, "files.resume_window"); got != 5*time.Minute {
		t.Fatalf("files.resume_window = %s, want 5m", got)
	}
}

// TestREQFileTransfer083_ReceiveQuotaDefaultAndRange checks that
// files.receive_quota_mib defaults to 10240 and accepts only 1 to 1048576.
func TestREQFileTransfer083_ReceiveQuotaDefaultAndRange(t *testing.T) {
	t.Parallel()
	const key = "files.receive_quota_mib"
	host := fileConfigBroker(t, "file-config-receive-quota")
	if got := ctConfigGetValue(t, host, key); got != "10240" {
		t.Fatalf("%s = %q, want 10240", key, got)
	}
	bin := ctBinary(t)
	for _, value := range []string{"1", "1048576"} {
		res := host.ExecProgram(t, []string{bin, "config", "set", key, value}, progname.Broker, nil)
		if res.ExitCode != 0 {
			t.Fatalf("config set %s %s exited %d: %s", key, value, res.ExitCode, res.Stderr)
		}
		if got := ctConfigGetValue(t, host, key); got != value {
			t.Fatalf("%s = %q after setting %q, want %q", key, got, value, value)
		}
	}
	for _, value := range []string{"0", "1048577"} {
		res := host.ExecProgram(t, []string{bin, "config", "set", key, value}, progname.Broker, nil)
		if res.ExitCode == 0 {
			t.Fatalf("config set %s %s succeeded, want a refusal", key, value)
		}
		if got := ctConfigGetValue(t, host, key); got != "1048576" {
			t.Fatalf("%s = %q after a refused %q, want it unchanged at 1048576", key, got, value)
		}
	}
}

// TestREQFileTransfer086_MinFreeDefault checks that files.min_free_mib defaults
// to 1024.
func TestREQFileTransfer086_MinFreeDefault(t *testing.T) {
	t.Parallel()
	host := fileConfigBroker(t, "file-config-min-free")
	if got := ctConfigGetValue(t, host, "files.min_free_mib"); got != "1024" {
		t.Fatalf("files.min_free_mib = %q, want 1024", got)
	}
}

// TestREQFileTransfer088_BandwidthDefault checks that files.bandwidth defaults
// to 16777216 bytes per second.
func TestREQFileTransfer088_BandwidthDefault(t *testing.T) {
	t.Parallel()
	host := fileConfigBroker(t, "file-config-bandwidth")
	if got := ctConfigGetValue(t, host, "files.bandwidth"); got != "16777216" {
		t.Fatalf("files.bandwidth = %q, want 16777216", got)
	}
}

// TestREQFileTransfer104_StallTimeoutDefault checks that files.stall_timeout
// defaults to 2 minutes.
func TestREQFileTransfer104_StallTimeoutDefault(t *testing.T) {
	t.Parallel()
	host := fileConfigBroker(t, "file-config-stall-timeout")
	if got := fileConfigDuration(t, host, "files.stall_timeout"); got != 2*time.Minute {
		t.Fatalf("files.stall_timeout = %s, want 2m", got)
	}
}
