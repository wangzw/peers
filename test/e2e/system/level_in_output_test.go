//go:build e2e

package e2e

import (
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	levelOutSystemListen = "127.0.0.1:17456"
	levelOutPeerListen   = "127.0.0.1:17457"
	levelOutOtherListen  = "127.0.0.1:17458"

	levelOutSystemAccount = "root"
	levelOutPeerAccount   = "peer"
	levelOutOtherAccount  = "other"

	levelOutConfigKey = "directory.max_records"
	levelOutConfigOld = "1000"
	levelOutSystemNew = "900"
	levelOutPeerNew   = "800"
)

// TestLevelInCommandOutput checks on one Linux container that the six
// Broker-facing commands name the level of the Broker whose state they changed,
// at the system level and at the user level, and that service online and
// offline say whether the state changed and are audited only when it did.
func TestLevelInCommandOutput(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t,
		"broker:\n  listen: \""+levelOutSystemListen+"\"\n")
	syscontainer.StartUserBroker(t, levelOutPeerAccount, "--listen", levelOutPeerListen)
	syscontainer.StartUserBroker(t, levelOutOtherAccount, "--listen", levelOutOtherListen)

	t.Run("REQ-broker-config-105", func(t *testing.T) {
		levelOutCommandsNameLevel(t)
	})
	t.Run("REQ-broker-config-106", func(t *testing.T) {
		levelOutStateChange(t)
	})
}

// levelOutCommandsNameLevel runs the six Broker-facing commands once against
// the system Broker and once against a user Broker, gives each line exactly,
// and checks the state each line names through that Broker's own configuration
// or audit log.
func levelOutCommandsNameLevel(t *testing.T) {
	// The system Broker, run as root.
	levelOutExpectLine(t, "offline as root",
		levelOutBroker(t, levelOutSystemAccount, "offline"),
		"The system-level Broker is now offline.\n")
	levelOutExpectConfig(t, levelOutSystemAccount, "broker.offline", "true")
	levelOutExpectLine(t, "online as root",
		levelOutBroker(t, levelOutSystemAccount, "online"),
		"The system-level Broker is now online.\n")
	levelOutExpectConfig(t, levelOutSystemAccount, "broker.offline", "false")
	levelOutExpectLine(t, "config set as root",
		levelOutBroker(t, levelOutSystemAccount, "config", "set", levelOutConfigKey, levelOutSystemNew),
		"Changed "+levelOutConfigKey+" on the system-level Broker: "+levelOutConfigOld+" -> "+levelOutSystemNew+"\n")
	levelOutExpectConfig(t, levelOutSystemAccount, levelOutConfigKey, levelOutSystemNew)

	// The user Broker of peer, run as peer.
	levelOutExpectLine(t, "offline as peer",
		levelOutBroker(t, levelOutPeerAccount, "offline"),
		"The user-level Broker is now offline.\n")
	levelOutExpectConfig(t, levelOutPeerAccount, "broker.offline", "true")
	levelOutExpectLine(t, "online as peer",
		levelOutBroker(t, levelOutPeerAccount, "online"),
		"The user-level Broker is now online.\n")
	levelOutExpectConfig(t, levelOutPeerAccount, "broker.offline", "false")
	levelOutExpectLine(t, "config set as peer",
		levelOutBroker(t, levelOutPeerAccount, "config", "set", levelOutConfigKey, levelOutPeerNew),
		"Changed "+levelOutConfigKey+" on the user-level Broker: "+levelOutConfigOld+" -> "+levelOutPeerNew+"\n")
	levelOutExpectConfig(t, levelOutPeerAccount, levelOutConfigKey, levelOutPeerNew)

	// key create at each level. The system Broker's key pairs peer with it below;
	// the other user Broker's key pairs the system Broker with it.
	systemKey, systemAddress := levelOutKeyCreate(t, levelOutSystemAccount, "system")
	levelOutWaitAudit(t, levelOutSystemAccount, "pairing_key_created", levelOutSystemAccount)
	otherKey, otherAddress := levelOutKeyCreate(t, levelOutOtherAccount, "user")
	levelOutWaitAudit(t, levelOutOtherAccount, "pairing_key_created", levelOutOtherAccount)

	// peer pairs its user Broker with the system Broker, then the system Broker
	// pairs with other's user Broker. Each pair is connected once and removed
	// once.
	systemAliasOnPeer := levelOutConnect(t, levelOutPeerAccount, systemAddress, systemKey, "user")
	levelOutWaitAudit(t, levelOutPeerAccount, "pairing_succeeded", levelOutPeerAccount)
	otherAliasOnSystem := levelOutConnect(t, levelOutSystemAccount, otherAddress, otherKey, "system")
	levelOutWaitAudit(t, levelOutSystemAccount, "pairing_succeeded", levelOutSystemAccount)

	levelOutExpectLine(t, "broker disconnect as peer",
		levelOutPeers(t, levelOutPeerAccount, "broker", "disconnect", systemAliasOnPeer),
		"Unpaired the user-level Broker from "+systemAliasOnPeer+".\n")
	levelOutWaitAudit(t, levelOutPeerAccount, "unpaired", levelOutPeerAccount)
	levelOutExpectLine(t, "broker disconnect as root",
		levelOutPeers(t, levelOutSystemAccount, "broker", "disconnect", otherAliasOnSystem),
		"Unpaired the system-level Broker from "+otherAliasOnSystem+".\n")
	levelOutWaitAudit(t, levelOutSystemAccount, "unpaired", levelOutSystemAccount)
}

// levelOutStateChange runs service offline and online twice at each level: the
// first run of each changes the state and prints the changed line, the second
// changes nothing and prints the unchanged line. Only the two changing runs may
// leave a config_set record for broker.offline.
func levelOutStateChange(t *testing.T) {
	for _, at := range []struct {
		account string
		level   string
	}{
		{levelOutSystemAccount, "system"},
		{levelOutPeerAccount, "user"},
	} {
		out := levelOutAudit(t, at.account)
		before := levelOutCountConfigSet(out, at.account, "broker.offline")

		levelOutExpectLine(t, at.level+" offline as "+at.account,
			levelOutBroker(t, at.account, "offline"),
			"The "+at.level+"-level Broker is now offline.\n")
		levelOutExpectConfigSetCount(t, at.account, before+1)

		levelOutExpectLine(t, at.level+" offline again as "+at.account,
			levelOutBroker(t, at.account, "offline"),
			"The "+at.level+"-level Broker was already offline; nothing changed.\n")
		levelOutExpectConfigSetCount(t, at.account, before+1)

		levelOutExpectLine(t, at.level+" online as "+at.account,
			levelOutBroker(t, at.account, "online"),
			"The "+at.level+"-level Broker is now online.\n")
		levelOutExpectConfigSetCount(t, at.account, before+2)

		levelOutExpectLine(t, at.level+" online again as "+at.account,
			levelOutBroker(t, at.account, "online"),
			"The "+at.level+"-level Broker was already online; nothing changed.\n")
		levelOutExpectConfigSetCount(t, at.account, before+2)
	}
}

func levelOutPeers(t *testing.T, account string, args ...string) syscontainer.Result {
	t.Helper()
	res := syscontainer.RunAs(t, account, nil, args...)
	if res.ExitCode != 0 {
		t.Fatalf("peers %s as %s: exit %d\nstdout:\n%s\nstderr:\n%s",
			strings.Join(args, " "), account, res.ExitCode, res.Stdout, res.Stderr)
	}
	return res
}

// levelOutBroker runs a peers-broker command as account.
func levelOutBroker(t *testing.T, account string, args ...string) syscontainer.Result {
	t.Helper()
	res := syscontainer.RunAsProgram(t, account, nil, brokerProgram, args...)
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker %s as %s: exit %d\nstdout:\n%s\nstderr:\n%s",
			strings.Join(args, " "), account, res.ExitCode, res.Stdout, res.Stderr)
	}
	return res
}

func levelOutExpectLine(t *testing.T, what string, res syscontainer.Result, want string) {
	t.Helper()
	if res.Stdout != want {
		t.Errorf("%s printed %q, want %q", what, res.Stdout, want)
	}
}

func levelOutExpectConfig(t *testing.T, account, key, want string) {
	t.Helper()
	res := levelOutBroker(t, account, "config", "get", key)
	for _, line := range strings.Split(res.Stdout, "\n") {
		if value, ok := strings.CutPrefix(line, key+" = "); ok {
			if value != want {
				t.Errorf("config get %s as %s = %q, want %q", key, account, value, want)
			}
			return
		}
	}
	t.Errorf("config get %s as %s printed no line for the key:\n%s", key, account, res.Stdout)
}

// levelOutKeyCreate runs key create as account, checks its first line names
// level, and returns the one-time key and the first address to dial.
func levelOutKeyCreate(t *testing.T, account, level string) (key, address string) {
	t.Helper()
	res := levelOutPeers(t, account, "key", "create")
	lines := strings.Split(res.Stdout, "\n")
	wantFirst := "One-time pairing key of the " + level + "-level Broker:"
	if lines[0] != wantFirst {
		t.Fatalf("key create as %s printed first line %q, want %q\n%s", account, lines[0], wantFirst, res.Stdout)
	}

	inAddresses := false
	for _, line := range lines[1:] {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "Key:"):
			key = strings.TrimSpace(strings.TrimPrefix(trimmed, "Key:"))
		case trimmed == "Addresses:":
			inAddresses = true
		case inAddresses && trimmed == "":
			inAddresses = false
		case inAddresses && address == "":
			address = trimmed
		}
	}
	if key == "" || address == "" {
		t.Fatalf("key create as %s printed key %q and address %q\n%s", account, key, address, res.Stdout)
	}
	return key, address
}

// levelOutConnect runs broker connect as account and returns the alias the
// printed line gives the paired Broker, which the same side later disconnects
// by.
func levelOutConnect(t *testing.T, account, address, key, level string) (alias string) {
	t.Helper()
	res := levelOutPeers(t, account, "broker", "connect", address, "--key", key)
	prefix := "Paired the " + level + "-level Broker with "
	lines := strings.Split(strings.TrimSpace(res.Stdout), "\n")
	if len(lines) != 2 || strings.TrimSpace(lines[1]) != "Link established, direct." {
		t.Fatalf("broker connect as %s printed %q, want two lines ending %q", account, res.Stdout, "Link established, direct.")
	}
	line := strings.TrimSpace(lines[0])
	if !strings.HasPrefix(line, prefix) || !strings.HasSuffix(line, ").") {
		t.Fatalf("broker connect as %s printed %q, want %q<alias> (<fingerprint>).", account, line, prefix)
	}
	rest := strings.TrimPrefix(line, prefix)
	open := strings.LastIndex(rest, " (")
	if open < 0 || !levelOutIsFingerprint(rest[open+2:len(rest)-2]) {
		t.Fatalf("broker connect as %s printed %q, want %q<alias> (<fingerprint>).", account, line, prefix)
	}
	if alias = strings.TrimSpace(rest[:open]); alias == "" {
		t.Fatalf("broker connect as %s printed no alias: %q", account, line)
	}
	return alias
}

func levelOutIsFingerprint(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func levelOutAudit(t *testing.T, account string) string {
	t.Helper()
	return levelOutBroker(t, account, "audit").Stdout
}

func levelOutWaitAudit(t *testing.T, account, event, wantAccount string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, account+"'s audit to record "+event, func() (bool, string) {
		out := levelOutAudit(t, account)
		return levelOutAuditHas(out, event, wantAccount, ""), out
	})
}

func levelOutExpectConfigSetCount(t *testing.T, account string, want int) {
	t.Helper()
	if got := levelOutCountConfigSet(levelOutAudit(t, account), account, "broker.offline"); got != want {
		t.Errorf("%s's config_set records for broker.offline = %d, want %d", account, got, want)
	}
}

func levelOutAuditHas(out, event, account, key string) bool {
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[1] != event {
			continue
		}
		if account != "" && !levelOutAuditField(fields, "account", account) {
			continue
		}
		if key != "" && !levelOutAuditField(fields, "key", key) {
			continue
		}
		return true
	}
	return false
}

func levelOutCountConfigSet(out, account, key string) int {
	n := 0
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[1] != "config_set" {
			continue
		}
		if levelOutAuditField(fields, "account", account) && levelOutAuditField(fields, "key", key) {
			n++
		}
	}
	return n
}

func levelOutAuditField(fields []string, name, want string) bool {
	prefix := name + "="
	for _, field := range fields[2:] {
		if strings.HasPrefix(field, prefix) {
			if strings.Trim(strings.TrimPrefix(field, prefix), `"`) == want {
				return true
			}
		}
	}
	return false
}
