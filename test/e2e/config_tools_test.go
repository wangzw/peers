//go:build e2e

package e2e

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/user"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	ctWaitBound = harness.EventTimeout

	// ctRelinkBound is the reconnect timer plus the dial timeout and the
	// EventTimeout margin.
	ctRelinkBound = harness.FastReconnectMax + harness.FastDialTimeout + harness.EventTimeout

	// ctReloadBound is the configuration file watcher's debounce (100ms) plus
	// the harness.EventTimeout margin.
	ctReloadBound = 100*time.Millisecond + harness.EventTimeout
)

// ctStaticKey names legal static keys; the shortest legal length is 16
// characters.
const (
	ctStaticKeyOne = "static-key-00001"
	ctStaticKeyTwo = "static-key-00002"
	ctStaticKeyThr = "static-key-00003"
)

// ctRelayKeyOne and ctRelayKeyTwo are relay API key values. No tool result,
// terminal output, runtime log or audit record may contain either.
const (
	ctRelayKeyOne = "prk_" + "0123456789abcdefghjkmnpqrstvwxyz" + "0123456789abcdefghjk"
	ctRelayKeyTwo = "prk_" + "0123456789abcdefghjkmnpqrstvwxyz" + "0123456789abcdefghjm"
)

// cf121Kind decides how the terminal renders a configuration value, so a check
// can compare values rather than spellings.
type cf121Kind int

const (
	cf121String cf121Kind = iota
	cf121Bool
	cf121Int
	cf121Duration
	cf121List
)

// cf121Key is one key REQ-broker-config-121 covers.
type cf121Key struct {
	key  string
	kind cf121Kind
}

// cf121Keys are the template's keys that the terminal may set, copied from
// test/e2e/system/config_template_test.go rather than read from the
// implementation: a key the template gains without this list fails that test's
// own key check. Excluded are the pre-provisioned static key, the relay list,
// the direct probe interval and the agent limit (REQ-broker-config-072, -074,
// -121 and REQ-agent-messaging-092).
var cf121Keys = []cf121Key{
	{"broker.alias", cf121String},
	{"broker.public", cf121Bool},
	{"broker.listen", cf121String},
	{"broker.offline", cf121Bool},
	{"broker.advertise", cf121String},
	{"broker.advertise_extra", cf121List},
	{"broker.address_check_interval", cf121Duration},
	{"broker.local_socket_group", cf121String},
	{"broker.local_socket_mode", cf121String},
	{"broker.session_scan_interval", cf121Duration},
	{"pairing.max_failures", cf121Int},
	{"pairing.max_attempts_per_minute", cf121Int},
	{"topics.auto_join", cf121Bool},
	{"directory.reconcile_interval", cf121Duration},
	{"directory.max_records", cf121Int},
	{"directory.max_records_per_link", cf121Int},
	{"directory.max_topics_per_publisher", cf121Int},
	{"send.link_retries", cf121Int},
	{"send.link_backoff", cf121Duration},
	{"send.request_timeout", cf121Duration},
	{"send.inbox_retries", cf121Int},
	{"send.inbox_backoff", cf121Duration},
	{"send.inbox_timeout", cf121Duration},
	{"send.dedupe_window", cf121Duration},
	{"link.dial_timeout", cf121Duration},
	{"link.reconnect_min", cf121Duration},
	{"link.reconnect_max", cf121Duration},
	{"link.reconnect_grace", cf121Duration},
	{"link.redial_for", cf121Duration},
	{"link.keepalive_interval", cf121Duration},
	{"link.keepalive_timeout", cf121Duration},
	{"log.level", cf121String},
	{"log.audit_max_mib", cf121Int},
	{"log.audit_keep", cf121Int},
	{"update.check", cf121Bool},
	{"update.check_interval", cf121Duration},
	{"files.receive_dir", cf121String},
	{"files.receive_quota_mib", cf121Int},
	{"files.min_free_mib", cf121Int},
	{"files.no_write_dirs", cf121List},
	{"files.never_send", cf121List},
	{"files.accept_from", cf121List},
	{"files.offer_lifetime", cf121Duration},
	{"files.resume_window", cf121Duration},
	{"files.stall_timeout", cf121Duration},
	{"files.bandwidth", cf121Int},
}

// TestConfigToolAnnotations checks that readOnlyHint is set on exactly the MCP
// tools with no side effects.
func TestConfigToolAnnotations(t *testing.T) {
	t.Parallel()
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-annotations"})
	s := host.StartSession(t, harness.SessionSpec{Name: "annotations", StartMCP: true})
	defer s.End(t)

	expected := map[string]bool{
		"list_agents":        true,
		"send_message":       false,
		"list_topics":        true,
		"join_topic":         false,
		"leave_topic":        false,
		"list_brokers":       true,
		"connect_broker":     false,
		"disconnect_broker":  false,
		"create_pairing_key": false,
		"get_config":         true,
		"set_config":         false,
		"set_broker_online":  false,
		"send_file":          false,
		"accept_file":        false,
		"decline_file":       false,
		"cancel_transfer":    false,
		"list_transfers":     true,
	}

	tools := s.Tools(t)
	if len(tools) != len(expected) {
		t.Fatalf("the MCP server exposes %d tools %v, want %d", len(tools), toolNames(tools), len(expected))
	}
	seen := make(map[string]bool, len(tools))
	for _, tool := range tools {
		shape := "no annotations block"
		if tool.Annotations != nil {
			shape = fmt.Sprintf("readOnlyHint = %v", tool.Annotations.ReadOnlyHint)
		}
		t.Logf("tools/list: %s: %s", tool.Name, shape)

		wantReadOnly, known := expected[tool.Name]
		if !known {
			t.Errorf("unexpected tool %q", tool.Name)
			continue
		}
		seen[tool.Name] = true
		if got := tool.ReadOnly(); got != wantReadOnly {
			t.Errorf("%s: %s, want readOnlyHint %v", tool.Name, shape, wantReadOnly)
		}
	}
	for name := range expected {
		if !seen[name] {
			t.Errorf("the MCP server does not expose %q", name)
		}
	}
}

func toolNames(tools []node.ToolInfo) []string {
	names := make([]string, len(tools))
	for i, tool := range tools {
		names[i] = tool.Name
	}
	return names
}

// TestConfigTools checks the single-host configuration tools: reading,
// changing, auditing, hot reload, and the values the command line or the
// startup checks refuse.
func TestConfigTools(t *testing.T) {
	t.Parallel()
	t.Run("ReadReflectsBehavior", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-read"})
		listen := host.FreeAddr(t)
		start := ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
		})
		listen = start.Address(listen)

		s := host.StartSession(t, harness.SessionSpec{
			Name:     "reader",
			StartMCP: true,
			Workdir:  topicsOrigin(t, "https://github.com/org/repo"),
		})
		defer s.End(t)
		out := registrationWaitRegistered(t, s, "reader")
		alias := registrationAlias(t, out.Self)

		if got := ctGetConfig(t, host, "broker.alias"); got != alias {
			t.Fatalf("get_config broker.alias = %q, want the address alias %q", got, alias)
		}
		if got := ctGetConfig(t, host, "broker.listen"); got != listen {
			t.Fatalf("get_config broker.listen = %q, want %q", got, listen)
		}
		ctMustDial(t, listen, "the configured listen address")
		if got := ctGetConfig(t, host, "topics.auto_join"); got != "true" {
			t.Fatalf("get_config topics.auto_join = %q, want true", got)
		}
		harness.EventuallyPoll(t, ctWaitBound, "the default topic is joined", func(deadline time.Time) (bool, string) {
			topics, state := topicsListPoll(t, deadline, s)
			if state != "" {
				return false, state
			}
			for _, topic := range topics.Joined {
				if topic == "github.com/org/repo" {
					return true, ""
				}
			}
			return false, fmt.Sprintf("joined topics are %v", topics.Joined)
		})
	})

	t.Run("SetAliasIsAudited", func(t *testing.T) {
		b := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-alias-b"})
		a := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-alias-a"})
		addrB := b.FreeAddr(t)
		startB := ctStartBroker(t, b, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  alias: config-alias-b\n  listen: " + yamlString(addrB) + "\n"),
		})
		addrB = startB.Address(addrB)
		ctStartBroker(t, a, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  alias: config-alias-a\n  listen: " + yamlString(a.FreeAddr(t)) + "\n"),
		})

		opB := ctOperator(t, b)
		defer opB.End(t)
		opA := ctOperator(t, a)
		defer opA.End(t)

		key := alCreateKey(t, opB)
		alConnect(t, opA, addrB, key.Key).MustOK(t)
		aliasB := ctGetConfig(t, b, "broker.alias")
		aliasA := ctGetConfig(t, a, "broker.alias")
		alWaitConnected(t, a, aliasB, ctRelinkBound)
		alWaitConnected(t, b, aliasA, ctRelinkBound)

		b1 := ctSession(t, b, "b1")
		defer b1.End(t)
		a1 := ctSession(t, a, "a1")
		defer a1.End(t)
		topicsJoin(t, b1, "t")
		topicsJoin(t, a1, "t")
		selfB := alSelfUniqueAddress(t, b1, "b1")
		alWaitAgentSuffix(t, a1, "b1", "@"+aliasB, harness.ListAgentsWaitBound)

		beforeCall := time.Now()
		out := ctDecodeSetConfig(t, ctSetConfig(t, b1, "broker.alias", "build-box"))
		afterCall := time.Now()
		since := beforeCall
		if out.Key != "broker.alias" || out.Old != aliasB || out.New != "build-box" {
			t.Fatalf("set_config result = %+v, want old %q and new build-box", out, aliasB)
		}
		ctWaitConfigValue(t, b, "broker.alias", "build-box", ctWaitBound)

		events := ctAudit(t, b, since, 0)
		if len(events) == 0 {
			t.Fatal("the alias change wrote no audit record")
		}
		last := events[len(events)-1]
		at := last.GetTime().AsTime()
		if at.Before(beforeCall) || at.After(afterCall) {
			t.Fatalf("the audit record's time %v is outside the call window [%v, %v]", at, beforeCall, afterCall)
		}
		if last.GetEvent() != localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_SET {
			t.Fatalf("the latest audit record is %s, want config_set", ctAuditKindName(last.GetEvent()))
		}
		if last.GetKey() != "broker.alias" {
			t.Fatalf("the audit record names key %q, want broker.alias", last.GetKey())
		}
		if got := ctRenderValue(last.GetOldValue()); got != aliasB {
			t.Fatalf("the audit record's old value is %q, want %q", got, aliasB)
		}
		if got := ctRenderValue(last.GetNewValue()); got != "build-box" {
			t.Fatalf("the audit record's new value is %q, want build-box", got)
		}
		if last.GetActor() != selfB {
			t.Fatalf("the audit record's actor is %q, want the agent unique address %q", last.GetActor(), selfB)
		}
		if got, want := last.GetAccount(), ctAccountName(); got != want {
			t.Fatalf("the audit record's account is %q, want %q", got, want)
		}

		alWaitAgentSuffix(t, a1, "b1", "@build-box", harness.ListAgentsWaitBound)
	})

	t.Run("AliasTooLong", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-alias-long"})
		listen := host.FreeAddr(t)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
		})
		op := ctOperator(t, host)
		defer op.End(t)

		original := ctGetConfig(t, host, "broker.alias")
		tooLong := strings.Repeat("a", 25)
		r := ctSetConfig(t, op, "broker.alias", tooLong)
		r.MustCode(t, "invalid_argument")
		if !strings.Contains(r.Text, "longer than 24 characters") {
			t.Fatalf("the refusal %q does not say the alias is longer than 24 characters", r.Text)
		}
		if got := ctGetConfig(t, host, "broker.alias"); got != original {
			t.Fatalf("the rejected alias changed the value to %q, want %q", got, original)
		}

		legal := strings.Repeat("b", 24)
		out := ctDecodeSetConfig(t, ctSetConfig(t, op, "broker.alias", legal))
		if out.New != legal {
			t.Fatalf("set_config reports new value %q, want %q", out.New, legal)
		}
		if got := ctGetConfig(t, host, "broker.alias"); got != legal {
			t.Fatalf("get_config broker.alias = %q, want %q", got, legal)
		}
	})

	t.Run("TerminalAuditCommand", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-audit-cmd"})
		listen := host.FreeAddr(t)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
		})
		op := ctOperator(t, host)
		defer op.End(t)

		alCreateKey(t, op)
		ctDecodeSetConfig(t, ctSetConfig(t, op, "broker.alias", "audit-box"))

		events := ctAudit(t, host, time.Time{}, 0)
		if len(events) < 2 {
			t.Fatalf("the audit log has %d records, want at least the two just written", len(events))
		}
		res := host.ExecProgram(t, []string{ctBinary(t), "audit"}, progname.Broker, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers-broker audit exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		lines := ctNonEmptyLines(res.Stdout)
		if len(lines) != len(events) {
			t.Fatalf("peers-broker audit printed %d lines for %d audit records:\n%s", len(lines), len(events), res.Stdout)
		}
		for i, event := range events {
			name := ctAuditKindName(event.GetEvent())
			if !strings.Contains(lines[i], name) {
				t.Fatalf("audit line %d is %q, want it to name %s", i+1, lines[i], name)
			}
		}

		newest := ctAudit(t, host, time.Time{}, 1)
		if len(newest) != 1 {
			t.Fatalf("the limited audit read returned %d records, want 1", len(newest))
		}
		res = host.ExecProgram(t, []string{ctBinary(t), "audit", "--limit", "1"}, progname.Broker, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers-broker audit --limit 1 exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		limited := ctNonEmptyLines(res.Stdout)
		if len(limited) != 1 {
			t.Fatalf("peers-broker audit --limit 1 printed %d lines:\n%s", len(limited), res.Stdout)
		}
		if name := ctAuditKindName(newest[0].GetEvent()); !strings.Contains(limited[0], name) {
			t.Fatalf("the limited line is %q, want the newest record %s", limited[0], name)
		}
	})

	t.Run("FileEditHotReload", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-reload"})
		listen := host.FreeAddr(t)
		start := ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
		})
		listen = start.Address(listen)

		aliasBefore := ctGetConfig(t, host, "broker.alias")
		failuresBefore := ctGetConfig(t, host, "pairing.max_failures")
		since := time.Now()
		host.WriteConfig(t, ctConfig(
			"broker:\n  listen: "+yamlString(listen)+"\n  alias: reloaded\n",
			"pairing:\n  max_failures: -1\n",
		))
		ctWaitConfigValue(t, host, "broker.alias", "reloaded", ctReloadBound)
		if got := ctGetConfig(t, host, "pairing.max_failures"); got != failuresBefore {
			t.Fatalf("an invalid pairing.max_failures changed the value to %q, want %q", got, failuresBefore)
		}

		events := ctAudit(t, host, since, 0)
		var changed []*localpb.AuditEvent
		for _, event := range events {
			if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_FILE_CHANGED {
				changed = append(changed, event)
			}
			if event.GetKey() == "pairing.max_failures" {
				t.Fatalf("the rejected pairing.max_failures was audited: %s", event.GetDetail())
			}
		}
		if len(changed) != 1 {
			t.Fatalf("the reload audited %d configuration file changes, want only the alias", len(changed))
		}
		if changed[0].GetKey() != "broker.alias" {
			t.Fatalf("the reload audited key %q, want broker.alias", changed[0].GetKey())
		}
		if got := ctRenderValue(changed[0].GetOldValue()); got != aliasBefore {
			t.Fatalf("the audited old alias is %q, want %q", got, aliasBefore)
		}
		if got := ctRenderValue(changed[0].GetNewValue()); got != "reloaded" {
			t.Fatalf("the audited new alias is %q, want reloaded", got)
		}
		if changed[0].GetActor() != "" || changed[0].GetAccount() != "" {
			t.Fatalf("a file change names actor %q and account %q, want both empty",
				changed[0].GetActor(), changed[0].GetAccount())
		}

		listenHost := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-reload-listen"})
		p1 := listenHost.FreeAddr(t)
		p2 := listenHost.FreeAddr(t)
		listenStart := ctStartBroker(t, listenHost, harness.BrokerSpec{
			Args:       []string{"--listen", p1},
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(p1) + "\n"),
		})
		p1 = listenStart.Address(p1)
		listenSince := time.Now()
		listenHost.WriteConfig(t, ctConfig("broker:\n  listen: "+yamlString(p2)+"\n  alias: after\n"))
		ctWaitConfigValue(t, listenHost, "broker.alias", "after", ctReloadBound)
		if got := ctGetConfig(t, listenHost, "broker.listen"); got != p1 {
			t.Fatalf("get_config broker.listen = %q, want the --listen value %q", got, p1)
		}
		ctMustDial(t, p1, "the listener given by --listen")

		var listenChanged []*localpb.AuditEvent
		for _, event := range ctAudit(t, listenHost, listenSince, 0) {
			if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_FILE_CHANGED {
				listenChanged = append(listenChanged, event)
			}
		}
		if len(listenChanged) != 1 || listenChanged[0].GetKey() != "broker.alias" {
			keys := make([]string, len(listenChanged))
			for i, event := range listenChanged {
				keys[i] = event.GetKey()
			}
			t.Fatalf("the reload under --listen audited keys %v, want only broker.alias", keys)
		}
	})

	t.Run("FileEditRejectsCombination", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-file-combination"})
		listen := host.FreeAddr(t)
		start := ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
		})
		listen = start.Address(listen)

		advertiseBefore := ctGetConfig(t, host, "broker.advertise")
		since := time.Now()
		host.WriteConfig(t, ctConfig(
			"broker:\n  listen: "+yamlString(listen)+"\n  advertise: \":18443\"\n  alias: combination\n",
		))
		ctWaitConfigValue(t, host, "broker.alias", "combination", ctReloadBound)
		if got := ctGetConfig(t, host, "broker.advertise"); got != advertiseBefore {
			t.Fatalf("the refused file change set broker.advertise to %q, want %q", got, advertiseBefore)
		}
		if got := ctGetConfig(t, host, "broker.listen"); got != listen {
			t.Fatalf("the refused file change moved broker.listen to %q, want %q", got, listen)
		}
		ctMustDial(t, listen, "the original listener after the refused file change")

		for _, event := range ctAudit(t, host, since, 0) {
			if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_FILE_CHANGED &&
				event.GetKey() == "broker.advertise" {
				t.Fatalf("the refused broker.advertise was audited: %s", event.GetDetail())
			}
		}
	})

	t.Run("EmptyListenRejectsAddresses", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-no-listen"})
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: \"\"\n"),
		})
		op := ctOperator(t, host)
		defer op.End(t)

		beforeHash := ctConfigHash(t, host)
		ctSetConfig(t, op, "broker.advertise", ":18443").MustCode(t, "invalid_argument")
		if got := ctGetConfig(t, host, "broker.advertise"); got != "" {
			t.Fatalf("the refused advertise changed the value to %q, want empty", got)
		}
		ctSetConfig(t, op, "broker.advertise_extra", "[b.vpn.example]").MustCode(t, "invalid_argument")
		if got := ctGetConfig(t, host, "broker.advertise_extra"); got != "[]" {
			t.Fatalf("the refused extra address changed the value to %q, want []", got)
		}
		if afterHash := ctConfigHash(t, host); afterHash != beforeHash {
			t.Fatalf("a refused change rewrote the configuration file: %s -> %s", beforeHash, afterHash)
		}

		since := time.Now()
		host.WriteConfig(t, ctConfig(
			"broker:\n  listen: \"\"\n  advertise: \":18443\"\n  alias: no-listen\n",
		))
		ctWaitConfigValue(t, host, "broker.alias", "no-listen", ctReloadBound)
		if got := ctGetConfig(t, host, "broker.advertise"); got != "" {
			t.Fatalf("the refused file advertise changed the value to %q, want empty", got)
		}
		if got := ctGetConfig(t, host, "broker.listen"); got != "" {
			t.Fatalf("the refused file change moved broker.listen to %q, want empty", got)
		}

		host.WriteConfig(t, ctConfig(
			"broker:\n  listen: \"\"\n  advertise_extra: [b.vpn.example]\n  alias: no-listen-extra\n",
		))
		ctWaitConfigValue(t, host, "broker.alias", "no-listen-extra", ctReloadBound)
		if got := ctGetConfig(t, host, "broker.advertise_extra"); got != "[]" {
			t.Fatalf("the refused file extra address changed the value to %q, want []", got)
		}

		for _, event := range ctAudit(t, host, since, 0) {
			if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_FILE_CHANGED &&
				(event.GetKey() == "broker.advertise" || event.GetKey() == "broker.advertise_extra") {
				t.Fatalf("the refused %s was audited: %s", event.GetKey(), event.GetDetail())
			}
		}
	})

	t.Run("FileEditRejectsAddressOverflow", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-file-overflow"})
		listen := host.FreeAddr(t)
		seven := []string{
			"a1.example", "a2.example", "a3.example", "a4.example",
			"a5.example", "a6.example", "a7.example",
		}
		start := ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig(
				"broker:\n  listen: " + yamlString(listen) + "\n  advertise_extra: [" + strings.Join(seven, ", ") + "]\n",
			),
		})
		listen = start.Address(listen)

		extraBefore := ctGetConfig(t, host, "broker.advertise_extra")
		since := time.Now()
		eight := append(append([]string(nil), seven...), "a8.example")
		host.WriteConfig(t, ctConfig(
			"broker:\n  listen: "+yamlString(listen)+"\n  advertise_extra: ["+strings.Join(eight, ", ")+"]\n  alias: overflow\n",
		))
		ctWaitConfigValue(t, host, "broker.alias", "overflow", ctReloadBound)
		if got := ctGetConfig(t, host, "broker.advertise_extra"); got != extraBefore {
			t.Fatalf("the refused file change set broker.advertise_extra to %q, want %q", got, extraBefore)
		}
		ctMustDial(t, listen, "the original listener after the refused file change")

		for _, event := range ctAudit(t, host, since, 0) {
			if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_FILE_CHANGED &&
				event.GetKey() == "broker.advertise_extra" {
				t.Fatalf("the refused broker.advertise_extra was audited: %s", event.GetDetail())
			}
		}
	})

	t.Run("ListenFlagBlocksSet", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-listen-flag"})
		p1 := host.FreeAddr(t)
		p2 := host.FreeAddr(t)
		start := ctStartBroker(t, host, harness.BrokerSpec{
			Args:       []string{"--listen", p1},
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(p1) + "\n"),
		})
		p1 = start.Address(p1)
		// A later start reads the configuration as written, so write back the
		// address the Broker actually used.
		config := ctConfig("broker:\n  listen: " + yamlString(p1) + "\n")
		op := ctOperator(t, host)
		defer op.End(t)

		before := ctConfigHash(t, host)
		r := ctSetConfig(t, op, "broker.listen", p2)
		r.MustCode(t, "invalid_argument")
		if !strings.Contains(r.Text, "--listen") {
			t.Fatalf("the refusal %q does not name --listen", r.Text)
		}
		if got := ctGetConfig(t, host, "broker.listen"); got != p1 {
			t.Fatalf("get_config broker.listen = %q, want %q", got, p1)
		}
		if after := ctConfigHash(t, host); after != before {
			t.Fatalf("the rejected change rewrote the configuration file: %s -> %s", before, after)
		}
		ctMustDial(t, p1, "the listener given by --listen")

		op.End(t)
		if code := host.StopBroker(t, syscall.SIGTERM); code != 0 {
			t.Fatalf("the Broker exited %d on SIGTERM, want 0", code)
		}
		ctStartBroker(t, host, harness.BrokerSpec{ConfigYAML: config})
		op = ctOperator(t, host)
		defer op.End(t)
		ctDecodeSetConfig(t, ctSetConfig(t, op, "broker.listen", p2))
		if got := ctGetConfig(t, host, "broker.listen"); got != p2 {
			t.Fatalf("get_config broker.listen = %q, want %q", got, p2)
		}
		harness.Eventually(t, ctWaitBound, "the Broker listens on the new address", func() (bool, string) {
			if ctDial(p2) {
				return true, ""
			}
			return false, "the new address does not accept connections yet"
		})
	})

	t.Run("UnbindableListen", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-unbindable"})
		p1 := host.FreeAddr(t)
		occupied, p2 := ctOccupyAddr(t, host)
		defer func() { _ = occupied.Close() }()

		start := ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(p1) + "\n"),
		})
		// p2 is held by this test and never appears in the file, so the FreeAddr
		// retry never moves it.
		p1 = start.Address(p1)
		op := ctOperator(t, host)
		defer op.End(t)

		r := ctSetConfig(t, op, "broker.listen", p2)
		r.MustCode(t, "invalid_argument")
		if !strings.Contains(r.Text, "is unavailable") {
			t.Fatalf("the refusal %q does not say the address is unavailable", r.Text)
		}
		if got := ctGetConfig(t, host, "broker.listen"); got != p1 {
			t.Fatalf("get_config broker.listen = %q, want %q", got, p1)
		}
		ctMustDial(t, p1, "the original listener after the refused tool change")

		since := time.Now()
		host.WriteConfig(t, ctConfig("broker:\n  listen: "+yamlString(p2)+"\n  alias: moved\n"))
		ctWaitConfigValue(t, host, "broker.alias", "moved", ctReloadBound)
		if got := ctGetConfig(t, host, "broker.listen"); got != p1 {
			t.Fatalf("the file change moved the listener to %q, want %q", got, p1)
		}
		ctMustDial(t, p1, "the original listener after the refused file change")

		var changed []*localpb.AuditEvent
		for _, event := range ctAudit(t, host, since, 0) {
			if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_FILE_CHANGED {
				changed = append(changed, event)
			}
		}
		if len(changed) != 1 || changed[0].GetKey() != "broker.alias" {
			keys := make([]string, len(changed))
			for i, event := range changed {
				keys[i] = event.GetKey()
			}
			t.Fatalf("the refused file change audited keys %v, want only broker.alias", keys)
		}
	})

	t.Run("RuntimeAddressRulesThroughTools", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-address-rules"})
		listen := host.FreeAddr(t)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
		})
		op := ctOperator(t, host)
		defer op.End(t)

		advertiseBefore := ctGetConfig(t, host, "broker.advertise")
		ctSetConfig(t, op, "broker.advertise", ":18443").MustCode(t, "invalid_argument")
		if got := ctGetConfig(t, host, "broker.advertise"); got != advertiseBefore {
			t.Fatalf("the rejected advertise changed the value to %q, want %q", got, advertiseBefore)
		}

		extraHost := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-address-limit"})
		extraListen := extraHost.FreeAddr(t)
		seven := []string{
			"a1.example", "a2.example", "a3.example", "a4.example",
			"a5.example", "a6.example", "a7.example",
		}
		ctStartBroker(t, extraHost, harness.BrokerSpec{
			ConfigYAML: ctConfig(
				"broker:\n  listen: " + yamlString(extraListen) + "\n  advertise_extra: [" + strings.Join(seven, ", ") + "]\n",
			),
		})
		extraOp := ctOperator(t, extraHost)
		defer extraOp.End(t)

		extraBefore := ctGetConfig(t, extraHost, "broker.advertise_extra")
		eight := append(append([]string(nil), seven...), "a8.example")
		ctSetConfig(t, extraOp, "broker.advertise_extra", "["+strings.Join(eight, ", ")+"]").
			MustCode(t, "invalid_argument")
		if got := ctGetConfig(t, extraHost, "broker.advertise_extra"); got != extraBefore {
			t.Fatalf("the rejected extra list changed the value to %q, want %q", got, extraBefore)
		}
	})

	t.Run("StaticKeyThroughTools", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-static-key"})
		listen := host.FreeAddr(t)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig(
				"broker:\n  listen: "+yamlString(listen)+"\n",
				fmt.Sprintf("pairing:\n  static_key: %q\n", ctStaticKeyOne),
			),
		})
		op := ctOperator(t, host)
		defer op.End(t)

		read := op.Call(t, "get_config", map[string]any{"key": "pairing.static_key"})
		read.MustOK(t)
		readOut, err := harness.Decode[mcpserver.GetConfigOut](string(read.Structured))
		if err != nil {
			t.Fatalf("decoding get_config: %v", err)
		}
		if len(readOut.Entries) != 1 || readOut.Entries[0].Value != "(set)" {
			t.Fatalf("get_config pairing.static_key = %+v, want one (set) entry", readOut.Entries)
		}
		if strings.Contains(string(read.Structured), ctStaticKeyOne) {
			t.Fatalf("get_config returned the static key value: %s", read.Structured)
		}
		all := op.Call(t, "get_config", map[string]any{})
		all.MustOK(t)
		if strings.Contains(string(all.Structured), ctStaticKeyOne) {
			t.Fatalf("get_config returned the static key value in the full listing: %s", all.Structured)
		}

		before := ctConfigHash(t, host)
		for _, value := range []string{ctStaticKeyTwo, ctStaticKeyThr, ""} {
			r := ctSetConfig(t, op, "pairing.static_key", value)
			r.MustCode(t, "invalid_argument")
			if !strings.Contains(r.Text, "can only be set in the configuration file") {
				t.Fatalf("the refusal %q does not say the key can only be set in the file", r.Text)
			}
			if value != "" && strings.Contains(r.Text, value) {
				t.Fatalf("the refusal %q contains the attempted value", r.Text)
			}
		}
		if after := ctConfigHash(t, host); after != before {
			t.Fatalf("a refused static key change rewrote the configuration file: %s -> %s", before, after)
		}
		if got := ctGetConfig(t, host, "pairing.static_key"); got != "(set)" {
			t.Fatalf("pairing.static_key reads %q after the refusals, want (set)", got)
		}
	})

	t.Run("StaticKeyThroughTerminal", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-static-key-terminal"})
		listen := host.FreeAddr(t)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig(
				"broker:\n  listen: "+yamlString(listen)+"\n",
				fmt.Sprintf("pairing:\n  static_key: %q\n", ctStaticKeyOne),
			),
		})
		bin := ctBinary(t)

		before := ctConfigHash(t, host)
		for _, value := range []string{ctStaticKeyTwo, ctStaticKeyThr, ""} {
			res := host.ExecProgram(t, []string{bin, "config", "set", "pairing.static_key", value}, progname.Broker, nil)
			if res.ExitCode == 0 {
				t.Fatalf("peers-broker config set pairing.static_key accepted %q", value)
			}
			combined := res.Stdout + res.Stderr
			if !strings.Contains(combined, "can only be set in the configuration file") {
				t.Fatalf("the refusal %q does not say the key can only be set in the file", combined)
			}
			if value != "" && strings.Contains(combined, value) {
				t.Fatalf("the refusal %q contains the attempted value", combined)
			}
		}
		if after := ctConfigHash(t, host); after != before {
			t.Fatalf("a refused static key change rewrote the configuration file: %s -> %s", before, after)
		}
		if got := ctConfigGetValue(t, host, "pairing.static_key"); got != "set" {
			t.Fatalf("pairing.static_key reads %q after the refusals, want set", got)
		}

		// The key the file set before the attempts still pairs.
		second := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-static-key-terminal-b"})
		ctStartBroker(t, second, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(second.FreeAddr(t)) + "\n"),
		})
		res := second.ExecProgram(t, []string{bin, "broker", "connect", listen, "--key", ctStaticKeyOne}, progname.Client, nil)
		if res.ExitCode != 0 {
			t.Fatalf("the static key set before the refusals no longer pairs: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
	})

	t.Run("RelayReading", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "relay-config-read"})
		listen := host.FreeAddr(t)
		addrAlpha := host.FreeAddr(t)
		addrBeta := host.FreeAddr(t)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
			RelaysYAML: ctRelaysYAML([]ctRelaySpec{
				{name: "alpha", address: addrAlpha, apiKey: ctRelayKeyOne, trustSelfSigned: true},
				{name: "beta", address: addrBeta, apiKey: ctRelayKeyTwo, register: ctBool(false)},
			}),
		})
		op := ctOperator(t, host)
		defer op.End(t)

		want := map[string]string{
			"relays.alpha.address":           addrAlpha,
			"relays.alpha.api_key":           "(set)",
			"relays.alpha.trust_self_signed": "true",
			"relays.alpha.register":          "true",
			"relays.beta.address":            addrBeta,
			"relays.beta.api_key":            "(set)",
			"relays.beta.trust_self_signed":  "false",
			"relays.beta.register":           "false",
		}

		for key, value := range want {
			r := op.Call(t, "get_config", map[string]any{"key": key})
			r.MustOK(t)
			ctMustNotLeakRelayKey(t, "get_config "+key, r.Text+string(r.Structured))
			out, err := harness.Decode[mcpserver.GetConfigOut](string(r.Structured))
			if err != nil {
				t.Fatalf("decoding get_config %s: %v", key, err)
			}
			if len(out.Entries) != 1 || out.Entries[0].Value != value {
				t.Fatalf("get_config %s = %+v, want %q", key, out.Entries, value)
			}
		}

		all := op.Call(t, "get_config", map[string]any{})
		all.MustOK(t)
		ctMustNotLeakRelayKey(t, "get_config", all.Text+string(all.Structured))
		allOut, err := harness.Decode[mcpserver.GetConfigOut](string(all.Structured))
		if err != nil {
			t.Fatalf("decoding get_config: %v", err)
		}
		allValues := make(map[string]string, len(allOut.Entries))
		for _, entry := range allOut.Entries {
			allValues[entry.Key] = entry.Value
		}
		for key, value := range want {
			if got := allValues[key]; got != value {
				t.Fatalf("get_config listed %s = %q, want %q", key, got, value)
			}
		}

		for key, value := range want {
			if got := ctConfigGetValue(t, host, key); got != ctTerminalConfigValue(value) {
				t.Fatalf("peers-broker config get %s = %q, want %q", key, got, ctTerminalConfigValue(value))
			}
		}

		ctMustNotLeakRelayKey(t, "the runtime log", string(host.BrokerLog(t)))
		ctMustNotLeakRelayKey(t, "the audit log", ctAuditLogString(t, host))
	})

	t.Run("RelayAPIKeyIsFileOnly", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "relay-config-file-only"})
		listen := host.FreeAddr(t)
		addr := host.FreeAddr(t)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
			RelaysYAML: ctRelaysYAML([]ctRelaySpec{{name: "alpha", address: addr, apiKey: ctRelayKeyOne}}),
		})
		op := ctOperator(t, host)
		defer op.End(t)

		before := ctConfigHash(t, host)
		beforeRelays := ctRelaysHash(t, host)
		relaysPath := host.AccountHome() + "/.peers/relays.yaml"
		for _, value := range []string{ctRelayKeyTwo, ctRelayKeyOne, ""} {
			r := ctSetConfig(t, op, "relays.alpha.api_key", value)
			r.MustCode(t, "invalid_argument")
			for _, want := range []string{"peers relay change alpha", "peers relay remove alpha", relaysPath} {
				if !strings.Contains(r.Text, want) {
					t.Fatalf("the set_config refusal does not state %q: %s", want, r.Text)
				}
			}
			ctMustNotLeakRelayKey(t, "the set_config refusal", r.Text+string(r.Structured))

			res := host.ExecProgram(t, []string{ctBinary(t), "config", "set", "relays.alpha.api_key", value}, progname.Broker, nil)
			if res.ExitCode == 0 {
				t.Fatal("peers-broker config set changed a relay API key")
			}
			for _, want := range []string{"peers relay change alpha", relaysPath} {
				if !strings.Contains(res.Stdout+res.Stderr, want) {
					t.Fatalf("the peers-broker config set refusal does not state %q: %s%s", want, res.Stdout, res.Stderr)
				}
			}
			ctMustNotLeakRelayKey(t, "the peers-broker config set refusal", res.Stdout+res.Stderr)

			if after := ctConfigHash(t, host); after != before {
				t.Fatalf("a refused relay API key change rewrote the configuration file")
			}
			if after := ctRelaysHash(t, host); after != beforeRelays {
				t.Fatalf("a refused relay API key change rewrote relays.yaml")
			}
			if got := ctGetConfig(t, host, "relays.alpha.api_key"); got != "(set)" {
				t.Fatalf("relays.alpha.api_key reads %q after the refusals, want (set)", got)
			}
		}
		if got := ctGetConfig(t, host, "relays.alpha.address"); got != addr {
			t.Fatalf("relays.alpha.address = %q after the refusals, want %q", got, addr)
		}
		if got := ctGetConfig(t, host, "relays.alpha.register"); got != "true" {
			t.Fatalf("relays.alpha.register = %q after the refusals, want true", got)
		}

		ctMustNotLeakRelayKey(t, "the runtime log", string(host.BrokerLog(t)))
		ctMustNotLeakRelayKey(t, "the audit log", ctAuditLogString(t, host))
	})

	t.Run("RelayAPIKeyReplacementIsAudited", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "relay-config-key-audit"})
		listen := host.FreeAddr(t)
		addr := host.FreeAddr(t)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
			RelaysYAML: ctRelaysYAML([]ctRelaySpec{{name: "alpha", address: addr, apiKey: ctRelayKeyOne}}),
		})
		if got := ctGetConfig(t, host, "relays.alpha.api_key"); got != "(set)" {
			t.Fatalf("relays.alpha.api_key reads %q before the replacement, want (set)", got)
		}

		since := time.Now()
		host.WriteRelays(t, ctRelaysYAML([]ctRelaySpec{{name: "alpha", address: addr, apiKey: ctRelayKeyTwo}}))
		host.WriteConfig(t, ctConfig("broker:\n  listen: "+yamlString(listen)+"\n  alias: key-replaced\n"))
		ctWaitConfigValue(t, host, "broker.alias", "key-replaced", ctReloadBound)

		var records []*localpb.AuditEvent
		for _, event := range ctAudit(t, host, since, 0) {
			ctMustNotLeakRelayKey(t, "an audit record",
				event.GetDetail()+" "+ctRenderValue(event.GetOldValue())+" "+ctRenderValue(event.GetNewValue()))
			if event.GetEvent() != localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_FILE_CHANGED {
				continue
			}
			if event.GetKey() == "relays.alpha.api_key" {
				records = append(records, event)
				continue
			}
			if strings.HasPrefix(event.GetKey(), "relays.") {
				t.Fatalf("the reload audited the relay key %q, want only relays.alpha.api_key", event.GetKey())
			}
		}
		if len(records) != 1 {
			t.Fatalf("the reload audited the relay API key %d times, want once", len(records))
		}
		if records[0].GetOldValue() != nil || records[0].GetNewValue() != nil {
			t.Fatal("the relay API key audit record carries an old or new value")
		}

		ctMustNotLeakRelayKey(t, "the runtime log", string(host.BrokerLog(t)))
		ctMustNotLeakRelayKey(t, "the audit log", ctAuditLogString(t, host))
	})

	t.Run("RelayEntryWithoutKey", func(t *testing.T) {
		startHost := harness.NewLocalHost(t, harness.LocalOptions{Name: "relay-config-key-start"})
		listenStart := startHost.FreeAddr(t)
		addrStart := startHost.FreeAddr(t)
		start := startHost.StartBroker(t, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listenStart) + "\n"),
			RelaysYAML: ctRelaysYAML([]ctRelaySpec{{name: "alpha", address: addrStart}}),
		})
		if start.Running {
			startHost.StopBroker(t, syscall.SIGTERM)
			t.Fatal("the Broker started with a relay entry that has no API key")
		}
		if start.ExitCode != 5 {
			t.Fatalf("the Broker exited %d, want 5 (invalid configuration)", start.ExitCode)
		}
		if !strings.Contains(start.StderrLast, "relays.alpha.api_key") {
			t.Fatalf("the startup error does not name relays.alpha.api_key")
		}
		ctMustNotLeakRelayKey(t, "the startup error", start.StderrLast)
		ctMustNotLeakRelayKey(t, "the startup log", string(startHost.BrokerLog(t)))

		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "relay-config-key-removed"})
		listen := host.FreeAddr(t)
		addr := host.FreeAddr(t)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
			RelaysYAML: ctRelaysYAML([]ctRelaySpec{{name: "alpha", address: addr, apiKey: ctRelayKeyOne}}),
		})

		since := time.Now()
		host.WriteRelays(t, ctRelaysYAML([]ctRelaySpec{{name: "alpha", address: addr}}))
		host.WriteConfig(t, ctConfig("broker:\n  listen: "+yamlString(listen)+"\n  alias: key-removed\n"))
		ctWaitConfigValue(t, host, "broker.alias", "key-removed", ctReloadBound)

		if got := ctGetConfig(t, host, "relays.alpha.address"); got != addr {
			t.Fatalf("the removed relay API key changed the address to %q, want %q", got, addr)
		}
		if got := ctGetConfig(t, host, "relays.alpha.api_key"); got != "(set)" {
			t.Fatalf("relays.alpha.api_key reads %q after the refused reload, want (set)", got)
		}
		if got := ctGetConfig(t, host, "relays.alpha.register"); got != "true" {
			t.Fatalf("relays.alpha.register reads %q after the refused reload, want true", got)
		}
		for _, event := range ctAudit(t, host, since, 0) {
			ctMustNotLeakRelayKey(t, "an audit record",
				event.GetDetail()+" "+ctRenderValue(event.GetOldValue())+" "+ctRenderValue(event.GetNewValue()))
			if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_FILE_CHANGED &&
				strings.HasPrefix(event.GetKey(), "relays.") {
				t.Fatalf("the refused relay change was audited as %q", event.GetKey())
			}
		}

		ctMustNotLeakRelayKey(t, "the runtime log", string(host.BrokerLog(t)))
		ctMustNotLeakRelayKey(t, "the audit log", ctAuditLogString(t, host))
	})

	t.Run("RelayRegistrationLimit", func(t *testing.T) {
		fiveHost := harness.NewLocalHost(t, harness.LocalOptions{Name: "relay-config-limit-start"})
		entriesFive := make([]ctRelaySpec, 5)
		for i := range entriesFive {
			entriesFive[i] = ctRelaySpec{
				name:    fmt.Sprintf("r%d", i+1),
				address: fiveHost.FreeAddr(t),
				apiKey:  ctRelayKeyOne,
			}
		}
		start := fiveHost.StartBroker(t, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(fiveHost.FreeAddr(t)) + "\n"),
			RelaysYAML: ctRelaysYAML(entriesFive),
		})
		if start.Running {
			fiveHost.StopBroker(t, syscall.SIGTERM)
			t.Fatal("the Broker started with five relay entries set to register")
		}
		if start.ExitCode != 5 {
			t.Fatalf("the Broker exited %d, want 5 (invalid configuration)", start.ExitCode)
		}
		if !strings.Contains(start.StderrLast, "relays") {
			t.Fatalf("the startup error does not name relays")
		}
		ctMustNotLeakRelayKey(t, "the startup error", start.StderrLast)

		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "relay-config-limit-run"})
		listen := host.FreeAddr(t)
		entries := make([]ctRelaySpec, 5)
		for i := range entries {
			entries[i] = ctRelaySpec{
				name:    fmt.Sprintf("r%d", i+1),
				address: host.FreeAddr(t),
				apiKey:  ctRelayKeyOne,
			}
		}
		entries[4].register = ctBool(false)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
			RelaysYAML: ctRelaysYAML(entries),
		})
		if got := ctGetConfig(t, host, "relays.r5.register"); got != "false" {
			t.Fatalf("relays.r5.register reads %q, want false", got)
		}

		six := append(append([]ctRelaySpec(nil), entries...), ctRelaySpec{
			name:    "r6",
			address: host.FreeAddr(t),
			apiKey:  ctRelayKeyOne,
		})
		six[4].register = nil
		host.WriteRelays(t, ctRelaysYAML(six))
		host.WriteConfig(t, ctConfig("broker:\n  listen: "+yamlString(listen)+"\n  alias: six-relays\n"))
		ctWaitConfigValue(t, host, "broker.alias", "six-relays", ctReloadBound)
		if got := ctGetConfig(t, host, "relays.r5.register"); got != "false" {
			t.Fatalf("the refused sixth relay changed relays.r5.register to %q, want false", got)
		}
		if got := ctGetConfig(t, host, "relays.r1.register"); got != "true" {
			t.Fatalf("the refused sixth relay changed relays.r1.register to %q, want true", got)
		}
		resp, detail := host.Oracle().GetConfig(t, "relays.r6.register")
		if detail == nil {
			t.Fatalf("the sixth relay entry was adopted: %+v", resp.GetEntries())
		}
		if detail.GetCode() != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
			t.Fatalf("get_config relays.r6.register code = %v, want invalid_argument", detail.GetCode())
		}
		if !strings.Contains(detail.GetMessage(), `relay entry "r6" does not exist`) {
			t.Fatalf("get_config relays.r6.register message does not name the missing entry: %s", detail.GetMessage())
		}

		// Put back the valid file of four entries set to register and a fifth
		// not registering, so the terminal change below starts from those four
		// and its edit is what would leave five registering.
		host.WriteRelays(t, ctRelaysYAML(entries))
		ctWaitConfigValue(t, host, "relays.r5.register", "false", ctReloadBound)

		op := ctOperator(t, host)
		defer op.End(t)
		before := ctRelaysHash(t, host)
		relaysPath := host.AccountHome() + "/.peers/relays.yaml"
		r := ctSetConfig(t, op, "relays.r5.register", "true")
		r.MustCode(t, "invalid_argument")
		for _, want := range []string{"peers relay change r5", "peers relay remove r5", relaysPath} {
			if !strings.Contains(r.Text, want) {
				t.Fatalf("the set_config refusal does not state %q: %s", want, r.Text)
			}
		}
		ctMustNotLeakRelayKey(t, "the set_config refusal", r.Text+string(r.Structured))
		if got := ctGetConfig(t, host, "relays.r5.register"); got != "false" {
			t.Fatalf("the refused register change set relays.r5.register to %q, want false", got)
		}
		if after := ctRelaysHash(t, host); after != before {
			t.Fatalf("the refused register change rewrote relays.yaml")
		}

		res := host.Exec(t, []string{ctBinary(t), "relay", "change", "r5", "--register"}, nil)
		if res.ExitCode == 0 {
			t.Fatal("peers relay change turned on a fifth registration")
		}
		for _, want := range []string{"relays", "at most 4"} {
			if !strings.Contains(res.Stdout+res.Stderr, want) {
				t.Fatalf("the relay change refusal does not state %q: %s%s", want, res.Stdout, res.Stderr)
			}
		}
		if got := ctGetConfig(t, host, "relays.r5.register"); got != "false" {
			t.Fatalf("the refused peers relay change set relays.r5.register to %q, want false", got)
		}
		if after := ctRelaysHash(t, host); after != before {
			t.Fatalf("the refused peers relay change rewrote relays.yaml")
		}

		ctMustNotLeakRelayKey(t, "the runtime log", string(host.BrokerLog(t)))
		ctMustNotLeakRelayKey(t, "the audit log", ctAuditLogString(t, host))
	})

	t.Run("RelayTerminal", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "relay-config-terminal"})
		listen := host.FreeAddr(t)
		addr := host.FreeAddr(t)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
			RelaysYAML: ctRelaysYAML([]ctRelaySpec{{name: "alpha", address: addr, apiKey: ctRelayKeyOne}}),
		})
		bin := ctBinary(t)

		res := host.ExecProgram(t, []string{bin, "config", "set", "link.direct_probe_interval", "1m"}, progname.Broker, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers-broker config set link.direct_probe_interval exited %d: %s", res.ExitCode, res.Stderr)
		}
		if !strings.Contains(res.Stdout, "Changed link.direct_probe_interval on the user-level Broker: 5m0s -> 1m0s") {
			t.Fatalf("peers-broker config set link.direct_probe_interval printed %q", res.Stdout)
		}
		ctMustNotLeakRelayKey(t, "peers-broker config set link.direct_probe_interval", res.Stdout+res.Stderr)
		if got := ctConfigGetValue(t, host, "link.direct_probe_interval"); got != "1m0s" {
			t.Fatalf("peers-broker config get link.direct_probe_interval = %q, want 1m0s", got)
		}

		// The limit on the agents one account holds reads and changes through
		// the terminal, and a value outside its range is refused.
		if got := ctConfigGetValue(t, host, "broker.max_agents_per_account"); got != "256" {
			t.Fatalf("peers-broker config get broker.max_agents_per_account = %q, want the default 256", got)
		}
		res = host.ExecProgram(t, []string{bin, "config", "set", "broker.max_agents_per_account", "300"}, progname.Broker, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers-broker config set broker.max_agents_per_account 300 exited %d: %s", res.ExitCode, res.Stderr)
		}
		if !strings.Contains(res.Stdout, "Changed broker.max_agents_per_account on the user-level Broker: 256 -> 300") {
			t.Fatalf("peers-broker config set broker.max_agents_per_account printed %q", res.Stdout)
		}
		if got := ctConfigGetValue(t, host, "broker.max_agents_per_account"); got != "300" {
			t.Fatalf("peers-broker config get broker.max_agents_per_account = %q after the change, want 300", got)
		}
		beforeLimit := ctConfigHash(t, host)
		for _, invalid := range []string{"0", "16385"} {
			res = host.ExecProgram(t, []string{bin, "config", "set", "broker.max_agents_per_account", invalid}, progname.Broker, nil)
			if res.ExitCode == 0 {
				t.Fatalf("peers-broker config set broker.max_agents_per_account accepted %s", invalid)
			}
			if !strings.Contains(res.Stdout+res.Stderr, "must be between 1 and 16384") {
				t.Fatalf("the refusal of %s does not state the range: %s%s", invalid, res.Stdout, res.Stderr)
			}
		}
		if after := ctConfigHash(t, host); after != beforeLimit {
			t.Fatal("a refused agent limit rewrote the configuration file")
		}
		if got := ctConfigGetValue(t, host, "broker.max_agents_per_account"); got != "300" {
			t.Fatalf("broker.max_agents_per_account = %q after the refusals, want 300", got)
		}

		relaysPath := host.AccountHome() + "/.peers/relays.yaml"
		newAddr := host.FreeAddr(t)
		beforeAddress := ctRelaysHash(t, host)
		res = host.ExecProgram(t, []string{bin, "config", "set", "relays.alpha.address", newAddr}, progname.Broker, nil)
		if res.ExitCode == 0 {
			t.Fatal("peers-broker config set changed a relay address")
		}
		for _, want := range []string{"relay entries cannot be changed through set_config or peers-broker config set", "peers relay change alpha", "peers relay remove alpha", relaysPath} {
			if !strings.Contains(res.Stdout+res.Stderr, want) {
				t.Fatalf("peers-broker config set relays.alpha.address does not state %q: %s%s", want, res.Stdout, res.Stderr)
			}
		}
		if got := ctConfigGetValue(t, host, "relays.alpha.address"); got != addr {
			t.Fatalf("peers-broker config get relays.alpha.address = %q after the refusal, want %q", got, addr)
		}
		if after := ctRelaysHash(t, host); after != beforeAddress {
			t.Fatal("the refused relay address change rewrote relays.yaml")
		}

		beforeTrust := ctRelaysHash(t, host)
		res = host.ExecProgram(t, []string{bin, "config", "set", "relays.alpha.trust_self_signed", "true"}, progname.Broker, nil)
		if res.ExitCode == 0 {
			t.Fatal("peers-broker config set accepted the self-signed trust control")
		}
		for _, want := range []string{"relay entries cannot be changed through set_config or peers-broker config set", relaysPath} {
			if !strings.Contains(res.Stdout+res.Stderr, want) {
				t.Fatalf("peers-broker config set relays.alpha.trust_self_signed does not state %q: %s%s", want, res.Stdout, res.Stderr)
			}
		}
		if got := ctConfigGetValue(t, host, "relays.alpha.trust_self_signed"); got != "false" {
			t.Fatalf("peers-broker config get relays.alpha.trust_self_signed = %q after the refusal, want false", got)
		}
		if after := ctRelaysHash(t, host); after != beforeTrust {
			t.Fatal("the refused trust control change rewrote relays.yaml")
		}

		op := ctOperator(t, host)
		defer op.End(t)
		r := ctSetConfig(t, op, "relays.alpha.trust_self_signed", "true")
		r.MustCode(t, "invalid_argument")
		for _, want := range []string{"relay entries cannot be changed through set_config or peers-broker config set", relaysPath} {
			if !strings.Contains(r.Text, want) {
				t.Fatalf("the set_config refusal does not state %q: %s", want, r.Text)
			}
		}
		if got := ctConfigGetValue(t, host, "relays.alpha.trust_self_signed"); got != "false" {
			t.Fatalf("relays.alpha.trust_self_signed = %q after the set_config refusal, want false", got)
		}

		fingerprint := strings.Repeat("cd", 32)
		beforeFingerprint := ctRelaysHash(t, host)
		res = host.ExecProgram(t, []string{bin, "config", "set", "relays.alpha.fingerprint", fingerprint}, progname.Broker, nil)
		if res.ExitCode == 0 {
			t.Fatal("peers-broker config set changed a removed relay field")
		}
		for _, want := range []string{"relay entries cannot be changed through set_config or peers-broker config set", "peers relay change alpha", "peers relay remove alpha", relaysPath} {
			if !strings.Contains(res.Stdout+res.Stderr, want) {
				t.Fatalf("peers-broker config set relays.alpha.fingerprint does not state %q: %s%s", want, res.Stdout, res.Stderr)
			}
		}
		ctMustNotLeakRelayKey(t, "the fingerprint refusal", res.Stdout+res.Stderr)
		if after := ctRelaysHash(t, host); after != beforeFingerprint {
			t.Fatal("the refused fingerprint change rewrote relays.yaml")
		}

		res = host.ExecProgram(t, []string{bin, "config", "get", "relays.alpha.fingerprint"}, progname.Broker, nil)
		if res.ExitCode == 0 {
			t.Fatal("peers-broker config get accepted relays.alpha.fingerprint")
		}
		if !strings.Contains(res.Stdout+res.Stderr, "unknown configuration key") {
			t.Fatalf("peers-broker config get relays.alpha.fingerprint does not say the key is unknown: %s%s", res.Stdout, res.Stderr)
		}

		beforeRegister := ctRelaysHash(t, host)
		res = host.ExecProgram(t, []string{bin, "config", "set", "relays.alpha.register", "false"}, progname.Broker, nil)
		if res.ExitCode == 0 {
			t.Fatal("peers-broker config set changed a relay registration")
		}
		for _, want := range []string{"relay entries cannot be changed through set_config or peers-broker config set", "peers relay change alpha", relaysPath} {
			if !strings.Contains(res.Stdout+res.Stderr, want) {
				t.Fatalf("peers-broker config set relays.alpha.register does not state %q: %s%s", want, res.Stdout, res.Stderr)
			}
		}
		if got := ctConfigGetValue(t, host, "relays.alpha.register"); got != "true" {
			t.Fatalf("peers-broker config get relays.alpha.register = %q after the refusal, want true", got)
		}
		if after := ctRelaysHash(t, host); after != beforeRegister {
			t.Fatal("the refused relay registration change rewrote the configuration file")
		}

		before := ctRelaysHash(t, host)
		res = host.ExecProgram(t, []string{bin, "config", "set", "relays.missing.address", host.FreeAddr(t)}, progname.Broker, nil)
		if res.ExitCode == 0 {
			t.Fatal("peers-broker config set accepted a missing relay entry")
		}
		for _, want := range []string{"peers relay add missing", relaysPath} {
			if !strings.Contains(res.Stderr, want) {
				t.Fatalf("the missing-entry refusal does not state %q: %s", want, res.Stderr)
			}
		}
		ctMustNotLeakRelayKey(t, "the missing entry refusal", res.Stdout+res.Stderr)
		if after := ctRelaysHash(t, host); after != before {
			t.Fatalf("the refused missing entry rewrote relays.yaml")
		}

		ctMustNotLeakRelayKey(t, "the runtime log", string(host.BrokerLog(t)))
		ctMustNotLeakRelayKey(t, "the audit log", ctAuditLogString(t, host))
	})

	t.Run("EveryTemplateKeyThroughTerminal", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "config-every-key"})
		listen := host.FreeAddr(t)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: ctConfig(
				"broker:\n  listen: "+yamlString(listen)+"\n",
				fmt.Sprintf("pairing:\n  static_key: %q\n", ctStaticKeyOne),
			),
		})
		bin := ctBinary(t)

		// One value per key that differs from the template's default and
		// satisfies every cross-key rule, whatever order the loop sets them in.
		values := map[string]string{
			"broker.alias":                       "req121-alias",
			"broker.public":                      "true",
			"broker.listen":                      host.FreeAddr(t),
			"broker.offline":                     "true",
			"broker.advertise":                   "192.0.2.120:17443",
			"broker.advertise_extra":             "[192.0.2.121:17443]",
			"broker.address_check_interval":      "2m",
			"broker.local_socket_group":          "peers",
			"broker.local_socket_mode":           "0600",
			"broker.session_scan_interval":       "45s",
			"pairing.max_failures":               "6",
			"pairing.max_attempts_per_minute":    "12",
			"topics.auto_join":                   "false",
			"directory.reconcile_interval":       "20m",
			"directory.max_records":              "2000",
			"directory.max_records_per_link":     "300",
			"directory.max_topics_per_publisher": "20",
			"send.link_retries":                  "6",
			"send.link_backoff":                  "750ms",
			"send.request_timeout":               "25s",
			"send.inbox_retries":                 "3",
			"send.inbox_backoff":                 "250ms",
			"send.inbox_timeout":                 "6s",
			"send.dedupe_window":                 "6m",
			"link.dial_timeout":                  "7s",
			"link.reconnect_min":                 "200ms",
			"link.reconnect_max":                 "30s",
			"link.reconnect_grace":               "3m",
			"link.redial_for":                    "4m",
			"link.keepalive_interval":            "20s",
			"link.keepalive_timeout":             "5s",
			"log.level":                          "debug",
			"log.audit_max_mib":                  "5",
			"log.audit_keep":                     "3",
			"update.check":                       "false",
			"update.check_interval":              "2h",
			"files.receive_dir":                  "incoming",
			"files.receive_quota_mib":            "2048",
			"files.min_free_mib":                 "512",
			"files.no_write_dirs":                "[/tmp]",
			"files.never_send":                   "[/tmp]",
			"files.accept_from":                  "[]",
			"files.offer_lifetime":               "45m",
			"files.resume_window":                "10m",
			"files.stall_timeout":                "4m",
			"files.bandwidth":                    "8388608",
		}
		for _, item := range cf121Keys {
			value, ok := values[item.key]
			if !ok {
				t.Fatalf("REQ-broker-config-121 covers %s, which has no value in this test", item.key)
			}
			want := cf121Render(t, item.kind, value)
			if before := ctConfigGetValue(t, host, item.key); before == want {
				t.Fatalf("%s already reads %q, so setting it would not change it", item.key, want)
			}
			res := host.ExecProgram(t, []string{bin, "config", "set", item.key, value}, progname.Broker, nil)
			if res.ExitCode != 0 {
				t.Fatalf("peers-broker config set %s %s exited %d\nstdout: %s\nstderr: %s",
					item.key, value, res.ExitCode, res.Stdout, res.Stderr)
			}
			if !strings.Contains(res.Stdout, "Changed "+item.key+" on the user-level Broker:") {
				t.Fatalf("peers-broker config set %s printed %q, want the change", item.key, res.Stdout)
			}
			if got := ctConfigGetValue(t, host, item.key); got != want {
				t.Fatalf("peers-broker config get %s = %q after setting %q, want %q", item.key, got, value, want)
			}
		}

		res := host.ExecProgram(t, []string{bin, "config", "list"}, progname.Broker, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers-broker config list exited %d: %s", res.ExitCode, res.Stderr)
		}
		for _, item := range cf121Keys {
			if _, ok := cf121ListValue(res.Stdout, item.key); !ok {
				t.Fatalf("peers-broker config list has no %s:\n%s", item.key, res.Stdout)
			}
		}
		if got, ok := cf121ListValue(res.Stdout, "pairing.static_key"); !ok || got != "set" {
			t.Fatalf("peers-broker config list pairing.static_key = %q (present %v), want set", got, ok)
		}
		if strings.Contains(res.Stdout, ctStaticKeyOne) {
			t.Fatal("peers-broker config list shows the static key value")
		}
	})
}

// cf121Render returns the value the terminal prints for one setting.
func cf121Render(t *testing.T, kind cf121Kind, text string) string {
	t.Helper()
	switch kind {
	case cf121Int:
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			t.Fatalf("REQ-broker-config-121 test value %q is not an integer: %v", text, err)
		}
		return strconv.FormatInt(n, 10)
	case cf121Duration:
		d, err := time.ParseDuration(text)
		if err != nil {
			t.Fatalf("REQ-broker-config-121 test value %q is not a duration: %v", text, err)
		}
		return d.String()
	default:
		return text
	}
}

// cf121ListValue returns the value peers-broker config list prints for key.
func cf121ListValue(out, key string) (string, bool) {
	for _, line := range strings.Split(out, "\n") {
		if value, ok := strings.CutPrefix(line, key+" = "); ok {
			return value, true
		}
	}
	return "", false
}

func ctConfig(parts ...string) string {
	return harness.ConfigYAML(append([]string{harness.FastTimers}, parts...)...)
}

// ctRelaySpec is one entry of a relays section a relay configuration test
// writes. A nil register leaves the field out, so the entry registers by
// default.
type ctRelaySpec struct {
	name            string
	address         string
	apiKey          string
	trustSelfSigned bool
	register        *bool
}

// ctRelaysYAML renders a relays.yaml document, the top-level relays mapping a
// relay configuration test writes beside the configuration file.
func ctRelaysYAML(entries []ctRelaySpec) string {
	var b strings.Builder
	b.WriteString("relays:\n")
	for _, entry := range entries {
		fmt.Fprintf(&b, "  %s:\n    address: %s\n    api_key: %s\n", entry.name, entry.address, entry.apiKey)
		if entry.trustSelfSigned {
			b.WriteString("    trust_self_signed: true\n")
		}
		if entry.register != nil {
			fmt.Fprintf(&b, "    register: %t\n", *entry.register)
		}
	}
	return b.String()
}

func ctBool(v bool) *bool {
	return &v
}

// ctTerminalConfigValue renders a configuration value the way peers-broker
// config get prints it: an empty string as "-" and a set secret as "set".
func ctTerminalConfigValue(value string) string {
	switch value {
	case "":
		return "-"
	case "(set)":
		return "set"
	case "(not set)":
		return "unset"
	default:
		return value
	}
}

// ctConfigGetValue runs peers-broker config get for key and returns the value
// it prints after "<key> = ".
func ctConfigGetValue(t *testing.T, n *harness.Node, key string) string {
	t.Helper()
	res := n.ExecProgram(t, []string{ctBinary(t), "config", "get", key}, progname.Broker, nil)
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker config get %s exited %d", key, res.ExitCode)
	}
	ctMustNotLeakRelayKey(t, "peers-broker config get "+key, res.Stdout+res.Stderr)
	for _, line := range strings.Split(res.Stdout, "\n") {
		if value, ok := strings.CutPrefix(line, key+" = "); ok {
			return value
		}
	}
	t.Fatalf("peers-broker config get %s printed no line for the key", key)
	return ""
}

// ctMustNotLeakRelayKey fails when text contains a relay API key value, and
// reports only that one leaked.
func ctMustNotLeakRelayKey(t *testing.T, what, text string) {
	t.Helper()
	for _, key := range []string{ctRelayKeyOne, ctRelayKeyTwo} {
		if strings.Contains(text, key) {
			t.Fatalf("%s contains a relay API key value", what)
		}
	}
}

// ctAuditLogString returns the account's audit log as text, or "" before the
// file exists.
func ctAuditLogString(t *testing.T, n *harness.Node) string {
	t.Helper()
	data, err := os.ReadFile(ctcAuditLogPath(n))
	if err != nil {
		if os.IsNotExist(err) {
			return ""
		}
		t.Fatalf("reading the audit log: %v", err)
	}
	return string(data)
}

func ctBinary(t *testing.T) string {
	t.Helper()
	return harness.BuildBinary(t, runtime.GOOS, runtime.GOARCH, "peers_testenv")
}

func ctStartBroker(t *testing.T, n *harness.Node, spec harness.BrokerSpec) harness.BrokerStart {
	t.Helper()
	start := n.StartBroker(t, spec)
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	return start
}

func ctOccupyAddr(t *testing.T, n *harness.Node) (net.Listener, string) {
	t.Helper()
	for attempt := 0; attempt < 10; attempt++ {
		addr := n.FreeAddr(t)
		ln, err := net.Listen("tcp", addr)
		if err == nil {
			return ln, addr
		}
	}
	t.Fatal("occupying a FreeAddr address failed 10 times")
	return nil, ""
}

func ctOperator(t *testing.T, n *harness.Node) *harness.Session {
	t.Helper()
	s := n.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, ctWaitBound)
	return s
}

func ctSession(t *testing.T, n *harness.Node, name string) *harness.Session {
	t.Helper()
	s := n.StartSession(t, harness.SessionSpec{Name: name, StartMCP: true})
	registrationWaitRegistered(t, s, name)
	return s
}

func ctSetConfig(t *testing.T, s *harness.Session, key, value string) harness.Result {
	t.Helper()
	return s.Call(t, "set_config", map[string]any{"key": key, "value": value})
}

func ctDecodeSetConfig(t *testing.T, r harness.Result) mcpserver.SetConfigOut {
	t.Helper()
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.SetConfigOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding set_config: %v", err)
	}
	return out
}

func ctGetConfig(t *testing.T, n *harness.Node, key string) string {
	t.Helper()
	resp, detail := n.Oracle().GetConfig(t, key)
	if detail != nil {
		t.Fatalf("get_config %s: %s", key, detail.GetMessage())
	}
	entries := resp.GetEntries()
	if len(entries) != 1 {
		t.Fatalf("get_config %s returned %d entries, want 1", key, len(entries))
	}
	return ctRenderValue(entries[0].GetValue())
}

func ctWaitConfigValue(t *testing.T, n *harness.Node, key, want string, bound time.Duration) {
	t.Helper()
	harness.Eventually(t, bound, "the value of "+key+" is "+want, func() (bool, string) {
		resp, detail := n.Oracle().GetConfig(t, key)
		if detail != nil {
			return false, detail.GetMessage()
		}
		entries := resp.GetEntries()
		if len(entries) != 1 {
			return false, fmt.Sprintf("%d entries", len(entries))
		}
		if got := ctRenderValue(entries[0].GetValue()); got != want {
			return false, "value is " + got
		}
		return true, ""
	})
}

func ctRenderValue(v *localpb.ConfigValue) string {
	if v == nil {
		return ""
	}
	switch x := v.GetValue().(type) {
	case *localpb.ConfigValue_StringValue:
		return x.StringValue
	case *localpb.ConfigValue_BoolValue:
		if x.BoolValue {
			return "true"
		}
		return "false"
	case *localpb.ConfigValue_IntValue:
		return strconv.FormatInt(x.IntValue, 10)
	case *localpb.ConfigValue_DurationValue:
		if x.DurationValue == nil {
			return ""
		}
		return x.DurationValue.AsDuration().String()
	case *localpb.ConfigValue_StringListValue:
		if x.StringListValue == nil {
			return "[]"
		}
		return "[" + strings.Join(x.StringListValue.GetValues(), ", ") + "]"
	case *localpb.ConfigValue_SecretIsSet:
		if x.SecretIsSet {
			return "(set)"
		}
		return "(not set)"
	default:
		return ""
	}
}

func ctAudit(t *testing.T, n *harness.Node, since time.Time, limit uint32) []*localpb.AuditEvent {
	t.Helper()
	events, detail := n.Oracle().Audit(t, since, limit)
	if detail != nil {
		t.Fatalf("audit: %s", detail.GetMessage())
	}
	return events
}

func ctAuditKindName(k localpb.AuditEventKind) string {
	if name, ok := localpb.AuditEventKind_name[int32(k)]; ok {
		return strings.ToLower(strings.TrimPrefix(name, "AUDIT_EVENT_KIND_"))
	}
	return strconv.Itoa(int(k))
}

func ctConfigHash(t *testing.T, n *harness.Node) string {
	t.Helper()
	sum := sha256.Sum256(n.ReadConfig(t))
	return hex.EncodeToString(sum[:])
}

func ctRelaysHash(t *testing.T, n *harness.Node) string {
	t.Helper()
	sum := sha256.Sum256(n.ReadRelays(t))
	return hex.EncodeToString(sum[:])
}

func ctDial(addr string) bool {
	conn, err := net.DialTimeout("tcp", addr, ctWaitBound)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func ctMustDial(t *testing.T, addr, what string) {
	t.Helper()
	if !ctDial(addr) {
		t.Fatalf("%s: dialing %s did not connect", what, addr)
	}
}

func ctAccountName() string {
	id := strconv.FormatUint(uint64(os.Geteuid()), 10)
	if u, err := user.LookupId(id); err == nil && u.Username != "" {
		return u.Username
	}
	return id
}

func ctNonEmptyLines(s string) []string {
	var out []string
	for _, line := range strings.Split(s, "\n") {
		if strings.TrimSpace(line) != "" {
			out = append(out, line)
		}
	}
	return out
}
