//go:build e2e

package e2e

import (
	"encoding/json"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// jcaStaticKey is a legal pairing.static_key of 16 to 128 characters. No
	// command output may contain it.
	jcaStaticKey = "json-e2e-static-key-0001"
	// jcaRelayKey is a relay API key. No command output may contain it.
	jcaRelayKey = "prk_" + "0123456789abcdefghjkmnpqrstvwxyz" + "0123456789abcdefghjm"
	// jcaProbeInterval is a distinctive duration the document must report in
	// Go's form.
	jcaProbeInterval = "10m0s"
)

func jcaBinary(t *testing.T) string {
	t.Helper()
	return harness.BuildBinary(t, runtime.GOOS, runtime.GOARCH, "peers_testenv")
}

func jcaConfig(parts ...string) string {
	return harness.ConfigYAML(append([]string{harness.FastTimers}, parts...)...)
}

func jcaRunProgram(t *testing.T, n *harness.Node, program string, args ...string) harness.ExecResult {
	t.Helper()
	return n.ExecProgram(t, append([]string{jcaBinary(t)}, args...), program, nil)
}

// jcaRun runs a peers-broker command.
func jcaRun(t *testing.T, n *harness.Node, args ...string) harness.ExecResult {
	t.Helper()
	return jcaRunProgram(t, n, progname.Broker, args...)
}

func jcaStartBroker(t *testing.T, n *harness.Node, yaml string) {
	t.Helper()
	start := n.StartBroker(t, harness.BrokerSpec{ConfigYAML: yaml})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

// jcaEntry is one entry of a config list or config get document.
type jcaEntry struct {
	Key   string          `json:"key"`
	Type  string          `json:"type"`
	Value json.RawMessage `json:"value"`
	Set   *bool           `json:"set"`
}

// jcaConfigDocument is a config list or config get document.
type jcaConfigDocument struct {
	Format  int        `json:"format"`
	Entries []jcaEntry `json:"entries"`
}

func jcaDecodeConfigDocument(t *testing.T, res harness.ExecResult) jcaConfigDocument {
	t.Helper()
	if res.ExitCode != 0 {
		t.Fatalf("command exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	if !strings.HasPrefix(res.Stdout, `{"format":1,`) {
		t.Fatalf("format is not the first member: %s", res.Stdout)
	}
	var doc jcaConfigDocument
	if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
		t.Fatalf("standard output is not one JSON document: %v\n%s", err, res.Stdout)
	}
	return doc
}

func jcaEntryNamed(t *testing.T, doc jcaConfigDocument, key string) jcaEntry {
	t.Helper()
	for _, entry := range doc.Entries {
		if entry.Key == key {
			return entry
		}
	}
	t.Fatalf("the document has no entry %q: %+v", key, doc.Entries)
	return jcaEntry{}
}

// jcaRelayEntry is one entry of a peers relay list document.
type jcaRelayEntry struct {
	Name            string   `json:"name"`
	Address         string   `json:"address"`
	Register        bool     `json:"register"`
	TrustSelfSigned bool     `json:"trust_self_signed"`
	APIKeySet       bool     `json:"api_key_set"`
	State           string   `json:"state"`
	Detail          string   `json:"detail"`
	ObsoleteFields  []string `json:"obsolete_fields"`
}

type jcaRelayDocument struct {
	Format  int             `json:"format"`
	Level   string          `json:"level"`
	File    string          `json:"file"`
	Entries []jcaRelayEntry `json:"entries"`
}

func jcaDecodeRelayDocument(t *testing.T, res harness.ExecResult) jcaRelayDocument {
	t.Helper()
	if res.ExitCode != 0 {
		t.Fatalf("command exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	if !strings.HasPrefix(res.Stdout, `{"format":1,`) {
		t.Fatalf("format is not the first member: %s", res.Stdout)
	}
	var doc jcaRelayDocument
	if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
		t.Fatalf("standard output is not one JSON document: %v\n%s", err, res.Stdout)
	}
	return doc
}

// jcaTextEventNames returns the event name of each text audit line.
func jcaTextEventNames(t *testing.T, stdout string) []string {
	t.Helper()
	var names []string
	for _, line := range strings.Split(stdout, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			t.Fatalf("audit line %q names no event", line)
		}
		names = append(names, fields[1])
	}
	return names
}

// jcaIgnoredKeys returns the key name each of the text output's ignored: lines
// reports.
func jcaIgnoredKeys(t *testing.T, stdout string) []string {
	t.Helper()
	var keys []string
	for _, line := range strings.Split(stdout, "\n") {
		if !strings.HasPrefix(line, "ignored: ") {
			continue
		}
		key, _, ok := strings.Cut(strings.TrimPrefix(line, "ignored: "), " is no longer used;")
		if !ok {
			t.Fatalf("ignored line %q names no reason", line)
		}
		keys = append(keys, key)
	}
	return keys
}

func jcaRequireNames(t *testing.T, what string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s lists %d events %v, want %d %v", what, len(got), got, len(want), want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s event %d is %q, want %q", what, i+1, got[i], want[i])
		}
	}
}

// TestJSONOutputConfigAndAudit covers the --json output of the config
// commands and peers-broker audit: REQ-broker-config-145, REQ-broker-config-146
// and REQ-broker-config-147.
func TestJSONOutputConfigAndAudit(t *testing.T) {
	t.Parallel()
	t.Run("ConfigListAndGet", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "json-config-list"})
		listen := host.FreeAddr(t)
		jcaStartBroker(t, host, jcaConfig(
			"broker:\n  listen: "+yamlString(listen)+"\n  alias: json-box\n",
			"pairing:\n  static_key: "+jcaStaticKey+"\n",
			"link:\n  direct_probe_interval: 10m\n",
		))

		res := jcaRun(t, host, "config", "list", "--json")
		if strings.TrimSpace(res.Stderr) != "" {
			t.Fatalf("standard error = %q, want empty", res.Stderr)
		}
		doc := jcaDecodeConfigDocument(t, res)

		duration := jcaEntryNamed(t, doc, "link.direct_probe_interval")
		if duration.Type != "duration" || string(duration.Value) != `"`+jcaProbeInterval+`"` {
			t.Fatalf("link.direct_probe_interval = %+v, want a duration of %q", duration, jcaProbeInterval)
		}
		secret := jcaEntryNamed(t, doc, "pairing.static_key")
		if secret.Type != "secret" || secret.Set == nil || !*secret.Set || len(secret.Value) != 0 {
			t.Fatalf("pairing.static_key = %+v, want a secret that is set with no value", secret)
		}
		for i := 1; i < len(doc.Entries); i++ {
			if doc.Entries[i-1].Key >= doc.Entries[i].Key {
				t.Fatalf("entries are not sorted by key: %q before %q", doc.Entries[i-1].Key, doc.Entries[i].Key)
			}
		}
		if strings.Contains(res.Stdout+res.Stderr, jcaStaticKey) || strings.Contains(res.Stdout+res.Stderr, jcaRelayKey) {
			t.Fatal("the document carries a secret value")
		}

		get := jcaDecodeConfigDocument(t, jcaRun(t, host, "config", "get", "link.direct_probe_interval", "--json"))
		if len(get.Entries) != 1 || get.Entries[0].Key != "link.direct_probe_interval" || string(get.Entries[0].Value) != `"`+jcaProbeInterval+`"` {
			t.Fatalf("config get document = %+v, want the one duration entry", get.Entries)
		}
		getSecret := jcaDecodeConfigDocument(t, jcaRun(t, host, "config", "get", "pairing.static_key", "--json"))
		if len(getSecret.Entries) != 1 || getSecret.Entries[0].Set == nil || !*getSecret.Entries[0].Set || len(getSecret.Entries[0].Value) != 0 {
			t.Fatalf("config get pairing.static_key = %+v, want set with no value", getSecret.Entries)
		}

		text := jcaRun(t, host, "config", "list")
		if text.ExitCode != 0 || !strings.Contains(text.Stdout, "link.direct_probe_interval = "+jcaProbeInterval) {
			t.Fatalf("config list text = %q (exit %d), want the duration line", text.Stdout, text.ExitCode)
		}
		textGet := jcaRun(t, host, "config", "get", "broker.alias")
		if textGet.ExitCode != 0 || !strings.Contains(textGet.Stdout, "broker.alias = json-box") {
			t.Fatalf("config get text = %q (exit %d), want the alias line", textGet.Stdout, textGet.ExitCode)
		}
	})

	t.Run("ServiceAudit", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "json-audit"})
		listen := host.FreeAddr(t)
		jcaStartBroker(t, host, jcaConfig("broker:\n  listen: "+yamlString(listen)+"\n"))
		for _, alias := range []string{"json-one", "json-two", "json-three"} {
			if res := jcaRun(t, host, "config", "set", "broker.alias", alias); res.ExitCode != 0 {
				t.Fatalf("peers-broker config set broker.alias %s exited %d: %s", alias, res.ExitCode, strings.TrimSpace(res.Stderr))
			}
		}

		events, detail := host.Oracle().Audit(t, time.Time{}, 0)
		if detail != nil {
			t.Fatalf("audit: %s", detail.GetMessage())
		}
		var oracleNames []string
		for _, event := range events {
			oracleNames = append(oracleNames, ctAuditKindName(event.GetEvent()))
		}

		text := jcaRun(t, host, "audit")
		if text.ExitCode != 0 {
			t.Fatalf("peers-broker audit exited %d: %s", text.ExitCode, strings.TrimSpace(text.Stderr))
		}
		jcaRequireNames(t, "the text output", jcaTextEventNames(t, text.Stdout), oracleNames)

		res := jcaRun(t, host, "audit", "--json")
		if res.ExitCode != 0 {
			t.Fatalf("peers-broker audit --json exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if !strings.HasPrefix(res.Stdout, `{"format":1,`) {
			t.Fatalf("format is not the first member: %s", res.Stdout)
		}
		var doc struct {
			Format int `json:"format"`
			Events []struct {
				Time  string `json:"time"`
				Event string `json:"event"`
			} `json:"events"`
		}
		if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
			t.Fatalf("standard output is not one JSON document: %v\n%s", err, res.Stdout)
		}
		var names []string
		for _, event := range doc.Events {
			if event.Time == "" {
				t.Fatalf("an event carries no time: %+v", event)
			}
			names = append(names, event.Event)
		}
		jcaRequireNames(t, "peers-broker audit --json", names, oracleNames)

		limited := jcaRun(t, host, "audit", "--json", "--limit", "2")
		if limited.ExitCode != 0 {
			t.Fatalf("peers-broker audit --json --limit 2 exited %d: %s", limited.ExitCode, strings.TrimSpace(limited.Stderr))
		}
		var limitedDoc struct {
			Events []struct {
				Event string `json:"event"`
			} `json:"events"`
		}
		if err := json.Unmarshal([]byte(limited.Stdout), &limitedDoc); err != nil {
			t.Fatalf("limited audit output is not one JSON document: %v\n%s", err, limited.Stdout)
		}
		var limitedNames []string
		for _, event := range limitedDoc.Events {
			limitedNames = append(limitedNames, event.Event)
		}
		if len(oracleNames) < 2 {
			t.Fatalf("the audit log has %d events, want at least 2", len(oracleNames))
		}
		jcaRequireNames(t, "peers-broker audit --json --limit 2", limitedNames, oracleNames[len(oracleNames)-2:])
	})

	t.Run("ServiceAuditTruncated", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "json-audit-truncated"})
		listen := host.FreeAddr(t)
		start := host.StartBroker(t, harness.BrokerSpec{
			ConfigYAML: jcaConfig("broker:\n  listen: " + yamlString(listen) + "\n"),
			Env:        map[string]string{"PEERS_TEST_AUDIT_FAIL_AFTER": "1"},
		})
		if !start.Running {
			t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
		}
		for _, alias := range []string{"json-one", "json-two"} {
			if res := jcaRun(t, host, "config", "set", "broker.alias", alias); res.ExitCode != 0 {
				t.Fatalf("peers-broker config set broker.alias %s exited %d: %s", alias, res.ExitCode, strings.TrimSpace(res.Stderr))
			}
		}

		text := jcaRun(t, host, "audit")
		if text.ExitCode != 1 {
			t.Fatalf("peers-broker audit exited %d, want 1 from the failed stream: %s", text.ExitCode, strings.TrimSpace(text.Stderr))
		}
		names := jcaTextEventNames(t, text.Stdout)
		if len(names) != 1 {
			t.Fatalf("the text output holds %d events %v, want the one before the stream failed", len(names), names)
		}

		res := jcaRun(t, host, "audit", "--json")
		if res.ExitCode != 1 {
			t.Fatalf("peers-broker audit --json exited %d, want 1 from the failed stream: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		if !strings.HasPrefix(res.Stdout, `{"format":1,"events":[{`) {
			t.Fatalf("the document does not open with format 1 and events: %s", res.Stdout)
		}
		if strings.Count(res.Stdout, `"event":`) != 1 || !strings.Contains(res.Stdout, `"event":"`+names[0]+`"`) {
			t.Fatalf("the document = %s, want the one event %q before the stream failed", res.Stdout, names[0])
		}
		if strings.HasSuffix(strings.TrimSuffix(res.Stdout, "\n"), "]}") {
			t.Fatalf("the document is closed although the stream failed: %s", res.Stdout)
		}
		if res.Stderr == "" || res.Stderr != text.Stderr {
			t.Fatalf("standard error = %q, want the text run's %q", res.Stderr, text.Stderr)
		}
	})

	t.Run("ConfigRelayList", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "json-relay-list"})
		listen := host.FreeAddr(t)
		host.WriteConfig(t, jcaConfig("broker:\n  listen: "+yamlString(listen)+"\n"))
		host.WriteRelays(t, "relays:\n  home:\n    address: relay.example.test:443\n    api_key: "+jcaRelayKey+"\n"+
			"  old:\n    address: legacy.example.test:17444\n    api_key: "+jcaRelayKey+"\n    fingerprint: abc\n")
		relaysFile := filepath.Join(host.AccountHome(), ".peers", "relays.yaml")

		check := func(res harness.ExecResult) jcaRelayDocument {
			t.Helper()
			doc := jcaDecodeRelayDocument(t, res)
			if doc.Level != "user" {
				t.Fatalf("level = %q, want user", doc.Level)
			}
			if doc.File != relaysFile {
				t.Fatalf("file = %q, want %q, the relay entries file", doc.File, relaysFile)
			}
			if len(doc.Entries) != 2 {
				t.Fatalf("entries = %+v, want two", doc.Entries)
			}
			home := doc.Entries[0]
			if home.Name != "home" || home.Address != "relay.example.test:443" || !home.Register || home.TrustSelfSigned || !home.APIKeySet {
				t.Fatalf("first entry = %+v, want home at relay.example.test:443 registered with a key", home)
			}
			if len(home.ObsoleteFields) != 0 {
				t.Fatalf("home carries obsolete_fields %v, want none", home.ObsoleteFields)
			}
			old := doc.Entries[1]
			if old.Name != "old" || old.Address != "legacy.example.test:17444" || !old.Register || old.TrustSelfSigned || !old.APIKeySet {
				t.Fatalf("second entry = %+v, want old at legacy.example.test:17444 registered with a key", old)
			}
			if want := []string{"relays.old.fingerprint"}; !slices.Equal(old.ObsoleteFields, want) {
				t.Fatalf("old obsolete_fields = %v, want %v", old.ObsoleteFields, want)
			}
			if strings.Contains(res.Stdout+res.Stderr, jcaRelayKey) {
				t.Fatal("the document carries the relay API key")
			}
			return doc
		}

		before := jcaRunProgram(t, host, progname.Client, "relay", "list", "--json")
		beforeDoc := check(before)
		for _, entry := range beforeDoc.Entries {
			if entry.State != "" || entry.Detail != "" {
				t.Fatalf("entry %q carries state %q and detail %q with no Broker running, want both empty", entry.Name, entry.State, entry.Detail)
			}
		}

		// The state and detail columns come from the running Broker, so the
		// document differs with one; check asserts the file columns of both.
		jcaStartBroker(t, host, "")
		after := jcaRunProgram(t, host, progname.Client, "relay", "list", "--json")
		doc := check(after)

		text := jcaRunProgram(t, host, progname.Client, "relay", "list")
		if text.ExitCode != 0 || !strings.Contains(text.Stdout, "NAME") || !strings.Contains(text.Stdout, "relay.example.test") || !strings.Contains(text.Stdout, "legacy.example.test") {
			t.Fatalf("peers relay list text = %q (exit %d), want the table", text.Stdout, text.ExitCode)
		}
		var jsonKeys []string
		for _, entry := range doc.Entries {
			jsonKeys = append(jsonKeys, entry.ObsoleteFields...)
		}
		if textKeys := jcaIgnoredKeys(t, text.Stdout); !slices.Equal(jsonKeys, textKeys) {
			t.Fatalf("obsolete_fields %v does not equal the text's ignored: keys %v", jsonKeys, textKeys)
		}
		if strings.Contains(text.Stdout+text.Stderr, jcaRelayKey) {
			t.Fatal("the table carries the relay API key")
		}
	})

	t.Run("Failures", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "json-failures"})
		// No Broker runs, so each command that needs one fails before writing.
		for _, args := range [][]string{
			{"config", "list"},
			{"config", "get", "broker.alias"},
			{"audit"},
		} {
			jsonArgs := append(append([]string(nil), args...), "--json")
			textRes := jcaRun(t, host, args...)
			jsonRes := jcaRun(t, host, jsonArgs...)
			if jsonRes.ExitCode != 1 {
				t.Fatalf("%v --json exited %d, want 1", args, jsonRes.ExitCode)
			}
			if jsonRes.Stdout != "" {
				t.Fatalf("%v --json wrote %q to standard output, want empty", args, jsonRes.Stdout)
			}
			if jsonRes.Stderr != textRes.Stderr || jsonRes.ExitCode != textRes.ExitCode {
				t.Fatalf("%v --json stderr = %q (exit %d), want the text's %q (exit %d)",
					args, jsonRes.Stderr, jsonRes.ExitCode, textRes.Stderr, textRes.ExitCode)
			}
		}

		usage := jcaRun(t, host, "audit", "--json", "--limit", "x")
		if usage.ExitCode != 2 {
			t.Fatalf("peers-broker audit --json --limit x exited %d, want 2", usage.ExitCode)
		}
		if usage.Stdout != "" {
			t.Fatalf("peers-broker audit --json --limit x wrote %q to standard output, want empty", usage.Stdout)
		}
	})
}
