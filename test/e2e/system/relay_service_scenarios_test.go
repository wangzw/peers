//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// relayScenarioStatus runs peers service status --relay as account.
func relayScenarioStatus(t *testing.T, account string, env []string) syscontainer.Result {
	t.Helper()
	return runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "status", "--relay")
}

// relayScenarioStatusJSON runs peers service status --relay --json as account.
func relayScenarioStatusJSON(t *testing.T, account string, env []string) syscontainer.Result {
	t.Helper()
	return runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "status", "--relay", "--json")
}

// relayJSONDocument decodes one --json document of status --relay and checks
// its exit code, its empty standard error and its one-line format.
func relayJSONDocument(t *testing.T, res syscontainer.Result, wantCode int) map[string]json.RawMessage {
	t.Helper()
	if res.ExitCode != wantCode {
		t.Fatalf("status --relay --json exited %d, want %d\nstdout: %s\nstderr: %s",
			res.ExitCode, wantCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	if res.Stderr != "" {
		t.Fatalf("status --relay --json wrote to standard error: %q", res.Stderr)
	}
	if !strings.HasSuffix(res.Stdout, "\n") || strings.Count(res.Stdout, "\n") != 1 {
		t.Fatalf("status --relay --json did not write exactly one line:\n%q", res.Stdout)
	}
	if !strings.HasPrefix(res.Stdout, `{"format":1,`) {
		t.Fatalf("status --relay --json does not begin with format 1:\n%s", res.Stdout)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
		t.Fatalf("decoding the document %q: %v", res.Stdout, err)
	}
	return doc
}

// relayJSONString returns a string member of a decoded document.
func relayJSONString(t *testing.T, doc map[string]json.RawMessage, member string) string {
	t.Helper()
	var value string
	if raw, ok := doc[member]; ok {
		if err := json.Unmarshal(raw, &value); err != nil {
			t.Fatalf("decoding %q: %v", member, err)
		}
	}
	return value
}

// relayRecordDoc is the record member of a relay status document, decoded with
// every member the document can carry. Each member is a pointer, so a member
// the product leaves out is nil and the comparison against the status record
// file fails.
type relayRecordDoc struct {
	PID                       *int               `json:"pid"`
	Version                   *string            `json:"version"`
	AvailableVersion          *string            `json:"available_version"`
	StartedAt                 *string            `json:"started_at"`
	UpdatedAt                 *string            `json:"updated_at"`
	Listen                    *string            `json:"listen"`
	DataDir                   *string            `json:"data_dir"`
	Address                   *string            `json:"address"`
	TLS                       *string            `json:"tls"`
	SelfSignedNotAfter        *string            `json:"self_signed_not_after"`
	PendingRestart            *[]string          `json:"pending_restart"`
	Users                     *int               `json:"users"`
	Keys                      *int               `json:"keys"`
	Connections               *int               `json:"connections"`
	Unauthenticated           *int               `json:"unauthenticated"`
	Evictions                 *int               `json:"evictions"`
	Registrations             *int               `json:"registrations"`
	PendingDials              *int               `json:"pending_dials"`
	RelayedConnections        *int               `json:"relayed_connections"`
	MaxRelayedConnections     *int               `json:"max_relayed_connections"`
	ThrottledConnections      *int               `json:"throttled_connections"`
	RelayThrottledConnections *int               `json:"relay_throttled_connections"`
	BytesForwarded            *int64             `json:"bytes_forwarded"`
	Memory                    *relayMemoryDoc    `json:"memory"`
	Usage                     *[]relayUsageDoc   `json:"usage"`
	Warnings                  *[]relayWarningDoc `json:"warnings"`
}

// relayMemoryDoc is the memory member of a relay record document.
type relayMemoryDoc struct {
	PerRelayedConnection *int64 `json:"per_relayed_connection"`
}

// relayUsageDoc is one usage member of a relay record document.
type relayUsageDoc struct {
	User                     *string `json:"user"`
	Registrations            *int    `json:"registrations"`
	RelayedConnections       *int    `json:"relayed_connections"`
	ControlConnections       *int    `json:"control_connections"`
	BytesSent                *int64  `json:"bytes_sent"`
	RelayedConnectionsOpened *int64  `json:"relayed_connections_opened"`
	ThrottledMS              *int64  `json:"throttled_ms"`
	Since                    *string `json:"since"`
}

// relayWarningDoc is one warning member of a relay record document.
type relayWarningDoc struct {
	Code    *string `json:"code"`
	Message *string `json:"message"`
}

// relayTimeText renders a record time as the document does: RFC 3339 UTC to the
// second.
func relayTimeText(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// relayWaitRecordMatch runs the status command until the record member matches
// the status record file read in the container. The status writer rewrites the
// record each second, so a read before and after a command that agree prove the
// command saw the record the test compares against; a run that catches a
// rewrite is retried, while a member that does not match ends the test at once.
func relayWaitRecordMatch(t *testing.T, account string, env []string) {
	t.Helper()
	statusPath := relayFilesFor(t, account).Status
	deadline := time.Now().Add(relayReadyBound)
	var last string
	for time.Now().Before(deadline) {
		before, err := os.ReadFile(statusPath)
		if err != nil {
			last = err.Error()
			time.Sleep(harness.PollInterval)
			continue
		}
		res := relayScenarioStatusJSON(t, account, env)
		after, err := os.ReadFile(statusPath)
		if err != nil {
			last = err.Error()
			time.Sleep(harness.PollInterval)
			continue
		}
		if !bytes.Equal(before, after) {
			last = "the status record changed while the command ran"
			time.Sleep(harness.PollInterval)
			continue
		}
		if res.ExitCode != 0 {
			last = fmt.Sprintf("status --relay --json exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
			time.Sleep(harness.PollInterval)
			continue
		}
		var doc map[string]json.RawMessage
		if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
			t.Fatalf("decoding the document %q: %v", res.Stdout, err)
		}
		raw, ok := doc["record"]
		if !ok {
			t.Fatalf("the running document carries no record member:\n%s", res.Stdout)
		}
		var recordDoc relayRecordDoc
		if err := json.Unmarshal(raw, &recordDoc); err != nil {
			t.Fatalf("decoding the running record: %v", err)
		}
		var record relay.Status
		if err := json.Unmarshal(after, &record); err != nil {
			t.Fatalf("decoding the status record file: %v", err)
		}
		if mismatch := relayRecordMismatch(recordDoc, record); mismatch != "" {
			t.Fatalf("the running status document's record disagrees with the status record file: %s", mismatch)
		}
		return
	}
	t.Fatalf("the running status document's record never settled against the status record file: %s", last)
}

// relayWaitHoldingRecordMatch is relayWaitRecordMatch for a holding relay, whose
// record carries only its identity members and warnings.
func relayWaitHoldingRecordMatch(t *testing.T, account string, env []string) {
	t.Helper()
	statusPath := relayFilesFor(t, account).Status
	deadline := time.Now().Add(relayReadyBound)
	var last string
	for time.Now().Before(deadline) {
		before, err := os.ReadFile(statusPath)
		if err != nil {
			last = err.Error()
			time.Sleep(harness.PollInterval)
			continue
		}
		res := relayScenarioStatusJSON(t, account, env)
		after, err := os.ReadFile(statusPath)
		if err != nil {
			last = err.Error()
			time.Sleep(harness.PollInterval)
			continue
		}
		if !bytes.Equal(before, after) {
			last = "the status record changed while the command ran"
			time.Sleep(harness.PollInterval)
			continue
		}
		if res.ExitCode != 1 {
			last = fmt.Sprintf("status --relay --json exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
			time.Sleep(harness.PollInterval)
			continue
		}
		var doc map[string]json.RawMessage
		if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
			t.Fatalf("decoding the document %q: %v", res.Stdout, err)
		}
		raw, ok := doc["record"]
		if !ok {
			t.Fatalf("the holding document carries no record member:\n%s", res.Stdout)
		}
		var recordDoc relayRecordDoc
		if err := json.Unmarshal(raw, &recordDoc); err != nil {
			t.Fatalf("decoding the holding record: %v", err)
		}
		var record relay.Status
		if err := json.Unmarshal(after, &record); err != nil {
			t.Fatalf("decoding the status record file: %v", err)
		}
		if mismatch := relayHoldingRecordMismatch(recordDoc, record); mismatch != "" {
			t.Fatalf("the holding status document's record disagrees with the status record file: %s", mismatch)
		}
		return
	}
	t.Fatalf("the holding status document's record never settled against the status record file: %s", last)
}

// relayRecordMismatch compares every member of a running relay record document
// with the status record file's view and returns the first difference, or "".
func relayRecordMismatch(doc relayRecordDoc, rec relay.Status) string {
	if doc.PID == nil {
		return "pid is absent"
	}
	if *doc.PID != rec.PID {
		return fmt.Sprintf("pid = %d, the record holds %d", *doc.PID, rec.PID)
	}
	if doc.Version == nil {
		return "version is absent"
	}
	if *doc.Version != rec.Version {
		return fmt.Sprintf("version = %q, the record holds %q", *doc.Version, rec.Version)
	}
	switch {
	case rec.AvailableVersion == "" && doc.AvailableVersion != nil:
		return fmt.Sprintf("available_version = %q without a newer release", *doc.AvailableVersion)
	case rec.AvailableVersion != "" && doc.AvailableVersion == nil:
		return "available_version is absent, the record holds " + rec.AvailableVersion
	case rec.AvailableVersion != "" && *doc.AvailableVersion != rec.AvailableVersion:
		return fmt.Sprintf("available_version = %q, the record holds %q", *doc.AvailableVersion, rec.AvailableVersion)
	}
	if doc.StartedAt == nil {
		return "started_at is absent"
	}
	if want := relayTimeText(rec.StartedAt); *doc.StartedAt != want {
		return fmt.Sprintf("started_at = %q, the record holds %q", *doc.StartedAt, want)
	}
	if doc.UpdatedAt == nil {
		return "updated_at is absent"
	}
	if want := relayTimeText(rec.UpdatedAt); *doc.UpdatedAt != want {
		return fmt.Sprintf("updated_at = %q, the record holds %q", *doc.UpdatedAt, want)
	}
	if doc.Listen == nil {
		return "listen is absent"
	}
	if *doc.Listen != rec.Listen {
		return fmt.Sprintf("listen = %q, the record holds %q", *doc.Listen, rec.Listen)
	}
	if doc.DataDir == nil {
		return "data_dir is absent"
	}
	if *doc.DataDir != rec.DataDir {
		return fmt.Sprintf("data_dir = %q, the record holds %q", *doc.DataDir, rec.DataDir)
	}
	if doc.Address == nil {
		return "address is absent"
	}
	if *doc.Address != rec.Address {
		return fmt.Sprintf("address = %q, the record holds %q", *doc.Address, rec.Address)
	}
	if doc.TLS == nil {
		return "tls is absent"
	}
	if *doc.TLS != rec.TLS {
		return fmt.Sprintf("tls = %q, the record holds %q", *doc.TLS, rec.TLS)
	}
	if rec.TLS != "self_signed" && doc.SelfSignedNotAfter != nil {
		return "self_signed_not_after is present for a relay not using a self-signed certificate: " + *doc.SelfSignedNotAfter
	}
	if len(rec.PendingRestart) == 0 {
		if doc.PendingRestart != nil && len(*doc.PendingRestart) != 0 {
			return fmt.Sprintf("pending_restart = %v, the record holds none", *doc.PendingRestart)
		}
	} else if doc.PendingRestart == nil || !slices.Equal(*doc.PendingRestart, rec.PendingRestart) {
		return fmt.Sprintf("pending_restart = %v, the record holds %v", doc.PendingRestart, rec.PendingRestart)
	}
	for _, count := range []struct {
		member string
		got    *int
		want   int
	}{
		{"users", doc.Users, rec.Users},
		{"keys", doc.Keys, rec.Keys},
		{"connections", doc.Connections, rec.Connections},
		{"unauthenticated", doc.Unauthenticated, rec.Unauthenticated},
		{"evictions", doc.Evictions, rec.Evictions},
		{"registrations", doc.Registrations, rec.Registrations},
		{"pending_dials", doc.PendingDials, rec.PendingDials},
		{"relayed_connections", doc.RelayedConnections, rec.RelayedConnections},
		{"max_relayed_connections", doc.MaxRelayedConnections, rec.MaxRelayedConnections},
		{"throttled_connections", doc.ThrottledConnections, rec.ThrottledConnections},
		{"relay_throttled_connections", doc.RelayThrottledConnections, rec.RelayThrottledConnections},
	} {
		if mismatch := relayCountMismatch(count.member, count.got, count.want); mismatch != "" {
			return mismatch
		}
	}
	if doc.BytesForwarded == nil {
		return "bytes_forwarded is absent"
	}
	if *doc.BytesForwarded != rec.BytesForwarded {
		return fmt.Sprintf("bytes_forwarded = %d, the record holds %d", *doc.BytesForwarded, rec.BytesForwarded)
	}
	if doc.Memory == nil {
		return "memory is absent"
	}
	if doc.Memory.PerRelayedConnection == nil {
		return "memory.per_relayed_connection is absent"
	}
	if *doc.Memory.PerRelayedConnection != rec.Memory.PerRelayedConnection {
		return fmt.Sprintf("memory.per_relayed_connection = %d, the record holds %d",
			*doc.Memory.PerRelayedConnection, rec.Memory.PerRelayedConnection)
	}
	if doc.Usage == nil {
		return "usage is absent"
	}
	if len(*doc.Usage) != len(rec.Usage) {
		return fmt.Sprintf("usage has %d entries, the record holds %d", len(*doc.Usage), len(rec.Usage))
	}
	for i, want := range rec.Usage {
		if mismatch := relayUsageMismatch(i, (*doc.Usage)[i], want); mismatch != "" {
			return mismatch
		}
	}
	if doc.Warnings == nil {
		return "warnings is absent"
	}
	if len(*doc.Warnings) != len(rec.Warnings) {
		return fmt.Sprintf("warnings has %d entries, the record holds %d", len(*doc.Warnings), len(rec.Warnings))
	}
	for i, want := range rec.Warnings {
		got := (*doc.Warnings)[i]
		if got.Code == nil || *got.Code != want.Code {
			return fmt.Sprintf("warnings[%d].code = %v, the record holds %q", i, got.Code, want.Code)
		}
		if got.Message == nil || *got.Message != want.Message {
			return fmt.Sprintf("warnings[%d].message = %v, the record holds %q", i, got.Message, want.Message)
		}
	}
	return ""
}

// relayHoldingRecordMismatch compares the identity members of a holding relay
// record document with the status record file's view and returns the first
// difference, or "".
func relayHoldingRecordMismatch(doc relayRecordDoc, rec relay.Status) string {
	if doc.PID == nil {
		return "pid is absent"
	}
	if *doc.PID != rec.PID {
		return fmt.Sprintf("pid = %d, the record holds %d", *doc.PID, rec.PID)
	}
	if doc.Version == nil {
		return "version is absent"
	}
	if *doc.Version != rec.Version {
		return fmt.Sprintf("version = %q, the record holds %q", *doc.Version, rec.Version)
	}
	if doc.StartedAt == nil {
		return "started_at is absent"
	}
	if want := relayTimeText(rec.StartedAt); *doc.StartedAt != want {
		return fmt.Sprintf("started_at = %q, the record holds %q", *doc.StartedAt, want)
	}
	if doc.UpdatedAt == nil {
		return "updated_at is absent"
	}
	if want := relayTimeText(rec.UpdatedAt); *doc.UpdatedAt != want {
		return fmt.Sprintf("updated_at = %q, the record holds %q", *doc.UpdatedAt, want)
	}
	return ""
}

// relayCountMismatch compares one integer count member with the record's value.
func relayCountMismatch(member string, got *int, want int) string {
	if got == nil {
		return member + " is absent"
	}
	if *got != want {
		return fmt.Sprintf("%s = %d, the record holds %d", member, *got, want)
	}
	return ""
}

// relayUsageMismatch compares one usage entry with the record's.
func relayUsageMismatch(i int, got relayUsageDoc, want relay.UserUsage) string {
	if got.User == nil || *got.User != want.User {
		return fmt.Sprintf("usage[%d].user = %v, the record holds %q", i, got.User, want.User)
	}
	for _, count := range []struct {
		member string
		got    *int
		want   int
	}{
		{"registrations", got.Registrations, want.Registrations},
		{"relayed_connections", got.RelayedConnections, want.RelayedConnections},
		{"control_connections", got.ControlConnections, want.ControlConnections},
	} {
		if count.got == nil {
			return fmt.Sprintf("usage[%d].%s is absent", i, count.member)
		}
		if *count.got != count.want {
			return fmt.Sprintf("usage[%d].%s = %d, the record holds %d", i, count.member, *count.got, count.want)
		}
	}
	for _, count := range []struct {
		member string
		got    *int64
		want   int64
	}{
		{"bytes_sent", got.BytesSent, want.BytesSent},
		{"relayed_connections_opened", got.RelayedConnectionsOpened, want.RelayedConnectionsOpened},
		{"throttled_ms", got.ThrottledMS, want.Throttled.Milliseconds()},
	} {
		if count.got == nil {
			return fmt.Sprintf("usage[%d].%s is absent", i, count.member)
		}
		if *count.got != count.want {
			return fmt.Sprintf("usage[%d].%s = %d, the record holds %d", i, count.member, *count.got, count.want)
		}
	}
	if want.Since.IsZero() {
		if got.Since != nil {
			return fmt.Sprintf("usage[%d].since = %q, the record holds none", i, *got.Since)
		}
	} else if got.Since == nil || *got.Since != relayTimeText(want.Since) {
		return fmt.Sprintf("usage[%d].since = %v, the record holds %q", i, got.Since, relayTimeText(want.Since))
	}
	return ""
}

// TestREQBrokerConfig144_StatusRelayJSON checks the relay form of peers service
// status --json while it runs, starts, has a record that cannot be read, stops
// and is removed; holding is checked by TestREQRelay060_HoldingInServiceStatus.
func TestREQBrokerConfig144_StatusRelayJSON(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)

	setRelayConfig(t, account, map[string]string{
		"relay.address": "127.0.0.1:17444",
		"relay.tls":     "off",
	})
	// No update check, so available_version stays unset in this run.
	setConfigValues(t, account, relayFilesFor(t, account).Config, map[string]any{"update.check": false})
	installed := runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, account, version)

	running := relayScenarioStatusJSON(t, account, env)
	doc := relayJSONDocument(t, running, 0)
	for member, want := range map[string]string{"service": "relay", "level": "user", "state": "running"} {
		if got := relayJSONString(t, doc, member); got != want {
			t.Errorf("%s = %q, want %q", member, got, want)
		}
	}
	if _, ok := doc["stale"]; !ok {
		t.Errorf("the running document carries no stale member")
	}
	// Compare every member of the record document with the status record file
	// the container reads. The status writer rewrites the record each second, so
	// a read before and after the command that agree prove the command reported
	// the record the test compares against; a dropped member fails at once.
	relayWaitRecordMatch(t, account, env)
	if got := relayScenarioStatus(t, account, env); got.ExitCode != running.ExitCode {
		t.Errorf("status --relay exits %d, status --relay --json %d, want the same", got.ExitCode, running.ExitCode)
	}

	// No document carries a relay API key or its hash, even with a key issued.
	key := issueRelayKey(t, account, "alice")
	withKey := relayScenarioStatusJSON(t, account, env)
	relayJSONDocument(t, withKey, 0)
	for _, secret := range []string{key, relayusers.HashKey(key)} {
		if strings.Contains(withKey.Stdout, secret) {
			t.Errorf("the running document carries a relay API key or its hash")
		}
	}

	// starting: the service manager runs the relay and no record describes it.
	statusPath := relayFilesFor(t, account).Status
	var starting syscontainer.Result
	harness.Eventually(t, relayReadyBound, "the relay status document to report starting", func() (bool, string) {
		if err := relayFreezeStatusRecord(statusPath, nil); err != nil {
			return false, err.Error()
		}
		res := relayScenarioStatusJSON(t, account, env)
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("status --relay --json exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		var doc map[string]json.RawMessage
		if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
			return false, err.Error()
		}
		if state := relayJSONString(t, doc, "state"); state != "starting" {
			_ = relayThawStatusRecord(statusPath)
			return false, "state is " + state
		}
		starting = res
		return true, ""
	})
	doc = relayJSONDocument(t, starting, 0)
	for member, want := range map[string]string{"service": "relay", "level": "user", "state": "starting"} {
		if got := relayJSONString(t, doc, member); got != want {
			t.Errorf("the starting document: %s = %q, want %q", member, got, want)
		}
	}
	if _, ok := doc["pid"]; !ok {
		t.Errorf("the starting document carries no pid member")
	}
	if _, ok := doc["record"]; ok {
		t.Errorf("a starting document carries a record member")
	}
	if text := relayScenarioStatus(t, account, env); text.ExitCode != starting.ExitCode {
		t.Errorf("status --relay exits %d, status --relay --json %d while starting, want the same",
			text.ExitCode, starting.ExitCode)
	}

	// record_unreadable: a record exists and its reader refuses it.
	var unreadable syscontainer.Result
	harness.Eventually(t, relayReadyBound, "the relay status document to report an unreadable record", func() (bool, string) {
		if err := relayFreezeStatusRecord(statusPath, []byte("not a status record\n")); err != nil {
			return false, err.Error()
		}
		res := relayScenarioStatusJSON(t, account, env)
		if res.ExitCode != 1 {
			return false, fmt.Sprintf("status --relay --json exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		var doc map[string]json.RawMessage
		if err := json.Unmarshal([]byte(res.Stdout), &doc); err != nil {
			return false, err.Error()
		}
		if state := relayJSONString(t, doc, "state"); state != "record_unreadable" {
			return false, "state is " + state
		}
		unreadable = res
		return true, ""
	})
	doc = relayJSONDocument(t, unreadable, 1)
	for member, want := range map[string]string{"service": "relay", "level": "user", "state": "record_unreadable"} {
		if got := relayJSONString(t, doc, member); got != want {
			t.Errorf("the record_unreadable document: %s = %q, want %q", member, got, want)
		}
	}
	if _, ok := doc["pid"]; !ok {
		t.Errorf("the record_unreadable document carries no pid member")
	}
	if detail := relayJSONString(t, doc, "detail"); !strings.Contains(detail, "is not a valid status record") {
		t.Errorf("the record_unreadable detail = %q, want the reader's reason", detail)
	}
	if text := relayScenarioStatus(t, account, env); text.ExitCode != unreadable.ExitCode {
		t.Errorf("status --relay exits %d, status --relay --json %d with an unreadable record, want the same",
			text.ExitCode, unreadable.ExitCode)
	}

	// Unfreeze the directory and let the relay rewrite its record.
	if err := relayThawStatusRecord(statusPath); err != nil {
		t.Fatalf("thawing %s: %v", statusPath, err)
	}
	harness.Eventually(t, relayReadyBound, "the relay to rewrite its status record", func() (bool, string) {
		record, err := relayStatusRead(t, statusPath)
		if err != nil {
			return false, err.Error()
		}
		pid, running := relayMainPID(t, account)
		if !running {
			return false, "the service manager reports no relay main process"
		}
		return record.PID == pid && record.Version == version,
			fmt.Sprintf("record pid %d, main pid %d, version %q", record.PID, pid, record.Version)
	})

	mustRun(t, account, env, syscontainer.PeersBinary(), "service", "stop", "--relay")
	stopped := relayScenarioStatusJSON(t, account, env)
	doc = relayJSONDocument(t, stopped, 1)
	if got := relayJSONString(t, doc, "state"); got != "not_running" {
		t.Errorf("stopped state = %q, want not_running", got)
	}
	if stoppedText := relayScenarioStatus(t, account, env); stopped.ExitCode != stoppedText.ExitCode {
		t.Errorf("status --relay exits %d, status --relay --json %d after the stop, want the same",
			stoppedText.ExitCode, stopped.ExitCode)
	}
	if _, ok := doc["record"]; ok {
		t.Errorf("a stopped document carries a record member")
	}

	mustRun(t, account, env, syscontainer.PeersBinary(), "service", "remove", "--relay")
	removed := relayScenarioStatusJSON(t, account, env)
	doc = relayJSONDocument(t, removed, 1)
	if got := relayJSONString(t, doc, "state"); got != "not_installed" {
		t.Errorf("removed state = %q, want not_installed", got)
	}
	if got := relayJSONString(t, doc, "level"); got != "user" {
		t.Errorf("removed level = %q, want user", got)
	}
	if removedText := relayScenarioStatus(t, account, env); removed.ExitCode != removedText.ExitCode {
		t.Errorf("status --relay exits %d, status --relay --json %d after the removal, want the same",
			removedText.ExitCode, removed.ExitCode)
	}
}

// relayFreezeStatusRecord writes content at the user-level relay status path
// (nil leaves no record) and makes its directory unwritable, so the running
// relay cannot replace the record; the caller restores it with
// relayThawStatusRecord.
func relayFreezeStatusRecord(statusPath string, content []byte) error {
	dir := filepath.Dir(statusPath)
	if err := os.Chmod(dir, 0o700); err != nil {
		return fmt.Errorf("making %s writable: %w", dir, err)
	}
	if err := os.Remove(statusPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("removing %s: %w", statusPath, err)
	}
	if content != nil {
		if err := os.WriteFile(statusPath, content, 0o600); err != nil {
			return fmt.Errorf("writing %s: %w", statusPath, err)
		}
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		return fmt.Errorf("freezing %s: %w", dir, err)
	}
	return nil
}

// relayThawStatusRecord makes the directory writable again, so the relay
// rewrites its record.
func relayThawStatusRecord(statusPath string) error {
	return os.Chmod(filepath.Dir(statusPath), 0o700)
}

// waitRelayWarnings waits until the relay's status record holds every marker.
func waitRelayWarnings(t *testing.T, account string, markers ...string) {
	t.Helper()
	path := relayFilesFor(t, account).Status
	harness.Eventually(t, relayReadyBound, "the relay status record to carry "+strings.Join(markers, ", "), func() (bool, string) {
		data, err := os.ReadFile(path)
		if err != nil {
			return false, err.Error()
		}
		for _, marker := range markers {
			if !bytes.Contains(data, []byte(marker)) {
				return false, string(data)
			}
		}
		return true, ""
	})
}

// TestREQRelay060_HoldingInServiceStatus checks that a user-level relay service
// whose configuration does not set relay.address holds: peers service status
// --relay exits 1 and the warning names relay.address, the key a version 2 rule
// refuses beside it, and the install command. The other clauses of REQ-relay-060
// run in relayreg (TestREQRelay060_StartFailures).
func TestREQRelay060_HoldingInServiceStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)

	// No relay.address is set, so install registers the relay disabled. A key a
	// version 2 rule refuses, set beside the unset address, must not stop the
	// holding relay once it is started, and must be named in the warning.
	installed := runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	setConfigValues(t, account, relayFilesFor(t, account).Config, map[string]any{"relay.max_connections": 100})
	mustRun(t, account, env, syscontainer.PeersBinary(), "service", "start", "--relay")
	waitRelayRunning(t, account, version)
	waitRelayWarnings(t, account, "relay.address", "relay.max_connections", "relay.max_unauthenticated", "peers service install --relay")

	status := relayScenarioStatus(t, account, env)
	if status.ExitCode != 1 {
		t.Fatalf("peers service status --relay while holding: exit %d, want 1\nstdout: %s\nstderr: %s",
			status.ExitCode, strings.TrimSpace(status.Stdout), strings.TrimSpace(status.Stderr))
	}
	for _, want := range []string{"relay.address", "relay.max_connections", "relay.max_unauthenticated", "peers service install --relay"} {
		if !strings.Contains(status.Stdout, want) {
			t.Errorf("holding status does not name %q:\n%s", want, status.Stdout)
		}
	}

	// REQ-broker-config-144: the holding document, with the record's warnings.
	asJSON := relayScenarioStatusJSON(t, account, env)
	if asJSON.ExitCode != status.ExitCode {
		t.Errorf("status --relay exits %d, status --relay --json %d while holding, want the same",
			status.ExitCode, asJSON.ExitCode)
	}
	doc := relayJSONDocument(t, asJSON, 1)
	for member, want := range map[string]string{"service": "relay", "level": "user", "state": "holding"} {
		if got := relayJSONString(t, doc, member); got != want {
			t.Errorf("holding document: %s = %q, want %q", member, got, want)
		}
	}
	if _, ok := doc["pid"]; !ok {
		t.Errorf("the holding document carries no pid member")
	}
	if _, ok := doc["stale"]; !ok {
		t.Errorf("the holding document carries no stale member")
	}
	// The record's identity members must equal the status record file's.
	relayWaitHoldingRecordMatch(t, account, env)
	var record struct {
		Listen   *string          `json:"listen"`
		Address  *string          `json:"address"`
		Usage    *json.RawMessage `json:"usage"`
		Warnings []struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"warnings"`
	}
	if err := json.Unmarshal(doc["record"], &record); err != nil {
		t.Fatalf("decoding the holding record: %v", err)
	}
	if record.Listen != nil || record.Address != nil {
		t.Errorf("the holding record carries a serving relay's listen or address: %+v", record)
	}
	if record.Usage != nil {
		t.Errorf("the holding record carries a usage member the text does not show")
	}
	var messages []string
	for _, warning := range record.Warnings {
		if warning.Code == "" {
			t.Errorf("a holding warning has no code: %+v", warning)
		}
		messages = append(messages, warning.Message)
	}
	for _, want := range []string{"relay.address", "relay.max_connections", "relay.max_unauthenticated"} {
		found := false
		for _, message := range messages {
			if strings.Contains(message, want) {
				found = true
			}
		}
		if !found {
			t.Errorf("the holding record's warnings do not name %q: %v", want, messages)
		}
	}
}

// TestREQRelay079_WarningInServiceStatus checks that peers service status
// --relay shows the relay.listen warning raised when relay.tls is off and the
// relay listens on a non-loopback address. The relay-level part of
// REQ-relay-079 runs in relayreg.
func TestREQRelay079_WarningInServiceStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)

	setRelayConfig(t, account, map[string]string{
		"relay.address": "127.0.0.1:17444",
		"relay.tls":     "off",
		"relay.listen":  "0.0.0.0:17444",
	})
	installed := runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, account, version)
	waitRelayWarnings(t, account, "relay.tls is off and relay.listen 0.0.0.0:17444 is not a loopback address")

	status := relayScenarioStatus(t, account, env)
	if status.ExitCode != 0 {
		t.Fatalf("peers service status --relay: exit %d\nstdout: %s\nstderr: %s",
			status.ExitCode, strings.TrimSpace(status.Stdout), strings.TrimSpace(status.Stderr))
	}
	if !strings.Contains(status.Stdout, "relay.tls is off and relay.listen 0.0.0.0:17444 is not a loopback address") {
		t.Errorf("status does not show the relay.listen warning:\n%s", status.Stdout)
	}
}

// TestREQRelay104_RemovedKeysInServiceStatus checks that a relay serving with
// the two removed certificate keys in its configuration warns about each, and
// that peers service status --relay shows it. The relay-level start refusal of
// REQ-relay-104 runs in relayreg.
func TestREQRelay104_RemovedKeysInServiceStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)

	configureRelayV2(t, account, "127.0.0.1:17444")
	setRelayConfig(t, account, map[string]string{
		"relay.tls_cert_file": "/nonexistent/relay.crt",
		"relay.tls_key_file":  "/nonexistent/relay.key",
	})
	installed := runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, account, version)
	waitRelayWarnings(t, account, "relay.tls_cert_file", "relay.tls_key_file")

	status := relayScenarioStatus(t, account, env)
	if status.ExitCode != 0 {
		t.Fatalf("peers service status --relay: exit %d\nstdout: %s\nstderr: %s",
			status.ExitCode, strings.TrimSpace(status.Stdout), strings.TrimSpace(status.Stderr))
	}
	for _, key := range []string{"relay.tls_cert_file", "relay.tls_key_file"} {
		line := relayStatusLineContaining(status.Stdout, key)
		if line == "" {
			t.Errorf("status does not warn about the removed key %q:\n%s", key, status.Stdout)
			continue
		}
		if !strings.Contains(line, "no longer used and ignored") {
			t.Errorf("the warning for %q does not state that the key is no longer used and ignored: %q", key, line)
		}
	}
}

// relayStatusLineContaining returns the first line of a status output that
// names marker, or "" when no line does.
func relayStatusLineContaining(output, marker string) string {
	for _, line := range strings.Split(output, "\n") {
		if strings.Contains(line, marker) {
			return strings.TrimSpace(line)
		}
	}
	return ""
}

// relayScenarioMemory returns the status record's memory per relayed connection.
func relayScenarioMemory(t *testing.T, account string) int64 {
	t.Helper()
	data, err := os.ReadFile(relayFilesFor(t, account).Status)
	if err != nil {
		t.Fatalf("reading the relay status record: %v", err)
	}
	var rec struct {
		Memory struct {
			PerRelayedConnection int64 `json:"per_relayed_connection"`
		} `json:"memory"`
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatalf("decoding the relay status record: %v", err)
	}
	return rec.Memory.PerRelayedConnection
}

// relayPageMemorySelfSigned reads the Run a relay pages and returns the bytes
// per relayed connection they state in self_signed mode. It reads both the
// English and the Chinese page and requires them to state the same figure, so
// the test compares the relay's figure with what the documentation says rather
// than with a constant of its own.
func relayPageMemorySelfSigned(t *testing.T) int64 {
	t.Helper()

	pages := []struct {
		path string
		re   *regexp.Regexp
	}{
		{"../../../docs/site/content/en/docs/guides/run-relay.md",
			regexp.MustCompile("([0-9]+) KiB with `relay\\.tls: self_signed`")},
		{"../../../docs/site/content/zh/docs/guides/run-relay.md",
			regexp.MustCompile("`relay\\.tls: self_signed` 时为 ([0-9]+) KiB")},
	}
	figure := int64(-1)
	for _, page := range pages {
		data, err := os.ReadFile(page.path)
		if err != nil {
			t.Fatalf("reading %s: %v", page.path, err)
		}
		match := page.re.FindStringSubmatch(string(data))
		if match == nil {
			t.Fatalf("%s states no self_signed memory figure per relayed connection", page.path)
		}
		kib, err := strconv.ParseInt(match[1], 10, 64)
		if err != nil {
			t.Fatalf("%s's self_signed memory figure %q is not a number: %v", page.path, match[1], err)
		}
		stated := kib << 10
		if figure < 0 {
			figure = stated
		} else if stated != figure {
			t.Fatalf("the Run a relay pages state different self_signed figures: %d and %d bytes", figure, stated)
		}
	}
	return figure
}

// relayStatusMemoryBytes parses the memory per relayed connection from peers
// service status --relay output.
func relayStatusMemoryBytes(t *testing.T, output string) int64 {
	t.Helper()

	line := relayStatusLineContaining(output, "per relayed connection")
	if line == "" {
		t.Fatalf("the status output has no memory per relayed connection line:\n%s", output)
	}
	fields := strings.Fields(line)
	for i := range fields {
		if fields[i] == "per" && i >= 2 {
			return relayRowBytes(t, fields, i-2, "memory per relayed connection in the status")
		}
	}
	t.Fatalf("the status memory line has no figure before \"per relayed connection\": %q", line)
	return 0
}

// relayStatusMemoryEnv names the environment entry the host passes with the
// figure the Run a relay pages state, so the container compares against it.
const relayStatusMemoryEnv = "PEERS_E2E_RELAY_MEMORY_PER_CONN"

// TestREQRelay095_MemoryInServiceStatus checks that peers service status --relay
// shows the status record's memory per relayed connection and that the figure is
// the one the Run a relay pages state in English and in Chinese for the mode.
// The transfer through one relayed connection and the two forwarding buffers
// run in relayreg and pkg/relay.
func TestREQRelay095_MemoryInServiceStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		// The host reads the pages, which the container does not carry, and
		// hands their figure to the run.
		figure := relayPageMemorySelfSigned(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"),
			syscontainer.RunEnv(relayStatusMemoryEnv+"="+strconv.FormatInt(figure, 10)))
		return
	}

	pageBytes, err := strconv.ParseInt(os.Getenv(relayStatusMemoryEnv), 10, 64)
	if err != nil {
		t.Fatalf("reading the Run a relay pages' figure from the host: %v", err)
	}

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)

	configureRelayV2(t, account, "127.0.0.1:17444")
	installed := runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, account, version)

	perConn := relayScenarioMemory(t, account)
	if perConn <= 0 {
		t.Fatalf("the status record's memory per relayed connection = %d, want a positive figure", perConn)
	}
	if perConn != pageBytes {
		t.Errorf("the status record's memory per relayed connection = %d, the Run a relay pages state %d", perConn, pageBytes)
	}
	status := relayScenarioStatus(t, account, env)
	if status.ExitCode != 0 {
		t.Fatalf("peers service status --relay: exit %d\nstdout: %s\nstderr: %s",
			status.ExitCode, strings.TrimSpace(status.Stdout), strings.TrimSpace(status.Stderr))
	}
	shown := relayStatusMemoryBytes(t, status.Stdout)
	if shown != perConn {
		t.Errorf("peers service status --relay shows %d bytes per relayed connection, the status record holds %d", shown, perConn)
	}
	if shown != pageBytes {
		t.Errorf("peers service status --relay shows %d bytes per relayed connection, the Run a relay pages state %d", shown, pageBytes)
	}
}

// TestREQRelay089_UntrustedForwardingInServiceStatus checks that a forwarding
// header from a peer outside relay.trusted_gateways makes peers service status
// --relay state that the header was not trusted. The per-source counting runs
// in relayreg (TestREQRelay089_TrustedGatewaySource).
func TestREQRelay089_UntrustedForwardingInServiceStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)

	setRelayConfig(t, account, map[string]string{
		"relay.address": "127.0.0.1:17444",
		"relay.tls":     "off",
		"relay.listen":  "127.0.0.1:17444",
	})
	installed := runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, account, version)

	// A control-plane request carrying a forwarding header from a peer that is
	// not a trusted gateway must be counted as untrusted.
	req, err := http.NewRequest(http.MethodGet, "http://127.0.0.1:17444/v2/info", nil)
	if err != nil {
		t.Fatalf("building the forwarded request: %v", err)
	}
	req.Header.Set("X-Forwarded-For", "198.51.100.7")
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("sending a forwarded request to the relay: %v", err)
	}
	_ = resp.Body.Close()

	waitRelayWarnings(t, account, "outside relay.trusted_gateways")
	status := relayScenarioStatus(t, account, env)
	if status.ExitCode != 0 {
		t.Fatalf("peers service status --relay: exit %d\nstdout: %s\nstderr: %s",
			status.ExitCode, strings.TrimSpace(status.Stdout), strings.TrimSpace(status.Stderr))
	}
	if !strings.Contains(status.Stdout, "outside relay.trusted_gateways") {
		t.Errorf("status does not warn about the untrusted forwarding header:\n%s", status.Stdout)
	}
}

const (
	// relayUsageSender, relayUsageTarget and relayUsageIdle are the relay users
	// the usage scenarios issue keys to: the dialing Broker's, the registered
	// target Broker's and one with no traffic.
	relayUsageSender = "sender"
	relayUsageTarget = "target"
	relayUsageIdle   = "idle"

	// relayUsagePayloadSize is the payload of one message in bytes; the relay
	// formats a byte count in IEC units with one decimal, so a power of two
	// keeps the asserted figure exact.
	relayUsagePayloadSize = 4096

	// relayUsageTimeDivisor divides the relay unit's per-minute tasks for the
	// usage scenario; the unit's environment carries it as
	// PEERS_TEST_RELAY_TIME_DIVISOR.
	relayUsageTimeDivisor = 10

	// relayUsageQuietWindow is the traffic-free window REQ-relay-098 asks for
	// before the SIGKILL; the relay saves its counters every divided minute, so
	// two divided minutes guarantee a save of the bytes sent before it.
	relayUsageQuietWindow = 2 * time.Minute / relayUsageTimeDivisor

	// relayListRoundingBytes is the most a one-decimal KiB figure in peers
	// relay user list can fall below the byte count it shows: half of 0.1 KiB
	// is 51 bytes, with a little margin.
	relayListRoundingBytes int64 = 64
)

// relayUsageFixture is a user-level relay service as peer with two Brokers
// paired through it: peer's user Broker registered at the relay under the
// target user, and the system Broker dialing under the sender user.
type relayUsageFixture struct {
	account    string
	env        []string
	version    string
	sender     *syscontainer.Session
	target     *syscontainer.Session
	targetSelf string
	usagePath  string
}

// startRelayUsagePair installs and starts the relay service as peer, issues the
// three relay keys, runs the two Brokers on their entries, pairs them through
// the relay and returns the fixture.
func startRelayUsagePair(t *testing.T) *relayUsageFixture {
	t.Helper()

	const account = "peer"
	env := relayInstallStartUserManager(t, account)
	version := relayInstallVersion(t, account, env)
	configureRelayV2(t, account, relayInstallDefaultAddress)
	installed := runWithEnv(t, account, env, syscontainer.PeersBinary(), "service", "install", "--relay")
	if installed.ExitCode != 0 {
		t.Fatalf("service install --relay as %s: exit %d\nstdout: %s\nstderr: %s",
			account, installed.ExitCode, strings.TrimSpace(installed.Stdout), strings.TrimSpace(installed.Stderr))
	}
	waitRelayRunning(t, account, version)
	// The relay reads the factor from its unit environment, which divides the
	// per-minute tasks so the quiet window below spans two divided saves.
	setRelayUnitEnv(t, account, "PEERS_TEST_RELAY_TIME_DIVISOR="+strconv.Itoa(relayUsageTimeDivisor))
	mustRun(t, account, relayUserEnv(t, account), syscontainer.PeersBinary(), "service", "restart", "--relay")
	waitRelayRunning(t, account, version)
	targetKey := issueRelayKey(t, account, relayUsageTarget)
	senderKey := issueRelayKey(t, account, relayUsageSender)
	issueRelayKey(t, account, relayUsageIdle)

	setConfigValues(t, "peer", brokerConfigFile(t, "peer"), map[string]any{
		"broker.listen":                 "",
		"update.check":                  false,
		"relays.peer.address":           relayInstallDefaultAddress,
		"relays.peer.api_key":           targetKey,
		"relays.peer.trust_self_signed": true,
		"relays.peer.register":          true,
	})
	// The dialing side is the system Broker: run as root, which
	// REQ-broker-config-118 says makes it the system Broker, with the sender's
	// entry in the system configuration. Other's session reaches it because it
	// runs no user Broker of its own.
	systemConfig := fmt.Sprintf(`broker:
  listen: ""
relays:
  sender:
    address: %q
    api_key: %q
    trust_self_signed: true
    register: false
update:
  check: false
`, relayInstallDefaultAddress, senderKey)
	syscontainer.StartSystemBroker(t, systemConfig)
	// connect_broker persists the pair into the system Broker's configuration,
	// so hand that root-owned file to the dialing account's group, writable.
	relayUsageMakeConfigWritable(t, "other")
	syscontainer.StartUserBroker(t, "peer")

	waitRelayState(t, "peer", "peer", "registered", "")

	target := syscontainer.NewSession(t, "peer", "relay-usage-target")
	sender := syscontainer.NewSession(t, "other", "relay-usage-sender")
	e2eSysWaitRegistered(t, target)
	e2eSysWaitRegistered(t, sender)

	pairing, isError := target.Call(t, "create_pairing_key", map[string]any{})
	if isError {
		t.Fatalf("create_pairing_key as %s: %s", target.Account, pairing)
	}
	var pair mcpserver.CreatePairingKeyOut
	if err := json.Unmarshal([]byte(pairing), &pair); err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	address := relayStatusAddressIn(t, pair.Addresses, relayInstallDefaultAddress)
	connectBroker(t, sender, address, pair.Key)
	relayStatusWaitPeer(t, sender)

	// The two agents must share a topic to see each other, so the dialer can
	// address the target.
	const topic = "e2e/relay-usage"
	e2eSysJoinTopic(t, target, topic)
	e2eSysJoinTopic(t, sender, topic)
	targetSelf := e2eSysSelfAddress(t, target)
	senderSelf := e2eSysSelfAddress(t, sender)
	e2eSysWaitVisible(t, target, topic, senderSelf)
	e2eSysWaitVisible(t, sender, topic, targetSelf)

	return &relayUsageFixture{
		account:    account,
		env:        env,
		version:    version,
		sender:     sender,
		target:     target,
		targetSelf: targetSelf,
		usagePath:  filepath.Join(relayFilesFor(t, account).DataDir, "usage.json"),
	}
}

// relayUsageMakeConfigWritable gives account's group write permission on the
// root-owned system Broker configuration file, which the Broker keeps across
// the pairing it persists there.
func relayUsageMakeConfigWritable(t *testing.T, account string) {
	t.Helper()

	out, err := syscontainer.Command("root", nil, "id", "-g", account).Output()
	if err != nil {
		t.Fatalf("reading the group of %s: %v", account, err)
	}
	gid, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("parsing the group id %q: %v", strings.TrimSpace(string(out)), err)
	}
	path := brokerConfigFile(t, "root")
	if err := os.Chown(path, 0, gid); err != nil {
		t.Fatalf("chown %s: %v", path, err)
	}
	if err := os.Chmod(path, 0o660); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

// sendPayload sends one message of relayUsagePayloadSize bytes carrying marker
// to the target agent and waits for its delivery, so the relay has forwarded
// every byte the usage counts.
func (f *relayUsageFixture) sendPayload(t *testing.T, marker string) int64 {
	t.Helper()

	payload := marker + strings.Repeat("x", relayUsagePayloadSize-len(marker))
	if text, isError := f.sender.Call(t, "send_message", map[string]any{"to": f.targetSelf, "message": payload}); isError {
		t.Fatalf("send_message over the relay as %s: %s", f.sender.Account, text)
	}
	frame, ok := f.target.Fake.WaitFrame(harness.EventTimeout)
	if !ok {
		t.Fatalf("the target agent received nothing within %s", harness.EventTimeout)
	}
	if !strings.Contains(frame.Content, marker) {
		t.Fatalf("the target agent received %q, want a message carrying %q", frame.Content, marker)
	}
	return int64(len(payload))
}

// waitSenderUsage waits until the relay's status record gives the sender at
// least sent bytes over at least connections relayed connections.
func (f *relayUsageFixture) waitSenderUsage(t *testing.T, sent int64, connections int) {
	t.Helper()

	harness.Eventually(t, relayStateBound, "the relay status record to show the sender's usage", func() (bool, string) {
		status, err := relayStatusRead(t, relayFilesFor(t, f.account).Status)
		if err != nil {
			return false, err.Error()
		}
		for _, user := range status.Usage {
			if user.User == relayUsageSender {
				return user.BytesSent >= sent && user.RelayedConnections >= connections,
					fmt.Sprintf("the sender sent %d bytes over %d relayed connections", user.BytesSent, user.RelayedConnections)
			}
		}
		return false, "the record has no usage for the sender"
	})
}

// senderBytesSent returns the sender's cumulative bytes sent in the relay's
// status record.
func (f *relayUsageFixture) senderBytesSent(t *testing.T) int64 {
	t.Helper()

	status, err := relayStatusRead(t, relayFilesFor(t, f.account).Status)
	if err != nil {
		t.Fatalf("reading the relay status record: %v", err)
	}
	for _, user := range status.Usage {
		if user.User == relayUsageSender {
			return user.BytesSent
		}
	}
	t.Fatalf("the status record has no usage for the sender")
	return 0
}

// waitRelayedConnection waits until the relay counts a live relayed connection,
// which proves the pair's link re-established after a relay restart.
func (f *relayUsageFixture) waitRelayedConnection(t *testing.T) {
	t.Helper()

	harness.Eventually(t, relayReadyBound, "the pair's link through the relay to reconnect", func() (bool, string) {
		status, err := relayStatusRead(t, relayFilesFor(t, f.account).Status)
		if err != nil {
			return false, err.Error()
		}
		return status.RelayedConnections >= 1, fmt.Sprintf("relayed connections = %d", status.RelayedConnections)
	})
}

// stopRelay stops the relay service and waits for the service manager to
// report it stopped.
func (f *relayUsageFixture) stopRelay(t *testing.T) {
	t.Helper()

	mustRun(t, f.account, f.env, syscontainer.PeersBinary(), "service", "stop", "--relay")
	harness.Eventually(t, relayReadyBound, "the relay service to stop", func() (bool, string) {
		if _, running := relayMainPID(t, f.account); running {
			return false, "the service manager still reports a running relay"
		}
		return true, ""
	})
}

// startRelay starts the relay service and waits for it to run with its status
// record naming the new process.
func (f *relayUsageFixture) startRelay(t *testing.T) {
	t.Helper()

	mustRun(t, f.account, f.env, syscontainer.PeersBinary(), "service", "start", "--relay")
	waitRelayRunning(t, f.account, f.version)
}

// serviceStatus runs peers service status --relay for the relay's account.
func (f *relayUsageFixture) serviceStatus(t *testing.T) string {
	t.Helper()

	res := relayScenarioStatus(t, f.account, f.env)
	if res.ExitCode != 0 {
		t.Fatalf("peers service status --relay: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	return res.Stdout
}

// userList runs peers relay user list for the relay's account.
func (f *relayUsageFixture) userList(t *testing.T) string {
	t.Helper()

	res := runWithEnv(t, f.account, f.env, syscontainer.PeersBinary(), "relay", "user", "list")
	if res.ExitCode != 0 {
		t.Fatalf("peers relay user list: exit %d\nstdout: %s\nstderr: %s",
			res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	return res.Stdout
}

// relayUsageRow returns the fields of the table line whose first field is user,
// or fails when the output has no such line.
func relayUsageRow(t *testing.T, output, user string) []string {
	t.Helper()

	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 && fields[0] == user {
			return fields
		}
	}
	t.Fatalf("the output has no row for %s:\n%s", user, output)
	return nil
}

// relayRowInt reads the integer cell at index at.
func relayRowInt(t *testing.T, fields []string, at int, what string) int {
	t.Helper()

	if at >= len(fields) {
		t.Fatalf("%s: the row has no cell %d: %v", what, at, fields)
	}
	value, err := strconv.Atoi(fields[at])
	if err != nil {
		t.Fatalf("%s: %q is not a number: %v", what, fields[at], err)
	}
	return value
}

// relayRowBytes reads the byte count whose number starts at index at, with the
// IEC unit in the next field, as the relay's tables format it.
func relayRowBytes(t *testing.T, fields []string, at int, what string) int64 {
	t.Helper()

	if at+1 >= len(fields) {
		t.Fatalf("%s: the row has no byte cell at %d: %v", what, at, fields)
	}
	value, err := strconv.ParseFloat(fields[at], 64)
	if err != nil {
		t.Fatalf("%s: %q is not a number: %v", what, fields[at], err)
	}
	units := map[string]float64{
		"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30,
		"TiB": 1 << 40, "PiB": 1 << 50, "EiB": 1 << 60,
	}
	factor, ok := units[fields[at+1]]
	if !ok {
		t.Fatalf("%s: %q is not an IEC unit: %v", what, fields[at+1], fields)
	}
	return int64(value * factor)
}

// TestREQRelay097_UsageInServiceStatus checks that peers service status --relay
// and peers relay user list show the bytes the sender's Broker sent through the
// relay and its current relayed connection, and zeros for a relay user without
// traffic. Each table's columns differ, so the cells are read by position: the
// status Usage table is USER, REGISTRATIONS, CONNECTIONS, SENT, QUOTA, and the
// user list adds STATE and KEYS before them.
func TestREQRelay097_UsageInServiceStatus(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	f := startRelayUsagePair(t)
	sent := f.sendPayload(t, "relay-097-")
	f.waitSenderUsage(t, sent, 1)

	status := f.serviceStatus(t)
	senderRow := relayUsageRow(t, status, relayUsageSender)
	if got := relayRowInt(t, senderRow, 2, "sender CONNECTIONS in the status"); got < 1 {
		t.Errorf("the status shows %d relayed connections for the sender, want at least 1", got)
	}
	if got := relayRowBytes(t, senderRow, 3, "sender SENT in the status"); got < sent {
		t.Errorf("the status shows %s sent for the sender, want at least %d bytes", strings.Join(senderRow[3:5], " "), sent)
	}
	idleRow := relayUsageRow(t, status, relayUsageIdle)
	if got := relayRowInt(t, idleRow, 2, "idle CONNECTIONS in the status"); got != 0 {
		t.Errorf("the status shows %d relayed connections for the idle user, want 0", got)
	}
	if got := relayRowBytes(t, idleRow, 3, "idle SENT in the status"); got != 0 {
		t.Errorf("the status shows %s sent for the idle user, want 0 B", strings.Join(idleRow[3:5], " "))
	}

	listing := f.userList(t)
	senderRow = relayUsageRow(t, listing, relayUsageSender)
	if got := relayRowInt(t, senderRow, 4, "sender CONNECTIONS in the user list"); got < 1 {
		t.Errorf("the user list shows %d relayed connections for the sender, want at least 1", got)
	}
	if got := relayRowBytes(t, senderRow, 5, "sender SENT in the user list"); got < sent {
		t.Errorf("the user list shows %s sent for the sender, want at least %d bytes", strings.Join(senderRow[5:7], " "), sent)
	}
	idleRow = relayUsageRow(t, listing, relayUsageIdle)
	if got := relayRowInt(t, idleRow, 4, "idle CONNECTIONS in the user list"); got != 0 {
		t.Errorf("the user list shows %d relayed connections for the idle user, want 0", got)
	}
	if got := relayRowBytes(t, idleRow, 5, "idle SENT in the user list"); got != 0 {
		t.Errorf("the user list shows %s sent for the idle user, want 0 B", strings.Join(idleRow[5:7], " "))
	}
}

// TestREQRelay098_UsageSurvivesRestart checks that the sender's cumulative
// bytes survive an orderly stop and start, then a SIGKILL after two
// traffic-free minutes, and finally continue from usage.json's backup with the
// usage_restored warning when usage.json itself cannot be read.
func TestREQRelay098_UsageSurvivesRestart(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	f := startRelayUsagePair(t)
	sent := f.sendPayload(t, "relay-098-first-")
	f.waitSenderUsage(t, sent, 1)

	// Read the counter before the orderly stop, so the bound after the restart
	// comes from what the relay itself counted rather than from the payload
	// sizes, which omit the handshake, topic and heartbeat bytes.
	beforeStop := f.senderBytesSent(t)
	if beforeStop < sent {
		t.Fatalf("the status record shows %d bytes sent before the orderly stop, want at least %d", beforeStop, sent)
	}

	// An orderly stop saves the counters and the start loads them again. The
	// status record carries the exact cumulative count; the user list prints it
	// in one-decimal KiB, so its figure allows for that rounding.
	f.stopRelay(t)
	f.startRelay(t)
	if got := f.senderBytesSent(t); got < beforeStop {
		t.Errorf("the status record after an orderly restart shows %d bytes sent, want at least %d", got, beforeStop)
	}
	row := relayUsageRow(t, f.userList(t), relayUsageSender)
	if got := relayRowBytes(t, row, 5, "sender SENT after an orderly restart"); got+relayListRoundingBytes < beforeStop {
		t.Errorf("the user list after an orderly restart shows %s sent, want at least %d bytes",
			strings.Join(row[5:7], " "), beforeStop)
	}

	f.waitRelayedConnection(t)
	// Send well over one payload in the second phase, so the bytes the
	// SIGKILL can lose are far above the handshake bytes a reconnecting pair
	// adds after the restart.
	more := int64(0)
	for i := 0; i < 4; i++ {
		more += f.sendPayload(t, fmt.Sprintf("relay-098-second-%d-", i))
	}
	total := sent + more
	f.waitSenderUsage(t, total, 1)
	beforeKill := f.senderBytesSent(t)
	if beforeKill < total {
		t.Fatalf("the status record shows %d bytes sent before the quiet window, want at least %d", beforeKill, total)
	}

	// The quiet window spans a minute save, so a relay that saves every minute
	// has the counter on disk before the SIGKILL; the kill can lose only a
	// change made in the last minute.
	time.Sleep(relayUsageQuietWindow)

	killed, running := relayMainPID(t, f.account)
	if !running {
		t.Fatalf("the relay service reports no running process before the SIGKILL")
	}
	if err := procsig.SendSignal(killed, syscall.SIGKILL); err != nil {
		t.Fatalf("killing relay process %d: %v", killed, err)
	}
	// The unit restarts after the SIGKILL; start it explicitly as the
	// requirement states, then wait for the new process.
	if res := runWithEnv(t, f.account, f.env, syscontainer.PeersBinary(), "service", "start", "--relay"); res.ExitCode != 0 {
		t.Logf("service start --relay after the SIGKILL exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	waitRelayRunning(t, f.account, f.version)
	// Wait only for the relay to describe the sender again, not for the bytes
	// the SIGKILL may have lost, so the assertion below is what fails when the
	// counter was never saved.
	f.waitSenderUsage(t, sent, 0)
	if got := f.senderBytesSent(t); got < beforeKill {
		t.Errorf("the status record after the SIGKILL restart shows %d bytes sent, want at least the %d bytes the relay counted before the quiet window", got, beforeKill)
	}
	row = relayUsageRow(t, f.userList(t), relayUsageSender)
	if got := relayRowBytes(t, row, 5, "sender SENT after the SIGKILL restart"); got+relayListRoundingBytes < beforeKill {
		t.Errorf("the user list after the SIGKILL restart shows %s sent, want at least the %d bytes the relay counted before the quiet window",
			strings.Join(row[5:7], " "), beforeKill)
	}

	// A damaged usage.json must continue from the backup and say so. The
	// backup holds the save before the last one, which holds the first send's
	// bytes.
	f.stopRelay(t)
	relayStatusWrite(t, f.account, f.usagePath, []byte("not JSON\n"), 0o600)
	f.startRelay(t)
	harness.Eventually(t, relayReadyBound, "the usage_restored warning", func() (bool, string) {
		status, err := relayStatusRead(t, relayFilesFor(t, f.account).Status)
		if err != nil {
			return false, err.Error()
		}
		for _, warning := range status.Warnings {
			if warning.Code == "usage_restored" {
				return true, ""
			}
		}
		return false, fmt.Sprintf("the status record's warnings are %v", status.Warnings)
	})
	row = relayUsageRow(t, f.userList(t), relayUsageSender)
	if got := relayRowBytes(t, row, 5, "sender SENT restored from the backup"); got < sent {
		t.Errorf("the user list restored from the backup shows %s sent, want at least %d bytes",
			strings.Join(row[5:7], " "), sent)
	}
	if status := f.serviceStatus(t); !strings.Contains(status, "usage counters continued from the backup") {
		t.Errorf("the status does not state that the usage came from the backup:\n%s", status)
	}
}
