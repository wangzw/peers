//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

// auditRotationScaleEnv turns the audit size unit into KiB in a peers_testenv
// build, so a 4 MiB limit becomes 4 KiB.
const auditRotationScaleEnv = "PEERS_TEST_LOG_SIZE_KIB"

// auditRotationLimitKiB is the log.audit_max_mib value every scenario sets,
// which is 4 KiB under the testenv scale.
const auditRotationLimitKiB = 4

// auditRotationLine is the part of an audit record the file checks read.
type auditRotationLine struct {
	Time  string `json:"time"`
	Event string `json:"event"`
	Key   string `json:"key"`
	New   *struct {
		Kind  string          `json:"kind"`
		Value json.RawMessage `json:"value"`
	} `json:"new"`
}

// TestREQBrokerConfig138_AuditRotation checks that a Broker's audit file is
// rotated by size into log.audit_keep generations, that reading covers them,
// and that an embedded Broker's persistence directory rotates P/state/audit.log.
func TestREQBrokerConfig138_AuditRotation(t *testing.T) {
	t.Parallel()

	t.Run("user Broker", func(t *testing.T) {
		t.Parallel()
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "audit-rotation-user"})
		listen := host.FreeAddr(t)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: auditRotationConfig(listen),
			Env:        map[string]string{auditRotationScaleEnv: "1"},
		})
		op := ctOperator(t, host)
		defer op.End(t)

		path := ctcAuditLogPath(host)
		dir := filepath.Dir(path)
		modeOwner := auditRotationStat(t, host, path)
		last, rotations := auditRotationFill(t, host, path, 4, func(i int) {
			auditRotationSetAlias(t, op, i)
		})
		if rotations < 4 {
			t.Fatalf("the audit file rotated %d times after %d alias changes, want at least 4", rotations, last+1)
		}
		if got := auditRotationStat(t, host, path); got != modeOwner {
			t.Fatalf("the rotated audit.log has %s, want the mode and owner it had before rotation, %s", got, modeOwner)
		}

		names, sizes := auditRotationFiles(t, host, dir)
		if want := []string{"audit.log", "audit.log.1", "audit.log.2"}; !sameStrings(names, want) {
			t.Fatalf("the audit directory holds %v, want %v", names, want)
		}
		for _, name := range names {
			if sizes[name] > int64(auditRotationLimitKiB)*1024 {
				t.Errorf("%s is %d bytes, past the %d KiB limit", name, sizes[name], auditRotationLimitKiB)
			}
		}
		aliases := auditRotationAliases(t, host, []string{
			filepath.Join(dir, "audit.log.2"),
			filepath.Join(dir, "audit.log.1"),
			filepath.Join(dir, "audit.log"),
		})
		auditRotationAssertContiguous(t, aliases, last)

		events := ctAudit(t, host, time.Time{}, 0)
		if len(events) != len(aliases) {
			t.Fatalf("the Broker reads %d records, the kept generations hold %d", len(events), len(aliases))
		}
		res := host.ExecProgram(t, []string{ctBinary(t), "audit"}, progname.Broker, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers-broker audit exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		lines := ctNonEmptyLines(res.Stdout)
		if len(lines) != len(aliases) {
			t.Fatalf("peers-broker audit printed %d lines for %d kept records:\n%s", len(lines), len(aliases), res.Stdout)
		}
		for i, line := range lines {
			if !strings.Contains(line, auditRotationAlias(aliases[i])) {
				t.Fatalf("audit line %d is %q, want the kept alias %d", i+1, line, aliases[i])
			}
			if got := events[i].GetNewValue().GetStringValue(); got != auditRotationAlias(aliases[i]) {
				t.Fatalf("record %d has alias %q, want %q", i+1, got, auditRotationAlias(aliases[i]))
			}
		}

		if len(aliases) < 10 {
			t.Fatalf("the kept generations hold %d alias changes, want at least 10 for the limit check", len(aliases))
		}
		wantNewest := aliases[len(aliases)-10:]
		res = host.ExecProgram(t, []string{ctBinary(t), "audit", "--limit", "10"}, progname.Broker, nil)
		if res.ExitCode != 0 {
			t.Fatalf("peers-broker audit --limit 10 exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		limited := ctNonEmptyLines(res.Stdout)
		if len(limited) != 10 {
			t.Fatalf("the command printed %d lines, want the newest 10", len(limited))
		}
		for i, line := range limited {
			if want := auditRotationAlias(wantNewest[i]); !strings.Contains(line, want) {
				t.Fatalf("limited audit line %d is %q, want the newest alias %q on disk", i+1, line, want)
			}
		}
	})

	t.Run("rotation off", func(t *testing.T) {
		t.Parallel()
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "audit-rotation-off"})
		listen := host.FreeAddr(t)
		ctStartBroker(t, host, harness.BrokerSpec{
			ConfigYAML: auditRotationConfig(listen),
			Env:        map[string]string{auditRotationScaleEnv: "1"},
		})
		op := ctOperator(t, host)
		defer op.End(t)

		path := ctcAuditLogPath(host)
		dir := filepath.Dir(path)
		last, rotations := auditRotationFill(t, host, path, 1, func(i int) {
			auditRotationSetAlias(t, op, i)
		})
		if rotations < 1 {
			t.Fatalf("the audit file never rotated after %d alias changes", last+1)
		}
		before, _ := auditRotationFiles(t, host, dir)

		ctDecodeSetConfig(t, ctSetConfig(t, op, "log.audit_max_mib", "0"))

		limit := int64(auditRotationLimitKiB) * 1024
		for i := last + 1; i < last+400; i++ {
			auditRotationSetAlias(t, op, i)
			if int64(len(host.ReadFile(t, path))) > limit {
				break
			}
		}

		names, sizes := auditRotationFiles(t, host, dir)
		if !sameStrings(names, before) {
			t.Fatalf("with rotation off the audit directory holds %v, want the files from before the change %v", names, before)
		}
		if sizes["audit.log"] <= limit {
			t.Fatalf("audit.log is %d bytes, want it past the old %d-byte limit with rotation off", sizes["audit.log"], limit)
		}
	})

	t.Run("embedded Broker with a persistence directory", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")
		persistDir := ebPersistDir(t, host, "eb-audit-rotation")
		session := ebStartReady(t, host, ebSpec{
			Name: "audit-rotation",
			Args: []string{"--persist-dir", persistDir},
			Env:  map[string]string{auditRotationScaleEnv: "1"},
		})
		ebSetConfig(t, session, "log.audit_max_mib", strconv.Itoa(auditRotationLimitKiB)).MustOK(t)
		ebSetConfig(t, session, "log.audit_keep", "2").MustOK(t)

		stateDir := filepath.Join(persistDir, "state")
		path := filepath.Join(stateDir, "audit.log")
		last, rotations := auditRotationFill(t, host, path, 4, func(i int) {
			ebSetConfig(t, session, "broker.alias", auditRotationAlias(i)).MustOK(t)
		})
		if rotations < 4 {
			t.Fatalf("P/state/audit.log rotated %d times after %d alias changes, want at least 4", rotations, last+1)
		}

		names, sizes := auditRotationFiles(t, host, stateDir)
		want := []string{"audit.log", "audit.log.1", "audit.log.2"}
		if !sameStrings(names, want) {
			t.Fatalf("the persistence directory's state directory holds audit files %v, want %v", names, want)
		}
		for _, name := range names {
			if sizes[name] > int64(auditRotationLimitKiB)*1024 {
				t.Errorf("%s is %d bytes, past the %d KiB limit", name, sizes[name], auditRotationLimitKiB)
			}
		}
		aliases := auditRotationAliases(t, host, []string{
			filepath.Join(stateDir, "audit.log.2"),
			filepath.Join(stateDir, "audit.log.1"),
			filepath.Join(stateDir, "audit.log"),
		})
		auditRotationAssertContiguous(t, aliases, last)
	})

	t.Run("embedded Broker without a persistence directory", func(t *testing.T) {
		t.Parallel()
		c := ebFlat(t, 2)
		host := c.Node("hostA")
		freshHome := "/home/peer/audit-eb-home"
		freshWork := "/home/peer/audit-eb-work"
		freshTmp := "/home/peer/audit-eb-tmp"
		dirs := []string{freshHome, freshWork, freshTmp}
		for _, dir := range dirs {
			ebMkdir(t, host, dir)
		}
		before := map[string]string{}
		for _, dir := range dirs {
			before[dir] = ebDirListing(t, host, dir)
		}

		session := ebStartReady(t, host, ebSpec{
			Name:            "audit-no-persist",
			Workdir:         freshWork,
			ConfigDir:       "/home/peer/.claude",
			ExportConfigDir: true,
			Env:             map[string]string{"HOME": freshHome, "TMPDIR": freshTmp, auditRotationScaleEnv: "1"},
		})
		ebSetConfig(t, session, "log.audit_max_mib", strconv.Itoa(auditRotationLimitKiB)).MustOK(t)
		ebSetConfig(t, session, "log.audit_keep", "1").MustOK(t)
		for i := 0; i < 40; i++ {
			ebSetConfig(t, session, "broker.alias", auditRotationAlias(i)).MustOK(t)
		}
		session.StopMCP(t, syscall.SIGTERM)

		for _, dir := range dirs {
			if got := ebDirListing(t, host, dir); got != before[dir] {
				t.Fatalf("%s changed under an embedded Broker without a persistence directory:\nbefore:\n%s\nafter:\n%s", dir, before[dir], got)
			}
			res := host.Exec(t, []string{"find", dir, "-name", "audit.log*", "-print"}, nil)
			if res.ExitCode != 0 {
				t.Fatalf("finding audit files under %s: exit %d: %s", dir, res.ExitCode, res.Stderr)
			}
			if out := strings.TrimSpace(res.Stdout); out != "" {
				t.Fatalf("an embedded Broker without a persistence directory wrote audit files:\n%s", out)
			}
		}
	})
}

// auditRotationConfig is the user Broker configuration the scenarios start
// with: a 4 KiB audit limit under the testenv scale and two kept generations.
func auditRotationConfig(listen string) string {
	return ctConfig(fmt.Sprintf("broker:\n  alias: audit-rotation\n  listen: %s\nlog:\n  audit_max_mib: %d\n  audit_keep: 2", yamlString(listen), auditRotationLimitKiB))
}

// auditRotationAlias is the broker.alias value of change i.
func auditRotationAlias(i int) string {
	return fmt.Sprintf("audit-%d", i)
}

func auditRotationSetAlias(t *testing.T, s *harness.Session, i int) {
	t.Helper()
	ctDecodeSetConfig(t, ctSetConfig(t, s, "broker.alias", auditRotationAlias(i)))
}

// auditRotationFill sets change 0, 1, ... until the current audit file has
// rotated want times and returns the last change's index and the counted
// rotations. A rotation shows as a new first record in the current file.
func auditRotationFill(t *testing.T, host *harness.Node, path string, want int, set func(int)) (int, int) {
	t.Helper()
	previous := ""
	rotations := 0
	last := -1
	for i := 0; i < 500 && rotations < want; i++ {
		set(i)
		last = i
		first := auditRotationFirstLine(t, host, path)
		if previous != "" && first != previous {
			rotations++
		}
		previous = first
	}
	return last, rotations
}

// auditRotationFirstLine returns the first record of an audit file.
func auditRotationFirstLine(t *testing.T, host *harness.Node, path string) string {
	t.Helper()
	data := host.ReadFile(t, path)
	line, _, _ := strings.Cut(strings.TrimSpace(string(data)), "\n")
	return line
}

// auditRotationStat returns the mode, uid and gid of an audit file.
func auditRotationStat(t *testing.T, host *harness.Node, path string) string {
	t.Helper()
	res := host.Exec(t, []string{"stat", "-c", "%a %u %g", path}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("stat %s: exit %d: %s", path, res.ExitCode, res.Stderr)
	}
	return strings.TrimSpace(res.Stdout)
}

// auditRotationFiles lists the audit files directly under dir, sorted, with
// their sizes.
func auditRotationFiles(t *testing.T, host *harness.Node, dir string) ([]string, map[string]int64) {
	t.Helper()
	res := host.Exec(t, []string{"find", dir, "-mindepth", "1", "-maxdepth", "1", "-printf", "%f\t%s\n"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("listing %s: exit %d: %s", dir, res.ExitCode, res.Stderr)
	}
	var names []string
	sizes := make(map[string]int64)
	for _, line := range ctNonEmptyLines(res.Stdout) {
		name, sizeText, ok := strings.Cut(line, "\t")
		if !ok {
			t.Fatalf("unexpected find output line %q", line)
		}
		if name != "audit.log" && !strings.HasPrefix(name, "audit.log.") {
			continue
		}
		size, err := strconv.ParseInt(sizeText, 10, 64)
		if err != nil {
			t.Fatalf("parsing the size of %s: %v", name, err)
		}
		names = append(names, name)
		sizes[name] = size
	}
	sort.Strings(names)
	return names, sizes
}

// auditRotationAliases parses the files in order and returns the index of each
// broker.alias change, checking that every line parses.
func auditRotationAliases(t *testing.T, host *harness.Node, paths []string) []int {
	t.Helper()
	var aliases []int
	for _, path := range paths {
		data := host.ReadFile(t, path)
		for _, line := range strings.Split(string(data), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var record auditRotationLine
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatalf("%s holds an unparseable line %q: %v", path, line, err)
			}
			if record.Time == "" || record.Event == "" {
				t.Fatalf("%s holds a line without a time or event: %q", path, line)
			}
			if record.Event != "config_set" || record.Key != "broker.alias" || record.New == nil || record.New.Kind != "string" {
				continue
			}
			var value string
			if err := json.Unmarshal(record.New.Value, &value); err != nil {
				t.Fatalf("%s: decoding the new value: %v", path, err)
			}
			n, err := strconv.Atoi(strings.TrimPrefix(value, "audit-"))
			if err != nil {
				t.Fatalf("%s: alias %q is not audit-<n>", path, value)
			}
			aliases = append(aliases, n)
		}
	}
	return aliases
}

// auditRotationAssertContiguous checks that the kept alias changes are
// consecutive and end at last.
func auditRotationAssertContiguous(t *testing.T, aliases []int, last int) {
	t.Helper()
	if len(aliases) == 0 {
		t.Fatal("the kept generations hold no alias change")
	}
	if got := aliases[len(aliases)-1]; got != last {
		t.Fatalf("the newest kept alias is %d, want the last change %d", got, last)
	}
	for i := 1; i < len(aliases); i++ {
		if aliases[i] != aliases[i-1]+1 {
			t.Fatalf("alias %d follows %d, want no gap in the kept records", aliases[i], aliases[i-1])
		}
	}
}
