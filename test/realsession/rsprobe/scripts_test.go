package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	realSessionWorkflowPath = "../../../.github/workflows/real-session.yml"
	probeScriptsDir         = "../probes"
)

// TestRealSessionWorkflowShape checks the workflow triggers, permissions, and
// each job's steps, token scoping and scan-before-upload order.
func TestRealSessionWorkflowShape(t *testing.T) {
	doc := loadRealSessionWorkflow(t)

	triggers := asMap(t, doc["on"], "on")
	if len(triggers) != 1 {
		t.Fatalf("triggers = %v, want only push", mapKeys(triggers))
	}
	push := asMap(t, triggers["push"], "on.push")
	if len(push) != 1 {
		t.Fatalf("push trigger = %v, want only branches", mapKeys(push))
	}
	branches := asSlice(t, push["branches"], "on.push.branches")
	wantBranches := []string{"probe/**", "probe-macos/**"}
	if len(branches) != len(wantBranches) {
		t.Fatalf("on.push.branches = %v, want %v", branches, wantBranches)
	}
	for i, want := range wantBranches {
		if got := asString(t, branches[i], "on.push.branches entry"); got != want {
			t.Errorf("on.push.branches[%d] = %q, want %q", i, got, want)
		}
	}

	permissions := asMap(t, doc["permissions"], "permissions")
	if len(permissions) != 1 || permissions["contents"] != "read" {
		t.Errorf("permissions = %v, want {contents: read}", permissions)
	}

	jobs := asMap(t, doc["jobs"], "jobs")
	if len(jobs) != 2 {
		t.Fatalf("jobs = %v, want probe and probe-macos", mapKeys(jobs))
	}

	// The macOS root is /private/tmp, not /tmp: macOS makes /tmp a symlink,
	// and Claude Code keys workspace trust by the resolved path, so a root
	// under /tmp would miss the pre-accepted entry and stop at the dialog.
	cases := []struct {
		job        string
		prefix     string
		runsOn     string
		root       string
		uploadName string
		tools      string
	}{
		{"probe", "probe/", "ubuntu-24.04", "/tmp/peers-rs", "probe-${{ env.PROBE }}", "apt-get"},
		{"probe-macos", "probe-macos/", "macos-latest", "/private/tmp/peers-rs", "probe-macos-${{ env.PROBE }}", "brew install"},
	}
	for _, tc := range cases {
		t.Run(tc.job, func(t *testing.T) {
			job := asMap(t, jobs[tc.job], "jobs."+tc.job)
			if _, ok := job["permissions"]; ok {
				t.Errorf("jobs.%s has its own permissions block; the job must rely on the workflow-level contents: read", tc.job)
			}
			if got := asString(t, job["runs-on"], "jobs."+tc.job+".runs-on"); got != tc.runsOn {
				t.Errorf("jobs.%s.runs-on = %q, want %q", tc.job, got, tc.runsOn)
			}
			wantIf := "startsWith(github.ref_name, '" + tc.prefix + "')"
			if got := asString(t, job["if"], "jobs."+tc.job+".if"); got != wantIf {
				t.Errorf("jobs.%s.if = %q, want %q", tc.job, got, wantIf)
			}

			env := asMap(t, job["env"], "jobs."+tc.job+".env")
			if _, ok := env["CLAUDE_CODE_OAUTH_TOKEN"]; ok {
				t.Errorf("jobs.%s.env contains CLAUDE_CODE_OAUTH_TOKEN; the token must be step-scoped", tc.job)
			}
			if got := asString(t, env["R"], "jobs."+tc.job+".env.R"); got != tc.root {
				t.Errorf("jobs.%s.env.R = %q, want %q", tc.job, got, tc.root)
			}

			steps := asSlice(t, job["steps"], "jobs."+tc.job+".steps")
			const wantToken = "${{ secrets.CLAUDE_CODE_OAUTH_TOKEN }}"
			var tokenSteps []string
			for _, raw := range steps {
				step := asMap(t, raw, "workflow step")
				rawEnv, ok := step["env"]
				if !ok {
					continue
				}
				stepEnv := asMap(t, rawEnv, "step env")
				value, ok := stepEnv["CLAUDE_CODE_OAUTH_TOKEN"]
				if !ok {
					continue
				}
				name := asString(t, step["name"], "step name")
				tokenSteps = append(tokenSteps, name)
				if value != wantToken {
					t.Errorf("%s: CLAUDE_CODE_OAUTH_TOKEN = %v, want %q", name, value, wantToken)
				}
			}
			wantTokenSteps := []string{"Prepare", "Run the probe", "Scan the evidence for the token"}
			if strings.Join(tokenSteps, ",") != strings.Join(wantTokenSteps, ",") {
				t.Errorf("%s: steps with CLAUDE_CODE_OAUTH_TOKEN = %v, want %v", tc.job, tokenSteps, wantTokenSteps)
			}

			for name, want := range map[string]int{
				"Install tools":       10,
				"Install Claude Code": 10,
				"Build":               15,
			} {
				step := findWorkflowStepByName(t, steps, name)
				got, ok := step["timeout-minutes"].(int)
				if !ok {
					t.Errorf("%s: %s has no integer timeout-minutes; got %v", tc.job, name, step["timeout-minutes"])
					continue
				}
				if got != want {
					t.Errorf("%s: %s timeout-minutes = %d, want %d", tc.job, name, got, want)
				}
			}

			install := findWorkflowStepByName(t, steps, "Install tools")
			installRun := asString(t, install["run"], "Install tools run")
			if !strings.Contains(installRun, tc.tools) {
				t.Errorf("%s: Install tools does not use %q", tc.job, tc.tools)
			}
			if strings.Contains(installRun, "sudo") {
				t.Errorf("%s: Install tools uses sudo; the job runs as the runner account", tc.job)
			}
			if tc.job == "probe-macos" && strings.Contains(installRun, "apt-get") {
				t.Errorf("the macOS job installs packages with apt-get")
			}
			if tc.job == "probe" && !strings.Contains(installRun, "-E LD_LIBRARY_PATH") {
				t.Errorf("probe: Install tools does not keep the private library path off the traced process")
			}

			// The scan runs before the upload and even after a failed probe,
			// so a failed probe still leaves evidence.
			scanIndex := findWorkflowStepIndex(t, steps, "Scan the evidence for the token")
			uploadIndex := findWorkflowStepIndexByUses(t, steps, "actions/upload-artifact@")
			if scanIndex > uploadIndex {
				t.Errorf("%s: the scan step is at index %d, after the upload at %d", tc.job, scanIndex, uploadIndex)
			}
			scan := asMap(t, steps[scanIndex], "scan step")
			if got := asString(t, scan["id"], "scan id"); got != "scan" {
				t.Errorf("%s: the scan step id = %q, want scan", tc.job, got)
			}
			const wantScanIf = "${{ !cancelled() }}"
			if got := asString(t, scan["if"], "scan if"); got != wantScanIf {
				t.Errorf("%s: the scan step if = %q, want %q", tc.job, got, wantScanIf)
			}
			scanRun := asString(t, scan["run"], "scan run")
			for _, want := range []string{
				`-z "$CLAUDE_CODE_OAUTH_TOKEN"`,
				`"$RUNNER_TEMP/build/rsprobe" scan-secret --dir "$R/out" --env CLAUDE_CODE_OAUTH_TOKEN`,
				"rm -rf " + tc.root + "/out",
				// A scan that could not run fails the step like a hit, so
				// nothing is uploaded unscanned.
				`if [ "$status" -ne 0 ]; then`,
				`the evidence scan failed`,
			} {
				if !strings.Contains(scanRun, want) {
					t.Errorf("%s: the scan step does not contain %q", tc.job, want)
				}
			}

			// The upload runs only after a passing scan while the job is not
			// cancelled, so a failed probe still uploads its evidence.
			upload := asMap(t, steps[uploadIndex], "upload step")
			const wantUploadIf = "${{ !cancelled() && steps.scan.outcome == 'success' }}"
			if got := asString(t, upload["if"], "upload-artifact if"); got != wantUploadIf {
				t.Errorf("%s: upload-artifact if = %q, want %q", tc.job, got, wantUploadIf)
			}
			with := asMap(t, upload["with"], "upload-artifact.with")
			wantPath := tc.root + "/out/${{ env.PROBE }}/"
			if got := asString(t, with["path"], "upload-artifact.path"); got != wantPath {
				t.Errorf("%s: upload-artifact path = %q, want %q", tc.job, got, wantPath)
			}
			if got := asString(t, with["name"], "upload-artifact.name"); got != tc.uploadName {
				t.Errorf("%s: upload-artifact name = %q, want %q", tc.job, got, tc.uploadName)
			}
			if got := asString(t, with["if-no-files-found"], "upload-artifact.if-no-files-found"); got != "error" {
				t.Errorf("%s: upload-artifact if-no-files-found = %q, want error", tc.job, got)
			}
			if got, ok := with["retention-days"].(int); !ok || got != 1 {
				t.Errorf("%s: upload-artifact retention-days = %v, want 1", tc.job, with["retention-days"])
			}

			selectStep := findWorkflowStepByName(t, steps, "Select the probe")
			selectRun := asString(t, selectStep["run"], "Select the probe run")
			if !strings.Contains(selectRun, "${GITHUB_REF_NAME#"+tc.prefix+"}") {
				t.Errorf("%s: Select the probe does not strip the %q prefix", tc.job, tc.prefix)
			}
		})
	}
}

// TestRealSessionScriptsUseNoSudo checks that the job runs as the runner
// account: no probe script, hosta-init.sh or workflow line may call sudo, and
// the hosta service must run as a non-root user.
func TestRealSessionScriptsUseNoSudo(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join(probeScriptsDir, "*"))
	if err != nil {
		t.Fatalf("globbing the probe scripts: %v", err)
	}
	paths = append(paths, filepath.Join(probeScriptsDir, "..", "hosta-init.sh"), realSessionWorkflowPath)
	for _, path := range paths {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("inspecting %s: %v", path, err)
		}
		if info.IsDir() {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		for i, line := range strings.Split(string(data), "\n") {
			if strings.Contains(line, "sudo") {
				t.Errorf("%s:%d calls sudo: %s", path, i+1, strings.TrimSpace(line))
			}
		}
	}

	composePath := filepath.Join(probeScriptsDir, "..", "compose.yaml")
	data, err := os.ReadFile(composePath)
	if err != nil {
		t.Fatalf("reading %s: %v", composePath, err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("parsing %s: %v", composePath, err)
	}
	services := asMap(t, doc["services"], "services")
	hosta := asMap(t, services["hosta"], "services.hosta")
	user, _ := hosta["user"].(string)
	user = strings.TrimSpace(user)
	if user == "" {
		t.Fatalf("the hosta service has no user:, so it would run as root")
	}
	if user == "root" || user == "0" || strings.HasPrefix(user, "0:") || strings.HasPrefix(user, "root:") {
		t.Errorf("the hosta service runs as %q, want a non-root account", user)
	}
}

// TestMcpToggleStubIsTraced checks that mcp-toggle starts its stub through
// traced-exec with --signals, so the trace records the signal that ends it.
func TestMcpToggleStubIsTraced(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(probeScriptsDir, "mcp-toggle.sh"))
	if err != nil {
		t.Fatalf("reading mcp-toggle.sh: %v", err)
	}
	for _, want := range []string{`"traced-exec", "--signals"`, `"sigstub"`, `RS_TRACE_DIR`} {
		if !strings.Contains(string(data), want) {
			t.Errorf("mcp-toggle's stub config lacks %s", want)
		}
	}
}

// TestProbeScriptsDoNotDumpEnvironment checks that probe scripts and the
// workflow never print whole environments or enable shell tracing.
func TestProbeScriptsDoNotDumpEnvironment(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join(probeScriptsDir, "*.sh"))
	if err != nil {
		t.Fatalf("globbing probe scripts: %v", err)
	}
	paths = append(paths, realSessionWorkflowPath)

	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		// lib.sh reads /proc/<pid>/environ through rs_proc_vars; that one
		// helper is the reason the function exists, so lib.sh is exempt from
		// the process-environment patterns.
		allowProcEnvReads := filepath.Base(path) == "lib.sh"
		for _, finding := range environmentDumpFindings(string(data), allowProcEnvReads) {
			t.Errorf("%s dumps the environment: %q", path, finding)
		}
	}

	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.sh")
	if err := os.WriteFile(bad, []byte("#!/usr/bin/env bash\nset -x\n"), 0o600); err != nil {
		t.Fatalf("writing the negative control: %v", err)
	}
	data, err := os.ReadFile(bad)
	if err != nil {
		t.Fatalf("reading the negative control: %v", err)
	}
	if findings := environmentDumpFindings(string(data), false); len(findings) == 0 {
		t.Fatalf("the check does not report a script containing set -x")
	}

	for _, line := range []string{
		"set -x",
		"printenv",
		"declare -p",
		"declare -x",
		"export -p",
		"set",
		"set;",
		"export",
		"compgen -e",
		"set -o xtrace",
		"bash -x probe.sh",
		"/usr/bin/env",
		`"$R/run" /usr/bin/env >f`,
		"/proc/1/environ",
		`cat /proc/1/environ`,
		`env >"$OUT/e.txt"`,
		"env>f",
		"env",
		"cmd; env",
		"then env",
		`p="${X#y}"; env`,
	} {
		if findings := environmentDumpFindings(line, false); len(findings) == 0 {
			t.Errorf("the check does not report %q", line)
		}
	}
	// The run-wrapper form is the most likely way the token reaches the
	// evidence, because env is not at the start of a command segment.
	t.Run("run wrapper env redirect", func(t *testing.T) {
		const line = `"$R/run" env >"$OUT/x"`
		if findings := environmentDumpFindings(line, false); len(findings) == 0 {
			t.Errorf("the check does not report %q", line)
		}
	})

	for _, line := range []string{
		"      env:",
		"env FOO=1 cmd",
		`p="${GITHUB_REF_NAME#probe/}"`,
		"cmd # set -x",
		"set -euo pipefail",
		"export FOO=1",
		"declare -r X=1",
		"compgen -c",
		"bash probe.sh",
		"#!/usr/bin/env bash",
		"environment: ok",
	} {
		if findings := environmentDumpFindings(line, false); len(findings) != 0 {
			t.Errorf("the check reports a harmless line %q as %v", line, findings)
		}
	}

	// lib.sh may read /proc/<pid>/environ, but only through the helper: the
	// same read in any other script is still reported, and /usr/bin/env is
	// reported even in lib.sh because the exemption covers environ alone.
	if findings := environmentDumpFindings("cat /proc/1/environ", true); len(findings) != 0 {
		t.Errorf("the lib.sh exemption still reports /proc/1/environ as %v", findings)
	}
	if findings := environmentDumpFindings("/usr/bin/env", true); len(findings) == 0 {
		t.Errorf("the lib.sh exemption still hides /usr/bin/env")
	}
}

// TestProbeScriptsUseTheLibraryCleanupChain checks that probe scripts register
// cleanup with rs_on_exit instead of installing their own trap.
func TestProbeScriptsUseTheLibraryCleanupChain(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join(probeScriptsDir, "*.sh"))
	if err != nil {
		t.Fatalf("globbing probe scripts: %v", err)
	}
	if len(paths) == 0 {
		t.Fatalf("no probe scripts found in %s", probeScriptsDir)
	}
	for _, path := range paths {
		if filepath.Base(path) == "lib.sh" {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		if strings.Contains(string(data), "trap ") {
			t.Errorf("%s installs its own trap; register cleanup with rs_on_exit instead", path)
		}
	}
}

// TestProbeScriptsAvoidBash32CaseExpansions checks that the probe scripts use
// no case-modifying parameter expansion: bash 3.2, which macOS ships as
// /bin/bash, rejects ${x,,}, ${x^^}, ${x,} and ${x^} with "bad substitution".
// The rsprobe tests source lib.sh through exec.Command("bash"), so such a
// construct in the library fails the macOS test job.
func TestProbeScriptsAvoidBash32CaseExpansions(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join(probeScriptsDir, "*.sh"))
	if err != nil {
		t.Fatalf("globbing probe scripts: %v", err)
	}
	if len(paths) == 0 {
		t.Fatalf("no probe scripts found in %s", probeScriptsDir)
	}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		for _, finding := range bash32CaseExpansionFindings(string(data)) {
			t.Errorf("%s uses a case-modifying expansion bash 3.2 rejects: %q", path, finding)
		}
	}

	for _, line := range []string{
		`if [[ "${zone,,}" != z ]]; then`,
		`upper="${name^^}"`,
		`first="${name,}"`,
		`first="${name^}"`,
		`lower="${NAME,,}"`,
		`stripped="${name,pat}"`,
		`folded="${name^pat}"`,
	} {
		if findings := bash32CaseExpansionFindings(line); len(findings) == 0 {
			t.Errorf("the check does not report %q", line)
		}
	}
	for _, line := range []string{
		`if [[ "$zone" != z && "$zone" != Z ]]; then`,
		`local off_hour=$((10#${zone:1:2}))`,
		`local frac="${BASH_REMATCH[8]}" zone="${BASH_REMATCH[9]}"`,
		`printf '%s' "${value@Q}"`,
	} {
		if findings := bash32CaseExpansionFindings(line); len(findings) != 0 {
			t.Errorf("the check reports a bash 3.2 line %q as %v", line, findings)
		}
	}
}

// bash32CaseExpansionFindings returns the non-comment lines that use ${x,,},
// ${x^^}, ${x,}, ${x^}, ${x,pat} or ${x^pat}, in a plain or subscripted
// expansion.
func bash32CaseExpansionFindings(text string) []string {
	pattern := regexp.MustCompile(`\$\{[A-Za-z_][A-Za-z0-9_]*(\[[^]]*\])?(\^\^|,,|\^|,)[^}]*\}`)
	var findings []string
	for _, line := range strings.Split(text, "\n") {
		line = stripShellComment(line)
		if pattern.MatchString(line) {
			findings = append(findings, strings.TrimSpace(line))
		}
	}
	return findings
}

// TestProbeNamesMatchScripts checks that the probe scripts and the Linux workflow
// case list equal probeNames and the macOS case list is a subset of it.
func TestProbeNamesMatchScripts(t *testing.T) {
	known := make(map[string]bool, len(probeNames))
	for _, name := range probeNames {
		if known[name] {
			t.Fatalf("probeNames lists %q twice", name)
		}
		known[name] = true
	}

	entries, err := os.ReadDir(probeScriptsDir)
	if err != nil {
		t.Fatalf("reading %s: %v", probeScriptsDir, err)
	}
	scripts := make(map[string]bool, len(probeNames))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sh") {
			continue
		}
		name := strings.TrimSuffix(entry.Name(), ".sh")
		if name == "lib" {
			continue
		}
		scripts[name] = true
		if !known[name] {
			t.Errorf("probe script %s is not in probeNames", entry.Name())
		}
	}
	for _, name := range probeNames {
		if !scripts[name] {
			t.Errorf("probeNames lists %q but probes/%s.sh does not exist", name, name)
		}
	}

	doc := loadRealSessionWorkflow(t)
	if code, ok := unknownProbeExitCode(t, doc); !ok || code == 0 {
		t.Errorf("the case branch for an unknown probe must exit non-zero; exit code = %d (found = %v)", code, ok)
	}

	caseNames := workflowCaseNames(t, doc)
	seen := make(map[string]bool, len(caseNames))
	for _, name := range caseNames {
		if !known[name] {
			t.Errorf("the workflow case lists %q, which is not in probeNames", name)
		}
		if seen[name] {
			t.Errorf("the workflow case lists %q twice", name)
		}
		seen[name] = true
	}
	for _, name := range probeNames {
		if !seen[name] {
			t.Errorf("the workflow case does not list %q", name)
		}
	}

	macOSNames := workflowCaseNamesInJob(t, doc, "probe-macos")
	if len(macOSNames) == 0 {
		t.Errorf("jobs.probe-macos Select the probe has no case labels")
	}
	macOSSeen := make(map[string]bool, len(macOSNames))
	for _, name := range macOSNames {
		if !known[name] {
			t.Errorf("the macOS workflow case lists %q, which is not in probeNames", name)
		}
		if macOSSeen[name] {
			t.Errorf("the macOS workflow case lists %q twice", name)
		}
		macOSSeen[name] = true
	}
	for _, name := range []string{"preflight", "registry", "adapter-lifecycle", "mcp-adapter-delivery", "mcp-adapter-lifecycle", "mcp-adapter-token", "mcp-adapter-status"} {
		if !macOSSeen[name] {
			t.Errorf("the macOS workflow case does not list %q", name)
		}
	}
}

// TestLibResolvesComposeFromScriptLocation checks that lib.sh finds the compose
// file from its own location, not the caller's working directory.
func TestLibResolvesComposeFromScriptLocation(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	env := make([]string, 0, len(os.Environ())+3)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "RS_COMPOSE=") {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "R="+root, "PROBE=selftest")

	cmd := exec.Command("bash", "-c", `source "$1"; printf '%s' "$RS_COMPOSE"`, "bash", lib)
	cmd.Dir = root
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("sourcing lib.sh from %s: %v\n%s", root, err, out)
	}
	got, err := filepath.EvalSymlinks(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("resolving RS_COMPOSE %q: %v", strings.TrimSpace(string(out)), err)
	}
	want, err := filepath.Abs(filepath.Join("..", "compose.yaml"))
	if err != nil {
		t.Fatalf("resolving the expected compose path: %v", err)
	}
	want, err = filepath.EvalSymlinks(want)
	if err != nil {
		t.Fatalf("resolving the expected compose path %q: %v", want, err)
	}
	if got != want {
		t.Errorf("RS_COMPOSE = %q, want %q", got, want)
	}
}

// TestLibExportsRSRoot checks that lib.sh exports RS_ROOT for docker compose.
func TestLibExportsRSRoot(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "RS_ROOT=") {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "R="+root, "PROBE=selftest")

	// printenv is a child process, so it reports only exported variables.
	cmd := exec.Command("bash", "-c", `source "$1"; printenv RS_ROOT`, "bash", lib)
	cmd.Dir = root
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("sourcing lib.sh: %v\n%s", err, out)
	}
	if got := strings.TrimSpace(string(out)); got != root {
		t.Errorf("exported RS_ROOT = %q, want %q", got, root)
	}
}

// TestSocketOwnerPIDDarwin checks that the macOS branch selects the listener,
// not a connected client with a leading arrow.
func TestSocketOwnerPIDDarwin(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(bin, "uname"), []byte("#!/bin/sh\nprintf 'Darwin\\n'\n"), 0o755); err != nil {
		t.Fatalf("writing the uname stub: %v", err)
	}
	if err := os.WriteFile(filepath.Join(bin, "lsof"), []byte("#!/bin/sh\ncat \"$LSOF_FILE\"\n"), 0o755); err != nil {
		t.Fatalf("writing the lsof stub: %v", err)
	}

	sock := "/private/tmp/peers-501/broker.sock"
	cases := []struct {
		name string
		lsof string
		want string
	}{
		{
			name: "bound endpoint wins over a connected client",
			lsof: "p124\nn->" + sock + "\np123\nn" + sock + "\n",
			want: "123\n",
		},
		{
			name: "a connected client is not the listener",
			lsof: "p125\nn->" + sock + "\n",
			want: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lsofFile := filepath.Join(root, "lsof.txt")
			if err := os.WriteFile(lsofFile, []byte(tc.lsof), 0o644); err != nil {
				t.Fatalf("writing the lsof output: %v", err)
			}
			cmd := exec.Command("bash", "-c", `source "$1"; socket_owner_pid "$2"`, "bash", lib, sock)
			cmd.Dir = root
			cmd.Env = []string{
				"R=" + root,
				"PROBE=selftest",
				"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
				"LSOF_FILE=" + lsofFile,
			}
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("calling socket_owner_pid: %v\n%s", err, out)
			}
			if got := string(out); got != tc.want {
				t.Errorf("socket_owner_pid = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestRsAcceptTrustDialogChoosesTheFocusableEntry checks the keys sent for a
// focused refusal, a focused trust entry and an unknown focus.
func TestRsAcceptTrustDialogChoosesTheFocusableEntry(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	record := filepath.Join(root, "keys.txt")
	stub := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '" + record + "'\n"
	if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(stub), 0o755); err != nil {
		t.Fatalf("writing the tmux stub: %v", err)
	}

	refusalFocused := "Quick safety check\n ❯ No, exit\n   Yes, I trust this folder\n Enter to confirm"
	trustFocused := "Do you trust the files in this folder?\n ❯ Yes, I trust this folder\n"
	unknownFocused := "Quick safety check\n   No, exit\n   Yes, I trust this folder\n"

	script := `source "$1"; rs_accept_trust_dialog w "$2"; rs_accept_trust_dialog w "$3"; rc=0; rs_accept_trust_dialog w "$4" || rc=$?; printf 'rc=%s\n' "$rc"`
	cmd := exec.Command("bash", "-c", script, "bash", lib, refusalFocused, trustFocused, unknownFocused)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling rs_accept_trust_dialog: %v\n%s", err, out)
	}
	if got, want := strings.TrimSpace(string(out)), "rc=2"; got != want {
		t.Errorf("unknown focus returned %q, want %q", got, want)
	}

	data, err := os.ReadFile(record)
	if err != nil {
		t.Fatalf("reading the recorded keys: %v", err)
	}
	want := "-L peers-rs send-keys -t w Down Enter\n-L peers-rs send-keys -t w Enter\n"
	if got := string(data); got != want {
		t.Errorf("keys sent = %q, want %q", got, want)
	}
}

// TestRsAcceptTrustDialogSurvivesABrokenPipe checks that a SIGPIPE in the pane
// writer does not hide grep's match when the pane is larger than the pipe
// buffer.
func TestRsAcceptTrustDialogSurvivesABrokenPipe(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	record := filepath.Join(root, "keys.txt")
	stub := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '" + record + "'\n"
	if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(stub), 0o755); err != nil {
		t.Fatalf("writing the tmux stub: %v", err)
	}

	// The focused refusal is on the first line and the padding is about 1MB,
	// beyond the pipe buffer, so the writer still holds content when grep exits.
	var pane strings.Builder
	pane.WriteString("Quick safety check\n ❯ No, exit\n   Yes, I trust this folder\n")
	for pane.Len() < 1<<20 {
		pane.WriteString("filler line that carries neither known option\n")
	}
	panePath := filepath.Join(root, "pane.txt")
	if err := os.WriteFile(panePath, []byte(pane.String()), 0o644); err != nil {
		t.Fatalf("writing the pane: %v", err)
	}

	// The pane is read from a file instead of passed as an argument, so the
	// fixture stays under the command-line size limit on macOS.
	cmd := exec.Command("bash", "-c", `source "$1"; pane="$(cat "$2")"; rc=0; rs_accept_trust_dialog w "$pane" || rc=$?; printf 'rc=%s\n' "$rc"`, "bash", lib, panePath)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling rs_accept_trust_dialog: %v\n%s", err, out)
	}
	if got, want := strings.TrimSpace(string(out)), "rc=0"; got != want {
		t.Fatalf("rs_accept_trust_dialog = %q, want %q; the writer's broken pipe must not hide grep's match", got, want)
	}

	data, err := os.ReadFile(record)
	if err != nil {
		t.Fatalf("reading the recorded keys: %v", err)
	}
	want := "-L peers-rs send-keys -t w Down Enter\n"
	if got := string(data); got != want {
		t.Errorf("keys sent = %q, want one Down Enter burst for the focused refusal", got)
	}
}

// TestRsDismissTrustDialogResendsWhenTheFirstBurstIsDropped checks that a
// dropped first burst is resent and the retry count is reported.
func TestRsDismissTrustDialogResendsWhenTheFirstBurstIsDropped(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	counter := filepath.Join(root, "bursts")
	record := filepath.Join(root, "keys.txt")
	stub := `#!/bin/sh
case "$3" in
capture-pane)
	n=$(cat '` + counter + `' 2>/dev/null || echo 0)
	if [ "$n" -lt 2 ]; then
		printf 'Quick safety check\n ❯ No, exit\n   Yes, I trust this folder\n'
	else
		printf '❯ \n'
	fi
	;;
send-keys)
	printf '%s\n' "$*" >> '` + record + `'
	n=$(cat '` + counter + `' 2>/dev/null || echo 0)
	printf '%s' "$((n + 1))" > '` + counter + `'
	;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(stub), 0o755); err != nil {
		t.Fatalf("writing the tmux stub: %v", err)
	}

	cmd := exec.Command("bash", "-c", `source "$1"; if bursts="$(rs_dismiss_trust_dialog w 5)"; then printf 'sends=%s\n' "$bursts"; else printf 'failed after %s\n' "$bursts"; fi`, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling rs_dismiss_trust_dialog: %v\n%s", err, out)
	}
	if got, want := strings.TrimSpace(string(out)), "sends=2"; got != want {
		t.Errorf("rs_dismiss_trust_dialog = %q, want %q", got, want)
	}

	data, err := os.ReadFile(record)
	if err != nil {
		t.Fatalf("reading the recorded keys: %v", err)
	}
	want := "-L peers-rs send-keys -t w Down Enter\n-L peers-rs send-keys -t w Down Enter\n"
	if got := string(data); got != want {
		t.Errorf("keys sent = %q, want two Down Enter bursts", got)
	}
}

// TestRsDismissTrustDialogSendsBeforeAnElapsedDeadline checks that a spent
// budget still sends one burst before reporting the timeout.
func TestRsDismissTrustDialogSendsBeforeAnElapsedDeadline(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	record := filepath.Join(root, "keys.txt")
	stub := `#!/bin/sh
case "$3" in
capture-pane)
	printf 'Quick safety check\n ❯ No, exit\n   Yes, I trust this folder\n'
	;;
send-keys)
	printf '%s\n' "$*" >> '` + record + `'
	;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(stub), 0o755); err != nil {
		t.Fatalf("writing the tmux stub: %v", err)
	}

	cmd := exec.Command("bash", "-c", `source "$1"; if bursts="$(rs_dismiss_trust_dialog w 0)"; then printf 'sends=%s\n' "$bursts"; else printf 'failed after %s\n' "$bursts"; fi`, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling rs_dismiss_trust_dialog: %v\n%s", err, out)
	}
	got := strings.TrimSpace(string(out))
	if !strings.HasPrefix(got, "failed after ") {
		t.Fatalf("rs_dismiss_trust_dialog = %q, want rc=1 with an elapsed deadline", got)
	}
	sends, err := strconv.Atoi(strings.TrimPrefix(got, "failed after "))
	if err != nil || sends < 1 {
		t.Fatalf("rs_dismiss_trust_dialog = %q, want at least one burst; a spent budget must not skip the first send", got)
	}

	data, err := os.ReadFile(record)
	if err != nil {
		t.Fatalf("reading the recorded keys: %v", err)
	}
	if lines := len(strings.Split(strings.TrimSpace(string(data)), "\n")); lines != sends {
		t.Errorf("recorded %d key bursts, the helper reported %d", lines, sends)
	}
}

// TestRsDismissTrustDialogFailsWhenTheDialogNeverLeaves checks that a dialog
// that stays on screen stops the helper at the limit.
func TestRsDismissTrustDialogFailsWhenTheDialogNeverLeaves(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	record := filepath.Join(root, "keys.txt")
	stub := `#!/bin/sh
case "$3" in
capture-pane)
	printf 'Quick safety check\n ❯ No, exit\n   Yes, I trust this folder\n'
	;;
send-keys)
	printf '%s\n' "$*" >> '` + record + `'
	;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(stub), 0o755); err != nil {
		t.Fatalf("writing the tmux stub: %v", err)
	}

	cmd := exec.Command("bash", "-c", `source "$1"; rc=0; bursts="$(rs_dismiss_trust_dialog w 1)" || rc=$?; printf 'rc=%s sends=%s\n' "$rc" "$bursts"`, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling rs_dismiss_trust_dialog: %v\n%s", err, out)
	}
	got := strings.TrimSpace(string(out))
	if !strings.HasPrefix(got, "rc=1 sends=") {
		t.Fatalf("rs_dismiss_trust_dialog = %q, want rc=1 at the deadline", got)
	}
	sends, err := strconv.Atoi(strings.TrimPrefix(got, "rc=1 sends="))
	if err != nil || sends < 1 {
		t.Fatalf("sends = %q, want at least one burst before the deadline", got)
	}

	data, err := os.ReadFile(record)
	if err != nil {
		t.Fatalf("reading the recorded keys: %v", err)
	}
	if lines := len(strings.Split(strings.TrimSpace(string(data)), "\n")); lines != sends {
		t.Errorf("recorded %d key bursts, the helper reported %d", lines, sends)
	}
}

// TestRsDismissTrustDialogRetriesWhenTheCaptureFails checks that a failed pane
// capture is retried and never reported as a dismissal.
func TestRsDismissTrustDialogRetriesWhenTheCaptureFails(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}

	t.Run("retries and dismisses", func(t *testing.T) {
		root := t.TempDir()
		bin := filepath.Join(root, "bin")
		if err := os.MkdirAll(bin, 0o755); err != nil {
			t.Fatalf("creating the stub directory: %v", err)
		}
		captures := filepath.Join(root, "captures")
		record := filepath.Join(root, "keys.txt")
		stub := `#!/bin/sh
case "$3" in
capture-pane)
	n=$(cat '` + captures + `' 2>/dev/null || echo 0)
	printf '%s' "$((n + 1))" > '` + captures + `'
	if [ "$n" -eq 0 ]; then
		exit 1
	fi
	if [ "$n" -eq 1 ]; then
		printf 'Quick safety check\n ❯ No, exit\n   Yes, I trust this folder\n'
	else
		printf '❯ \n'
	fi
	;;
send-keys)
	printf '%s\n' "$*" >> '` + record + `'
	;;
esac
`
		if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(stub), 0o755); err != nil {
			t.Fatalf("writing the tmux stub: %v", err)
		}

		cmd := exec.Command("bash", "-c", `source "$1"; rc=0; bursts="$(rs_dismiss_trust_dialog w 5)" || rc=$?; printf 'rc=%s sends=%s\n' "$rc" "$bursts"`, "bash", lib)
		cmd.Dir = root
		cmd.Env = []string{
			"R=" + root,
			"PROBE=selftest",
			"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("calling rs_dismiss_trust_dialog: %v\n%s", err, out)
		}
		if got, want := strings.TrimSpace(string(out)), "rc=0 sends=1"; got != want {
			t.Fatalf("rs_dismiss_trust_dialog = %q, want %q; a failed capture must not end the wait", got, want)
		}

		data, err := os.ReadFile(record)
		if err != nil {
			t.Fatalf("reading the recorded keys: %v", err)
		}
		want := "-L peers-rs send-keys -t w Down Enter\n"
		if got := string(data); got != want {
			t.Errorf("keys sent = %q, want one Down Enter burst after the capture recovered", got)
		}
	})

	t.Run("fails when the budget is spent", func(t *testing.T) {
		root := t.TempDir()
		bin := filepath.Join(root, "bin")
		if err := os.MkdirAll(bin, 0o755); err != nil {
			t.Fatalf("creating the stub directory: %v", err)
		}
		record := filepath.Join(root, "keys.txt")
		stub := `#!/bin/sh
case "$3" in
capture-pane)
	exit 1
	;;
send-keys)
	printf '%s\n' "$*" >> '` + record + `'
	;;
esac
`
		if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(stub), 0o755); err != nil {
			t.Fatalf("writing the tmux stub: %v", err)
		}

		cmd := exec.Command("bash", "-c", `source "$1"; rc=0; bursts="$(rs_dismiss_trust_dialog w 0)" || rc=$?; printf 'rc=%s sends=%s\n' "$rc" "$bursts"`, "bash", lib)
		cmd.Dir = root
		cmd.Env = []string{
			"R=" + root,
			"PROBE=selftest",
			"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("calling rs_dismiss_trust_dialog: %v\n%s", err, out)
		}
		if got, want := strings.TrimSpace(string(out)), "rc=1 sends=0"; got != want {
			t.Fatalf("rs_dismiss_trust_dialog = %q, want %q; a failed capture must not report success", got, want)
		}
		if data, err := os.ReadFile(record); err == nil && len(data) > 0 {
			t.Errorf("the helper pressed keys without a successful capture: %q", data)
		}
	})
}

// realGrepPath returns the absolute path of the grep on PATH, so a stub can
// delegate to it after failing a chosen search.
func realGrepPath(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath("grep")
	if err != nil {
		t.Fatalf("finding grep: %v", err)
	}
	return path
}

// TestRsDismissTrustDialogRetriesWhenTheFocusCheckFails checks that a grep that
// could not run is retried and still dismisses the dialog.
func TestRsDismissTrustDialogRetriesWhenTheFocusCheckFails(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	record := filepath.Join(root, "keys.txt")
	sends := filepath.Join(root, "sends")
	tmuxStub := `#!/bin/sh
case "$3" in
capture-pane)
	if [ "$(cat '` + sends + `' 2>/dev/null || echo 0)" -eq 0 ]; then
		printf 'Quick safety check\n ❯ No, exit\n   Yes, I trust this folder\n'
	else
		printf '❯ \n'
	fi
	;;
send-keys)
	printf '%s\n' "$*" >> '` + record + `'
	n=$(cat '` + sends + `' 2>/dev/null || echo 0)
	printf '%s' "$((n + 1))" > '` + sends + `'
	;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(tmuxStub), 0o755); err != nil {
		t.Fatalf("writing the tmux stub: %v", err)
	}
	marker := filepath.Join(root, "failed-once")
	grepStub := `#!/bin/sh
if [ "$1" = "-qF" ] && [ ! -e '` + marker + `' ]; then
	: > '` + marker + `'
	exit 2
fi
exec '` + realGrepPath(t) + `' "$@"
`
	if err := os.WriteFile(filepath.Join(bin, "grep"), []byte(grepStub), 0o755); err != nil {
		t.Fatalf("writing the grep stub: %v", err)
	}

	cmd := exec.Command("bash", "-c", `source "$1"; rc=0; bursts="$(rs_dismiss_trust_dialog w 5)" || rc=$?; printf 'rc=%s sends=%s\n' "$rc" "$bursts"`, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling rs_dismiss_trust_dialog: %v\n%s", err, out)
	}
	if got, want := strings.TrimSpace(string(out)), "rc=0 sends=1"; got != want {
		t.Fatalf("rs_dismiss_trust_dialog = %q, want %q; a search that could not run must not end the wait", got, want)
	}

	data, err := os.ReadFile(record)
	if err != nil {
		t.Fatalf("reading the recorded keys: %v", err)
	}
	want := "-L peers-rs send-keys -t w Down Enter\n"
	if got := string(data); got != want {
		t.Errorf("keys sent = %q, want one Down Enter burst after the search recovered", got)
	}
}

// TestRsAcceptTrustDialogRetriesWhenTheFocusSearchFails checks that a failed
// focus search returns 3 (retry) and presses no key.
func TestRsAcceptTrustDialogRetriesWhenTheFocusSearchFails(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	record := filepath.Join(root, "keys.txt")
	tmuxStub := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '" + record + "'\n"
	if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(tmuxStub), 0o755); err != nil {
		t.Fatalf("writing the tmux stub: %v", err)
	}
	grepStub := `#!/bin/sh
if [ "$1" = "-qF" ]; then
	exit 2
fi
exec '` + realGrepPath(t) + `' "$@"
`
	if err := os.WriteFile(filepath.Join(bin, "grep"), []byte(grepStub), 0o755); err != nil {
		t.Fatalf("writing the grep stub: %v", err)
	}

	script := `source "$1"; rc=0; rs_accept_trust_dialog w "$2" || rc=$?; printf 'rc=%s\n' "$rc"`
	pane := "Quick safety check\n ❯ No, exit\n   Yes, I trust this folder\n"
	cmd := exec.Command("bash", "-c", script, "bash", lib, pane)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling rs_accept_trust_dialog: %v\n%s", err, out)
	}
	if got, want := strings.TrimSpace(string(out)), "rc=3"; got != want {
		t.Fatalf("rs_accept_trust_dialog = %q, want %q; a failed search is not an unknown focus", got, want)
	}
	if data, err := os.ReadFile(record); err == nil && len(data) > 0 {
		t.Errorf("the helper pressed keys from a failed search: %q", data)
	}
}

// TestRsWaitTurnIdleDoesNotCountAFailedSearchAsQuiet checks that a search that
// could not run is not counted as a quiet poll.
func TestRsWaitTurnIdleDoesNotCountAFailedSearchAsQuiet(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	tmuxStub := `#!/bin/sh
case "$3" in
capture-pane)
	printf '❯ \n'
	;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(tmuxStub), 0o755); err != nil {
		t.Fatalf("writing the tmux stub: %v", err)
	}
	grepStub := `#!/bin/sh
if [ "$1" = "-qF" ]; then
	exit 2
fi
exec '` + realGrepPath(t) + `' "$@"
`
	if err := os.WriteFile(filepath.Join(bin, "grep"), []byte(grepStub), 0o755); err != nil {
		t.Fatalf("writing the grep stub: %v", err)
	}

	cmd := exec.Command("bash", "-c", `source "$1"; rc=0; rs_wait_turn_idle w 2 || rc=$?; printf 'rc=%s\n' "$rc"`, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling rs_wait_turn_idle: %v\n%s", err, out)
	}
	if got, want := strings.TrimSpace(string(out)), "rc=1"; got != want {
		t.Fatalf("rs_wait_turn_idle = %q, want %q; a search that could not run is not evidence of a quiet turn", got, want)
	}
}

// TestRsReadyCriterionDoesNotTrustAFailedDialogSearch checks that a pane is not
// called ready when the dialog search could not run.
func TestRsReadyCriterionDoesNotTrustAFailedDialogSearch(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	grepStub := `#!/bin/sh
if [ "$1" = "-qiE" ]; then
	exit 2
fi
exec '` + realGrepPath(t) + `' "$@"
`
	if err := os.WriteFile(filepath.Join(bin, "grep"), []byte(grepStub), 0o755); err != nil {
		t.Fatalf("writing the grep stub: %v", err)
	}

	script := `source "$1"; rc=0; out="$(rs_ready_criterion "$2")" || rc=$?; printf 'rc=%s out=%s\n' "$rc" "$out"`
	pane := "Yes, I trust this folder\n? for shortcuts\n"
	cmd := exec.Command("bash", "-c", script, "bash", lib, pane)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling rs_ready_criterion: %v\n%s", err, out)
	}
	if got, want := strings.TrimSpace(string(out)), "rc=1 out="; got != want {
		t.Fatalf("rs_ready_criterion = %q, want %q; a pane could not be called ready when its dialog search could not run", got, want)
	}
}

// TestRsPaneIdleDoesNotTrustAFailedTurnSearch checks that a pane is not called
// idle when the running-turn search could not run.
func TestRsPaneIdleDoesNotTrustAFailedTurnSearch(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	tmuxStub := `#!/bin/sh
case "$3" in
capture-pane)
	printf 'esc to interrupt\nTry "\n'
	;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(tmuxStub), 0o755); err != nil {
		t.Fatalf("writing the tmux stub: %v", err)
	}
	grepStub := `#!/bin/sh
for a in "$@"; do
	if [ "$a" = "esc to interrupt" ]; then
		exit 2
	fi
done
exec '` + realGrepPath(t) + `' "$@"
`
	if err := os.WriteFile(filepath.Join(bin, "grep"), []byte(grepStub), 0o755); err != nil {
		t.Fatalf("writing the grep stub: %v", err)
	}

	cmd := exec.Command("bash", "-c", `source "$1"; rc=0; rs_pane_idle w 1 || rc=$?; printf 'rc=%s\n' "$rc"`, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling rs_pane_idle: %v\n%s", err, out)
	}
	if got, want := strings.TrimSpace(string(out)), "rc=1"; got != want {
		t.Fatalf("rs_pane_idle = %q, want %q; a search that could not run is not evidence that the turn ended", got, want)
	}
}

// TestRsDismissTrustDialogRefusesAnUnknownFocus checks that a dialog with the
// cursor on neither option fails without pressing a key.
func TestRsDismissTrustDialogRefusesAnUnknownFocus(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	record := filepath.Join(root, "keys.txt")
	stub := `#!/bin/sh
case "$3" in
capture-pane)
	printf 'Quick safety check\n   No, exit\n   Yes, I trust this folder\n'
	;;
send-keys)
	printf '%s\n' "$*" >> '` + record + `'
	;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(stub), 0o755); err != nil {
		t.Fatalf("writing the tmux stub: %v", err)
	}

	cmd := exec.Command("bash", "-c", `source "$1"; rc=0; bursts="$(rs_dismiss_trust_dialog w 5)" || rc=$?; printf 'rc=%s sends=%s\n' "$rc" "$bursts"`, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling rs_dismiss_trust_dialog: %v\n%s", err, out)
	}
	if got, want := strings.TrimSpace(string(out)), "rc=2 sends=0"; got != want {
		t.Errorf("rs_dismiss_trust_dialog = %q, want %q", got, want)
	}
	if data, err := os.ReadFile(record); err == nil && len(data) > 0 {
		t.Errorf("the helper pressed keys on an unknown focus: %q", data)
	}
}

// TestRsHostaRecvWritesArtifactSafeName checks that receive-log names are safe
// for an artifact upload and distinct per Agent.
func TestRsHostaRecvWritesArtifactSafeName(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	out := filepath.Join(root, "out", "sig")
	if err := os.MkdirAll(out, 0o755); err != nil {
		t.Fatalf("creating the output directory: %v", err)
	}
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte("#!/bin/sh\nprintf 'recv-line\\n'\n"), 0o755); err != nil {
		t.Fatalf("writing the docker stub: %v", err)
	}

	cmd := exec.Command("bash", "-c", `source "$1"; rs_hosta_recv "$2"; rs_hosta_recv "$3"`, "bash", lib, "a<b", `a\b`)
	cmd.Env = []string{"R=" + root, "PROBE=sig", "PATH=" + bin + ":" + os.Getenv("PATH")}
	if data, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("calling rs_hosta_recv: %v\n%s", err, data)
	}

	entries, err := os.ReadDir(out)
	if err != nil {
		t.Fatalf("reading the output directory: %v", err)
	}
	var names []string
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "hosta-") || !strings.HasSuffix(name, ".recv.jsonl") {
			continue
		}
		if strings.ContainsAny(name, "\" :<>|*?\r\n\\") {
			t.Errorf("receive log %q contains a character an artifact upload rejects", name)
		}
		names = append(names, name)
	}
	if len(names) != 2 {
		t.Fatalf("receive logs = %v, want 2", names)
	}
	if names[0] == names[1] {
		t.Errorf("receive logs share the name %q; distinct Agents must keep distinct logs", names[0])
	}
}

// TestRsProcVarsReportsAbsence checks that rs_proc_vars distinguishes an unset
// variable from one set to the empty string.
func TestRsProcVarsReportsAbsence(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("rs_proc_vars reads /proc/<pid>/environ, which only Linux provides")
	}
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	cmd := exec.Command("bash", "-c", `source "$1"; rs_proc_vars "$$" RS_PRESENT RS_EMPTY RS_ABSENT`, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + os.Getenv("PATH"),
		"RS_PRESENT=value",
		"RS_EMPTY=",
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("sourcing lib.sh in a controlled environment: %v\n%s", err, out)
	}
	want := "RS_PRESENT=value\nRS_EMPTY=\nRS_ABSENT absent\n"
	if string(out) != want {
		t.Errorf("rs_proc_vars output = %q, want %q", out, want)
	}
}

// TestRsProcVarPresentReportsPresenceOnly checks that rs_proc_var_present
// distinguishes present, empty and absent variables and never prints a value.
func TestRsProcVarPresentReportsPresenceOnly(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("rs_proc_var_present reads /proc/<pid>/environ, which only Linux provides")
	}
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	cmd := exec.Command("bash", "-c", `source "$1"; rs_proc_var_present "$$" RS_PRESENT RS_EMPTY RS_ABSENT`, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + os.Getenv("PATH"),
		"RS_PRESENT=secret-value",
		"RS_EMPTY=",
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("sourcing lib.sh in a controlled environment: %v\n%s", err, out)
	}
	want := "RS_PRESENT present\nRS_EMPTY empty\nRS_ABSENT absent\n"
	if string(out) != want {
		t.Errorf("rs_proc_var_present output = %q, want %q", out, want)
	}
	if strings.Contains(string(out), "secret-value") {
		t.Errorf("rs_proc_var_present printed a variable's value: %q", out)
	}
}

// TestRsProcVarPresentRefusesUnsafeNames checks that a name outside the accepted
// set and the OAuth token are refused with status 1.
func TestRsProcVarPresentRefusesUnsafeNames(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("rs_proc_var_present reads /proc/<pid>/environ, which only Linux provides")
	}
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	for _, name := range []string{"RS-BAD", "CLAUDE_CODE_OAUTH_TOKEN"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			cmd := exec.Command("bash", "-c", `source "$1"; rc=0; rs_proc_var_present "$$" "$2" || rc=$?; printf 'rc=%s\n' "$rc"`, "bash", lib, name)
			cmd.Dir = root
			cmd.Env = []string{
				"R=" + root,
				"PROBE=selftest",
				"PATH=" + os.Getenv("PATH"),
			}
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("sourcing lib.sh in a controlled environment: %v\n%s", err, out)
			}
			if !strings.Contains(string(out), "rc=1") {
				t.Errorf("rs_proc_var_present %q did not return status 1: %q", name, out)
			}
			if !strings.Contains(string(out), "refusing") {
				t.Errorf("rs_proc_var_present %q printed no refusal: %q", name, out)
			}
		})
	}
}

// TestRsPeerTurnHelpersRequireAPeerOrigin checks that a record with the marker
// counts only when it carries the peer origin, and that the origin fields come
// from that record.
func TestRsPeerTurnHelpersRequireAPeerOrigin(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("the peer-turn helpers parse transcripts with jq")
	}
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	peer := filepath.Join(root, "peer.jsonl")
	nonPeer := filepath.Join(root, "nonpeer.jsonl")
	if err := os.WriteFile(peer, []byte(`{"type":"user","turnOrigin":"peer","origin":{"from":"snd@hostA","verifiedPeerPid":4242,"name":"snd"},"message":{"content":"rs-peer-marker"}}`+"\n"), 0o600); err != nil {
		t.Fatalf("writing the peer transcript: %v", err)
	}
	if err := os.WriteFile(nonPeer, []byte(`{"type":"user","message":{"content":"rs-peer-marker"}}`+"\n"), 0o600); err != nil {
		t.Fatalf("writing the non-peer transcript: %v", err)
	}

	script := `source "$1"
if rs_has_peer_turn "$2" "$3"; then peer=yes; else peer=no; fi
if rs_has_peer_turn "$4" "$3"; then nonpeer=yes; else nonpeer=no; fi
printf 'peer=%s\n' "$peer"
printf 'nonpeer=%s\n' "$nonpeer"
printf 'origin=%s\n' "$(rs_peer_turn_origin "$2" "$3")"
printf 'nonpeer-origin=%s\n' "$(rs_peer_turn_origin "$4" "$3")"
`
	cmd := exec.Command("bash", "-c", script, "bash", lib, peer, "rs-peer-marker", nonPeer)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling the peer-turn helpers: %v\n%s", err, out)
	}
	want := "peer=yes\nnonpeer=no\norigin=from=snd@hostA pid=4242 name=snd\nnonpeer-origin=\n"
	if string(out) != want {
		t.Errorf("peer-turn helpers output = %q, want %q", out, want)
	}
}

// TestRsHasPeerTurnCountsAQueuedCommandAttachment checks that a headless
// session's queued_command attachment with a peer origin counts as a delivered
// peer turn, which is how a write that arrives mid-turn is recorded, and that
// one without a peer origin does not.
func TestRsHasPeerTurnCountsAQueuedCommandAttachment(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("the peer-turn helpers parse transcripts with jq")
	}
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	peer := filepath.Join(root, "queued-peer.jsonl")
	nonPeer := filepath.Join(root, "queued-nonpeer.jsonl")
	if err := os.WriteFile(peer, []byte(`{"type":"attachment","attachment":{"type":"queued_command","origin":{"kind":"peer","from":"snd@hostA","verifiedPeerPid":4242,"name":"snd"},"prompt":"rs-queued-marker"}}`+"\n"), 0o600); err != nil {
		t.Fatalf("writing the peer queued-command transcript: %v", err)
	}
	if err := os.WriteFile(nonPeer, []byte(`{"type":"attachment","attachment":{"type":"queued_command","origin":{"kind":"local"},"prompt":"rs-queued-marker"}}`+"\n"), 0o600); err != nil {
		t.Fatalf("writing the non-peer queued-command transcript: %v", err)
	}

	script := `source "$1"
if rs_has_peer_turn "$2" "$3"; then peer=yes; else peer=no; fi
if rs_has_peer_turn "$4" "$3"; then nonpeer=yes; else nonpeer=no; fi
printf 'peer=%s\n' "$peer"
printf 'nonpeer=%s\n' "$nonpeer"
printf 'origin=%s\n' "$(rs_peer_turn_origin "$2" "$3")"
`
	cmd := exec.Command("bash", "-c", script, "bash", lib, peer, "rs-queued-marker", nonPeer)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling the peer-turn helpers: %v\n%s", err, out)
	}
	want := "peer=yes\nnonpeer=no\norigin=from=snd@hostA pid=4242 name=snd\n"
	if string(out) != want {
		t.Errorf("queued_command peer-turn output = %q, want %q", out, want)
	}
}

// TestRsRunExitHooksCapturesFailPanesBeforeHooks checks that a failure capture
// is written before the exit hooks run, so a hook that scans the evidence sees
// the captures.
func TestRsRunExitHooksCapturesFailPanesBeforeHooks(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	stub := `#!/bin/sh
case "$3" in
list-windows) printf 'w1\n' ;;
capture-pane) printf 'pane text\n' ;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(stub), 0o755); err != nil {
		t.Fatalf("writing the tmux stub: %v", err)
	}
	seen := filepath.Join(root, "seen")
	script := `source "$1"
mkdir -p "$OUT"
check() {
	if [[ -s "$OUT/fail-w1.txt" ]]; then printf 'yes\n' >'` + seen + `'; else printf 'no\n' >'` + seen + `'; fi
}
rs_on_exit check
exit 1
`
	cmd := exec.Command("bash", "-c", script, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	// The script exits 1 on purpose; the trap runs and writes the marker.
	if out, err := cmd.CombinedOutput(); err == nil {
		t.Fatalf("the script exited zero, want the intentional failure\n%s", out)
	}
	data, err := os.ReadFile(seen)
	if err != nil {
		t.Fatalf("reading the hook's marker: %v", err)
	}
	if got := strings.TrimSpace(string(data)); got != "yes" {
		t.Errorf("the exit hook saw the failure capture = %q, want yes; the capture must be written before the hooks run", got)
	}
}

// TestRsRunExitHooksCapturesFailPanesOnAHookFailure checks that a hook returning
// non-zero writes the failure captures too, and that a later hook, standing in
// for a probe's token scan, sees them.
func TestRsRunExitHooksCapturesFailPanesOnAHookFailure(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the stub directory: %v", err)
	}
	stub := `#!/bin/sh
case "$3" in
list-windows) printf 'w1\n' ;;
capture-pane) printf 'pane text\n' ;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(stub), 0o755); err != nil {
		t.Fatalf("writing the tmux stub: %v", err)
	}
	seen := filepath.Join(root, "seen")
	script := `source "$1"
mkdir -p "$OUT"
failing() { return 1; }
later() {
	if [[ -s "$OUT/fail-w1.txt" ]]; then printf 'yes\n' >'` + seen + `'; else printf 'no\n' >'` + seen + `'; fi
}
rs_on_exit failing
rs_on_exit later
exit 0
`
	cmd := exec.Command("bash", "-c", script, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	// The script exits zero, but the failing hook makes the run's status non-zero.
	if out, err := cmd.CombinedOutput(); err == nil {
		t.Fatalf("the script exited zero, want the failing hook to make it non-zero\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(root, "out", "selftest", "fail-w1.txt")); err != nil {
		t.Errorf("the failing hook left no failure capture: %v", err)
	}
	data, err := os.ReadFile(seen)
	if err != nil {
		t.Fatalf("reading the later hook's marker: %v", err)
	}
	if got := strings.TrimSpace(string(data)); got != "yes" {
		t.Errorf("the later hook saw the failure capture = %q, want yes; a failing hook must capture before the remaining hooks run", got)
	}
}

// TestRsSenderLabelDisplayDistinguishesTheThreeForms checks that the pane
// determination reads only the sender label line: a model reply repeating the
// full signature must not turn a truncated label into a full one.
func TestRsSenderLabelDisplayDistinguishesTheThreeForms(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	fixtures := map[string]string{
		"truncated.txt": "› Message from @delivery-sender-host…:\nthe sender was delivery-sender@hostX.\n",
		"full.txt":      "› Message from @delivery-sender-hostX:\nthe sender was delivery-sender@hostX.\n",
		"none.txt":      "the sender was delivery-sender@hostX.\n",
	}
	paths := make(map[string]string, len(fixtures))
	for name, text := range fixtures {
		path := filepath.Join(root, name)
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatalf("writing %s: %v", name, err)
		}
		paths[name] = path
	}
	script := `source "$1"
printf 'truncated=%s\n' "$(rs_sender_label_display "$2" 'delivery-sender@hostX')"
printf 'full=%s\n' "$(rs_sender_label_display "$3" 'delivery-sender@hostX')"
printf 'none=%s\n' "$(rs_sender_label_display "$4" 'delivery-sender@hostX')"
`
	cmd := exec.Command("bash", "-c", script, "bash", lib,
		paths["truncated.txt"], paths["full.txt"], paths["none.txt"])
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("classifying the sender labels: %v\n%s", err, out)
	}
	want := "truncated=truncated-display\nfull=full-display\nnone=not-shown\n"
	if string(out) != want {
		t.Errorf("sender label display = %q, want %q", out, want)
	}
}

// TestRsSenderLabelLinesPrintTheLabelVerbatim checks that the observations get
// the rendered label exactly as shown, not the signature from the model's text.
func TestRsSenderLabelLinesPrintTheLabelVerbatim(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	snapshot := filepath.Join(root, "snap.txt")
	const text = "› Message from @delivery-sender-host…:\nthe sender was delivery-sender@hostX.\n"
	if err := os.WriteFile(snapshot, []byte(text), 0o600); err != nil {
		t.Fatalf("writing the snapshot: %v", err)
	}
	script := `source "$1"
rs_sender_label_lines "$2"
`
	cmd := exec.Command("bash", "-c", script, "bash", lib, snapshot)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("printing the sender label lines: %v\n%s", err, out)
	}
	want := "› Message from @delivery-sender-host…:\n"
	if string(out) != want {
		t.Errorf("sender label lines = %q, want %q", out, want)
	}
}

// inboundPolicyRoot creates a temporary probe root with the shared settings
// file and the probe's output and work directories.
func inboundPolicyRoot(t *testing.T, settings string) string {
	t.Helper()
	root := t.TempDir()
	for _, dir := range []string{"cfg", filepath.Join("out", "selftest"), filepath.Join("work", "selftest")} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "cfg", "settings.json"), []byte(settings), 0o600); err != nil {
		t.Fatalf("writing settings.json: %v", err)
	}
	return root
}

// TestRsSetInboundPolicyWritesEachValueAndRestores checks that each policy value
// is written, "none" removes the key, and the original file is back after the
// process exits.
func TestRsSetInboundPolicyWritesEachValueAndRestores(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("rs_set_inbound_policy builds settings with jq")
	}
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	const original = "{\n  \"skipDangerousModePermissionPrompt\": true,\n  \"env\": {\n    \"DISABLE_AUTOUPDATER\": \"1\"\n  }\n}\n"
	root := inboundPolicyRoot(t, original)
	script := `source "$1"
rs_set_inbound_policy hold
printf 'hold=%s\n' "$(jq -r '.crossSessionInbound' "$R/cfg/settings.json")"
rs_set_inbound_policy accept
printf 'accept=%s\n' "$(jq -r '.crossSessionInbound' "$R/cfg/settings.json")"
rs_set_inbound_policy refuse
printf 'refuse=%s\n' "$(jq -r '.crossSessionInbound' "$R/cfg/settings.json")"
rs_set_inbound_policy none
printf 'none=%s\n' "$(jq -r '.crossSessionInbound // "missing"' "$R/cfg/settings.json")"
printf 'kept=%s\n' "$(jq -r '.env.DISABLE_AUTOUPDATER' "$R/cfg/settings.json")"
`
	cmd := exec.Command("bash", "-c", script, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("running rs_set_inbound_policy: %v\n%s", err, out)
	}
	want := "hold=hold\naccept=accept\nrefuse=refuse\nnone=missing\nkept=1\n"
	if string(out) != want {
		t.Errorf("rs_set_inbound_policy output = %q, want %q", out, want)
	}
	restored, err := os.ReadFile(filepath.Join(root, "cfg", "settings.json"))
	if err != nil {
		t.Fatalf("reading the restored settings.json: %v", err)
	}
	if string(restored) != original {
		t.Errorf("settings.json after exit = %q, want the original %q", restored, original)
	}
	backup, err := os.ReadFile(filepath.Join(root, "out", "selftest", "settings.before.json"))
	if err != nil {
		t.Fatalf("reading the settings backup: %v", err)
	}
	if string(backup) != original {
		t.Errorf("settings.before.json = %q, want the original %q", backup, original)
	}
	if _, err := os.Stat(filepath.Join(root, "out", "selftest", "settings.before.sha256")); err != nil {
		t.Errorf("settings.before.sha256 was not written: %v", err)
	}
}

// TestRsSetInboundPolicyFailsWhenTheRestoreDiffers checks that the exit hook
// makes the run non-zero when the restored file differs from the recorded hash.
func TestRsSetInboundPolicyFailsWhenTheRestoreDiffers(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("rs_set_inbound_policy builds settings with jq")
	}
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	const original = "{\n  \"skipDangerousModePermissionPrompt\": true\n}\n"
	root := inboundPolicyRoot(t, original)
	script := `source "$1"
rs_set_inbound_policy hold
printf 'hold=%s\n' "$(jq -r '.crossSessionInbound' "$R/cfg/settings.json")"
printf '\n' >>"$OUT/settings.before.json"
`
	cmd := exec.Command("bash", "-c", script, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() == 0 {
		t.Fatalf("exit status = %v, want non-zero after a differing restore\n%s", err, out)
	}
	if !strings.Contains(string(out), "hold=hold") {
		t.Errorf("the policy write did not take effect: %q", out)
	}
	obs, err := os.ReadFile(filepath.Join(root, "out", "selftest", "observations.txt"))
	if err != nil {
		t.Fatalf("reading observations.txt: %v", err)
	}
	if !strings.Contains(string(obs), "differs after restore") {
		t.Errorf("observations.txt does not report the restore mismatch: %q", obs)
	}
}

// TestRsNowMsMatchesTheHostClock checks that rs_now_ms reports milliseconds
// within a second of the test's own clock.
func TestRsNowMsMatchesTheHostClock(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	before := time.Now().UnixMilli()
	cmd := exec.Command("bash", "-c", `source "$1"; rs_now_ms`, "bash", lib)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	after := time.Now().UnixMilli()
	if err != nil {
		t.Fatalf("calling rs_now_ms: %v\n%s", err, out)
	}
	got, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		t.Fatalf("rs_now_ms output %q is not an integer: %v", out, err)
	}
	if got < before-1000 || got > after+1000 {
		t.Errorf("rs_now_ms = %d, outside the test's clock [%d, %d]", got, before-1000, after+1000)
	}
}

// TestRsIsoToMsConvertsAndRefusesGarbage checks a fixed nanosecond timestamp, a
// numeric offset, and the failure on unparsable values.
func TestRsIsoToMsConvertsAndRefusesGarbage(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()

	cases := []struct {
		name   string
		in     string
		status int
		want   string
	}{
		{"nanoseconds", "2024-01-02T03:04:05.123456789Z", 0, "1704164645123"},
		{"offset", "2024-01-02T11:04:05.5+08:00", 0, "1704164645500"},
		{"whole seconds", "2024-01-02T03:04:05Z", 0, "1704164645000"},
		{"garbage", "not-a-timestamp", 1, ""},
		{"month out of range", "2024-13-02T03:04:05Z", 1, ""},
		{"day out of range", "2024-02-30T03:04:05Z", 1, ""},
	}
	const script = `source "$1"; rc=0; out="$(rs_iso_to_ms "$2")" || rc=$?; printf '%s|%s\n' "$rc" "$out"`
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command("bash", "-c", script, "bash", lib, tc.in)
			cmd.Dir = root
			cmd.Env = []string{
				"R=" + root,
				"PROBE=selftest",
				"PATH=" + os.Getenv("PATH"),
			}
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("calling rs_iso_to_ms %q: %v\n%s", tc.in, err, out)
			}
			want := strconv.Itoa(tc.status) + "|" + tc.want + "\n"
			if string(out) != want {
				t.Errorf("rs_iso_to_ms %q = %q, want %q", tc.in, out, want)
			}
		})
	}
}

// TestRsSha256MatchesGo checks that rs_sha256 prints the same digest as Go.
func TestRsSha256MatchesGo(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	root := t.TempDir()
	data := []byte("portable helper fixture\n")
	file := filepath.Join(root, "fixture.bin")
	if err := os.WriteFile(file, data, 0o600); err != nil {
		t.Fatalf("writing the fixture: %v", err)
	}
	sum := sha256.Sum256(data)
	want := hex.EncodeToString(sum[:])

	cmd := exec.Command("bash", "-c", `source "$1"; rs_sha256 "$2"`, "bash", lib, file)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calling rs_sha256: %v\n%s", err, out)
	}
	if got := strings.TrimSpace(string(out)); got != want {
		t.Errorf("rs_sha256 = %q, want %q", got, want)
	}
}

// TestRsProcCmdlineReadsAChildAndFailsForAGonePid checks that a live child's
// arguments are joined with single spaces and a gone pid fails with no output.
func TestRsProcCmdlineReadsAChildAndFailsForAGonePid(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	sleepPath, err := exec.LookPath("sleep")
	if err != nil {
		t.Fatalf("finding sleep: %v", err)
	}
	child := exec.Command(sleepPath, "60")
	if err := child.Start(); err != nil {
		t.Fatalf("starting the child: %v", err)
	}
	pid := child.Process.Pid
	t.Cleanup(func() {
		_ = child.Process.Kill()
		_, _ = child.Process.Wait()
	})

	root := t.TempDir()
	const script = `source "$1"; rc=0; out="$(rs_proc_cmdline "$2")" || rc=$?; printf '%s|%s\n' "$rc" "$out"`
	call := func() string {
		t.Helper()
		cmd := exec.Command("bash", "-c", script, "bash", lib, strconv.Itoa(pid))
		cmd.Dir = root
		cmd.Env = []string{
			"R=" + root,
			"PROBE=selftest",
			"PATH=" + os.Getenv("PATH"),
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("calling rs_proc_cmdline %d: %v\n%s", pid, err, out)
		}
		return string(out)
	}

	if got, want := call(), "0|"+sleepPath+" 60\n"; got != want {
		t.Errorf("rs_proc_cmdline of a live child = %q, want %q", got, want)
	}

	if err := child.Process.Kill(); err != nil {
		t.Fatalf("killing the child: %v", err)
	}
	if _, err := child.Process.Wait(); err != nil {
		t.Fatalf("waiting for the child: %v", err)
	}
	if got, want := call(), "1|\n"; got != want {
		t.Errorf("rs_proc_cmdline of a gone pid = %q, want %q", got, want)
	}
}

// TestRsWaitReplyReadsAssistantTextOnly checks that only assistant text counts
// as a reply and no assistant text gives a distinct result.
func TestRsWaitReplyReadsAssistantTextOnly(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("rs_wait_reply parses transcripts with jq")
	}
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}

	writeTranscript := func(t *testing.T, lines ...string) string {
		t.Helper()
		root := t.TempDir()
		dir := filepath.Join(root, "cfg", "projects", "p")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("creating the transcript directory: %v", err)
		}
		data := strings.Join(lines, "\n") + "\n"
		if err := os.WriteFile(filepath.Join(dir, "t.jsonl"), []byte(data), 0o600); err != nil {
			t.Fatalf("writing the transcript: %v", err)
		}
		if err := os.MkdirAll(filepath.Join(root, "out", "rsreply"), 0o755); err != nil {
			t.Fatalf("creating the output directory: %v", err)
		}
		return root
	}

	cases := []struct {
		name        string
		lines       []string
		marker      string
		wantStatus  int
		wantRecords int
	}{
		{
			name: "assistant text counts and the prompt echo does not",
			lines: []string{
				`{"type":"user","message":{"role":"user","content":"reply with rs-test-ok"}}`,
				`{"type":"assistant","message":{"content":[{"type":"text","text":"rs-test-ok"}]}}`,
				`{"type":"assistant","message":{"content":"rs-test-ok"}}`,
				`{"type":"assistant","message":{"content":[{"type":"tool_use","name":"x","input":{"text":"rs-test-ok"}}]}}`,
				`null`,
				`not json`,
			},
			marker:      "rs-test-ok",
			wantStatus:  0,
			wantRecords: 2,
		},
		{
			name: "assistant text without the marker is a miss",
			lines: []string{
				`{"type":"assistant","message":{"content":[{"type":"text","text":"something else"}]}}`,
			},
			marker:      "rs-test-ok",
			wantStatus:  1,
			wantRecords: 0,
		},
		{
			name: "no assistant text is a distinct result",
			lines: []string{
				`{"type":"user","message":{"role":"user","content":"rs-test-ok"}}`,
			},
			marker:      "rs-test-ok",
			wantStatus:  2,
			wantRecords: 0,
		},
	}

	const script = `source "$1"; status=0; rs_wait_reply "$2" reply.jsonl 1 || status=$?; printf 'status=%d\n' "$status"; printf 'records=%s\n' "$(wc -l <"$OUT/reply.jsonl" | tr -d ' ')"`
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := writeTranscript(t, tc.lines...)
			cmd := exec.Command("bash", "-c", script, "bash", lib, tc.marker)
			cmd.Dir = root
			cmd.Env = []string{
				"R=" + root,
				"PROBE=rsreply",
				"PATH=" + os.Getenv("PATH"),
			}
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("running rs_wait_reply: %v\n%s", err, out)
			}
			want := "status=" + strconv.Itoa(tc.wantStatus) + "\nrecords=" + strconv.Itoa(tc.wantRecords) + "\n"
			if string(out) != want {
				t.Errorf("rs_wait_reply output = %q, want %q", out, want)
			}
		})
	}
}

// TestRatelimitWriteArrivalsCallArity checks that every rl_write_arrivals call
// passes as many arguments as its definition reads.
func TestRatelimitWriteArrivalsCallArity(t *testing.T) {
	path := filepath.Join(probeScriptsDir, "ratelimit.sh")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	text := string(data)

	defRE := regexp.MustCompile(`(?m)^rl_write_arrivals\(\)\s*\{\s*\n\s*local\s+([^\n]*)$`)
	match := defRE.FindStringSubmatch(text)
	if match == nil {
		t.Fatalf("%s has no rl_write_arrivals function with a local declaration", path)
	}
	posRE := regexp.MustCompile(`\$([0-9]+)`)
	declared := 0
	for _, p := range posRE.FindAllStringSubmatch(match[1], -1) {
		n, err := strconv.Atoi(p[1])
		if err != nil {
			t.Fatalf("parsing positional parameter %q: %v", p[0], err)
		}
		if n > declared {
			declared = n
		}
	}
	if declared == 0 {
		t.Fatalf("rl_write_arrivals declares no positional parameters")
	}

	callRE := regexp.MustCompile(`(?m)^\s*rl_write_arrivals\s+(.+)$`)
	calls := callRE.FindAllStringSubmatch(text, -1)
	if len(calls) == 0 {
		t.Fatalf("%s never calls rl_write_arrivals", path)
	}
	wordRE := regexp.MustCompile(`\S+`)
	for _, call := range calls {
		args := wordRE.FindAllString(call[1], -1)
		if len(args) != declared {
			t.Errorf("rl_write_arrivals %q passes %d arguments, but the function declares %d", call[1], len(args), declared)
		}
	}
}

// TestRatelimitQueueCounts checks the queue-depth counts from a transcript's
// enqueue, dequeue and remove records.
func TestRatelimitQueueCounts(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("the transcript helper parses records with jq")
	}
	script, err := filepath.Abs(filepath.Join(probeScriptsDir, "ratelimit.sh"))
	if err != nil {
		t.Fatalf("resolving ratelimit.sh: %v", err)
	}
	root := t.TempDir()
	dir := filepath.Join(root, "cfg", "projects", "p")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating the transcript directory: %v", err)
	}
	lines := []string{
		`{"type":"queue-operation","operation":"enqueue"}`,
		`{"type":"queue-operation","operation":"enqueue"}`,
		`{"type":"queue-operation","operation":"enqueue"}`,
		`{"type":"queue-operation","operation":"dequeue"}`,
		`{"type":"queue-operation","operation":"remove"}`,
		`{"type":"user","message":{"role":"user","content":"not a queue record"}}`,
	}
	if err := os.WriteFile(filepath.Join(dir, "t.jsonl"), []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatalf("writing the transcript: %v", err)
	}

	// $0 is the probe script, so its source of lib.sh resolves next to it.
	cmd := exec.Command("bash", "-c", `source "$1"; rl_queue_counts`, script, script)
	cmd.Dir = root
	cmd.Env = []string{
		"R=" + root,
		"PROBE=ratelimit",
		"RS_SOURCE_ONLY=1",
		"PATH=" + os.Getenv("PATH"),
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("sourcing ratelimit.sh: %v\n%s", err, out)
	}
	if got, want := string(out), "1 3 1 1\n"; got != want {
		t.Errorf("rl_queue_counts = %q, want %q", got, want)
	}
}

// TestRsSessionPIDOf checks that a session's pid is read from the record that
// carries its name and that an unknown name is not found.
func TestRsSessionPIDOf(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("rs_session_pid_of reads session records with jq")
	}
	root := t.TempDir()
	dir := filepath.Join(root, "cfg", "sessions")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating the session registry: %v", err)
	}
	for name, data := range map[string]string{
		"11.json": `{"pid":11,"name":"alpha"}`,
		"12.json": `{"pid":12,"name":"beta one"}`,
		"13.json": `not json`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
			t.Fatalf("writing %s: %v", name, err)
		}
	}
	const body = `rc=0; pid="$(rs_session_pid_of "$2")" || rc=$?; printf '%s\nrc=%s\n' "$pid" "$rc"`
	for _, tc := range []struct {
		name string
		want string
	}{
		{"alpha", "11\nrc=0\n"},
		{"beta one", "12\nrc=0\n"},
		{"missing", "\nrc=1\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := runProbeBash(t, root, nil, body, tc.name)
			if err != nil {
				t.Fatalf("rs_session_pid_of %q: %v\n%s", tc.name, err, out)
			}
			if out != tc.want {
				t.Errorf("rs_session_pid_of %q = %q, want %q", tc.name, out, tc.want)
			}
		})
	}
}

// TestRsAdapterPIDs checks that only a session's directly running adapter, or
// the adapter under the tracer that carries it, is reported; the tracer itself
// repeats the target arguments and must never be returned.
func TestRsAdapterPIDs(t *testing.T) {
	root := t.TempDir()
	pidFile := filepath.Join(root, "child.pid")
	const parentScript = `sleep 10 & bash -c 'printf "%s" "$$" > "$1"; sleep 10; :' child "$1" mcp --agent-type claude-code & wait`
	parent := exec.Command("bash", "-c", parentScript, "bash", pidFile)
	if err := parent.Start(); err != nil {
		t.Fatalf("starting the parent process: %v", err)
	}
	t.Cleanup(func() {
		_ = parent.Process.Signal(os.Kill)
		_, _ = parent.Process.Wait()
	})
	want := waitForPIDFile(t, pidFile)

	const body = `rc=0; pids="$(rs_adapter_pids "$2")" || rc=$?; printf '%s\nrc=%s\n' "$pids" "$rc"`
	out, err := runProbeBash(t, root, nil, body, strconv.Itoa(parent.Process.Pid))
	if err != nil {
		t.Fatalf("rs_adapter_pids: %v\n%s", err, out)
	}
	if wantOut := want + "\nrc=0\n"; out != wantOut {
		t.Errorf("rs_adapter_pids = %q, want %q", out, wantOut)
	}

	out, err = runProbeBash(t, root, nil, body, "99999999")
	if err != nil {
		t.Fatalf("rs_adapter_pids for a missing parent: %v\n%s", err, out)
	}
	if wantOut := "\nrc=1\n"; out != wantOut {
		t.Errorf("rs_adapter_pids for a missing parent = %q, want %q", out, wantOut)
	}

	t.Run("under a tracer", func(t *testing.T) {
		session, adapter, tracer := startTracedAdapter(t, t.TempDir())
		out, err := runProbeBash(t, root, nil, body, strconv.Itoa(session))
		if err != nil {
			t.Fatalf("rs_adapter_pids under a tracer: %v\n%s", err, out)
		}
		wantOut := fmt.Sprintf("%d\nrc=0\n", adapter)
		if out != wantOut {
			t.Errorf("rs_adapter_pids under a tracer = %q, want %q", out, wantOut)
		}
		if tracer == adapter {
			t.Fatalf("the fixture's tracer and adapter share pid %d", tracer)
		}
	})
}

// startTracedAdapter builds SESSION -> strace -> adapter, with the adapter's
// arguments repeated in the tracer's command line, and returns the three pids.
func startTracedAdapter(t *testing.T, root string) (session, adapter, tracer int) {
	t.Helper()
	sessionFile := filepath.Join(root, "session.pid")
	adapterFile := filepath.Join(root, "adapter.pid")
	tracerFile := filepath.Join(root, "tracer.pid")
	adapterScript := filepath.Join(root, "adapter.sh")
	const adapterBody = "#!/bin/bash\nexec -a peers bash -c 'printf \"%s\" \"$$\" > \"$0\"; sleep 20; :' \"$1\" mcp --agent-type claude-code\n"
	if err := os.WriteFile(adapterScript, []byte(adapterBody), 0o755); err != nil {
		t.Fatalf("writing the adapter script: %v", err)
	}
	tracerPath := filepath.Join(root, "strace")
	if err := os.Symlink("/bin/bash", tracerPath); err != nil {
		t.Fatalf("creating the tracer name: %v", err)
	}

	const sessionScript = `printf '%s' "$$" > "$1"
"$2" -c 'exec "$1" "$2" & wait' strace "$3" "$4" mcp --agent-type claude-code &
printf '%s' "$!" > "$5"
wait`
	cmd := exec.Command("bash", "-c", sessionScript, "bash",
		sessionFile, tracerPath, adapterScript, adapterFile, tracerFile)
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the traced session: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Kill)
		_, _ = cmd.Process.Wait()
	})

	session = cmd.Process.Pid
	tracer, _ = strconv.Atoi(waitForPIDFile(t, tracerFile))
	adapter, _ = strconv.Atoi(waitForPIDFile(t, adapterFile))
	return session, adapter, tracer
}

// TestRsAdapterMCPConfig checks both config variants, the traced form the
// Linux probe uses, and that the without-token command execs the binary in the
// shell's pid without the child token.
func TestRsAdapterMCPConfig(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("rs_adapter_mcp_config writes JSON with jq")
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("creating the binary directory: %v", err)
	}
	outPath := filepath.Join(root, "standin.out")
	const standin = "#!/bin/sh\nprintf 'pid=%s token=%s args=%s\\n' \"$$\" \"${CLAUDE_CODE_MESSAGING_TOKEN+set}\" \"$*\" > \"$RS_TEST_OUT\"\n"
	for _, name := range []string{"peers", "rsprobe"} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(standin), 0o755); err != nil {
			t.Fatalf("writing the %s stand-in: %v", name, err)
		}
	}
	traceDir := filepath.Join(root, "trace")
	if err := os.MkdirAll(traceDir, 0o700); err != nil {
		t.Fatalf("creating the trace directory: %v", err)
	}
	withFile := filepath.Join(root, "with.json")
	withoutFile := filepath.Join(root, "without.json")
	tracedWithFile := filepath.Join(root, "traced-with.json")
	tracedWithoutFile := filepath.Join(root, "traced-without.json")
	const body = `rs_adapter_mcp_config "$2" with-token
rs_adapter_mcp_config "$3" without-token
rs_adapter_mcp_config "$4" with-token "$6"
rs_adapter_mcp_config "$5" without-token "$6"`
	if out, err := runProbeBash(t, root, nil, body, withFile, withoutFile, tracedWithFile, tracedWithoutFile, traceDir); err != nil {
		t.Fatalf("rs_adapter_mcp_config: %v\n%s", err, out)
	}

	type server struct {
		Command string            `json:"command"`
		Args    []string          `json:"args"`
		Env     map[string]string `json:"env"`
	}
	type config struct {
		Servers map[string]server `json:"mcpServers"`
	}
	read := func(path string) config {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		var cfg config
		if err := json.Unmarshal(data, &cfg); err != nil {
			t.Fatalf("parsing %s as JSON: %v\n%s", path, err, data)
		}
		return cfg
	}
	wantBin := filepath.Join(bin, "peers")
	wantProbe := filepath.Join(bin, "rsprobe")
	with := read(withFile)
	if len(with.Servers) != 1 {
		t.Fatalf("with-token config has servers %v, want only peer", with.Servers)
	}
	peer := with.Servers["peer"]
	if peer.Command != wantBin {
		t.Errorf("with-token command = %q, want %q", peer.Command, wantBin)
	}
	if got := strings.Join(peer.Args, " "); got != "mcp --agent-type claude-code" {
		t.Errorf("with-token args = %v, want [mcp --agent-type claude-code]", peer.Args)
	}

	without := read(withoutFile)
	peer = without.Servers["peer"]
	if peer.Command != "/bin/sh" {
		t.Errorf("without-token command = %q, want /bin/sh", peer.Command)
	}
	if len(peer.Args) != 3 || peer.Args[0] != "-c" {
		t.Fatalf("without-token args = %v, want [-c script binary]", peer.Args)
	}
	if !strings.Contains(peer.Args[1], "unset CLAUDE_CODE_MESSAGING_TOKEN") {
		t.Errorf("without-token script does not unset the child token: %q", peer.Args[1])
	}
	if !strings.Contains(peer.Args[1], "exec ") {
		t.Errorf("without-token script does not exec the binary: %q", peer.Args[1])
	}
	if peer.Args[2] != wantBin {
		t.Errorf("without-token script argument = %q, want %q", peer.Args[2], wantBin)
	}

	cmd := exec.Command(peer.Command, peer.Args...)
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"CLAUDE_CODE_MESSAGING_TOKEN=secret",
		"RS_TEST_OUT=" + outPath,
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the without-token command: %v", err)
	}
	pid := cmd.Process.Pid
	if err := cmd.Wait(); err != nil {
		t.Fatalf("running the without-token command: %v", err)
	}
	data, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("reading the stand-in output: %v", err)
	}
	wantOut := fmt.Sprintf("pid=%d token= args=mcp --agent-type claude-code\n", pid)
	if string(data) != wantOut {
		t.Errorf("without-token command output = %q, want %q", data, wantOut)
	}

	// The traced form is written only on Linux; macOS keeps the untraced form
	// even when a trace directory is passed.
	tracedWith := read(tracedWithFile)
	tracedWithout := read(tracedWithoutFile)
	if runtime.GOOS != "linux" {
		if tracedWith.Servers["peer"].Command != wantBin || tracedWithout.Servers["peer"].Command != "/bin/sh" {
			t.Errorf("macOS traced config is not the untraced form: %+v", tracedWith.Servers["peer"])
		}
		return
	}
	peer = tracedWith.Servers["peer"]
	if peer.Command != wantProbe {
		t.Errorf("traced with-token command = %q, want %q", peer.Command, wantProbe)
	}
	wantArgs := "traced-exec -- " + wantBin + " mcp --agent-type claude-code"
	if got := strings.Join(peer.Args, " "); got != wantArgs {
		t.Errorf("traced with-token args = %v, want %q", peer.Args, wantArgs)
	}
	if got := peer.Env["RS_TRACE_DIR"]; got != traceDir {
		t.Errorf("traced with-token RS_TRACE_DIR = %q, want %q", got, traceDir)
	}

	peer = tracedWithout.Servers["peer"]
	if peer.Command != "/bin/sh" {
		t.Errorf("traced without-token command = %q, want /bin/sh", peer.Command)
	}
	if len(peer.Args) != 4 || peer.Args[0] != "-c" {
		t.Fatalf("traced without-token args = %v, want [-c script probe binary]", peer.Args)
	}
	if !strings.Contains(peer.Args[1], "unset CLAUDE_CODE_MESSAGING_TOKEN") {
		t.Errorf("traced without-token script does not unset the child token: %q", peer.Args[1])
	}
	if !strings.Contains(peer.Args[1], "traced-exec") {
		t.Errorf("traced without-token script does not run traced-exec: %q", peer.Args[1])
	}
	if peer.Args[2] != wantProbe || peer.Args[3] != wantBin {
		t.Errorf("traced without-token arguments = %v, want [%s %s]", peer.Args[2:], wantProbe, wantBin)
	}
	if got := peer.Env["RS_TRACE_DIR"]; got != traceDir {
		t.Errorf("traced without-token RS_TRACE_DIR = %q, want %q", got, traceDir)
	}

	cmd = exec.Command(peer.Command, peer.Args...)
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"CLAUDE_CODE_MESSAGING_TOKEN=secret",
		"RS_TEST_OUT=" + outPath,
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the traced without-token command: %v", err)
	}
	pid = cmd.Process.Pid
	if err := cmd.Wait(); err != nil {
		t.Fatalf("running the traced without-token command: %v", err)
	}
	data, err = os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("reading the traced stand-in output: %v", err)
	}
	wantOut = fmt.Sprintf("pid=%d token= args=traced-exec -- %s mcp --agent-type claude-code\n", pid, wantBin)
	if string(data) != wantOut {
		t.Errorf("traced without-token command output = %q, want %q", data, wantOut)
	}
}

// TestRsWaitAgent checks that both address forms are matched and that a session
// that never appears times out.
func TestRsWaitAgent(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("rs_wait_agent reads the agent list with jq")
	}
	for _, tc := range []struct {
		name  string
		agent map[string]any
		want  string
	}{
		{"plain address", map[string]any{"address": "alpha@hostA"}, "alpha@hostA\nrc=0\n"},
		{"disambiguated address", map[string]any{"address": "alpha [a1]@hostA"}, "alpha [a1]@hostA\nrc=0\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			writeRunStub(t, root)
			probeOutDir(t, root)
			empty := writeTextFile(t, root, "empty.jsonl", listReply(t))
			list := writeTextFile(t, root, "list.jsonl", listReply(t, tc.agent))
			const body = `rc=0; addr="$(rs_wait_agent sender alpha 5)" || rc=$?; printf '%s\nrc=%s\n' "$addr" "$rc"`
			out, err := runProbeBash(t, root, []string{
				"STUB_STATE=" + filepath.Join(root, "state"),
				"STUB_AFTER=1",
				"STUB_EMPTY=" + empty,
				"STUB_LIST=" + list,
			}, body)
			if err != nil {
				t.Fatalf("rs_wait_agent: %v\n%s", err, out)
			}
			if out != tc.want {
				t.Errorf("rs_wait_agent = %q, want %q", out, tc.want)
			}
		})
	}

	t.Run("timeout", func(t *testing.T) {
		root := t.TempDir()
		writeRunStub(t, root)
		probeOutDir(t, root)
		empty := writeTextFile(t, root, "empty.jsonl", listReply(t))
		const body = `rc=0; addr="$(rs_wait_agent sender alpha 1)" || rc=$?; printf '%s\nrc=%s\n' "$addr" "$rc"`
		out, err := runProbeBash(t, root, []string{
			"STUB_STATE=" + filepath.Join(root, "state"),
			"STUB_AFTER=1000",
			"STUB_EMPTY=" + empty,
			"STUB_LIST=" + empty,
		}, body)
		if err != nil {
			t.Fatalf("rs_wait_agent: %v\n%s", err, out)
		}
		if want := "timeout\nrc=1\n"; out != want {
			t.Errorf("rs_wait_agent on timeout = %q, want %q", out, want)
		}
	})
}

// TestRsAgentStatus checks a listed status, an entry without one, an explicit
// empty status and an address that is not listed.
func TestRsAgentStatus(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("rs_agent_status reads the agent list with jq")
	}
	root := t.TempDir()
	writeRunStub(t, root)
	probeOutDir(t, root)
	list := writeTextFile(t, root, "list.jsonl", listReply(t,
		map[string]any{"address": "alpha@hostA", "status": "busy"},
		map[string]any{"address": "beta@hostA"},
		map[string]any{"address": "gamma@hostA", "status": ""},
	))
	const body = `printf '%s\n' "$(rs_agent_status sender alpha@hostA)" "$(rs_agent_status sender beta@hostA)" "$(rs_agent_status sender gamma@hostA)" "$(rs_agent_status sender delta@hostA)"`
	out, err := runProbeBash(t, root, []string{
		"STUB_STATE=" + filepath.Join(root, "state"),
		"STUB_AFTER=0",
		"STUB_EMPTY=" + list,
		"STUB_LIST=" + list,
	}, body)
	if err != nil {
		t.Fatalf("rs_agent_status: %v\n%s", err, out)
	}
	if want := "busy\n<empty>\n<empty>\nabsent\n"; out != want {
		t.Errorf("rs_agent_status = %q, want %q", out, want)
	}

	failed := writeTextFile(t, root, "failed.jsonl", callReplyLine(t, false, "Not sent: no agent"))
	out, err = runProbeBash(t, root, []string{
		"STUB_STATE=" + filepath.Join(root, "state2"),
		"STUB_AFTER=0",
		"STUB_EMPTY=" + failed,
		"STUB_LIST=" + failed,
	}, `printf '%s\n' "$(rs_agent_status sender alpha@hostA)"`)
	if err != nil {
		t.Fatalf("rs_agent_status with a failed call: %v\n%s", err, out)
	}
	if want := "absent\n"; out != want {
		t.Errorf("rs_agent_status with a failed call = %q, want %q", out, want)
	}
}

// TestRsWaitAgentGone checks the elapsed measurement when the address leaves,
// when it was never listed, and on timeout.
func TestRsWaitAgentGone(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("rs_wait_agent_gone reads the agent list with jq")
	}
	numeric := regexp.MustCompile(`^[0-9]+\nrc=0\n$`)
	cases := []struct {
		name        string
		after       int
		emptyAgents []map[string]any
		listAgents  []map[string]any
		seconds     string
		want        string
	}{
		{"absent at the first call", 0, nil, nil, "5", ""},
		{"gone after one call", 1, nil, []map[string]any{{"address": "alpha@hostA"}}, "5", ""},
		{"timeout", 0,
			[]map[string]any{{"address": "alpha@hostA"}},
			[]map[string]any{{"address": "alpha@hostA"}}, "1", "timeout\nrc=0\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			writeRunStub(t, root)
			probeOutDir(t, root)
			empty := writeTextFile(t, root, "empty.jsonl", listReply(t, tc.emptyAgents...))
			list := writeTextFile(t, root, "list.jsonl", listReply(t, tc.listAgents...))
			const body = `rc=0; ms="$(rs_wait_agent_gone sender alpha@hostA "$2")" || rc=$?; printf '%s\nrc=%s\n' "$ms" "$rc"`
			out, err := runProbeBash(t, root, []string{
				"STUB_STATE=" + filepath.Join(root, "state"),
				"STUB_AFTER=" + strconv.Itoa(tc.after),
				"STUB_EMPTY=" + empty,
				"STUB_LIST=" + list,
			}, body, tc.seconds)
			if err != nil {
				t.Fatalf("rs_wait_agent_gone: %v\n%s", err, out)
			}
			if tc.want != "" {
				if out != tc.want {
					t.Errorf("rs_wait_agent_gone = %q, want %q", out, tc.want)
				}
				return
			}
			if !numeric.MatchString(out) {
				t.Errorf("rs_wait_agent_gone = %q, want elapsed milliseconds", out)
			}
		})
	}
}

// TestRsSend checks each reply class, the raw reply file and the arguments the
// helper sends to send_message.
func TestRsSend(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("rs_send builds the call with jq")
	}
	cases := []struct {
		name   string
		ok     bool
		text   string
		status int
		want   string
	}{
		{"sent", true, `{"result":"Delivered","to":"alpha@hostA"}`, 0, "sent"},
		{"not sent", false, "Not sent: no shared topic (code: not_visible)", 1, "not-sent"},
		{"delivery unknown", false, "Delivery unknown: no answer (code: delivery_unknown)", 1, "delivery-unknown"},
		{"other error", false, "some other failure", 1, "error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			writeRunStub(t, root)
			out := probeOutDir(t, root)
			reply := callReplyLine(t, tc.ok, tc.text)
			replyFile := writeTextFile(t, root, "reply.jsonl", reply)
			statusFile := writeTextFile(t, root, "status", strconv.Itoa(tc.status))
			argsFile := filepath.Join(root, "args.json")
			const body = `rc=0; class="$(rs_send sender alpha@hostA "hello world" reply.txt)" || rc=$?; printf '%s\nrc=%s\n' "$class" "$rc"`
			got, err := runProbeBash(t, root, []string{
				"STUB_STATE=" + filepath.Join(root, "state"),
				"STUB_AFTER=0",
				"STUB_EMPTY=" + replyFile,
				"STUB_LIST=" + replyFile,
				"STUB_REPLY=" + replyFile,
				"STUB_STATUS=" + statusFile,
				"STUB_ARGS=" + argsFile,
			}, body)
			if err != nil {
				t.Fatalf("rs_send: %v\n%s", err, got)
			}
			if want := tc.want + "\nrc=0\n"; got != want {
				t.Errorf("rs_send = %q, want %q", got, want)
			}
			raw, err := os.ReadFile(filepath.Join(out, "reply.txt"))
			if err != nil {
				t.Fatalf("reading the appended reply: %v", err)
			}
			if string(raw) != reply {
				t.Errorf("appended reply = %q, want %q", raw, reply)
			}
			args, err := os.ReadFile(argsFile)
			if err != nil {
				t.Fatalf("reading the recorded args: %v", err)
			}
			var sent map[string]string
			if err := json.Unmarshal(args, &sent); err != nil {
				t.Fatalf("send_message args are not JSON: %v\n%s", err, args)
			}
			if sent["to"] != "alpha@hostA" || sent["message"] != "hello world" {
				t.Errorf("send_message args = %v, want the address and message", sent)
			}
		})
	}
}

// environmentDumpFindings returns the non-comment lines that dump an
// environment or enable shell tracing; allowProcEnvReads exempts only the
// /proc/<pid>/environ read that lib.sh's rs_proc_vars needs.
func environmentDumpFindings(text string, allowProcEnvReads bool) []string {
	patterns := []*regexp.Regexp{
		regexp.MustCompile(`\bset\s+-[a-zA-Z]*x\b`),
		regexp.MustCompile(`\bprintenv\b`),
		regexp.MustCompile(`declare\s+-p`),
		regexp.MustCompile(`declare\s+-[a-zA-Z]*x\b`),
		regexp.MustCompile(`export\s+-p`),
		regexp.MustCompile(`\bcompgen\s+-[a-zA-Z]*e\b`),
		regexp.MustCompile(`\bset\s+-o\s+xtrace\b`),
		regexp.MustCompile(`\bbash\s+-[a-zA-Z]*x\b`),
		regexp.MustCompile(`(^|[;&|(]\s*|\bthen\s+|\bdo\s+)set\s*($|[;&|)])`),
		regexp.MustCompile(`(^|[;&|(]\s*|\bthen\s+|\bdo\s+)export\s*($|[;&|)])`),
		// A bare env anywhere on the line is a dump when followed by a
		// redirection or the end of the line; the run-wrapper form
		// '"$R/run" env >file' is why it must be matched anywhere.
		regexp.MustCompile(`\benv\s*(>|$)`),
		regexp.MustCompile(`/usr/bin/env\b`),
	}
	if !allowProcEnvReads {
		patterns = append(patterns, regexp.MustCompile(`\benviron\b`))
	}
	var findings []string
	for _, line := range strings.Split(text, "\n") {
		line = stripShellComment(line)
		for _, pattern := range patterns {
			if pattern.MatchString(line) {
				findings = append(findings, strings.TrimSpace(line))
				break
			}
		}
	}
	return findings
}

// stripShellComment removes a shell or YAML comment starting at a '#' at the
// line start or after whitespace; a '#' inside a word is not a comment.
func stripShellComment(line string) string {
	for i := 0; i < len(line); i++ {
		if line[i] != '#' {
			continue
		}
		if i == 0 || line[i-1] == ' ' || line[i-1] == '\t' {
			return line[:i]
		}
	}
	return line
}

func loadRealSessionWorkflow(t *testing.T) map[string]any {
	t.Helper()
	data, err := os.ReadFile(realSessionWorkflowPath)
	if err != nil {
		t.Fatalf("reading %s: %v", realSessionWorkflowPath, err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("parsing %s: %v", realSessionWorkflowPath, err)
	}
	return doc
}

func realSessionProbeJob(t *testing.T, doc map[string]any) map[string]any {
	t.Helper()
	jobs := asMap(t, doc["jobs"], "jobs")
	return asMap(t, jobs["probe"], "jobs.probe")
}

func findWorkflowStepByName(t *testing.T, steps []any, name string) map[string]any {
	t.Helper()
	for _, raw := range steps {
		step := asMap(t, raw, "workflow step")
		if got, _ := step["name"].(string); got == name {
			return step
		}
	}
	t.Fatalf("the workflow has no step named %q", name)
	return nil
}

func findWorkflowStepIndex(t *testing.T, steps []any, name string) int {
	t.Helper()
	for i, raw := range steps {
		step := asMap(t, raw, "workflow step")
		if got, _ := step["name"].(string); got == name {
			return i
		}
	}
	t.Fatalf("the workflow has no step named %q", name)
	return -1
}

func findWorkflowStepIndexByUses(t *testing.T, steps []any, prefix string) int {
	t.Helper()
	for i, raw := range steps {
		step := asMap(t, raw, "workflow step")
		if got, _ := step["uses"].(string); strings.HasPrefix(got, prefix) {
			return i
		}
	}
	t.Fatalf("the workflow has no step using %s", prefix)
	return -1
}

// unknownProbeExitCode returns the exit code of the case branch for an unknown
// probe, and false when there is none.
func unknownProbeExitCode(t *testing.T, doc map[string]any) (int, bool) {
	t.Helper()
	probe := realSessionProbeJob(t, doc)
	steps := asSlice(t, probe["steps"], "jobs.probe.steps")
	selectStep := findWorkflowStepByName(t, steps, "Select the probe")
	run := asString(t, selectStep["run"], "Select the probe run")

	var body []string
	inBranch := false
	for _, line := range strings.Split(run, "\n") {
		trimmed := strings.TrimSpace(line)
		if !inBranch {
			if !strings.HasPrefix(trimmed, "*)") {
				continue
			}
			inBranch = true
			trimmed = strings.TrimSpace(strings.TrimPrefix(trimmed, "*)"))
		}
		if end := strings.Index(trimmed, ";;"); end >= 0 {
			body = append(body, trimmed[:end])
			return exitCodeIn(strings.Join(body, "\n"))
		}
		if trimmed == "esac" {
			return exitCodeIn(strings.Join(body, "\n"))
		}
		body = append(body, trimmed)
	}
	return 0, false
}

var exitCodePattern = regexp.MustCompile(`\bexit\s+([0-9]+)\b`)

func exitCodeIn(body string) (int, bool) {
	match := exitCodePattern.FindStringSubmatch(body)
	if match == nil {
		return 0, true
	}
	code, err := strconv.Atoi(match[1])
	if err != nil {
		return 0, false
	}
	return code, true
}

func workflowCaseNames(t *testing.T, doc map[string]any) []string {
	t.Helper()
	return workflowCaseNamesInJob(t, doc, "probe")
}

// workflowCaseNamesInJob returns the labels of a job's "Select the probe" case
// list, excluding the catch-all.
func workflowCaseNamesInJob(t *testing.T, doc map[string]any, jobName string) []string {
	t.Helper()
	jobs := asMap(t, doc["jobs"], "jobs")
	job := asMap(t, jobs[jobName], "jobs."+jobName)
	steps := asSlice(t, job["steps"], "jobs."+jobName+".steps")
	selectStep := findWorkflowStepByName(t, steps, "Select the probe")
	run := asString(t, selectStep["run"], "Select the probe run")

	var names []string
	inCase := false
	for _, line := range strings.Split(run, "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "case "):
			inCase = true
		case inCase && trimmed == "esac":
			return names
		case inCase:
			if end := strings.IndexByte(trimmed, ')'); end >= 0 {
				pattern := strings.TrimSpace(trimmed[:end])
				if pattern != "" && pattern != "*" {
					names = append(names, pattern)
				}
			}
		}
	}
	t.Fatalf("the Select the probe step has no closing esac")
	return nil
}

func asMap(t *testing.T, value any, what string) map[string]any {
	t.Helper()
	typed, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("%s is %T, want a mapping", what, value)
	}
	return typed
}

func asSlice(t *testing.T, value any, what string) []any {
	t.Helper()
	typed, ok := value.([]any)
	if !ok {
		t.Fatalf("%s is %T, want a sequence", what, value)
	}
	return typed
}

func asString(t *testing.T, value any, what string) string {
	t.Helper()
	typed, ok := value.(string)
	if !ok {
		t.Fatalf("%s is %T, want a string", what, value)
	}
	return typed
}

func mapKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// libPath returns the absolute path of probes/lib.sh.
func libPath(t *testing.T) string {
	t.Helper()
	lib, err := filepath.Abs(filepath.Join(probeScriptsDir, "lib.sh"))
	if err != nil {
		t.Fatalf("resolving the lib.sh path: %v", err)
	}
	return lib
}

// portableFallbackPrelude defines the portable helpers of the unit that this
// item calls when the branch under test does not provide them yet; the
// portable-helpers item adds them to lib.sh, and both items start in parallel.
// A sourced lib.sh that already defines them wins.
const portableFallbackPrelude = `
if ! declare -F rs_now_ms >/dev/null 2>&1; then
	rs_now_ms() {
		local ms
		if ms="$(date +%s%3N 2>/dev/null)" && [[ "$ms" =~ ^[0-9]+$ ]]; then
			printf '%s\n' "$ms"
			return 0
		fi
		perl -MTime::HiRes=time -e 'printf "%d\n", time * 1000'
	}
fi
if ! declare -F rs_proc_cmdline >/dev/null 2>&1; then
	rs_proc_cmdline() {
		local pid="$1"
		if [[ -r "/proc/$pid/cmdline" ]]; then
			tr '\0' ' ' <"/proc/$pid/cmdline" | sed 's/ $//'
			return 0
		fi
		ps -o command= -p "$pid"
	}
fi
`

// runProbeBash runs a bash snippet with lib.sh sourced; extra is added to the
// environment, and args are passed after lib.sh's path as $2 and on.
func runProbeBash(t *testing.T, root string, extra []string, body string, args ...string) (string, error) {
	t.Helper()
	script := `source "$1";` + portableFallbackPrelude + body
	cmdArgs := append([]string{"-c", script, "bash", libPath(t)}, args...)
	cmd := exec.Command("bash", cmdArgs...)
	cmd.Dir = root
	cmd.Env = append([]string{
		"R=" + root,
		"PROBE=selftest",
		"PATH=" + os.Getenv("PATH"),
	}, extra...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// writeRunStub writes $ROOT/run, which answers rsprobe agent call from the
// files and counters named by the STUB_* environment variables.
func writeRunStub(t *testing.T, root string) {
	t.Helper()
	const stub = `#!/bin/sh
case "$6" in
list_agents)
	n=0
	if [ -f "$STUB_STATE" ]; then
		n=$(cat "$STUB_STATE")
	fi
	printf '%s' "$((n + 1))" >"$STUB_STATE"
	if [ "$n" -lt "$STUB_AFTER" ]; then
		cat "$STUB_EMPTY"
	else
		cat "$STUB_LIST"
	fi
	;;
send_message)
	printf '%s' "$7" >"$STUB_ARGS"
	cat "$STUB_REPLY"
	exit "$(cat "$STUB_STATUS")"
	;;
*)
	exit 1
	;;
esac
`
	if err := os.WriteFile(filepath.Join(root, "run"), []byte(stub), 0o755); err != nil {
		t.Fatalf("writing the run stub: %v", err)
	}
}

// probeOutDir creates and returns the output directory of the selftest probe.
func probeOutDir(t *testing.T, root string) string {
	t.Helper()
	out := filepath.Join(root, "out", "selftest")
	if err := os.MkdirAll(out, 0o755); err != nil {
		t.Fatalf("creating the probe output directory: %v", err)
	}
	return out
}

// writeTextFile writes content to DIR/NAME and returns the path.
func writeTextFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	return path
}

// callReplyLine renders one rsprobe agent call reply line.
func callReplyLine(t *testing.T, ok bool, text string) string {
	t.Helper()
	data, err := json.Marshal(map[string]any{
		"ok":       ok,
		"text":     text,
		"started":  "2026-01-01T00:00:00Z",
		"returned": "2026-01-01T00:00:00Z",
	})
	if err != nil {
		t.Fatalf("rendering a call reply: %v", err)
	}
	return string(data) + "\n"
}

// listReply renders a list_agents reply line carrying agents.
func listReply(t *testing.T, agents ...map[string]any) string {
	t.Helper()
	if agents == nil {
		agents = []map[string]any{}
	}
	data, err := json.Marshal(map[string]any{"self_address": "sender@hostA", "agents": agents})
	if err != nil {
		t.Fatalf("rendering a list_agents result: %v", err)
	}
	return callReplyLine(t, true, string(data))
}

// waitForPIDFile waits up to five seconds for a pid file to carry a value.
func waitForPIDFile(t *testing.T, path string) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(path); err == nil {
			if pid := strings.TrimSpace(string(data)); pid != "" {
				return pid
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("the pid file %s did not appear within 5s", path)
	return ""
}

// TestMcpToggleSigkillIsPidScoped checks that both awk blocks in mcp-toggle
// read a killed-by line only for the stub's pid. The trace follows threads, so
// it can hold a killed-by line for another pid; reading that line would print
// a SIGKILL time while sigkill stays not-observed.
func TestMcpToggleSigkillIsPidScoped(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(probeScriptsDir, "mcp-toggle.sh"))
	if err != nil {
		t.Fatalf("reading mcp-toggle.sh: %v", err)
	}
	// The programs read a pid variable; each invocation must bind it to the
	// stub's pid, not to another traced pid or to nothing.
	if got := strings.Count(string(data), `awk -v pid="$stub_pid" '`); got != 2 {
		t.Fatalf(`found %d awk invocations passing -v pid="$stub_pid", want 2`, got)
	}
	programs := killedByAwkPrograms(t, string(data))
	if len(programs) != 2 {
		t.Fatalf("found %d awk programs with a killed-by rule, want 2", len(programs))
	}

	const stubPID = "111"
	const otherPID = "222"
	tracePath := filepath.Join(t.TempDir(), "strace-signals.txt")
	run := func(t *testing.T, program, trace string) string {
		t.Helper()
		if err := os.WriteFile(tracePath, []byte(trace), 0o600); err != nil {
			t.Fatalf("writing the synthetic trace: %v", err)
		}
		out, err := exec.Command("awk", "-v", "pid="+stubPID, program, tracePath).CombinedOutput()
		if err != nil {
			t.Fatalf("running the awk program: %v\n%s", err, out)
		}
		return string(out)
	}
	// reportsKill tells whether the output carries a SIGKILL, either as the
	// interval the first block prints or as the second block's SIGKILL line.
	reportsKill := func(program, out string) bool {
		if strings.Contains(program, "kname") {
			return strings.Contains(out, "SIGKILL")
		}
		return strings.TrimSpace(out) != ""
	}
	line := func(pid, ts, event string) string { return pid + " " + ts + " " + event }

	for i, program := range programs {
		// Another traced pid is killed; the stub's own process is not.
		foreign := run(t, program, strings.Join([]string{
			line(stubPID, "1700000000.100000", "--- SIGTERM {si_signo=SIGTERM} ---"),
			line(otherPID, "1700000000.200000", "+++ killed by SIGKILL +++"),
		}, "\n")+"\n")
		if reportsKill(program, foreign) {
			t.Errorf("awk program %d reads another pid's SIGKILL:\n%s", i, foreign)
		}
		// The stub's own killed-by line is still read.
		own := run(t, program, strings.Join([]string{
			line(stubPID, "1700000000.100000", "--- SIGTERM {si_signo=SIGTERM} ---"),
			line(stubPID, "1700000000.300000", "+++ killed by SIGKILL +++"),
		}, "\n")+"\n")
		if !reportsKill(program, own) {
			t.Errorf("awk program %d misses the stub's own SIGKILL:\n%s", i, own)
		}
	}
}

// killedByAwkPrograms returns the awk programs in script that decide a
// killed-by line, delimited by the single quotes that wrap each program.
func killedByAwkPrograms(t *testing.T, script string) []string {
	t.Helper()
	const marker = `$4 == "killed"`
	var programs []string
	rest := script
	for {
		idx := strings.Index(rest, marker)
		if idx < 0 {
			return programs
		}
		open := strings.LastIndex(rest[:idx], "'")
		if open < 0 {
			t.Fatalf("no opening quote before %q", marker)
		}
		close := strings.Index(rest[idx:], "'")
		if close < 0 {
			t.Fatalf("no closing quote after %q", marker)
		}
		programs = append(programs, rest[open+1:idx+close])
		rest = rest[idx+close+1:]
	}
}
