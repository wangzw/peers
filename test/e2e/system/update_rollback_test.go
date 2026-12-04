//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// Each failing next release carries a version of its own, so tests running in
// parallel stage distinct artifacts.
const (
	postUpdateFailVersion        = "0.4.3"
	postUpdateTimeoutVersion     = "0.4.4"
	postUpdateUnloadedVersion    = "0.4.5"
	postUpdateNoStartVersion     = "0.4.6"
	postUpdateLieVersion         = "0.4.7"
	postUpdateWaitVersion        = "0.4.8"
	postUpdateRollbackVersion    = "0.4.9"
	postUpdateStoppedFailVersion = "0.4.10"
	postUpdateStagingVersion     = "0.5.0"

	// postUpdateLieReported is the version the lying Broker answers with while
	// its binary prints the release's own version.
	postUpdateLieReported = "9.9.9"

	// postUpdateWaitBudget is the shortened wait the wait-timeout test gives the
	// update, and postUpdateSlowStart is how long the next Broker takes to bind
	// its local socket, well past the budget.
	postUpdateWaitBudget  = "10s"
	postUpdateWaitSeconds = "10 seconds"
	postUpdateSlowStart   = "30 * time.Second"
)

const (
	postUpdateSystemUnitHeader = "[Service]\nType=simple\nExecStart=%s service run --allow-degraded\nRestart=always\nRestartSec=5\nUMask=0022"
	postUpdateUserUnitHeader   = "[Service]\nType=simple\nExecStart=%s service run --allow-degraded\nRestart=always\nRestartSec=5\nUMask=0077"
	postUpdateRollbackMarker   = "PEERS_E2E_ROLLBACK=next-format"
	// postUpdateSystemUnitMarked and postUpdateUserUnitMarked add an environment
	// assignment only the next release's unit carries, so the rewrite and its
	// rollback are observable.
	postUpdateSystemUnitMarked = "[Service]\nEnvironment=\"" + postUpdateRollbackMarker + "\"\nType=simple\nExecStart=%s service run --allow-degraded\nRestart=always\nRestartSec=5\nUMask=0022"
	postUpdateUserUnitMarked   = "[Service]\nEnvironment=\"" + postUpdateRollbackMarker + "\"\nType=simple\nExecStart=%s service run --allow-degraded\nRestart=always\nRestartSec=5\nUMask=0077"

	postUpdateRollbackError = "the next release rewrote the service definition and then failed: e2e"

	// postUpdateReloadTail is the end of RewriteDefinitions after the rewrite;
	// the failing next releases change it.
	postUpdateReloadTail = "\tif opts.GOOS == \"linux\" {\n" +
		"\t\tvar res Result\n" +
		"\t\tif err := runSystemctlCommand(opts, &res, \"daemon-reload\"); err != nil {\n" +
		"\t\t\treturn rollBackRewrite(opts, rewritten, err)\n" +
		"\t\t}\n" +
		"\t}\n" +
		"\treturn nil\n" +
		"}"
	postUpdateReloadTailFailed = "\tif opts.GOOS == \"linux\" {\n" +
		"\t\tvar res Result\n" +
		"\t\tif err := runSystemctlCommand(opts, &res, \"daemon-reload\"); err != nil {\n" +
		"\t\t\treturn rollBackRewrite(opts, rewritten, err)\n" +
		"\t\t}\n" +
		"\t}\n" +
		"\treturn fmt.Errorf(\"" + postUpdateRollbackError + "\")\n" +
		"}"

	postUpdateRewriteHead = "func RewriteDefinitions(opts Options) error {\n" +
		"\tif err := checkPlatform(opts, \"rewrite the service definition\"); err != nil {"
	// postUpdateRewriteHeadDeletesLink removes the rollback link beside the
	// binary and fails, so the rollback's first step fails.
	postUpdateRewriteHeadDeletesLink = "func RewriteDefinitions(opts Options) error {\n" +
		"\tif matches, _ := filepath.Glob(filepath.Join(filepath.Dir(opts.Exe), \".peers-rollback-*\")); len(matches) > 0 {\n" +
		"\t\tfor _, match := range matches {\n" +
		"\t\t\t_ = os.Remove(match)\n" +
		"\t\t}\n" +
		"\t}\n" +
		"\treturn fmt.Errorf(\"the next release removed the rollback link and then failed: e2e\")\n" +
		"\tif err := checkPlatform(opts, \"rewrite the service definition\"); err != nil {"

	postUpdateInternalImports         = "import (\n\t\"context\"\n\t\"fmt\"\n\t\"os\"\n\t\"strings\"\n"
	postUpdateInternalImportsWithTime = "import (\n\t\"context\"\n\t\"fmt\"\n\t\"os\"\n\t\"strings\"\n\t\"time\"\n"

	postUpdateCmdHead = "func (a *app) postUpdateCmd(_ context.Context, args []string) int {\n" +
		"\tif reason := postUpdateArgError(args); reason != \"\" {"
	postUpdateCmdHeadSleeps = "func (a *app) postUpdateCmd(_ context.Context, args []string) int {\n" +
		"\ttime.Sleep(35 * time.Second)\n" +
		"\tif reason := postUpdateArgError(args); reason != \"\" {"

	postUpdateBrokerRunCall    = "\t\t\terr := a.deps.runBroker(cmd.Context(), brokerOptions{"
	postUpdateBrokerRunRefused = "\t\t\treturn &exitError{code: exitFailure}\n" +
		"\t\t\terr := a.deps.runBroker(cmd.Context(), brokerOptions{"

	postUpdateStatusVersion = "\tcurrent := b.deps.Version"
	postUpdateStatusLie     = "\tcurrent := \"" + postUpdateLieReported + "\""

	postUpdateRunHead = "func Run(ctx context.Context, opts RunOptions) error {\n" +
		"\t// The logger is created here rather than inside New because the assemblers"
	postUpdateRunHeadSlow = "func Run(ctx context.Context, opts RunOptions) error {\n" +
		"\ttime.Sleep(" + postUpdateSlowStart + ")\n" +
		"\t// The logger is created here rather than inside New because the assemblers"

	postUpdateStagingGoodArchive       = "update-rollback-staging-good.tar.gz"
	postUpdateStagingGoodChecksums     = "update-rollback-staging-good-checksums.txt"
	postUpdateStagingMismatchChecksums = "update-rollback-staging-mismatch-checksums.txt"
	postUpdateStagingCorruptArchive    = "update-rollback-staging-corrupt.tar.gz"
	postUpdateStagingCorruptChecksums  = "update-rollback-staging-corrupt-checksums.txt"
	postUpdateStagingWrongArchive      = "update-rollback-staging-wrong.tar.gz"
	postUpdateStagingWrongChecksums    = "update-rollback-staging-wrong-checksums.txt"
)

// postUpdateRollbackArtifacts names the release archive and checksum file of
// one failing next release; the name carries the version so parallel tests do
// not stage the same file.
func postUpdateRollbackArtifacts(version string) (archive, checksums string) {
	return "update-rollback-release-" + version + ".tar.gz",
		"update-rollback-checksums-" + version + ".txt"
}

// postUpdateRollbackStage builds version with the edits and stages its release
// archive and checksums.
func postUpdateRollbackStage(t *testing.T, version string, edits ...postUpdateSourceEdit) {
	t.Helper()
	archive, checksums := postUpdateRollbackArtifacts(version)
	postUpdateStageNext(t, version, archive, checksums, postUpdateBuildEdits(t, version, edits...))
}

// postUpdateBuildEdits builds version with an overlay that applies edits to
// in-memory copies, so several edits may change one file.
func postUpdateBuildEdits(t *testing.T, version string, edits ...postUpdateSourceEdit) string {
	t.Helper()

	root := harness.ModuleRoot(t)
	dir := t.TempDir()
	contents := map[string][]byte{}
	var order []string
	for _, edit := range edits {
		source := filepath.Join(root, edit.path)
		data, ok := contents[source]
		if !ok {
			var err error
			data, err = os.ReadFile(source)
			if err != nil {
				t.Fatalf("reading %s: %v", source, err)
			}
			order = append(order, source)
		}
		if got := strings.Count(string(data), edit.original); got != 1 {
			t.Fatalf("%s has %d matches of the text the next-version build replaces, want exactly 1", source, got)
		}
		contents[source] = []byte(strings.Replace(string(data), edit.original, edit.replacement, 1))
	}

	replace := make(map[string]string, len(order))
	for i, source := range order {
		modifiedPath := filepath.Join(dir, fmt.Sprintf("%d-%s", i, filepath.Base(source)))
		if err := os.WriteFile(modifiedPath, contents[source], 0o644); err != nil {
			t.Fatalf("writing the overlaid %s: %v", source, err)
		}
		replace[source] = modifiedPath
	}
	overlayPath := filepath.Join(dir, "overlay.json")
	overlay, err := json.Marshal(struct {
		Replace map[string]string `json:"Replace"`
	}{Replace: replace})
	if err != nil {
		t.Fatalf("encoding the build overlay: %v", err)
	}
	if err := os.WriteFile(overlayPath, overlay, 0o644); err != nil {
		t.Fatalf("writing the build overlay: %v", err)
	}
	return harness.BuildBinaryVersionOverlay(t, version, "linux", runtime.GOARCH, overlayPath)
}

// postUpdateRollbackInstall copies the staged old release over the system
// binary and installs it as the system-level Broker service.
func postUpdateRollbackInstall(t *testing.T, artifact, version string) {
	t.Helper()

	// A running service executes the binary, and a write to an executing file
	// fails with ETXTBSY; stop it before replacing the file.
	_ = runWithEnv(t, "root", nil, "systemctl", "stop", "peers.service")
	syscontainer.CopyReleaseArtifact(t, artifact, selfUpdateBinary, 0o755)
	res := syscontainer.RunAs(t, "root", nil, "service", "install")
	if res.ExitCode != 0 {
		t.Fatalf("peers service install as root: exit %d\nstdout:\n%s\nstderr:\n%s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, version)
	if state := selfUpdateUnitState(t, "root", nil, "peers.service"); state != "active" {
		t.Fatalf("peers.service is %q after the install, want active", state)
	}
}

type postUpdateRollbackSnapshot struct {
	unit   string
	loaded string
	pid    int
}

// postUpdateRollbackTakeSnapshot records what a failed update must leave as it
// was.
func postUpdateRollbackTakeSnapshot(t *testing.T) postUpdateRollbackSnapshot {
	t.Helper()

	pid, ok := systemServiceMainPID(t)
	if !ok {
		t.Fatal("systemctl did not report the system Broker's MainPID before the update")
	}
	return postUpdateRollbackSnapshot{
		unit:   postUpdateReadFile(t, postUpdateUnitPath),
		loaded: postUpdateLoadedDefinition(t, "root", nil),
		pid:    pid,
	}
}

func postUpdateLoadedDefinition(t *testing.T, account string, env []string) string {
	t.Helper()

	res := runWithEnv(t, account, env, "systemctl", "show", "-p", "ExecStart", "-p", "Environment", "peers.service")
	if res.ExitCode != 0 {
		t.Fatalf("systemctl show of peers.service: exit %d\nstderr: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	return postUpdateStableDefinition(res.Stdout)
}

// postUpdateStableDefinition keeps the command and environment systemd loaded,
// the two properties DefinitionsLoaded compares; the runtime fields around them
// change with every restart.
func postUpdateStableDefinition(show string) string {
	var parts []string
	for _, line := range strings.Split(show, "\n") {
		switch {
		case strings.HasPrefix(line, "Environment="):
			parts = append(parts, line)
		case strings.HasPrefix(line, "ExecStart="):
			i := strings.Index(line, "argv[]=")
			if i < 0 {
				continue
			}
			value := line[i+len("argv[]="):]
			if j := strings.Index(value, " ;"); j >= 0 {
				value = value[:j]
			}
			parts = append(parts, "ExecStart="+strings.TrimSpace(value))
		}
	}
	return strings.Join(parts, "\n")
}

// postUpdateRollbackRequireFailure checks the exit status, the named reasons
// and the absence of a success line, and returns the combined output.
func postUpdateRollbackRequireFailure(t *testing.T, res syscontainer.Result, wants ...string) string {
	t.Helper()

	combined := res.Stdout + res.Stderr
	if res.ExitCode != 1 {
		t.Fatalf("peers update exited %d, want 1\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	for _, want := range wants {
		if !strings.Contains(combined, want) {
			t.Fatalf("the failure output does not contain %q:\n%s", want, combined)
		}
	}
	for _, line := range []string{"Installed peers ", "Restarted the system-level Broker service"} {
		if strings.Contains(combined, line) {
			t.Fatalf("a failed update printed the success line %q:\n%s", line, combined)
		}
	}
	return combined
}

func postUpdateRollbackAssertDefinitions(t *testing.T, snap postUpdateRollbackSnapshot) {
	t.Helper()

	if got := postUpdateReadFile(t, postUpdateUnitPath); got != snap.unit {
		t.Fatalf("the service definition was not restored\nbefore:\n%s\nafter:\n%s", snap.unit, got)
	}
	if got := postUpdateReadFile(t, postUpdateUnitPath); strings.Contains(got, postUpdateRollbackMarker) {
		t.Fatalf("the service definition still carries the failed update's marker:\n%s", got)
	}
	if got := postUpdateLoadedDefinition(t, "root", nil); got != snap.loaded {
		t.Fatalf("the service manager did not load the definitions from before the update\nbefore:\n%s\nafter:\n%s\njournal:\n%s",
			snap.loaded, got, postUpdateSystemJournal(t))
	}
}

func postUpdateRollbackAssertOldBinary(t *testing.T) {
	t.Helper()

	if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+postUpdateOldVersion {
		t.Fatalf("the installed binary reports %q, want %q", got, "peers "+postUpdateOldVersion)
	}
}

// postUpdateRollbackAssertNoAudit checks that nothing recorded an update in the
// audit log; a log that was never written has no event either.
func postUpdateRollbackAssertNoAudit(t *testing.T, path string) {
	t.Helper()

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return
		}
		t.Fatalf("reading the audit log %s: %v", path, err)
	}
	for _, event := range []string{"update_applied", "update_failed"} {
		if strings.Contains(string(data), event) {
			t.Fatalf("the update wrote the audit record %q:\n%s", event, data)
		}
	}
}

// TestREQUpdate011_FailedPostUpdateRollsBack checks that a post-update step that
// rewrites the unit and then fails restores the binary and the unit and leaves
// the running Broker in place.
func TestREQUpdate011_FailedPostUpdateRollsBack(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageOld(t)
		postUpdateRollbackStage(t, postUpdateFailVersion,
			postUpdateSourceEdit{path: "internal/service/units.go", original: postUpdateSystemUnitHeader, replacement: postUpdateSystemUnitMarked},
			postUpdateSourceEdit{path: "internal/service/postupdate.go", original: postUpdateReloadTail, replacement: postUpdateReloadTailFailed},
		)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	archive, checksums := postUpdateRollbackArtifacts(postUpdateFailVersion)
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, postUpdateFailVersion, archive, checksums))
	postUpdateRollbackInstall(t, postUpdateOldArtifact, postUpdateOldVersion)
	snap := postUpdateRollbackTakeSnapshot(t)
	if strings.Contains(snap.unit, postUpdateRollbackMarker) {
		t.Fatalf("the installed unit already carries the failing next release's marker:\n%s", snap.unit)
	}

	res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
	postUpdateRollbackRequireFailure(t, res, "the post-update step failed", postUpdateRollbackError,
		"Rolled back to peers "+postUpdateOldVersion)

	postUpdateRollbackAssertDefinitions(t, snap)
	if pid, ok := systemServiceMainPID(t); !ok || pid != snap.pid {
		t.Fatalf("the system Broker MainPID changed from %d to %d although the failure preceded its restart", snap.pid, pid)
	}
	postUpdateRollbackAssertOldBinary(t)
	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, postUpdateOldVersion)
	if state := selfUpdateUnitState(t, "root", nil, "peers.service"); state != "active" {
		t.Fatalf("peers.service is %q after the failed update, want active", state)
	}
	postUpdateRollbackAssertNoAudit(t, "/var/log/peers/audit.log")
}

// TestREQUpdate011_PostUpdateTimeoutRollsBack checks that a post-update step
// that runs past its time limit fails the update and rolls back.
func TestREQUpdate011_PostUpdateTimeoutRollsBack(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageOld(t)
		postUpdateRollbackStage(t, postUpdateTimeoutVersion,
			postUpdateSourceEdit{path: "internal/service/units.go", original: postUpdateSystemUnitHeader, replacement: postUpdateSystemUnitMarked},
			postUpdateSourceEdit{path: "cmd/peers/internal_cmd.go", original: postUpdateInternalImports, replacement: postUpdateInternalImportsWithTime},
			postUpdateSourceEdit{path: "cmd/peers/internal_cmd.go", original: postUpdateCmdHead, replacement: postUpdateCmdHeadSleeps},
		)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	archive, checksums := postUpdateRollbackArtifacts(postUpdateTimeoutVersion)
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, postUpdateTimeoutVersion, archive, checksums))
	postUpdateRollbackInstall(t, postUpdateOldArtifact, postUpdateOldVersion)
	snap := postUpdateRollbackTakeSnapshot(t)

	res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
	postUpdateRollbackRequireFailure(t, res, "the post-update step did not finish within 30 seconds",
		"Rolled back to peers "+postUpdateOldVersion)

	postUpdateRollbackAssertDefinitions(t, snap)
	if pid, ok := systemServiceMainPID(t); !ok || pid != snap.pid {
		t.Fatalf("the system Broker MainPID changed from %d to %d although the failure preceded its restart", snap.pid, pid)
	}
	postUpdateRollbackAssertOldBinary(t)
	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, postUpdateOldVersion)
	postUpdateRollbackAssertNoAudit(t, "/var/log/peers/audit.log")
}

// TestREQUpdate011_UnloadedDefinitionRollsBack checks that a post-update step
// that rewrites the unit without reloading it fails the loaded check and rolls
// back.
func TestREQUpdate011_UnloadedDefinitionRollsBack(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageOld(t)
		postUpdateRollbackStage(t, postUpdateUnloadedVersion,
			postUpdateSourceEdit{path: "internal/service/units.go", original: postUpdateSystemUnitHeader, replacement: postUpdateSystemUnitMarked},
			postUpdateSourceEdit{path: "internal/service/postupdate.go", original: postUpdateReloadTail, replacement: "\treturn nil\n}"},
		)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	archive, checksums := postUpdateRollbackArtifacts(postUpdateUnloadedVersion)
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, postUpdateUnloadedVersion, archive, checksums))
	postUpdateRollbackInstall(t, postUpdateOldArtifact, postUpdateOldVersion)
	snap := postUpdateRollbackTakeSnapshot(t)

	res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
	postUpdateRollbackRequireFailure(t, res, "the service manager did not load the rewritten definition",
		"Rolled back to peers "+postUpdateOldVersion)

	postUpdateRollbackAssertDefinitions(t, snap)
	postUpdateRollbackAssertOldBinary(t)
	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, postUpdateOldVersion)
	postUpdateRollbackAssertNoAudit(t, "/var/log/peers/audit.log")
}

// TestREQUpdate036_BrokerThatDoesNotStartRollsBack checks that a restarted
// Broker that cannot run fails the update and that the rollback returns the
// level to the old version, at the system and the user level, and leaves a
// stopped service stopped.
func TestREQUpdate036_BrokerThatDoesNotStartRollsBack(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageOld(t)
		postUpdateRollbackStage(t, postUpdateNoStartVersion,
			postUpdateSourceEdit{path: "internal/service/units.go", original: postUpdateSystemUnitHeader, replacement: postUpdateSystemUnitMarked},
			postUpdateSourceEdit{path: "internal/service/units.go", original: postUpdateUserUnitHeader, replacement: postUpdateUserUnitMarked},
			postUpdateSourceEdit{path: "cmd/peers/broker_cmd.go", original: postUpdateBrokerRunCall, replacement: postUpdateBrokerRunRefused},
		)
		postUpdateRollbackStage(t, postUpdateStoppedFailVersion,
			postUpdateSourceEdit{path: "internal/service/units.go", original: postUpdateSystemUnitHeader, replacement: postUpdateSystemUnitMarked},
			postUpdateSourceEdit{path: "internal/service/postupdate.go", original: postUpdateReloadTail, replacement: postUpdateReloadTailFailed},
		)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	t.Run("system running", func(t *testing.T) {
		archive, checksums := postUpdateRollbackArtifacts(postUpdateNoStartVersion)
		fake := harness.StartFakeGitHub(t, updateLoadRelease(t, postUpdateNoStartVersion, archive, checksums))
		postUpdateRollbackInstall(t, postUpdateOldArtifact, postUpdateOldVersion)
		snap := postUpdateRollbackTakeSnapshot(t)

		res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
		combined := postUpdateRollbackRequireFailure(t, res, "Rolled back to peers "+postUpdateOldVersion,
			"the system-level Broker service runs peers "+postUpdateOldVersion+" again.")
		if !strings.Contains(combined, "is not running after its restart") &&
			!strings.Contains(combined, "restarting the system-level Broker service failed") {
			t.Fatalf("the failure does not name the Broker that did not start:\n%s", combined)
		}

		postUpdateRollbackAssertDefinitions(t, snap)
		pid, ok := systemServiceMainPID(t)
		if !ok || pid == 0 || pid == snap.pid {
			t.Fatalf("the system Broker MainPID is %d after the rollback, want a new non-zero pid (was %d)", pid, snap.pid)
		}
		postUpdateRollbackAssertOldBinary(t)
		selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, postUpdateOldVersion)
		postUpdateRollbackAssertNoAudit(t, "/var/log/peers/audit.log")
	})

	t.Run("system stopped", func(t *testing.T) {
		archive, checksums := postUpdateRollbackArtifacts(postUpdateStoppedFailVersion)
		fake := harness.StartFakeGitHub(t, updateLoadRelease(t, postUpdateStoppedFailVersion, archive, checksums))
		postUpdateRollbackInstall(t, postUpdateOldArtifact, postUpdateOldVersion)
		mustRun(t, "root", nil, "systemctl", "stop", "peers.service")
		snap := postUpdateRollbackTakeSnapshot(t)

		res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
		postUpdateRollbackRequireFailure(t, res, "the post-update step failed", postUpdateRollbackError,
			"Rolled back to peers "+postUpdateOldVersion+": the binary and the service definitions were restored.")

		postUpdateRollbackAssertDefinitions(t, snap)
		postUpdateRollbackAssertOldBinary(t)
		if state := selfUpdateUnitState(t, "root", nil, "peers.service"); state == "active" {
			t.Fatalf("peers.service is active after the failed update, want it left stopped")
		}
		if pid, _ := systemServiceMainPID(t); pid != 0 {
			t.Fatalf("peers.service reports MainPID %d after the failed update, want 0", pid)
		}
		postUpdateRollbackAssertNoAudit(t, "/var/log/peers/audit.log")
	})

	t.Run("user", func(t *testing.T) {
		archive, checksums := postUpdateRollbackArtifacts(postUpdateNoStartVersion)
		fake := harness.StartFakeGitHub(t, updateLoadRelease(t, postUpdateNoStartVersion, archive, checksums))
		target, userEnv := selfUpdateSetupUserServiceFrom(t, "peer", postUpdateOldArtifact)
		_, _, home := selfUpdatePasswd(t, "peer")
		unitPath := filepath.Join(home, ".config", "systemd", "user", "peers.service")
		beforeUnit := postUpdateReadFile(t, unitPath)
		if strings.Contains(beforeUnit, postUpdateRollbackMarker) {
			t.Fatalf("the installed user unit already carries the failing next release's marker:\n%s", beforeUnit)
		}
		beforeLoaded := postUpdateLoadedDefinition(t, "peer", userEnv)
		beforePID := selfUpdateUserServiceMainPID(t, "peer", userEnv)

		env := append(append([]string(nil), userEnv...), "PEERS_TEST_UPDATE_API="+fake.URL())
		res := runWithEnv(t, "peer", env, target, "update", "--yes")
		combined := postUpdateRollbackRequireFailure(t, res, "Rolled back to peers "+postUpdateOldVersion,
			"the user-level Broker service runs peers "+postUpdateOldVersion+" again.")
		if !strings.Contains(combined, "is not running after its restart") &&
			!strings.Contains(combined, "restarting the user-level Broker service failed") {
			t.Fatalf("the failure does not name the Broker that did not start:\n%s", combined)
		}

		if got := postUpdateReadFile(t, unitPath); got != beforeUnit {
			t.Fatalf("the user service definition was not restored\nbefore:\n%s\nafter:\n%s", beforeUnit, got)
		}
		if got := postUpdateReadFile(t, unitPath); strings.Contains(got, postUpdateRollbackMarker) {
			t.Fatalf("the user service definition still carries the failed update's marker:\n%s", got)
		}
		if got := postUpdateLoadedDefinition(t, "peer", userEnv); got != beforeLoaded {
			t.Fatalf("the user service manager did not load the definitions from before the update\nbefore:\n%s\nafter:\n%s",
				beforeLoaded, got)
		}
		if got := updateBinaryVersion(t, target); got != "peers "+postUpdateOldVersion {
			t.Fatalf("the user binary reports %q, want %q", got, "peers "+postUpdateOldVersion)
		}
		if pid := selfUpdateUserServiceMainPID(t, "peer", userEnv); pid == 0 || pid == beforePID {
			t.Fatalf("the user Broker MainPID is %d after the rollback, want a new non-zero pid (was %d)", pid, beforePID)
		}
		selfUpdateWaitUserBrokerVersion(t, "peer", postUpdateOldVersion)
		postUpdateRollbackAssertNoAudit(t, filepath.Join(home, ".peers", "audit.log"))
	})
}

// TestREQUpdate011_AnotherVersionRollsBack checks that a restarted Broker that
// reports another version than the release fails the wait and rolls back.
func TestREQUpdate011_AnotherVersionRollsBack(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageOld(t)
		postUpdateRollbackStage(t, postUpdateLieVersion,
			postUpdateSourceEdit{path: "internal/broker/status.go", original: postUpdateStatusVersion, replacement: postUpdateStatusLie},
		)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	archive, checksums := postUpdateRollbackArtifacts(postUpdateLieVersion)
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, postUpdateLieVersion, archive, checksums))
	postUpdateRollbackInstall(t, postUpdateOldArtifact, postUpdateOldVersion)
	snap := postUpdateRollbackTakeSnapshot(t)

	res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
	postUpdateRollbackRequireFailure(t, res,
		"the system-level Broker service started peers "+postUpdateLieReported+", not peers "+postUpdateLieVersion,
		"the system-level Broker service runs peers "+postUpdateOldVersion+" again.")

	postUpdateRollbackAssertDefinitions(t, snap)
	pid, ok := systemServiceMainPID(t)
	if !ok || pid == 0 || pid == snap.pid {
		t.Fatalf("the system Broker MainPID is %d after the rollback, want a new non-zero pid (was %d)", pid, snap.pid)
	}
	postUpdateRollbackAssertOldBinary(t)
	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, postUpdateOldVersion)
	postUpdateRollbackAssertNoAudit(t, "/var/log/peers/audit.log")
}

// TestREQUpdate035_WaitTimeoutRollsBack checks that a restarted Broker that does
// not report the new version within the wait fails the update and rolls back.
func TestREQUpdate035_WaitTimeoutRollsBack(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageOld(t)
		postUpdateRollbackStage(t, postUpdateWaitVersion,
			postUpdateSourceEdit{path: "internal/service/units.go", original: postUpdateSystemUnitHeader, replacement: postUpdateSystemUnitMarked},
			postUpdateSourceEdit{path: "internal/broker/run.go", original: postUpdateRunHead, replacement: postUpdateRunHeadSlow},
		)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	archive, checksums := postUpdateRollbackArtifacts(postUpdateWaitVersion)
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, postUpdateWaitVersion, archive, checksums))
	postUpdateRollbackInstall(t, postUpdateOldArtifact, postUpdateOldVersion)
	snap := postUpdateRollbackTakeSnapshot(t)

	env := append(selfUpdateAPIEnv(fake), "PEERS_TEST_UPDATE_WAIT="+postUpdateWaitBudget)
	res := syscontainer.RunAs(t, "root", env, "update", "--yes")
	postUpdateRollbackRequireFailure(t, res,
		"the system-level Broker service did not report peers "+postUpdateWaitVersion+" within "+postUpdateWaitSeconds,
		"the system-level Broker service runs peers "+postUpdateOldVersion+" again.")

	postUpdateRollbackAssertDefinitions(t, snap)
	pid, ok := systemServiceMainPID(t)
	if !ok || pid == 0 || pid == snap.pid {
		t.Fatalf("the system Broker MainPID is %d after the rollback, want a new non-zero pid (was %d)", pid, snap.pid)
	}
	postUpdateRollbackAssertOldBinary(t)
	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, postUpdateOldVersion)
	postUpdateRollbackAssertNoAudit(t, "/var/log/peers/audit.log")
}

// TestREQUpdate037_RollbackFailureReportsState checks that a rollback that
// cannot restore the binary reports both failures and the actual state once,
// without retrying.
func TestREQUpdate037_RollbackFailureReportsState(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageOld(t)
		postUpdateRollbackStage(t, postUpdateRollbackVersion,
			postUpdateSourceEdit{path: "internal/service/postupdate.go", original: postUpdateRewriteHead, replacement: postUpdateRewriteHeadDeletesLink},
		)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	archive, checksums := postUpdateRollbackArtifacts(postUpdateRollbackVersion)
	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, postUpdateRollbackVersion, archive, checksums))
	postUpdateRollbackInstall(t, postUpdateOldArtifact, postUpdateOldVersion)
	snap := postUpdateRollbackTakeSnapshot(t)

	started := time.Now()
	res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
	elapsed := time.Since(started)
	combined := postUpdateRollbackRequireFailure(t, res,
		"the post-update step failed",
		"the next release removed the rollback link and then failed: e2e",
		"Rollback failed:",
		fmt.Sprintf("The binary at %s is peers %s.", selfUpdateBinary, postUpdateRollbackVersion),
		"Every peers service of the system level that was running when the update started is running.",
	)
	if got := strings.Count(combined, "Rollback failed:"); got != 1 {
		t.Fatalf("the failure output contains %q %d times, want exactly 1; the rollback may have retried:\n%s", "Rollback failed:", got, combined)
	}
	if strings.Contains(combined, "Rolled back to peers") {
		t.Fatalf("the failure output claims a completed rollback:\n%s", combined)
	}
	if elapsed > 2*postUpdateRollbackTimeout {
		t.Fatalf("the failed update took %s, past the step limit plus its margin", elapsed)
	}

	if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+postUpdateRollbackVersion {
		t.Fatalf("the binary at %s reports %q, want the new release that could not be rolled back", selfUpdateBinary, got)
	}
	if got := postUpdateReadFile(t, postUpdateUnitPath); got != snap.unit {
		t.Fatalf("the step changed the service definition although it failed before rewriting it\nbefore:\n%s\nafter:\n%s", snap.unit, got)
	}
	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, postUpdateOldVersion)
	postUpdateRollbackAssertNoAudit(t, "/var/log/peers/audit.log")
}

// postUpdateRollbackTimeout bounds the failed update of
// TestREQUpdate037_RollbackFailureReportsState; a rollback that retried would
// run past it.
const postUpdateRollbackTimeout = 90 * time.Second

// TestREQUpdate039_SystemStagingFailuresChangeNothing checks that the three
// staging failures of a system-level update leave the binary, the unit and the
// Broker process as they were.
func TestREQUpdate039_SystemStagingFailuresChangeNothing(t *testing.T) {
	if !syscontainer.InContainer() {
		postUpdateStageOld(t)
		postUpdateStageStagingFailures(t)
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-update-038"))
		return
	}

	fake := harness.StartFakeGitHub(t, updateLoadRelease(t, postUpdateStagingVersion,
		postUpdateStagingGoodArchive, postUpdateStagingGoodChecksums))
	postUpdateRollbackInstall(t, postUpdateOldArtifact, postUpdateOldVersion)
	snap := postUpdateRollbackTakeSnapshot(t)
	beforeHash := updateFileHash(t, selfUpdateBinary)

	cases := []struct {
		name      string
		archive   string
		checksums string
		reason    string
	}{
		{"checksum mismatch", postUpdateStagingGoodArchive, postUpdateStagingMismatchChecksums, "checksum mismatch"},
		{"corrupt package", postUpdateStagingCorruptArchive, postUpdateStagingCorruptChecksums, "release archive"},
		{"wrong version", postUpdateStagingWrongArchive, postUpdateStagingWrongChecksums, "downloaded binary reported"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake.SetRelease(updateLoadRelease(t, postUpdateStagingVersion, tc.archive, tc.checksums))
			res := syscontainer.RunAs(t, "root", selfUpdateAPIEnv(fake), "update", "--yes")
			postUpdateRollbackRequireFailure(t, res, tc.reason)

			if got := updateFileHash(t, selfUpdateBinary); got != beforeHash {
				t.Fatalf("the binary at %s changed after %s", selfUpdateBinary, tc.name)
			}
			postUpdateRollbackAssertDefinitions(t, snap)
			if pid, ok := systemServiceMainPID(t); !ok || pid != snap.pid {
				t.Fatalf("the system Broker MainPID changed from %d to %d after %s", snap.pid, pid, tc.name)
			}
			postUpdateRollbackAssertOldBinary(t)
			selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, postUpdateOldVersion)
		})
	}
	postUpdateRollbackAssertNoAudit(t, "/var/log/peers/audit.log")
}

// postUpdateStageStagingFailures builds and stages the good release and the
// three staged failures of a system-level update.
func postUpdateStageStagingFailures(t *testing.T) {
	t.Helper()

	asset := harness.ReleaseAssetName(postUpdateStagingVersion, "linux", runtime.GOARCH)
	good := harness.BuildBinaryVersion(t, postUpdateStagingVersion, "linux", runtime.GOARCH)
	goodArchive := harness.ReleaseTarGz(t, good)
	syscontainer.StageReleaseArtifact(t, postUpdateStagingGoodArchive, goodArchive, 0o644)
	syscontainer.StageReleaseArtifact(t, postUpdateStagingGoodChecksums, harness.ChecksumLine(asset, goodArchive), 0o644)
	syscontainer.StageReleaseArtifact(t, postUpdateStagingMismatchChecksums,
		[]byte(strings.Repeat("0", 64)+"  "+asset+"\n"), 0o644)

	corrupt := []byte("this package is not a gzip stream\n")
	syscontainer.StageReleaseArtifact(t, postUpdateStagingCorruptArchive, corrupt, 0o644)
	syscontainer.StageReleaseArtifact(t, postUpdateStagingCorruptChecksums, harness.ChecksumLine(asset, corrupt), 0o644)

	wrong := harness.BuildBinaryVersion(t, postUpdateLieReported, "linux", runtime.GOARCH)
	wrongArchive := harness.ReleaseTarGz(t, wrong)
	syscontainer.StageReleaseArtifact(t, postUpdateStagingWrongArchive, wrongArchive, 0o644)
	syscontainer.StageReleaseArtifact(t, postUpdateStagingWrongChecksums, harness.ChecksumLine(asset, wrongArchive), 0o644)
}

func postUpdateSystemJournal(t *testing.T) string {
	t.Helper()
	res := runWithEnv(t, "root", nil, "journalctl", "-u", "peers.service", "-n", "60", "--no-pager")
	return res.Stdout + res.Stderr
}
