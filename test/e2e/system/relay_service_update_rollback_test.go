//go:build e2e

package e2e

import (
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

// The releases the relay rollback scenarios build: old is what the level runs,
// new is what the fake GitHub API offers, and other is a binary that lies about
// its version.
const (
	relayUpdateOldVersion   = "0.7.0"
	relayUpdateNewVersion   = "0.7.1"
	relayUpdateOtherVersion = "0.9.9"
	relayUpdateOldArtifact  = "relay-update-old-" + relayUpdateOldVersion

	relayUpdateUserRelayListen = "127.0.0.1:17445"

	relayUpdateFailStepReason = "the post-update step failed after rewriting the definitions: e2e"

	// relayUpdateShortWait shortens the update's wait so a service that never
	// reports costs seconds rather than the product's 60.
	relayUpdateShortWait        = "10s"
	relayUpdateShortWaitSeconds = "10 seconds"

	// relayUpdateSlowStatusDelay keeps the next relay from writing its status
	// record past the shortened wait.
	relayUpdateSlowStatusDelay = 30 * time.Second
)

// Artifact names are unique per content so parallel tests stage them harmlessly.
const (
	relayUpdateFailStepArtifact  = "relay-update-fail-step-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateFailStepChecksums = "relay-update-fail-step-checksums-" + relayUpdateNewVersion + ".txt"

	relayUpdateTimeoutArtifact  = "relay-update-timeout-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateTimeoutChecksums = "relay-update-timeout-checksums-" + relayUpdateNewVersion + ".txt"

	relayUpdateUnloadedArtifact  = "relay-update-unloaded-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateUnloadedChecksums = "relay-update-unloaded-checksums-" + relayUpdateNewVersion + ".txt"

	relayUpdateRelayExitArtifact  = "relay-update-relay-exit-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateRelayExitChecksums = "relay-update-relay-exit-checksums-" + relayUpdateNewVersion + ".txt"

	relayUpdateRelayVersionArtifact  = "relay-update-relay-version-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateRelayVersionChecksums = "relay-update-relay-version-checksums-" + relayUpdateNewVersion + ".txt"

	relayUpdateSlowArtifact  = "relay-update-slow-status-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateSlowChecksums = "relay-update-slow-status-checksums-" + relayUpdateNewVersion + ".txt"

	relayUpdateLinkDeletedArtifact  = "relay-update-link-deleted-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateLinkDeletedChecksums = "relay-update-link-deleted-checksums-" + relayUpdateNewVersion + ".txt"

	relayUpdateBrokerExitArtifact  = "relay-update-broker-exit-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateBrokerExitChecksums = "relay-update-broker-exit-checksums-" + relayUpdateNewVersion + ".txt"

	relayUpdateStagingGoodArtifact      = "relay-update-staging-good-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateStagingGoodChecksums     = "relay-update-staging-good-checksums-" + relayUpdateNewVersion + ".txt"
	relayUpdateStagingMismatchChecksums = "relay-update-staging-mismatch-checksums-" + relayUpdateNewVersion + ".txt"
	relayUpdateStagingCorruptArtifact   = "relay-update-staging-corrupt-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateStagingCorruptChecksums  = "relay-update-staging-corrupt-checksums-" + relayUpdateNewVersion + ".txt"
	relayUpdateStagingWrongArtifact     = "relay-update-staging-wrong-" + relayUpdateNewVersion + ".tar.gz"
	relayUpdateStagingWrongChecksums    = "relay-update-staging-wrong-checksums-" + relayUpdateNewVersion + ".txt"
)

// relayUpdateRewriteTail is the end of service.RewriteDefinitions on Linux: the
// daemon-reload and the successful return. Failure releases replace it.
const relayUpdateRewriteTail = "\tif opts.GOOS == \"linux\" {\n" +
	"\t\tvar res Result\n" +
	"\t\tif err := runSystemctlCommand(opts, &res, \"daemon-reload\"); err != nil {\n" +
	"\t\t\treturn rollBackRewrite(opts, rewritten, err)\n" +
	"\t\t}\n" +
	"\t}\n"

// TestRelayUpdate011FailedPostUpdate checks that a next release whose
// post-update step rewrites both definitions and then fails restores the binary
// and the definitions and leaves both services on the old version.
func TestRelayUpdate011FailedPostUpdate(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		next := postUpdateBuildEdits(t, relayUpdateNewVersion,
			relayUpdatePostUpdateFailEdits()...)
		postUpdateStageNext(t, relayUpdateNewVersion, relayUpdateFailStepArtifact,
			relayUpdateFailStepChecksums, next)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	fake := relayUpdateFake(t, relayUpdateFailStepArtifact, relayUpdateFailStepChecksums)
	relayUpdateInstallSystem(t, fake)
	snap := relayUpdateSnapshotFor(t, "root", selfUpdateBinary)

	res := relayUpdateRunSystem(t, fake, relayUpdateShortWait)
	relayUpdateAssertFailure(t, res,
		relayUpdateFailStepReason,
		relayUpdateRollbackLine("system"))

	relayUpdateAssertRolledBack(t, "root", selfUpdateBinary, snap, false)
}

// TestRelayUpdate011PostUpdateTimeout checks that a post-update step that runs
// past its 30-second limit is killed and the update rolled back.
func TestRelayUpdate011PostUpdateTimeout(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		next := postUpdateBuildEdits(t, relayUpdateNewVersion,
			relayUpdatePostUpdateTimeoutEdits()...)
		postUpdateStageNext(t, relayUpdateNewVersion, relayUpdateTimeoutArtifact,
			relayUpdateTimeoutChecksums, next)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	fake := relayUpdateFake(t, relayUpdateTimeoutArtifact, relayUpdateTimeoutChecksums)
	relayUpdateInstallSystem(t, fake)
	snap := relayUpdateSnapshotFor(t, "root", selfUpdateBinary)

	res := relayUpdateRunSystem(t, fake, relayUpdateShortWait)
	relayUpdateAssertFailure(t, res,
		"the post-update step did not finish within 30 seconds",
		relayUpdateRollbackLine("system"))

	relayUpdateAssertRolledBack(t, "root", selfUpdateBinary, snap, false)
}

// TestRelayUpdate011DefinitionNotLoaded checks that a post-update step that
// rewrites the definitions without reloading them fails the loaded check and is
// rolled back.
func TestRelayUpdate011DefinitionNotLoaded(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		next := postUpdateBuildEdits(t, relayUpdateNewVersion,
			relayUpdateDefinitionNotLoadedEdits()...)
		postUpdateStageNext(t, relayUpdateNewVersion, relayUpdateUnloadedArtifact,
			relayUpdateUnloadedChecksums, next)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	fake := relayUpdateFake(t, relayUpdateUnloadedArtifact, relayUpdateUnloadedChecksums)
	relayUpdateInstallSystem(t, fake)
	snap := relayUpdateSnapshotFor(t, "root", selfUpdateBinary)

	res := relayUpdateRunSystem(t, fake, relayUpdateShortWait)
	relayUpdateAssertFailure(t, res,
		"the service manager did not load the rewritten definition",
		relayUpdateRollbackLine("system"))

	relayUpdateAssertRolledBack(t, "root", selfUpdateBinary, snap, false)
}

// TestRelayUpdate011RelayDoesNotStart checks that a relay that exits at startup
// after the update restarts fails the update and brings both services back on
// the old version.
func TestRelayUpdate011RelayDoesNotStart(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		next := postUpdateBuildEdits(t, relayUpdateNewVersion,
			relayUpdateRelayExitEdits()...)
		postUpdateStageNext(t, relayUpdateNewVersion, relayUpdateRelayExitArtifact,
			relayUpdateRelayExitChecksums, next)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	fake := relayUpdateFake(t, relayUpdateRelayExitArtifact, relayUpdateRelayExitChecksums)
	relayUpdateInstallSystem(t, fake)
	snap := relayUpdateSnapshotFor(t, "root", selfUpdateBinary)

	res := relayUpdateRunSystem(t, fake, relayUpdateShortWait)
	relayUpdateAssertFailure(t, res,
		"the system-level relay service is not running after its restart",
		relayUpdateRollbackLine("system", "Broker", "relay"))

	relayUpdateAssertRolledBack(t, "root", selfUpdateBinary, snap, true)
}

// TestRelayUpdate011RelayOnAnotherVersion checks that a relay that reports a
// different version than the release names fails the update and is rolled back.
func TestRelayUpdate011RelayOnAnotherVersion(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		next := postUpdateBuildEdits(t, relayUpdateNewVersion,
			relayUpdateRelayVersionEdits()...)
		postUpdateStageNext(t, relayUpdateNewVersion, relayUpdateRelayVersionArtifact,
			relayUpdateRelayVersionChecksums, next)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	fake := relayUpdateFake(t, relayUpdateRelayVersionArtifact, relayUpdateRelayVersionChecksums)
	relayUpdateInstallSystem(t, fake)
	snap := relayUpdateSnapshotFor(t, "root", selfUpdateBinary)

	res := relayUpdateRunSystem(t, fake, relayUpdateShortWait)
	relayUpdateAssertFailure(t, res,
		"the system-level relay service started peers "+relayUpdateOtherVersion+
			", not peers "+relayUpdateNewVersion,
		relayUpdateRollbackLine("system", "Broker", "relay"))

	relayUpdateAssertRolledBack(t, "root", selfUpdateBinary, snap, true)
}

// TestRelayUpdate035WaitTimeout checks that a service that does not report the
// new version within the shortened wait fails the update, rolled back, at both
// levels.
func TestRelayUpdate035WaitTimeout(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		next := postUpdateBuildEdits(t, relayUpdateNewVersion,
			relayUpdateSlowStatusEdits()...)
		postUpdateStageNext(t, relayUpdateNewVersion, relayUpdateSlowArtifact,
			relayUpdateSlowChecksums, next)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	t.Run("REQ-update-035 at the user level", func(t *testing.T) {
		fake := relayUpdateFake(t, relayUpdateSlowArtifact, relayUpdateSlowChecksums)
		target, _ := relayUpdateInstallUser(t, "peer", fake)
		snap := relayUpdateSnapshotFor(t, "peer", target)

		res := relayUpdateRunUser(t, "peer", target, fake, relayUpdateShortWait)
		relayUpdateAssertFailure(t, res,
			"the user-level relay service did not report peers "+relayUpdateNewVersion+
				" within "+relayUpdateShortWaitSeconds,
			relayUpdateRollbackLine("user", "Broker", "relay"))

		relayUpdateAssertRolledBack(t, "peer", target, snap, true)
	})

	t.Run("REQ-update-035 at the system level", func(t *testing.T) {
		fake := relayUpdateFake(t, relayUpdateSlowArtifact, relayUpdateSlowChecksums)
		relayUpdateInstallSystem(t, fake)
		snap := relayUpdateSnapshotFor(t, "root", selfUpdateBinary)

		res := relayUpdateRunSystem(t, fake, relayUpdateShortWait)
		relayUpdateAssertFailure(t, res,
			"the system-level relay service did not report peers "+relayUpdateNewVersion+
				" within "+relayUpdateShortWaitSeconds,
			relayUpdateRollbackLine("system", "Broker", "relay"))

		relayUpdateAssertRolledBack(t, "root", selfUpdateBinary, snap, true)
	})
}

// TestRelayUpdate036RunningServicesBackOnOldVersion checks that every service
// running when the update started runs the old version after a later failure,
// including one whose restart on the new version succeeded.
func TestRelayUpdate036RunningServicesBackOnOldVersion(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		relayExit := postUpdateBuildEdits(t, relayUpdateNewVersion,
			relayUpdateRelayExitEdits()...)
		postUpdateStageNext(t, relayUpdateNewVersion, relayUpdateRelayExitArtifact,
			relayUpdateRelayExitChecksums, relayExit)
		failStep := postUpdateBuildEdits(t, relayUpdateNewVersion,
			relayUpdatePostUpdateFailEdits()...)
		postUpdateStageNext(t, relayUpdateNewVersion, relayUpdateFailStepArtifact,
			relayUpdateFailStepChecksums, failStep)
		brokerExit := postUpdateBuildEdits(t, relayUpdateNewVersion,
			relayUpdateBrokerExitEdits()...)
		postUpdateStageNext(t, relayUpdateNewVersion, relayUpdateBrokerExitArtifact,
			relayUpdateBrokerExitChecksums, brokerExit)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	t.Run("REQ-update-036 the relay fails after its restart at the user level", func(t *testing.T) {
		fake := relayUpdateFake(t, relayUpdateRelayExitArtifact, relayUpdateRelayExitChecksums)
		target, _ := relayUpdateInstallUser(t, "peer", fake)
		snap := relayUpdateSnapshotFor(t, "peer", target)

		res := relayUpdateRunUser(t, "peer", target, fake, relayUpdateShortWait)
		relayUpdateAssertFailure(t, res,
			"the user-level relay service is not running after its restart",
			relayUpdateRollbackLine("user", "Broker", "relay"))

		relayUpdateAssertRolledBack(t, "peer", target, snap, true)
	})

	t.Run("REQ-update-036 the relay fails after its restart at the system level", func(t *testing.T) {
		fake := relayUpdateFake(t, relayUpdateRelayExitArtifact, relayUpdateRelayExitChecksums)
		relayUpdateInstallSystem(t, fake)
		snap := relayUpdateSnapshotFor(t, "root", selfUpdateBinary)

		res := relayUpdateRunSystem(t, fake, relayUpdateShortWait)
		relayUpdateAssertFailure(t, res,
			"the system-level relay service is not running after its restart",
			relayUpdateRollbackLine("system", "Broker", "relay"))

		relayUpdateAssertRolledBack(t, "root", selfUpdateBinary, snap, true)
	})

	t.Run("REQ-update-036 a post-update failure before any restart", func(t *testing.T) {
		fake := relayUpdateFake(t, relayUpdateFailStepArtifact, relayUpdateFailStepChecksums)
		relayUpdateInstallSystem(t, fake)
		snap := relayUpdateSnapshotFor(t, "root", selfUpdateBinary)

		res := relayUpdateRunSystem(t, fake, relayUpdateShortWait)
		relayUpdateAssertFailure(t, res,
			relayUpdateFailStepReason,
			relayUpdateRollbackLine("system"))

		relayUpdateAssertRolledBack(t, "root", selfUpdateBinary, snap, false)
	})

	t.Run("REQ-update-036 the relay stays stopped when the Broker fails", func(t *testing.T) {
		fake := relayUpdateFake(t, relayUpdateBrokerExitArtifact, relayUpdateBrokerExitChecksums)
		relayUpdateInstallSystem(t, fake)
		mustRun(t, "root", nil, selfUpdateBinary, "service", "stop", "--relay")
		if pid, running := relayMainPID(t, "root"); running {
			t.Fatalf("the relay runs with pid %d after service stop --relay", pid)
		}
		snap := relayUpdateSnapshotFor(t, "root", selfUpdateBinary)

		res := relayUpdateRunSystem(t, fake, relayUpdateShortWait)
		relayUpdateAssertFailure(t, res,
			"the system-level Broker service is not running after its restart",
			relayUpdateRollbackLine("system", "Broker"))

		relayUpdateAssertUnchangedUnits(t, "root", snap)
		if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+relayUpdateOldVersion {
			t.Errorf("the binary reports %q after the rollback, want %q", got, "peers "+relayUpdateOldVersion)
		}
		selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, relayUpdateOldVersion)
		if pid, running := relayMainPID(t, "root"); running {
			t.Errorf("the relay runs with pid %d after the failed update, want it stopped", pid)
		}
		if state := selfUpdateUnitState(t, "root", nil, relayUnitName); state == "active" {
			t.Errorf("%s is active after the failed update, want the stopped relay untouched", relayUnitName)
		}
	})
}

// TestRelayUpdate037RollbackFailureReportsState checks that a rollback whose
// first step fails reports both failures and the actual state, prints no
// success line and does not retry.
func TestRelayUpdate037RollbackFailureReportsState(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		next := postUpdateBuildEdits(t, relayUpdateNewVersion,
			relayUpdateLinkDeletedEdits()...)
		postUpdateStageNext(t, relayUpdateNewVersion, relayUpdateLinkDeletedArtifact,
			relayUpdateLinkDeletedChecksums, next)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	fake := relayUpdateFake(t, relayUpdateLinkDeletedArtifact, relayUpdateLinkDeletedChecksums)
	relayUpdateInstallSystem(t, fake)
	// The faulty relay exits after a second; a long RestartSec keeps systemd
	// from restarting it before the rollback reports the state, so "Not running"
	// is a stable observation rather than a race with the restart loop.
	relayUpdateWriteUnitDropIn(t, "root", relayFilesFor(t, "root").Unit, "e2e-norestart.conf",
		"[Service]\nRestartSec=1h\n")

	res := relayUpdateRunSystem(t, fake, relayUpdateShortWait)
	out := relayUpdateAssertFailure(t, res,
		"the system-level relay service is not running after its restart",
		"Rollback failed: restoring "+selfUpdateBinary+" from ",
		"The binary at "+selfUpdateBinary+" is peers "+relayUpdateNewVersion+".",
	)
	relayUpdateRequireLine(t, out, "Not running: the system-level relay service.")
	if got := strings.Count(out, "Rollback failed:"); got != 1 {
		t.Errorf("the output reports a failed rollback %d times, want once (no retry):\n%s", got, out)
	}
	if got := updateBinaryVersion(t, selfUpdateBinary); got != "peers "+relayUpdateNewVersion {
		t.Errorf("the binary reports %q after the failed rollback, want the un-restored %q",
			got, "peers "+relayUpdateNewVersion)
	}
}

// TestRelayUpdate039StagingFailuresChangeNothing checks that each staging
// failure leaves the binary and the running services of the level unchanged, at
// both levels.
func TestRelayUpdate039StagingFailuresChangeNothing(t *testing.T) {
	if !syscontainer.InContainer() {
		relayUpdateStageOld(t)
		relayUpdateStageStagingFailures(t)
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	t.Run("REQ-update-039 at the user level", func(t *testing.T) {
		setup := relayUpdateFake(t, relayUpdateStagingGoodArtifact, relayUpdateStagingGoodChecksums)
		target, _ := relayUpdateInstallUser(t, "peer", setup)
		for _, tc := range relayUpdateStagingCases() {
			t.Run(tc.name, func(t *testing.T) {
				fake := relayUpdateFake(t, tc.archive, tc.checksums)
				snap := relayUpdateSnapshotFor(t, "peer", target)
				res := relayUpdateRunUser(t, "peer", target, fake, relayUpdateShortWait)
				relayUpdateAssertFailure(t, res, "peers update: ")
				relayUpdateAssertUnchanged(t, "peer", target, snap)
			})
		}
	})

	t.Run("REQ-update-039 at the system level", func(t *testing.T) {
		setup := relayUpdateFake(t, relayUpdateStagingGoodArtifact, relayUpdateStagingGoodChecksums)
		relayUpdateInstallSystem(t, setup)
		for _, tc := range relayUpdateStagingCases() {
			t.Run(tc.name, func(t *testing.T) {
				fake := relayUpdateFake(t, tc.archive, tc.checksums)
				snap := relayUpdateSnapshotFor(t, "root", selfUpdateBinary)
				res := relayUpdateRunSystem(t, fake, relayUpdateShortWait)
				relayUpdateAssertFailure(t, res, "peers update: ")
				relayUpdateAssertUnchanged(t, "root", selfUpdateBinary, snap)
			})
		}
	})
}

// relayUpdatePostUpdateFailEdits builds a next release whose relay definitions
// change and whose post-update step fails after rewriting them.
func relayUpdatePostUpdateFailEdits() []postUpdateSourceEdit {
	return []postUpdateSourceEdit{
		relayDefinitionMarkerEdit(),
		{
			path:     "internal/service/postupdate.go",
			original: relayUpdateRewriteTail + "\treturn nil\n}",
			replacement: relayUpdateRewriteTail +
				"\treturn fmt.Errorf(\"" + relayUpdateFailStepReason + "\")\n}",
		},
	}
}

// relayUpdatePostUpdateTimeoutEdits builds a next release whose post-update step
// sleeps past the step's 30-second limit.
func relayUpdatePostUpdateTimeoutEdits() []postUpdateSourceEdit {
	return []postUpdateSourceEdit{
		relayDefinitionMarkerEdit(),
		{
			// The post-update file does not import time, and the overlaid copy
			// is not formatted, so the edit adds the import it uses.
			path:        "internal/service/postupdate.go",
			original:    "\t\"strings\"\n)",
			replacement: "\t\"strings\"\n\t\"time\"\n)",
		},
		{
			path:     "internal/service/postupdate.go",
			original: relayUpdateRewriteTail + "\treturn nil\n}",
			replacement: relayUpdateRewriteTail +
				"\ttime.Sleep(35 * time.Second)\n\treturn nil\n}",
		},
	}
}

// relayUpdateDefinitionNotLoadedEdits builds a next release whose post-update
// step rewrites the definitions without running daemon-reload.
func relayUpdateDefinitionNotLoadedEdits() []postUpdateSourceEdit {
	return []postUpdateSourceEdit{
		relayDefinitionMarkerEdit(),
		{
			path:        "internal/service/postupdate.go",
			original:    relayUpdateRewriteTail + "\treturn nil\n}",
			replacement: "\treturn nil\n}",
		},
	}
}

// relayUpdateRelayExitEdits builds a next release whose relay lives just long
// enough to be seen running, then exits, so the restart failure is the observed
// "not running after its restart" rather than the wait running out.
func relayUpdateRelayExitEdits() []postUpdateSourceEdit {
	return []postUpdateSourceEdit{
		relayDefinitionMarkerEdit(),
		{
			path:        "internal/relay/run.go",
			original:    "\t\"strings\"\n\n\t\"github.com/wangzw/peers/internal/relay/relayusers\"",
			replacement: "\t\"strings\"\n\t\"time\"\n\n\t\"github.com/wangzw/peers/internal/relay/relayusers\"",
		},
		{
			path:        "internal/relay/run.go",
			original:    "func Run(ctx context.Context, opts Options) error {\n",
			replacement: "func Run(ctx context.Context, opts Options) error {\n\ttime.Sleep(time.Second)\n\tos.Exit(1)\n",
		},
	}
}

// relayUpdateRelayVersionEdits builds a next release whose relay reports
// another version in its status record.
func relayUpdateRelayVersionEdits() []postUpdateSourceEdit {
	return []postUpdateSourceEdit{
		relayDefinitionMarkerEdit(),
		{
			path:        "internal/relay/run.go",
			original:    "func Run(ctx context.Context, opts Options) error {\n",
			replacement: "func Run(ctx context.Context, opts Options) error {\n\topts.Version = \"" + relayUpdateOtherVersion + "\"\n",
		},
	}
}

// relayUpdateSlowStatusEdits builds a next release whose relay delays writing
// its status record past the shortened wait.
func relayUpdateSlowStatusEdits() []postUpdateSourceEdit {
	return []postUpdateSourceEdit{
		relayDefinitionMarkerEdit(),
		{
			path:        "internal/relay/run.go",
			original:    "import (\n\t\"context\"\n",
			replacement: "import (\n\t\"context\"\n\t\"time\"\n",
		},
		{
			path:     "internal/relay/run.go",
			original: "func Run(ctx context.Context, opts Options) error {\n",
			replacement: fmt.Sprintf("func Run(ctx context.Context, opts Options) error {\n"+
				"\tselect {\n"+
				"\tcase <-ctx.Done():\n"+
				"\t\treturn ctx.Err()\n"+
				"\tcase <-time.After(%d * time.Second):\n"+
				"\t}\n", int(relayUpdateSlowStatusDelay/time.Second)),
		},
	}
}

// relayUpdateLinkDeletedEdits builds a next release whose post-update step
// deletes the rollback link and whose relay fails at startup, so the rollback's
// first step and the relay both fail.
func relayUpdateLinkDeletedEdits() []postUpdateSourceEdit {
	return []postUpdateSourceEdit{
		relayDefinitionMarkerEdit(),
		{
			path:     "internal/service/postupdate.go",
			original: relayUpdateRewriteTail + "\treturn nil\n}",
			replacement: relayUpdateRewriteTail +
				"\tlinks, err := filepath.Glob(filepath.Join(filepath.Dir(opts.Exe), \".peers-rollback-*\"))\n" +
				"\tif err == nil {\n" +
				"\t\tfor _, link := range links {\n" +
				"\t\t\t_ = os.Remove(link)\n" +
				"\t\t}\n" +
				"\t}\n" +
				"\treturn nil\n}",
		},
		{
			path:        "internal/relay/run.go",
			original:    "\t\"strings\"\n\n\t\"github.com/wangzw/peers/internal/relay/relayusers\"",
			replacement: "\t\"strings\"\n\t\"time\"\n\n\t\"github.com/wangzw/peers/internal/relay/relayusers\"",
		},
		{
			path:        "internal/relay/run.go",
			original:    "func Run(ctx context.Context, opts Options) error {\n",
			replacement: "func Run(ctx context.Context, opts Options) error {\n\ttime.Sleep(time.Second)\n\tos.Exit(1)\n",
		},
	}
}

// relayUpdateBrokerExitEdits builds a next release whose Broker lives just long
// enough to be seen running, then exits.
func relayUpdateBrokerExitEdits() []postUpdateSourceEdit {
	return []postUpdateSourceEdit{
		relayDefinitionMarkerEdit(),
		{
			path:        "cmd/peers/broker_cmd.go",
			original:    "import (\n\t\"github.com/spf13/cobra\"\n)",
			replacement: "import (\n\t\"os\"\n\t\"time\"\n\n\t\"github.com/spf13/cobra\"\n)",
		},
		{
			path:        "cmd/peers/broker_cmd.go",
			original:    "\t\tRunE: func(cmd *cobra.Command, _ []string) error {\n",
			replacement: "\t\tRunE: func(cmd *cobra.Command, _ []string) error {\n\t\t\ttime.Sleep(time.Second)\n\t\t\tos.Exit(1)\n",
		},
	}
}

func relayUpdateStageOld(t *testing.T) {
	t.Helper()

	old := harness.BuildBinaryVersion(t, relayUpdateOldVersion, "linux", runtime.GOARCH, "peers_testenv")
	syscontainer.StageReleaseArtifact(t, relayUpdateOldArtifact, updateReadFile(t, old), 0o755)
}

func relayUpdateStageStagingFailures(t *testing.T) {
	t.Helper()

	assetName := harness.ReleaseAssetName(relayUpdateNewVersion, "linux", runtime.GOARCH)
	good := harness.BuildBinaryVersion(t, relayUpdateNewVersion, "linux", runtime.GOARCH)
	archive := harness.ReleaseTarGz(t, good)
	syscontainer.StageReleaseArtifact(t, relayUpdateStagingGoodArtifact, archive, 0o644)
	syscontainer.StageReleaseArtifact(t, relayUpdateStagingGoodChecksums,
		harness.ChecksumLine(assetName, archive), 0o644)
	syscontainer.StageReleaseArtifact(t, relayUpdateStagingMismatchChecksums,
		[]byte(strings.Repeat("0", 64)+"  "+assetName+"\n"), 0o644)

	corrupt := []byte("this package is not a gzip stream\n")
	syscontainer.StageReleaseArtifact(t, relayUpdateStagingCorruptArtifact, corrupt, 0o644)
	syscontainer.StageReleaseArtifact(t, relayUpdateStagingCorruptChecksums,
		harness.ChecksumLine(assetName, corrupt), 0o644)

	wrong := harness.BuildBinaryVersion(t, relayUpdateOtherVersion, "linux", runtime.GOARCH)
	wrongArchive := harness.ReleaseTarGz(t, wrong)
	syscontainer.StageReleaseArtifact(t, relayUpdateStagingWrongArtifact, wrongArchive, 0o644)
	syscontainer.StageReleaseArtifact(t, relayUpdateStagingWrongChecksums,
		harness.ChecksumLine(assetName, wrongArchive), 0o644)
}

// relayUpdateStagingCase names one staging failure's staged assets.
type relayUpdateStagingCase struct {
	name      string
	archive   string
	checksums string
}

func relayUpdateStagingCases() []relayUpdateStagingCase {
	return []relayUpdateStagingCase{
		{"checksum mismatch", relayUpdateStagingGoodArtifact, relayUpdateStagingMismatchChecksums},
		{"corrupt archive", relayUpdateStagingCorruptArtifact, relayUpdateStagingCorruptChecksums},
		{"wrong version", relayUpdateStagingWrongArtifact, relayUpdateStagingWrongChecksums},
	}
}

func relayUpdateFake(t *testing.T, archive, checksums string) *harness.FakeGitHub {
	t.Helper()

	return harness.StartFakeGitHub(t, harness.Release{
		Version:     relayUpdateNewVersion,
		ArchiveName: harness.ReleaseAssetName(relayUpdateNewVersion, "linux", runtime.GOARCH),
		Archive:     updateReadStaged(t, archive),
		Checksums:   updateReadStaged(t, checksums),
	})
}

// relayUpdateInstallSystem installs the old release as the system installation
// with the Broker and relay services running, and returns the pinned relay
// fingerprint.
func relayUpdateInstallSystem(t *testing.T, fake *harness.FakeGitHub) string {
	t.Helper()

	// Replace the binary only once no service runs it: a subtest leaves the
	// services it installed running the old binary, and writing over a running
	// executable fails with ETXTBSY.
	if _, err := os.Stat(selfUpdateBinary); err == nil {
		_ = runWithEnv(t, "root", nil, selfUpdateBinary, "service", "stop", "--relay")
		_ = runWithEnv(t, "root", nil, selfUpdateBinary, "service", "stop")
		_ = runWithEnv(t, "root", nil, selfUpdateBinary, "service", "remove", "--relay")
		_ = runWithEnv(t, "root", nil, selfUpdateBinary, "service", "remove")
	}

	syscontainer.CopyReleaseArtifact(t, relayUpdateOldArtifact, selfUpdateBinary, 0o755)

	certFile, keyFile, fingerprint := writeRelayCertificate(t, "root", "/etc/peers/tls")
	setRelayConfig(t, "root", map[string]string{
		"relay.tls_cert_file":   certFile,
		"relay.tls_key_file":    keyFile,
		"update.check_interval": "1h",
	})
	setRelayUnitEnv(t, "root",
		"PEERS_TEST_UPDATE_API="+fake.URL(),
		"PEERS_TEST_UPDATE_INITIAL_DELAY=3s")

	mustRun(t, "root", nil, selfUpdateBinary, "service", "install")
	mustRun(t, "root", nil, selfUpdateBinary, "service", "install", "--relay")

	selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, relayUpdateOldVersion)
	waitRelayRunning(t, "root", relayUpdateOldVersion)
	return fingerprint
}

// relayUpdateInstallUser installs the old release as account's user
// installation with the Broker and relay services running, and returns the
// binary it installed.
func relayUpdateInstallUser(t *testing.T, account string, fake *harness.FakeGitHub) (string, []string) {
	t.Helper()

	target, userEnv := selfUpdateSetupUserServiceFrom(t, account, relayUpdateOldArtifact)
	home := accountHome(t, account)
	certFile, keyFile, _ := writeRelayCertificate(t, account, filepath.Join(home, ".peers", "tls"))
	setRelayConfig(t, account, map[string]string{
		"relay.tls_cert_file":   certFile,
		"relay.tls_key_file":    keyFile,
		"relay.listen":          relayUpdateUserRelayListen,
		"update.check_interval": "1h",
	})
	setRelayUnitEnv(t, account,
		"PEERS_TEST_UPDATE_API="+fake.URL(),
		"PEERS_TEST_UPDATE_INITIAL_DELAY=3s")

	mustRun(t, account, userEnv, target, "service", "install", "--relay")

	waitRelayRunning(t, account, relayUpdateOldVersion)
	return target, userEnv
}

func relayUpdateRunSystem(t *testing.T, fake *harness.FakeGitHub, wait string) syscontainer.Result {
	t.Helper()

	env := append(selfUpdateAPIEnv(fake), "PEERS_TEST_UPDATE_WAIT="+wait)
	return syscontainer.RunAs(t, "root", env, "update", "--yes")
}

func relayUpdateRunUser(t *testing.T, account, target string, fake *harness.FakeGitHub, wait string) syscontainer.Result {
	t.Helper()

	env := append(relayUserEnv(t, account),
		"PEERS_TEST_UPDATE_API="+fake.URL(),
		"PEERS_TEST_UPDATE_WAIT="+wait)
	return runWithEnv(t, account, env, target, "update", "--yes")
}

// relayUpdateSnapshot is the state a failed update must leave as it was.
type relayUpdateSnapshot struct {
	brokerUnit, relayUnit []byte
	brokerPID, relayPID   int
	binaryHash            string
}

func relayUpdateSnapshotFor(t *testing.T, account, binary string) relayUpdateSnapshot {
	t.Helper()

	files := relayFilesFor(t, account)
	brokerpid, _ := relayUpdateBrokerPID(t, account)
	relaypid, _ := relayMainPID(t, account)
	return relayUpdateSnapshot{
		brokerUnit: updateReadFile(t, brokerUnitPath(t, account)),
		relayUnit:  updateReadFile(t, files.Unit),
		brokerPID:  brokerpid,
		relayPID:   relaypid,
		binaryHash: updateFileHash(t, binary),
	}
}

func brokerUnitPath(t *testing.T, account string) string {
	t.Helper()

	return filepath.Join(filepath.Dir(relayFilesFor(t, account).Unit), "peers.service")
}

func relayUpdateBrokerPID(t *testing.T, account string) (int, bool) {
	t.Helper()

	if account == "root" {
		pid, ok := systemServiceMainPID(t)
		if !ok || pid <= 0 {
			return 0, false
		}
		return pid, true
	}
	res := runWithEnv(t, account, relayUserEnv(t, account),
		"systemctl", "--user", "show", "--property", "MainPID", "--value", "peers.service")
	if res.ExitCode != 0 {
		return 0, false
	}
	return relayUpdateParsePID(strings.TrimSpace(res.Stdout))
}

func relayUpdateParsePID(text string) (int, bool) {
	var pid int
	if _, err := fmt.Sscanf(text, "%d", &pid); err != nil || pid <= 0 {
		return 0, false
	}
	return pid, true
}

// relayUpdateWriteUnitDropIn writes content to a drop-in of the unit path at
// account's level and reloads the level's service manager.
func relayUpdateWriteUnitDropIn(t *testing.T, account, unit, name, content string) {
	t.Helper()

	dir := unit + ".d"
	uid, gid := accountIDs(t, account)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	if err := os.Chown(dir, uid, gid); err != nil {
		t.Fatalf("chown %s to %s: %v", dir, account, err)
	}
	writeOwnedFile(t, filepath.Join(dir, name), []byte(content), uid, gid, 0o644)
	relayUpdateDaemonReload(t, account)
}

// relayUpdateRequireLine checks that output carries want as a whole line.
func relayUpdateRequireLine(t *testing.T, output, want string) {
	t.Helper()

	for _, line := range strings.Split(output, "\n") {
		if line == want {
			return
		}
	}
	t.Errorf("the output has no whole line %q:\n%s", want, output)
}

// relayUpdateAssertFailure checks a failed update: exit code 1, no success
// line, and each of want present in the output.
func relayUpdateAssertFailure(t *testing.T, res syscontainer.Result, want ...string) string {
	t.Helper()

	combined := res.Stdout + res.Stderr
	if res.ExitCode != 1 {
		t.Fatalf("peers update exited %d, want 1\nstdout:\n%s\nstderr:\n%s",
			res.ExitCode, res.Stdout, res.Stderr)
	}
	if strings.Contains(combined, "Installed peers ") {
		t.Errorf("the failed update printed a success line:\n%s", combined)
	}
	for _, text := range want {
		if !strings.Contains(combined, text) {
			t.Errorf("the update output does not contain %q:\n%s", text, combined)
		}
	}
	return combined
}

// relayUpdateRollbackLine is design-update "Rollback" for a rollback whose
// restart set is kinds.
func relayUpdateRollbackLine(level string, kinds ...string) string {
	const restored = "Rolled back to peers " + relayUpdateOldVersion +
		": the binary and the service definitions were restored"
	if len(kinds) == 0 {
		return restored + "."
	}
	parts := make([]string, len(kinds))
	for i, kind := range kinds {
		parts[i] = "the " + level + "-level " + kind + " service"
	}
	verb := "runs"
	if len(kinds) > 1 {
		verb = "run"
	}
	return restored + "; " + strings.Join(parts, " and ") + " " + verb +
		" peers " + relayUpdateOldVersion + " again."
}

func relayUpdateAssertRolledBack(t *testing.T, account, binary string, snap relayUpdateSnapshot, restarted bool) {
	t.Helper()

	relayUpdateAssertUnchangedUnits(t, account, snap)
	if got := updateBinaryVersion(t, binary); got != "peers "+relayUpdateOldVersion {
		t.Errorf("the binary reports %q after the rollback, want %q", got, "peers "+relayUpdateOldVersion)
	}
	if account == "root" {
		selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, relayUpdateOldVersion)
	} else {
		selfUpdateWaitUserBrokerVersion(t, account, relayUpdateOldVersion)
	}
	waitRelayRunning(t, account, relayUpdateOldVersion)

	if restarted {
		return
	}
	if pid, ok := relayUpdateBrokerPID(t, account); !ok || pid != snap.brokerPID {
		t.Errorf("the Broker main process id is %d (found %v), want the unchanged %d; it restarted", pid, ok, snap.brokerPID)
	}
	if pid, ok := relayMainPID(t, account); !ok || pid != snap.relayPID {
		t.Errorf("the relay main process id is %d (found %v), want the unchanged %d; it restarted", pid, ok, snap.relayPID)
	}
}

func relayUpdateAssertUnchanged(t *testing.T, account, binary string, snap relayUpdateSnapshot) {
	t.Helper()

	relayUpdateAssertUnchangedUnits(t, account, snap)
	if got := updateFileHash(t, binary); got != snap.binaryHash {
		t.Errorf("the binary at %s changed during the failed update", binary)
	}
	if pid, ok := relayUpdateBrokerPID(t, account); !ok || pid != snap.brokerPID {
		t.Errorf("the Broker main process id is %d (found %v), want the unchanged %d", pid, ok, snap.brokerPID)
	}
	if pid, ok := relayMainPID(t, account); !ok || pid != snap.relayPID {
		t.Errorf("the relay main process id is %d (found %v), want the unchanged %d", pid, ok, snap.relayPID)
	}
	if account == "root" {
		selfUpdateWaitBrokerVersion(t, selfUpdateSystemSocket, relayUpdateOldVersion)
	} else {
		selfUpdateWaitUserBrokerVersion(t, account, relayUpdateOldVersion)
	}
	status, ok := readRelayStatus(t, account)
	if !ok {
		t.Fatalf("the relay status record is gone after the failed update")
	}
	if status.Version != relayUpdateOldVersion {
		t.Errorf("the relay reports version %q after the failed update, want %q", status.Version, relayUpdateOldVersion)
	}
}

func relayUpdateAssertUnchangedUnits(t *testing.T, account string, snap relayUpdateSnapshot) {
	t.Helper()

	files := relayFilesFor(t, account)
	if got := updateReadFile(t, files.Unit); string(got) != string(snap.relayUnit) {
		t.Errorf("the relay unit changed across the failed update\nbefore:\n%s\nafter:\n%s", snap.relayUnit, got)
	}
	if got := updateReadFile(t, brokerUnitPath(t, account)); string(got) != string(snap.brokerUnit) {
		t.Errorf("the Broker unit changed across the failed update\nbefore:\n%s\nafter:\n%s", snap.brokerUnit, got)
	}
	relayUpdateAssertUnitLoaded(t, account, files.Unit)
	relayUpdateAssertUnitLoaded(t, account, brokerUnitPath(t, account))
}

func relayUpdateAssertUnitLoaded(t *testing.T, account, unit string) {
	t.Helper()

	args := []string{"show", "--property", "NeedDaemonReload", "--value", filepath.Base(unit)}
	env := relayUserEnv(t, account)
	if account != "root" {
		args = append([]string{"--user"}, args...)
	}
	res := runWithEnv(t, account, env, "systemctl", args...)
	if res.ExitCode != 0 {
		t.Fatalf("systemctl show %s: exit %d\nstderr: %s", unit, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	if got := strings.TrimSpace(res.Stdout); got != "no" {
		t.Errorf("%s reports NeedDaemonReload %q after the update, want no", unit, got)
	}
}
