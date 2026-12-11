//go:build e2e_darwin

package darwinservice

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	// userUpdateWait shortens the update's wait for a restarted service to
	// report the new version; the wait-timeout release delays its status record
	// past it.
	userUpdateWait     = "15s"
	userUpdateWaitText = "15 seconds"

	// userUpdateSlowStatusDelay keeps the next release's relay from writing its
	// status record past the shortened wait.
	userUpdateSlowStatusDelay = 40 * time.Second

	// userUpdateOtherVersion is the version the next release's relay reports
	// instead of the release's.
	userUpdateOtherVersion = "0.9.9"
)

// TestREQUpdate011_UserPostUpdateTimeoutRollsBack checks REQ-update-011 at the
// user level on macOS: a post-update step that runs past its 30-second limit is
// killed and the update restores the binary and both LaunchAgents.
func TestREQUpdate011_UserPostUpdateTimeoutRollsBack(t *testing.T) {
	userBinary := copyUserUpdateBinary(t)
	snap := userRollbackSetup(t, userBinary)
	next := buildUserRollbackRelease(t, userPostUpdateTimeoutEdits()...)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	res := dsutil.RunWithinEnv(t, updateCommandBound, []string{updateAPIEnv(fake)}, userBinary, "update", "--yes")
	assertUserUpdateRolledBack(t, res, userBinary, snap,
		"the post-update step did not finish within 30 seconds", false)
}

// TestREQUpdate011_UserRelayDoesNotStartRollsBack checks REQ-update-011 at the
// user level on macOS: a relay that exits at startup after its restart fails the
// update, which brings both services back on the old version.
func TestREQUpdate011_UserRelayDoesNotStartRollsBack(t *testing.T) {
	userBinary := copyUserUpdateBinary(t)
	snap := userRollbackSetup(t, userBinary)
	next := buildUserRollbackRelease(t, userRelayExitEdit)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	res := dsutil.RunWithinEnv(t, updateCommandBound, []string{updateAPIEnv(fake)}, userBinary, "update", "--yes")
	assertUserUpdateRolledBack(t, res, userBinary, snap,
		"the user-level relay service is not running after its restart", true)
}

// TestREQUpdate011_UserRelayOnAnotherVersionRollsBack checks REQ-update-011 at
// the user level on macOS: a relay that reports a version other than the
// release's fails the update, which is rolled back.
func TestREQUpdate011_UserRelayOnAnotherVersionRollsBack(t *testing.T) {
	userBinary := copyUserUpdateBinary(t)
	snap := userRollbackSetup(t, userBinary)
	next := buildUserRollbackRelease(t, userRelayVersionEdit)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	res := dsutil.RunWithinEnv(t, updateCommandBound, []string{updateAPIEnv(fake)}, userBinary, "update", "--yes")
	assertUserUpdateRolledBack(t, res, userBinary, snap,
		"the user-level relay service started peers "+userUpdateOtherVersion+", not peers "+updateNewVersion, true)
}

// TestREQUpdate035_UserWaitTimeoutRollsBack checks REQ-update-035 at the user
// level on macOS: a relay that keeps reporting the old version when the
// shortened wait runs out fails the update, which states the wait and is rolled
// back.
func TestREQUpdate035_UserWaitTimeoutRollsBack(t *testing.T) {
	userBinary := copyUserUpdateBinary(t)
	snap := userRollbackSetup(t, userBinary)
	next := buildUserRollbackRelease(t, userRelaySlowStatusEdit)
	fake := harness.StartFakeGitHub(t, harness.NewRelease(t, updateNewVersion, "darwin", runtime.GOARCH, next))

	env := []string{updateAPIEnv(fake), "PEERS_TEST_UPDATE_WAIT=" + userUpdateWait}
	res := dsutil.RunWithinEnv(t, updateCommandBound, env, userBinary, "update", "--yes")
	assertUserUpdateRolledBack(t, res, userBinary, snap,
		"the user-level relay service did not report peers "+updateNewVersion+" within "+userUpdateWaitText, true)
}

// userUpdateSnapshot is the state a failed update must leave as it was.
type userUpdateSnapshot struct {
	brokerPlist, relayPlist string
	brokerPID, relayPID     int
}

// userRollbackSetup installs binary's Broker and relay services with the relay
// serving and returns the definitions and process ids before the update.
func userRollbackSetup(t *testing.T, binary string) userUpdateSnapshot {
	t.Helper()

	startUserUpdateServices(t, binary)
	domain := dsutil.UserDomain(t)
	return userUpdateSnapshot{
		brokerPlist: updateReadFile(t, userBrokerPlistPath()),
		relayPlist:  updateReadFile(t, relayAgentPlistPath()),
		brokerPID:   launchdPID(domain),
		relayPID:    relayPID(domain),
	}
}

// buildUserRollbackRelease builds the next release with the user LaunchAgent
// markers plus the behavior edits that make the update fail after replacement.
func buildUserRollbackRelease(t *testing.T, edits ...updateSourceEdit) string {
	t.Helper()

	all := make([]updateSourceEdit, 0, len(nextReleaseEdits)+len(edits))
	all = append(all, nextReleaseEdits...)
	all = append(all, edits...)
	return updateBuildOverlay(t, updateNewVersion, all...)
}

// userPostUpdateTimeoutEdits makes the next release's hidden post-update command
// rewrite the definitions and then sleep past the step's 30-second limit.
func userPostUpdateTimeoutEdits() []updateSourceEdit {
	return []updateSourceEdit{
		{
			path:        "cmd/peers/internal_cmd.go",
			original:    "import (\n\t\"context\"\n\t\"fmt\"\n\t\"os\"\n\t\"strings\"\n",
			replacement: "import (\n\t\"context\"\n\t\"fmt\"\n\t\"os\"\n\t\"strings\"\n\t\"time\"\n",
		},
		{
			path: "cmd/peers/internal_cmd.go",
			original: "\t\t\tRunE: func(cmd *cobra.Command, args []string) error {\n" +
				"\t\t\t\treturn commandResult(a.postUpdateCmd(cmd.Context(), args))\n" +
				"\t\t\t},\n",
			replacement: "\t\t\tRunE: func(cmd *cobra.Command, args []string) error {\n" +
				"\t\t\t\t_ = a.postUpdateCmd(cmd.Context(), args)\n" +
				"\t\t\t\ttime.Sleep(35 * time.Second)\n" +
				"\t\t\t\treturn nil\n" +
				"\t\t\t},\n",
		},
	}
}

// userRelayExitEdit makes the next release's relay live just long enough to be
// seen running, then exit, so the observed failure is the restart's.
var userRelayExitEdit = updateSourceEdit{
	path:        "internal/relay/run.go",
	original:    "func Run(ctx context.Context, opts Options) error {\n",
	replacement: "func Run(ctx context.Context, opts Options) error {\n\ttime.Sleep(time.Second)\n\tos.Exit(1)\n",
}

// userRelayVersionEdit makes the next release's relay report another version in
// its status record.
var userRelayVersionEdit = updateSourceEdit{
	path:        "internal/relay/run.go",
	original:    "func Run(ctx context.Context, opts Options) error {\n",
	replacement: "func Run(ctx context.Context, opts Options) error {\n\topts.Version = \"" + userUpdateOtherVersion + "\"\n",
}

// userRelaySlowStatusEdit delays the next release's relay before it writes its
// status record, so the shortened update wait runs out.
var userRelaySlowStatusEdit = updateSourceEdit{
	path:     "internal/relay/run.go",
	original: "func Run(ctx context.Context, opts Options) error {\n",
	replacement: "func Run(ctx context.Context, opts Options) error {\n" +
		"\tselect {\n" +
		"\tcase <-ctx.Done():\n" +
		"\t\treturn ctx.Err()\n" +
		fmt.Sprintf("\tcase <-time.After(%d * time.Second):\n", int(userUpdateSlowStatusDelay/time.Second)) +
		"\t}\n",
}

// userRollbackLine is the rollback line the update prints for a failure after
// restarting both services, or before any restart.
func userRollbackLine(restarted bool) string {
	const restored = "Rolled back to peers " + updateOldVersion + ": the binary and the service definitions were restored"
	if !restarted {
		return restored + "."
	}
	return restored + "; the user-level Broker service and the user-level relay service run peers " + updateOldVersion + " again."
}

// assertUserUpdateRolledBack checks a failed update: exit code 1, no success
// line, the reason and the rollback line in the output, and the binary, the
// LaunchAgents and the services back as they were.
func assertUserUpdateRolledBack(t *testing.T, res dsutil.Result, binary string, snap userUpdateSnapshot, reason string, restarted bool) {
	t.Helper()

	combined := res.Stdout + res.Stderr
	if res.ExitCode != 1 {
		t.Fatalf("peers update exited %d, want 1\nstdout:\n%s\nstderr:\n%s", res.ExitCode, res.Stdout, res.Stderr)
	}
	if strings.Contains(combined, "Installed peers ") {
		t.Errorf("the failed update printed a success line:\n%s", combined)
	}
	for _, want := range []string{reason, userRollbackLine(restarted)} {
		if !strings.Contains(combined, want) {
			t.Errorf("the update output does not contain %q:\n%s", want, combined)
		}
	}
	if got := binaryVersion(t, binary); got != "peers "+updateOldVersion {
		t.Errorf("the binary reports %q after the rollback, want %q", got, "peers "+updateOldVersion)
	}
	if got := updateReadFile(t, userBrokerPlistPath()); got != snap.brokerPlist {
		t.Errorf("the Broker plist was not restored after the failed update\nbefore:\n%s\nafter:\n%s", snap.brokerPlist, got)
	}
	if got := updateReadFile(t, relayAgentPlistPath()); got != snap.relayPlist {
		t.Errorf("the relay plist was not restored after the failed update\nbefore:\n%s\nafter:\n%s", snap.relayPlist, got)
	}

	domain := dsutil.UserDomain(t)
	if out, loaded := launchctlPrint(domain); !loaded {
		t.Errorf("launchd does not know the Broker service after the rollback")
	} else if env := dsutil.LaunchdEnvironment(out); env[updateNextEnvName] != "" {
		t.Errorf("launchd loaded the next version's Broker plist (%s=%q) despite the rollback",
			updateNextEnvName, env[updateNextEnvName])
	}
	if out, loaded := relayLaunchctlPrint(domain); !loaded {
		t.Errorf("launchd does not know the relay service after the rollback")
	} else if env := dsutil.LaunchdEnvironment(out); env[updateNextEnvName] != "" {
		t.Errorf("launchd loaded the next version's relay plist (%s=%q) despite the rollback",
			updateNextEnvName, env[updateNextEnvName])
	}

	if !restarted {
		if got := launchdPID(domain); got != snap.brokerPID {
			t.Errorf("the Broker pid is %d after the failed update, want the unchanged %d", got, snap.brokerPID)
		}
		if got := relayPID(domain); got != snap.relayPID {
			t.Errorf("the relay pid is %d after the failed update, want the unchanged %d", got, snap.relayPID)
		}
	}

	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())
	waitForUserVersion(t, socket, updateOldVersion)
	waitRelayRunning(t, updateOldVersion, "")
}
