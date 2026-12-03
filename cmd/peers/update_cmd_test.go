package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/internal/update"
)

type countingTransport struct {
	t     *testing.T
	calls int
}

func (c *countingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	c.calls++
	c.t.Errorf("the update command issued a network request")
	return nil, errors.New("unexpected network request")
}

type updateTestEnv struct {
	target     string
	systemRoot string
	transport  *countingTransport
}

func newUpdateTestEnv(t *testing.T) *updateTestEnv {
	t.Helper()
	dir := t.TempDir()
	target := filepath.Join(dir, "peers")
	if err := os.WriteFile(target, []byte("old binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	env := &updateTestEnv{target: target, systemRoot: t.TempDir(), transport: &countingTransport{t: t}}

	previous := struct {
		executable   func() (string, error)
		evalSymlinks func(string) (string, error)
		newClient    func() *http.Client
		goos, goarch string
		systemOpts   func() (service.Options, error)
	}{
		updateExecutable, updateEvalSymlinks, updateNewClient,
		updateGOOS, updateGOARCH, updateSystemOptions,
	}
	updateExecutable = func() (string, error) { return target, nil }
	updateEvalSymlinks = func(path string) (string, error) { return path, nil }
	updateNewClient = func() *http.Client { return &http.Client{Transport: env.transport} }
	updateGOOS = "linux"
	updateGOARCH = "amd64"
	updateSystemOptions = func() (service.Options, error) {
		return service.Options{Level: service.LevelSystem, GOOS: "linux", Root: env.systemRoot}, nil
	}
	t.Cleanup(func() {
		updateExecutable = previous.executable
		updateEvalSymlinks = previous.evalSymlinks
		updateNewClient = previous.newClient
		updateGOOS = previous.goos
		updateGOARCH = previous.goarch
		updateSystemOptions = previous.systemOpts
	})
	return env
}

// setSystemDefinition writes the system-level systemd definition under the
// environment's filesystem root, naming binary as the program it starts.
func setSystemDefinition(t *testing.T, env *updateTestEnv, binary string) {
	t.Helper()
	dir := filepath.Join(env.systemRoot, "etc", "systemd", "system")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	content := "[Unit]\nDescription=peers\n\n[Service]\nExecStart=" + binary + "\n"
	if err := os.WriteFile(filepath.Join(dir, service.UnitName), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func assertBinaryUnchanged(t *testing.T, path string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "old binary" {
		t.Fatalf("target content = %q, want the original binary", got)
	}
}

// designLocalHint spells out the hint independently, so a change to the
// constant fails here.
const designLocalHint = "The new binary takes effect the next time the Broker starts."

// TestUpdateRejectsNonReleaseBuilds checks that a version that is not a release
// refuses to update.
func TestUpdateRejectsNonReleaseBuilds(t *testing.T) {
	for _, version := range []string{"dev", "e2e", "0.1.2-SNAPSHOT-abc123", "", "0.1", "0.1.0+build.5"} {
		t.Run(version, func(t *testing.T) {
			a, stdout, stderr, stub := newDispatchApp(version)
			if got := a.run(context.Background(), []string{"update"}); got != exitFailure {
				t.Fatalf("run(update) = %d, want %d", got, exitFailure)
			}
			if !strings.Contains(stderr.String(), "not a release build") {
				t.Fatalf("stderr = %q, want the non-release explanation", stderr.String())
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if stub.latestCalls != 0 || len(stub.applyCalls) != 0 {
				t.Fatalf("latest calls = %d, apply calls = %d, want none",
					stub.latestCalls, len(stub.applyCalls))
			}
		})
	}
}

// TestUpdateRefusesNonTerminalInputWithoutYes checks that without a terminal
// and without --yes the command fails before asking or downloading.
func TestUpdateRefusesNonTerminalInputWithoutYes(t *testing.T) {
	env := newUpdateTestEnv(t)

	a, _, stderr, stub := newDispatchApp("0.1.1")
	a.stdin = strings.NewReader("y\n")
	if got := a.run(context.Background(), []string{"update"}); got != exitFailure {
		t.Fatalf("run(update) = %d, want %d", got, exitFailure)
	}
	if !strings.Contains(stderr.String(), "--yes") {
		t.Fatalf("stderr = %q, want it to offer --yes", stderr.String())
	}
	if stub.latestCalls != 0 || len(stub.applyCalls) != 0 {
		t.Fatalf("latest calls = %d, apply calls = %d, want none before confirmation",
			stub.latestCalls, len(stub.applyCalls))
	}
	if env.transport.calls != 0 {
		t.Fatalf("network requests = %d, want none", env.transport.calls)
	}
	assertBinaryUnchanged(t, env.target)
}

// TestUpdateUserDeclines checks that answering no changes nothing.
func TestUpdateUserDeclines(t *testing.T) {
	env := newUpdateTestEnv(t)
	a, stdout, stderr, stub := newDispatchApp("0.1.1")
	withTerminalAnswer(t, a, "\n")

	if got := a.run(context.Background(), []string{"update"}); got != exitOK {
		t.Fatalf("run(update) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if !strings.Contains(stderr.String(), "[y/N]") {
		t.Fatalf("stderr = %q, want the confirmation question", stderr.String())
	}
	if !strings.Contains(stdout.String(), "Update canceled; nothing was changed.") {
		t.Fatalf("stdout = %q, want the cancellation line", stdout.String())
	}
	if stub.latestCalls != 0 || len(stub.applyCalls) != 0 {
		t.Fatalf("latest calls = %d, apply calls = %d, want none",
			stub.latestCalls, len(stub.applyCalls))
	}
	assertBinaryUnchanged(t, env.target)
}

// TestUpdateReportsUpToDate checks that the command reports the current version
// and changes nothing when the release is not newer.
func TestUpdateReportsUpToDate(t *testing.T) {
	env := newUpdateTestEnv(t)
	stub := &stubDeps{
		latestRelease: update.Release{Version: "0.1.1"},
	}
	a, stdout, stderr, _ := newDispatchApp("0.1.1")
	a.deps = stub.deps()

	if got := a.run(context.Background(), []string{"update", "--yes"}); got != exitOK {
		t.Fatalf("run(update --yes) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if want := "peers 0.1.1 is up to date\n"; stdout.String() != want {
		t.Fatalf("stdout = %q, want %q", stdout.String(), want)
	}
	if len(stub.applyCalls) != 0 {
		t.Fatalf("apply calls = %d, want none", len(stub.applyCalls))
	}
	assertBinaryUnchanged(t, env.target)
}

// TestUpdateFailsBeforeAnyDownloadWithoutWritePermission checks that an
// unwritable target directory fails the update before any download request.
func TestUpdateFailsBeforeAnyDownloadWithoutWritePermission(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory permissions, so this case cannot be reproduced as root")
	}
	env := newUpdateTestEnv(t)

	lockedDir := filepath.Join(t.TempDir(), "bin")
	if err := os.Mkdir(lockedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(lockedDir, "peers")
	if err := os.WriteFile(target, []byte("old binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(lockedDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(lockedDir, 0o755) })

	updateExecutable = func() (string, error) { return target, nil }
	updateEvalSymlinks = func(path string) (string, error) { return path, nil }

	stub := &stubDeps{}
	a, _, stderr, _ := newDispatchApp("0.1.1")
	a.deps = stub.deps()
	if got := a.run(context.Background(), []string{"update", "--yes"}); got != exitFailure {
		t.Fatalf("run(update --yes) = %d, want %d", got, exitFailure)
	}
	if stub.latestCalls != 0 {
		t.Fatalf("latest calls = %d, want none before the permission check passes", stub.latestCalls)
	}
	if len(stub.applyCalls) != 0 {
		t.Fatalf("apply calls = %d, want none", len(stub.applyCalls))
	}
	if env.transport.calls != 0 {
		t.Fatalf("network requests = %d, want none before the permission check passes", env.transport.calls)
	}
	errOut := stderr.String()
	hint := "run \"sudo peers update\" to update a system installation\n"
	if !strings.HasPrefix(errOut, "peers update: cannot write to ") {
		t.Fatalf("stderr = %q, want the error line first", errOut)
	}
	if !strings.HasSuffix(errOut, hint) {
		t.Fatalf("stderr = %q, want the sudo hint on its own line", errOut)
	}
	if got := strings.Count(errOut, "\n"); got != 2 {
		t.Fatalf("stderr has %d lines, want the error line and the sudo hint:\n%s", got, errOut)
	}
	assertBinaryUnchanged(t, target)
}

// TestUpdateAnswersYesFromTheTerminal checks that answering y at the prompt
// replaces the binary.
func TestUpdateAnswersYesFromTheTerminal(t *testing.T) {
	newUpdateTestEnv(t)
	stub := &stubDeps{
		latestRelease: update.Release{Version: "0.1.2"},
		newerResult:   true,
	}
	a, stdout, stderr, _ := newDispatchApp("0.1.1")
	a.deps = stub.deps()
	withTerminalAnswer(t, a, "y\n")

	if got := a.run(context.Background(), []string{"update"}); got != exitOK {
		t.Fatalf("run(update) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.applyCalls) != 1 {
		t.Fatalf("apply calls = %d, want 1 after answering y", len(stub.applyCalls))
	}
	if !strings.Contains(stderr.String(), "[y/N]") {
		t.Fatalf("stderr = %q, want the confirmation question", stderr.String())
	}
	if strings.Contains(stdout.String(), "Update canceled") {
		t.Fatalf("stdout = %q, want the update to proceed", stdout.String())
	}
}

// TestUpdateReplacesTheBinaryLocally checks that a confirmed update replaces
// the running binary through Apply and starts nothing.
func TestUpdateReplacesTheBinaryLocally(t *testing.T) {
	env := newUpdateTestEnv(t)
	stub := &stubDeps{
		latestRelease: update.Release{Version: "0.1.2", URL: "https://example.test/release"},
		newerResult:   true,
	}
	a, stdout, stderr, _ := newDispatchApp("0.1.1")
	a.deps = stub.deps()

	if got := a.run(context.Background(), []string{"update", "--yes"}); got != exitOK {
		t.Fatalf("run(update --yes) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.applyCalls) != 1 {
		t.Fatalf("apply calls = %d, want 1", len(stub.applyCalls))
	}
	got := stub.applyCalls[0]
	if got.Target != env.target || got.Version != "0.1.2" {
		t.Fatalf("ApplyOptions = %+v, want target %q and version 0.1.2", got, env.target)
	}
	if got.GOOS != "linux" || got.GOARCH != "amd64" {
		t.Fatalf("ApplyOptions platform = %s/%s, want linux/amd64", got.GOOS, got.GOARCH)
	}
	if got.API != "https://api.example" || got.Client == nil {
		t.Fatalf("ApplyOptions API = %q, client = %v, want the wired API and client", got.API, got.Client)
	}
	out := stdout.String()
	if strings.Contains(stderr.String(), "[y/N]") {
		t.Fatalf("stderr = %q, want no question with --yes", stderr.String())
	}
	if !strings.Contains(out, designLocalHint+"\n") {
		t.Fatalf("stdout = %q, want the design local hint verbatim", out)
	}
	if strings.Contains(out, "Restarted") || strings.Contains(out, "service") {
		t.Fatalf("stdout = %q, want no service operation or message", out)
	}
	if stub.restartServiceCalls != 0 {
		t.Fatalf("service operations = %d, want none on the local replacement", stub.restartServiceCalls)
	}
}

// TestUpdateYesSkipsTheQuestion checks that --yes updates without asking.
func TestUpdateYesSkipsTheQuestion(t *testing.T) {
	newUpdateTestEnv(t)
	stub := &stubDeps{
		latestRelease: update.Release{Version: "0.1.2"},
		newerResult:   true,
	}
	a, _, stderr, _ := newDispatchApp("0.1.1")
	a.deps = stub.deps()
	a.stdin = strings.NewReader("")

	if got := a.run(context.Background(), []string{"update", "--yes"}); got != exitOK {
		t.Fatalf("run(update --yes) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if len(stub.applyCalls) != 1 {
		t.Fatalf("apply calls = %d, want 1", len(stub.applyCalls))
	}
	if strings.Contains(stderr.String(), "[y/N]") {
		t.Fatalf("stderr = %q, want no question with --yes", stderr.String())
	}
}

// TestUpdateAsksBeforeTheUpdate checks that the confirmation comes before any
// download or replacement.
func TestUpdateAsksBeforeTheUpdate(t *testing.T) {
	t.Run("declined", func(t *testing.T) {
		env := newUpdateTestEnv(t)
		a, stdout, stderr, stub := newDispatchApp("0.1.1")
		withTerminalAnswer(t, a, "\n")
		if got := a.run(context.Background(), []string{"update"}); got != exitOK {
			t.Fatalf("run(update) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
		}
		if stub.latestCalls != 0 || len(stub.applyCalls) != 0 {
			t.Fatalf("latest calls = %d, apply calls = %d, want none after a refusal", stub.latestCalls, len(stub.applyCalls))
		}
		out := stdout.String()
		if !strings.Contains(stderr.String(), "[y/N]") {
			t.Fatalf("stderr = %q, want the question", stderr.String())
		}
		if !strings.Contains(out, "Update canceled") {
			t.Fatalf("stdout = %q, want the cancellation line", out)
		}
		assertBinaryUnchanged(t, env.target)
	})

	t.Run("accepted", func(t *testing.T) {
		newUpdateTestEnv(t)
		stub := &stubDeps{
			latestRelease: update.Release{Version: "0.1.2"},
			newerResult:   true,
		}
		a, _, stderr, _ := newDispatchApp("0.1.1")
		a.deps = stub.deps()
		withTerminalAnswer(t, a, "yes\n")
		if got := a.run(context.Background(), []string{"update"}); got != exitOK {
			t.Fatalf("run(update) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
		}
		if len(stub.applyCalls) != 1 {
			t.Fatalf("apply calls = %d, want 1", len(stub.applyCalls))
		}
		if !strings.Contains(stderr.String(), "[y/N]") {
			t.Fatalf("stderr = %q, want the question", stderr.String())
		}
	})
}

// TestUpdateApplyFailureLeavesTheBinary checks that a failed apply leaves the
// binary unchanged.
func TestUpdateApplyFailureLeavesTheBinary(t *testing.T) {
	env := newUpdateTestEnv(t)
	stub := &stubDeps{
		latestRelease: update.Release{Version: "0.1.2"},
		newerResult:   true,
		applyErr:      errors.New("checksum mismatch"),
	}
	a, _, stderr, _ := newDispatchApp("0.1.1")
	a.deps = stub.deps()

	if got := a.run(context.Background(), []string{"update", "--yes"}); got != exitFailure {
		t.Fatalf("run(update --yes) = %d, want %d", got, exitFailure)
	}
	if !strings.Contains(stderr.String(), "checksum mismatch") {
		t.Fatalf("stderr = %q, want the apply error", stderr.String())
	}
	assertBinaryUnchanged(t, env.target)
}

// TestUpdateQueriesTheLatestReleaseEndpoint checks that the command queries the
// latest release endpoint and applies that version.
func TestUpdateQueriesTheLatestReleaseEndpoint(t *testing.T) {
	env := newUpdateTestEnv(t)

	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		_, _ = fmt.Fprint(w, `{"tag_name":"v0.1.2","html_url":"https://example.test/release"}`)
	}))
	t.Cleanup(srv.Close)
	updateNewClient = func() *http.Client { return srv.Client() }

	stub := &stubDeps{
		updateAPIBase: func() string { return srv.URL },
		updateLatest:  update.Latest,
		updateNewer:   update.Newer,
	}
	a, stdout, stderr, _ := newDispatchApp("0.1.1")
	a.deps = stub.deps()

	if got := a.run(context.Background(), []string{"update", "--yes"}); got != exitOK {
		t.Fatalf("run(update --yes) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if want := "/repos/wangzw/peers/releases/latest"; len(paths) != 1 || paths[0] != want {
		t.Fatalf("requests = %q, want exactly %q", paths, want)
	}
	if len(stub.applyCalls) != 1 || stub.applyCalls[0].Version != "0.1.2" {
		t.Fatalf("apply calls = %+v, want one apply of 0.1.2", stub.applyCalls)
	}
	if !strings.Contains(stdout.String(), "version 0.1.2 is available") {
		t.Fatalf("stdout = %q, want the available version", stdout.String())
	}
	if env.transport.calls != 0 {
		t.Fatalf("the counting transport was used: %d requests", env.transport.calls)
	}
}

// TestUpdateRefusesNonRootSystemInstallation checks that a non-root caller
// whose binary the system-level definition starts is refused before the
// question and any request, whether the definition names the file directly or
// through a symbolic link on either side.
func TestUpdateRefusesNonRootSystemInstallation(t *testing.T) {
	cases := []struct {
		name string
		// prepare adjusts the executable and the definition to reach the same
		// file; it returns the path the definition names.
		prepare func(t *testing.T, env *updateTestEnv) string
	}{
		{
			name: "direct",
			prepare: func(_ *testing.T, env *updateTestEnv) string {
				return env.target
			},
		},
		{
			name: "executable symlink",
			prepare: func(t *testing.T, env *updateTestEnv) string {
				link := filepath.Join(filepath.Dir(env.target), "peers-link")
				if err := os.Symlink(env.target, link); err != nil {
					t.Fatal(err)
				}
				updateExecutable = func() (string, error) { return link, nil }
				updateEvalSymlinks = filepath.EvalSymlinks
				return env.target
			},
		},
		{
			name: "definition symlink",
			prepare: func(t *testing.T, env *updateTestEnv) string {
				link := filepath.Join(filepath.Dir(env.target), "peers-link")
				if err := os.Symlink(env.target, link); err != nil {
					t.Fatal(err)
				}
				updateEvalSymlinks = filepath.EvalSymlinks
				return link
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newUpdateTestEnv(t)
			setSystemDefinition(t, env, tc.prepare(t, env))

			a, stdout, stderr, stub := newDispatchApp("0.1.1")
			if got := a.run(context.Background(), []string{"update", "--yes"}); got != exitFailure {
				t.Fatalf("run(update --yes) = %d, want %d", got, exitFailure)
			}
			want := "peers update: the system-level installation is updated as root; run sudo peers update\n"
			if stderr.String() != want {
				t.Fatalf("stderr = %q, want %q", stderr.String(), want)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if strings.Contains(stderr.String(), "[y/N]") {
				t.Fatalf("stderr = %q, want no question", stderr.String())
			}
			if stub.latestCalls != 0 || len(stub.applyCalls) != 0 {
				t.Fatalf("latest calls = %d, apply calls = %d, want none", stub.latestCalls, len(stub.applyCalls))
			}
			if env.transport.calls != 0 {
				t.Fatalf("network requests = %d, want none", env.transport.calls)
			}
			assertBinaryUnchanged(t, env.target)
		})
	}
}

// TestUpdateRootIsNotRefusedForTheSystemInstallation checks that root with the
// same system-level definition proceeds to the question.
func TestUpdateRootIsNotRefusedForTheSystemInstallation(t *testing.T) {
	env := newUpdateTestEnv(t)
	setSystemDefinition(t, env, env.target)

	a, stdout, stderr, stub := newDispatchApp("0.1.1")
	stub.euid = func() int { return 0 }
	a.deps = stub.deps()
	withTerminalAnswer(t, a, "\n")

	if got := a.run(context.Background(), []string{"update"}); got != exitOK {
		t.Fatalf("run(update) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if !strings.Contains(stderr.String(), "[y/N]") {
		t.Fatalf("stderr = %q, want the question after the identity check", stderr.String())
	}
	if !strings.Contains(stdout.String(), "Update canceled") {
		t.Fatalf("stdout = %q, want the cancellation line", stdout.String())
	}
}

// TestUpdateAllowsNonRootForAnotherBinary checks that a non-root caller whose
// binary is not the one the system-level definition starts is not refused.
func TestUpdateAllowsNonRootForAnotherBinary(t *testing.T) {
	env := newUpdateTestEnv(t)
	other := filepath.Join(t.TempDir(), "peers")
	if err := os.WriteFile(other, []byte("other"), 0o755); err != nil {
		t.Fatal(err)
	}
	setSystemDefinition(t, env, other)

	stub := &stubDeps{latestRelease: update.Release{Version: "0.1.1"}}
	a, stdout, stderr, _ := newDispatchApp("0.1.1")
	a.deps = stub.deps()

	if got := a.run(context.Background(), []string{"update", "--yes"}); got != exitOK {
		t.Fatalf("run(update --yes) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if want := "peers 0.1.1 is up to date\n"; stdout.String() != want {
		t.Fatalf("stdout = %q, want %q", stdout.String(), want)
	}
	if stub.latestCalls != 1 {
		t.Fatalf("latest calls = %d, want the update to proceed", stub.latestCalls)
	}
}

// TestUpdateAllowsNonRootWithoutSystemDefinition checks that a non-root caller
// with no system-level definition is not refused.
func TestUpdateAllowsNonRootWithoutSystemDefinition(t *testing.T) {
	newUpdateTestEnv(t)
	stub := &stubDeps{latestRelease: update.Release{Version: "0.1.1"}}
	a, stdout, stderr, _ := newDispatchApp("0.1.1")
	a.deps = stub.deps()

	if got := a.run(context.Background(), []string{"update", "--yes"}); got != exitOK {
		t.Fatalf("run(update --yes) = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	if want := "peers 0.1.1 is up to date\n"; stdout.String() != want {
		t.Fatalf("stdout = %q, want %q", stdout.String(), want)
	}
}

// TestUpdateFailsOnAMalformedSystemDefinition checks that a system-level
// definition without a program fails the command before the question and any
// request.
func TestUpdateFailsOnAMalformedSystemDefinition(t *testing.T) {
	env := newUpdateTestEnv(t)
	dir := filepath.Join(env.systemRoot, "etc", "systemd", "system")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, service.UnitName), []byte("[Unit]\nDescription=peers\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	a, stdout, stderr, stub := newDispatchApp("0.1.1")
	if got := a.run(context.Background(), []string{"update", "--yes"}); got != exitFailure {
		t.Fatalf("run(update --yes) = %d, want %d", got, exitFailure)
	}
	if !strings.HasPrefix(stderr.String(), "peers update: cannot read ") {
		t.Fatalf("stderr = %q, want the definition error", stderr.String())
	}
	if strings.Contains(stderr.String(), "[y/N]") {
		t.Fatalf("stderr = %q, want no question", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if stub.latestCalls != 0 || len(stub.applyCalls) != 0 {
		t.Fatalf("latest calls = %d, apply calls = %d, want none", stub.latestCalls, len(stub.applyCalls))
	}
	if env.transport.calls != 0 {
		t.Fatalf("network requests = %d, want none", env.transport.calls)
	}
}

// TestUpdateFailsOnAnUnreadableSystemDefinition checks that a system-level
// definition that cannot be read fails the command before the question and any
// request. The definition path is a directory, which even root cannot read as a
// file, so the test does not depend on the account running it.
func TestUpdateFailsOnAnUnreadableSystemDefinition(t *testing.T) {
	env := newUpdateTestEnv(t)
	defPath := filepath.Join(env.systemRoot, "etc", "systemd", "system", service.UnitName)
	if err := os.MkdirAll(defPath, 0o755); err != nil {
		t.Fatal(err)
	}

	a, stdout, stderr, stub := newDispatchApp("0.1.1")
	if got := a.run(context.Background(), []string{"update", "--yes"}); got != exitFailure {
		t.Fatalf("run(update --yes) = %d, want %d", got, exitFailure)
	}
	if !strings.HasPrefix(stderr.String(), "peers update: cannot read ") {
		t.Fatalf("stderr = %q, want the definition error", stderr.String())
	}
	if strings.Contains(stderr.String(), "[y/N]") {
		t.Fatalf("stderr = %q, want no question", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if stub.latestCalls != 0 || len(stub.applyCalls) != 0 {
		t.Fatalf("latest calls = %d, apply calls = %d, want none", stub.latestCalls, len(stub.applyCalls))
	}
	if env.transport.calls != 0 {
		t.Fatalf("network requests = %d, want none", env.transport.calls)
	}
}

// TestUpdateUsageErrors checks that usage errors print the command path and the
// help hint.
func TestUpdateUsageErrors(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"update", "extra"}, `unexpected argument "extra"`},
		{[]string{"update", "--bogus"}, "unknown flag: --bogus"},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			a, stdout, stderr, stub := newDispatchApp("0.1.1")
			if got := a.run(context.Background(), tc.args); got != exitUsage {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, exitUsage)
			}
			errOut := stderr.String()
			if !strings.Contains(errOut, "peers update: "+tc.want) {
				t.Fatalf("stderr = %q, want the command path and %q", errOut, tc.want)
			}
			if !strings.Contains(errOut, "Run 'peers update --help' for usage.") {
				t.Fatalf("stderr = %q, want the help hint", errOut)
			}
			if strings.Contains(errOut, "Usage:") {
				t.Fatalf("stderr = %q, want no full usage block", errOut)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if stub.latestCalls != 0 {
				t.Fatalf("latest calls = %d, want none", stub.latestCalls)
			}
		})
	}
}

// TestUpdateHelpPrintsUsage checks that --help prints the update usage.
func TestUpdateHelpPrintsUsage(t *testing.T) {
	a, stdout, stderr, _ := newDispatchApp("0.1.1")
	if got := a.run(context.Background(), []string{"update", "--help"}); got != exitOK {
		t.Fatalf("run(update --help) = %d, want %d", got, exitOK)
	}
	out := stdout.String()
	for _, want := range []string{"Usage:", "peers update [flags]", "--yes", "--help"} {
		if !strings.Contains(out, want) {
			t.Errorf("stdout = %q, want it to contain %q", out, want)
		}
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
}
