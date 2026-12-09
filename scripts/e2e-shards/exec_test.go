package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestExecHelperProcess is the fake shard command the tests run through
// runShards. The test binary re-executes itself with -test.run selecting only
// this function and E2E_SHARDS_HELPER set; a normal test run skips it.
func TestExecHelperProcess(t *testing.T) {
	if os.Getenv("E2E_SHARDS_HELPER") != "1" {
		t.Skip("fake shard command for the runShards tests")
	}
	name := os.Getenv("E2E_SHARD")
	dir := os.Getenv("HELPER_DIR")
	writeHelperEnv(t, dir, name)
	appendHelperEvent(dir, "start "+name)
	defer appendHelperEvent(dir, "end "+name)

	switch os.Getenv("HELPER_MODE") {
	case "wait":
		waitForHelperSignal(t, dir, name, "shard")
	case "group":
		if os.Getenv("HELPER_GRANDCHILD") == "1" {
			waitForHelperSignal(t, dir, name, "grandchild")
			return
		}
		gc := exec.Command(os.Args[0], "-test.run=^TestExecHelperProcess$")
		gc.Env = append(os.Environ(), "HELPER_GRANDCHILD=1")
		gc.Stdout = os.Stdout
		gc.Stderr = os.Stderr
		if err := gc.Start(); err != nil {
			_, _ = fmt.Fprintf(os.Stdout, "%s: starting the grandchild: %v\n", name, err)
			os.Exit(2)
		}
		waitForHelperFile(filepath.Join(dir, name+".grandchild.ready"))
		waitForHelperSignal(t, dir, name, "shard")
		_ = gc.Wait()
	case "failone":
		if name == os.Getenv("HELPER_FAIL_SHARD") {
			_, _ = fmt.Fprintf(os.Stdout, "%s: failing\n", name)
			os.Exit(1)
		}
		_, _ = fmt.Fprintf(os.Stdout, "%s: ok\n", name)
	case "lines":
		n := 4
		if v := os.Getenv("HELPER_LINES"); v != "" {
			n, _ = strconv.Atoi(v)
		}
		for i := 0; i < n; i++ {
			_, _ = fmt.Fprintf(os.Stdout, "%s line %d\n", name, i)
			time.Sleep(20 * time.Millisecond)
		}
	default:
		ms := 0
		if v := os.Getenv("HELPER_SLEEP_MS"); v != "" {
			ms, _ = strconv.Atoi(v)
		}
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

// waitForHelperSignal waits for SIGINT or SIGTERM and records it for the role:
// <name>.ready and <name>.got for the shard itself, <name>.<role>.ready and
// <name>.<role>.got for a grandchild. A helper that is not signalled exits 3,
// so a missing signal fails the test instead of hanging it.
func waitForHelperSignal(t *testing.T, dir, name, role string) {
	t.Helper()
	sigc := make(chan os.Signal, 1)
	signal.Notify(sigc, syscall.SIGINT, syscall.SIGTERM)
	base := name
	if role != "shard" {
		base = name + "." + role
	}
	writeHelperFile(t, filepath.Join(dir, base+".ready"), "ready")
	select {
	case s := <-sigc:
		writeHelperFile(t, filepath.Join(dir, base+".got"), s.String())
		_, _ = fmt.Fprintf(os.Stdout, "%s: got %v\n", name, s)
	case <-time.After(20 * time.Second):
		_, _ = fmt.Fprintf(os.Stdout, "%s: timed out\n", name)
		os.Exit(3)
	}
}

// waitForHelperFile waits up to 20 seconds for path to appear.
func waitForHelperFile(path string) {
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func writeHelperEnv(t *testing.T, dir, name string) {
	t.Helper()
	var b strings.Builder
	for _, k := range []string{"E2E_SHARD", "COVER_DIR", "SYSTEMD_REBUILD_LEDGER", "E2E_ARTIFACTS"} {
		_, _ = fmt.Fprintf(&b, "%s=%s\n", k, os.Getenv(k))
	}
	writeHelperFile(t, filepath.Join(dir, name+".env"), b.String())
}

func writeHelperFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func appendHelperEvent(dir, event string) {
	f, err := os.OpenFile(filepath.Join(dir, "events.log"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintln(f, event)
	_ = f.Close()
}

// helperCommand is the fake shard command: this test binary running only the
// helper function.
func helperCommand() []string {
	return []string{os.Args[0], "-test.run=^TestExecHelperProcess$"}
}

// setHelperEnv makes the fake command reachable with the given behaviour.
func setHelperEnv(t *testing.T, dir, mode string) {
	t.Helper()
	t.Setenv("E2E_SHARDS_HELPER", "1")
	t.Setenv("HELPER_DIR", dir)
	t.Setenv("HELPER_MODE", mode)
}

// readHelperEnv returns the environment variables one shard's fake command saw.
func readHelperEnv(t *testing.T, dir, name string) map[string]string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name+".env"))
	if err != nil {
		t.Fatalf("read %s's environment: %v", name, err)
	}
	got := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		k, v, _ := strings.Cut(line, "=")
		got[k] = v
	}
	return got
}

// helperEvents returns the start and end events the fake commands wrote, in
// the order they wrote them.
func helperEvents(t *testing.T, dir string) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "events.log"))
	if err != nil {
		t.Fatalf("read events: %v", err)
	}
	var events []string
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line != "" {
			events = append(events, line)
		}
	}
	return events
}

// peakConcurrency returns the largest number of shards whose start events
// preceded their end events.
func peakConcurrency(events []string) int {
	cur, peak := 0, 0
	for _, e := range events {
		switch {
		case strings.HasPrefix(e, "start "):
			cur++
			if cur > peak {
				peak = cur
			}
		case strings.HasPrefix(e, "end "):
			cur--
		}
	}
	return peak
}

// assertEachShardRanOnce checks that every named shard's fake command ran.
func assertEachShardRanOnce(t *testing.T, dir string, names []string) {
	t.Helper()
	starts := map[string]int{}
	for _, e := range helperEvents(t, dir) {
		if strings.HasPrefix(e, "start ") {
			starts[strings.TrimPrefix(e, "start ")]++
		}
	}
	for _, name := range names {
		if starts[name] != 1 {
			t.Errorf("%s started %d times, want once", name, starts[name])
		}
	}
}

// TestRunShardsRunsAtMostJobsAtOnce checks that every shard runs exactly once
// and no more than the job count runs at a time.
func TestRunShardsRunsAtMostJobsAtOnce(t *testing.T) {
	dir := t.TempDir()
	setHelperEnv(t, dir, "sleep")
	t.Setenv("HELPER_SLEEP_MS", "150")
	names := []string{"s1", "s2", "s3", "s4", "s5"}
	var out bytes.Buffer
	if code := runShards(execOptions{names: names, jobs: 2, command: helperCommand(), out: &out}); code != 0 {
		t.Fatalf("runShards = %d, want 0\n%s", code, out.String())
	}
	assertEachShardRanOnce(t, dir, names)
	if peak := peakConcurrency(helperEvents(t, dir)); peak > 2 {
		t.Errorf("%d shards ran at once, want at most 2", peak)
	}
}

// TestRunShardsRunsOneAtATimeInTableOrder checks that -jobs 1 runs the shards
// one after another in table order.
func TestRunShardsRunsOneAtATimeInTableOrder(t *testing.T) {
	dir := t.TempDir()
	setHelperEnv(t, dir, "sleep")
	names := []string{"s1", "s2", "s3", "s4"}
	var out bytes.Buffer
	if code := runShards(execOptions{names: names, jobs: 1, command: helperCommand(), out: &out}); code != 0 {
		t.Fatalf("runShards = %d, want 0\n%s", code, out.String())
	}
	var want []string
	for _, name := range names {
		want = append(want, "start "+name, "end "+name)
	}
	if got := strings.Join(helperEvents(t, dir), "\n"); got != strings.Join(want, "\n") {
		t.Errorf("events:\n%s\nwant:\n%s", got, strings.Join(want, "\n"))
	}
}

// TestRunShardsSetsPerShardEnvironment checks the E2E_SHARD, COVER_DIR,
// SYSTEMD_REBUILD_LEDGER and E2E_ARTIFACTS each shard receives.
func TestRunShardsSetsPerShardEnvironment(t *testing.T) {
	dir := t.TempDir()
	setHelperEnv(t, dir, "sleep")
	t.Setenv("E2E_ARTIFACTS", "/artifacts")
	cover := t.TempDir()
	names := []string{"s1", "s2"}
	var out bytes.Buffer
	if code := runShards(execOptions{names: names, jobs: 2, coverDir: cover, command: helperCommand(), out: &out}); code != 0 {
		t.Fatalf("runShards = %d, want 0\n%s", code, out.String())
	}
	for _, name := range names {
		want := map[string]string{
			"E2E_SHARD":              name,
			"COVER_DIR":              filepath.Join(cover, name),
			"SYSTEMD_REBUILD_LEDGER": "/dev/null",
			"E2E_ARTIFACTS":          filepath.Join("/artifacts", name),
		}
		got := readHelperEnv(t, dir, name)
		for k, v := range want {
			if got[k] != v {
				t.Errorf("%s: %s = %q, want %q", name, k, got[k], v)
			}
		}
	}
}

// TestRunShardsWithoutCoverDirSetsNoCoverDir checks that without -cover-dir a
// shard gets no COVER_DIR even when the tool's environment holds one.
func TestRunShardsWithoutCoverDirSetsNoCoverDir(t *testing.T) {
	dir := t.TempDir()
	setHelperEnv(t, dir, "sleep")
	t.Setenv("COVER_DIR", "/inherited")
	t.Setenv("E2E_ARTIFACTS", "")
	var out bytes.Buffer
	if code := runShards(execOptions{names: []string{"s1"}, jobs: 1, command: helperCommand(), out: &out}); code != 0 {
		t.Fatalf("runShards = %d, want 0\n%s", code, out.String())
	}
	got := readHelperEnv(t, dir, "s1")
	if got["COVER_DIR"] != "" {
		t.Errorf("COVER_DIR = %q, want empty", got["COVER_DIR"])
	}
	if got["E2E_ARTIFACTS"] != "" {
		t.Errorf("E2E_ARTIFACTS = %q, want empty", got["E2E_ARTIFACTS"])
	}
}

// TestRunShardsKeepsGoingAfterAFailedShard checks that one failing shard does
// not stop the others, the summary marks it FAIL, and the status is 1.
func TestRunShardsKeepsGoingAfterAFailedShard(t *testing.T) {
	dir := t.TempDir()
	setHelperEnv(t, dir, "failone")
	t.Setenv("HELPER_FAIL_SHARD", "s3")
	names := []string{"s1", "s2", "s3", "s4", "s5"}
	var out bytes.Buffer
	if code := runShards(execOptions{names: names, jobs: 2, command: helperCommand(), out: &out}); code != 1 {
		t.Fatalf("runShards = %d, want 1\n%s", code, out.String())
	}
	assertEachShardRanOnce(t, dir, names)
	report := out.String()
	if !strings.Contains(report, "e2e-shards: summary s3 FAIL") {
		t.Errorf("summary does not mark s3 FAIL:\n%s", report)
	}
	if !strings.Contains(report, "e2e-shards: summary s1 ok") {
		t.Errorf("summary does not mark s1 ok:\n%s", report)
	}
	last := -1
	for _, name := range names {
		at := strings.Index(report, "e2e-shards: summary "+name+" ")
		if at < last {
			t.Errorf("summary lines are not in table order:\n%s", report)
			break
		}
		last = at
	}
}

// TestRunShardsPrintsEachShardOutputTogether checks that two shards writing
// alternating lines still appear as two contiguous blocks.
func TestRunShardsPrintsEachShardOutputTogether(t *testing.T) {
	dir := t.TempDir()
	setHelperEnv(t, dir, "lines")
	t.Setenv("HELPER_LINES", "4")
	names := []string{"s1", "s2"}
	var out bytes.Buffer
	if code := runShards(execOptions{names: names, jobs: 2, command: helperCommand(), out: &out}); code != 0 {
		t.Fatalf("runShards = %d, want 0\n%s", code, out.String())
	}
	lines := strings.Split(out.String(), "\n")
	for _, name := range names {
		var at []int
		for i, line := range lines {
			if strings.Contains(line, name+" line ") {
				at = append(at, i)
			}
		}
		if len(at) != 4 {
			t.Fatalf("%s printed %d lines, want 4:\n%s", name, len(at), out.String())
		}
		for i := 1; i < len(at); i++ {
			if at[i] != at[i-1]+1 {
				t.Errorf("%s's lines are not contiguous: at %v\n%s", name, at, out.String())
				break
			}
		}
	}
}

// TestRunShardsStopsOnSignal checks that a stop before every shard ran starts
// no further shard, signals the running one, prints its output, and exits
// non-zero.
func TestRunShardsStopsOnSignal(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop func(chan os.Signal)
		want string
	}{
		{name: "closed", stop: func(c chan os.Signal) { close(c) }, want: "s1: got terminated"},
		{name: "sigint", stop: func(c chan os.Signal) { c <- syscall.SIGINT }, want: "s1: got interrupt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			setHelperEnv(t, dir, "wait")
			stop := make(chan os.Signal, 1)
			var out bytes.Buffer
			done := make(chan int, 1)
			go func() {
				done <- runShards(execOptions{
					names:   []string{"s1", "s2", "s3"},
					jobs:    1,
					command: helperCommand(),
					out:     &out,
					stop:    stop,
				})
			}()
			waitForFile(t, filepath.Join(dir, "s1.ready"))
			tc.stop(stop)
			select {
			case code := <-done:
				if code == 0 {
					t.Fatalf("runShards = 0, want non-zero\n%s", out.String())
				}
			case <-time.After(20 * time.Second):
				t.Fatal("runShards did not return after the stop")
			}
			if _, err := os.Stat(filepath.Join(dir, "s2.env")); err == nil {
				t.Error("s2 started after the stop")
			}
			report := out.String()
			if !strings.Contains(report, tc.want) {
				t.Errorf("the running shard's output does not say %q:\n%s", tc.want, report)
			}
			if !strings.Contains(report, "e2e-shards: end s1 ") {
				t.Errorf("the stopped shard's end line is missing:\n%s", report)
			}
			if !strings.Contains(report, "e2e-shards: stopped by signal") {
				t.Errorf("the report does not say the run was stopped:\n%s", report)
			}
		})
	}
}

// TestRunShardsStopsAfterEveryShardStarted checks that a stop arriving once
// every shard is running is not held behind the wait: the running shards get
// the signal, and runShards returns non-zero within seconds.
func TestRunShardsStopsAfterEveryShardStarted(t *testing.T) {
	dir := t.TempDir()
	setHelperEnv(t, dir, "wait")
	stop := make(chan os.Signal, 1)
	var out bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- runShards(execOptions{
			names:   []string{"s1", "s2"},
			jobs:    2,
			command: helperCommand(),
			out:     &out,
			stop:    stop,
		})
	}()
	waitForFile(t, filepath.Join(dir, "s1.ready"))
	waitForFile(t, filepath.Join(dir, "s2.ready"))
	close(stop)
	select {
	case code := <-done:
		if code == 0 {
			t.Fatalf("runShards = 0, want non-zero\n%s", out.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("runShards did not return after the stop; the wait does not read the stop channel")
	}
	report := out.String()
	for _, want := range []string{"s1: got terminated", "s2: got terminated", "e2e-shards: stopped by signal"} {
		if !strings.Contains(report, want) {
			t.Errorf("the report does not contain %q:\n%s", want, report)
		}
	}
}

// TestRunShardsSignalsTheProcessGroup checks that a stopped shard's whole
// process group gets the signal: the fake shard starts a grandchild, and both
// it and the grandchild must record the signal before runShards returns.
func TestRunShardsSignalsTheProcessGroup(t *testing.T) {
	dir := t.TempDir()
	setHelperEnv(t, dir, "group")
	stop := make(chan os.Signal, 1)
	var out bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- runShards(execOptions{
			names:   []string{"s1"},
			jobs:    1,
			command: helperCommand(),
			out:     &out,
			stop:    stop,
		})
	}()
	waitForFile(t, filepath.Join(dir, "s1.ready"))
	close(stop)
	select {
	case code := <-done:
		if code == 0 {
			t.Fatalf("runShards = 0, want non-zero\n%s", out.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runShards did not return; the grandchild did not get the signal")
	}
	for _, role := range []string{"shard", "grandchild"} {
		file := filepath.Join(dir, "s1."+role+".got")
		if role == "shard" {
			file = filepath.Join(dir, "s1.got")
		}
		data, err := os.ReadFile(file)
		if err != nil {
			t.Errorf("the %s did not record a signal: %v", role, err)
			continue
		}
		if strings.TrimSpace(string(data)) != "terminated" {
			t.Errorf("the %s recorded %q, want terminated", role, strings.TrimSpace(string(data)))
		}
	}
}

// TestRunShardsReportsAShardThatCannotStart checks that a command that cannot
// start marks its shard FAIL and the run exits 1, rather than reporting the
// shard as successful.
func TestRunShardsReportsAShardThatCannotStart(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "no-such-command")
	var out bytes.Buffer
	if code := runShards(execOptions{names: []string{"s1"}, jobs: 1, command: []string{missing}, out: &out}); code != 1 {
		t.Fatalf("runShards = %d, want 1\n%s", code, out.String())
	}
	report := out.String()
	for _, want := range []string{"e2e-shards: end s1 FAIL", "e2e-shards: summary s1 FAIL", "e2e-shards: s1: "} {
		if !strings.Contains(report, want) {
			t.Errorf("the report does not contain %q:\n%s", want, report)
		}
	}
}

func waitForFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%s did not appear", path)
}

// TestExecUsageErrorsStartNothing checks that a bad -jobs, a relative
// -cover-dir or an empty command exits 2 before the command starts.
func TestExecUsageErrorsStartNothing(t *testing.T) {
	bin := buildExecTool(t)
	marker := filepath.Join(t.TempDir(), "marker")
	touch := []string{"sh", "-c", "touch " + marker}
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "jobs zero", args: append([]string{"-exec", "-jobs", "0", "--"}, touch...)},
		{name: "jobs negative", args: append([]string{"-exec", "-jobs", "-1", "--"}, touch...)},
		{name: "cover dir relative", args: append([]string{"-exec", "-jobs", "2", "-cover-dir", "rel", "--"}, touch...)},
		{name: "no command", args: []string{"-exec", "-jobs", "2", "--"}},
		{name: "jobs not a number", args: append([]string{"-exec", "-jobs", "many", "--"}, touch...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(bin, tc.args...)
			cmd.Env = os.Environ()
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 2 {
				t.Fatalf("exit = %v, want 2\n%s", err, out)
			}
			if _, statErr := os.Stat(marker); statErr == nil {
				t.Errorf("the command started:\n%s", out)
			}
		})
	}
}

// buildExecTool builds the command into a temporary directory.
func buildExecTool(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "e2e-shards")
	out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput()
	if err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}
