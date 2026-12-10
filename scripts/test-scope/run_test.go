package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// fakeExec records each invocation and returns a canned stream and status.
type fakeExec struct {
	responses []fakeResponse
	calls     []Invocation
}

type fakeResponse struct {
	stream   string
	reader   io.Reader // used instead of stream when set
	startErr error
	waitErr  error
}

func (f *fakeExec) start(inv Invocation, _ *pidBox) (io.Reader, func() error, error) {
	i := len(f.calls)
	f.calls = append(f.calls, inv)
	if i >= len(f.responses) {
		return nil, nil, fmt.Errorf("unexpected invocation %d", i)
	}
	r := f.responses[i]
	if r.startErr != nil {
		return nil, nil, r.startErr
	}
	stream := io.Reader(strings.NewReader(r.stream))
	if r.reader != nil {
		stream = r.reader
	}
	return stream, func() error { return r.waitErr }, nil
}

// fakeReport writes a marker per call and returns a fixed tally.
type fakeReport struct {
	tallies []tally
	errs    map[int]error
	calls   int
}

func (f *fakeReport) report(w io.Writer, label string, _ bool, stream io.Reader, _ []expectation) (tally, error) {
	i := f.calls
	f.calls++
	_, _ = io.Copy(io.Discard, stream)
	_, _ = fmt.Fprintf(w, "REPORT %s\n", label)
	var t tally
	if i < len(f.tallies) {
		t = f.tallies[i]
	}
	if f.errs != nil {
		return t, f.errs[i]
	}
	return t, nil
}

func TestRunPlanPrintsScopeInvocationsReportAndSummary(t *testing.T) {
	unit := roundPlan{invocations: []Invocation{{
		Round:    RoundUnit,
		Args:     unitArgs(4, "", []string{"./a"}),
		Packages: []string{"./a"},
	}}}
	testenv := roundPlan{invocations: []Invocation{{
		Round:    RoundTestenv,
		Args:     testenvArgs(4, "^(TestHook)$", []string{"./b"}),
		Packages: []string{"./b"},
		Named:    1,
	}}}
	ex := &fakeExec{responses: []fakeResponse{{stream: "{}"}, {stream: "{}"}}}
	rep := &fakeReport{tallies: []tally{{Ran: 5}, {Named: 1, Packages: []string{"./b"}, Ran: 2}}}
	var out bytes.Buffer

	code := runPlan("unit ./a\n", []roundSpec{
		{round: RoundUnit, plan: unit, label: "test"},
		{round: RoundTestenv, plan: testenv, label: "test-env"},
	}, ex.start, rep.report, &out, nil)
	if code != 0 {
		t.Fatalf("exit = %d, want 0:\n%s", code, out.String())
	}

	text := out.String()
	order := []string{"unit ./a\n", "scope: unit ./a", "REPORT test\n", "scope: testenv ./b", "REPORT test-env\n", "scope: named 1 tests in 1 packages, ran 7 tests"}
	last := -1
	for _, want := range order {
		idx := strings.Index(text, want)
		if idx < 0 {
			t.Fatalf("output does not contain %q:\n%s", want, text)
		}
		if idx <= last {
			t.Errorf("%q appears out of order:\n%s", want, text)
		}
		last = idx
	}
}

func TestRunPlanSumsTheLastLineOverInvocations(t *testing.T) {
	unit := roundPlan{invocations: []Invocation{
		{Round: RoundUnit, Packages: []string{"./a"}, Named: 1, Args: unitArgs(4, "^(TestA)$", []string{"./a"}), Expectations: []expectation{{pkg: "./a", test: "TestA"}}},
		{Round: RoundUnit, Packages: []string{"./a"}, Named: 1, Args: unitArgs(4, "^(TestB)$", []string{"./a"}), Expectations: []expectation{{pkg: "./a", test: "TestB"}}},
	}}
	ex := &fakeExec{responses: []fakeResponse{{stream: "{}"}, {stream: "{}"}}}
	rep := &fakeReport{tallies: []tally{{Ran: 3, Named: 1, Packages: []string{"./a"}}, {Ran: 4, Named: 1, Packages: []string{"./a"}}}}
	var out bytes.Buffer
	runPlan("", []roundSpec{{round: RoundUnit, plan: unit, label: "test"}}, ex.start, rep.report, &out, nil)
	if !strings.Contains(out.String(), "scope: named 2 tests in 1 packages, ran 7 tests") {
		t.Errorf("summary does not sum the invocations or unions their packages:\n%s", out.String())
	}
}

// TestRunPlanUnionsPackagesAcrossRounds checks that a package named in both the
// unit and testenv rounds counts once in the summary.
func TestRunPlanUnionsPackagesAcrossRounds(t *testing.T) {
	unit := roundPlan{invocations: []Invocation{{
		Round:    RoundUnit,
		Packages: []string{"./a"},
		Args:     unitArgs(4, "", []string{"./a"}),
	}}}
	testenv := roundPlan{invocations: []Invocation{{
		Round:    RoundTestenv,
		Packages: []string{"./a"},
		Tempdir:  true,
		Args:     testenvArgs(4, "^(TestHook)$", []string{"./a"}),
	}}}
	ex := &fakeExec{responses: []fakeResponse{{stream: "{}"}, {stream: "{}"}}}
	rep := &fakeReport{tallies: []tally{
		{Named: 1, Packages: []string{"./a"}, Ran: 1},
		{Named: 1, Packages: []string{"./a"}, Ran: 1},
	}}
	var out bytes.Buffer
	runPlan("", []roundSpec{
		{round: RoundUnit, plan: unit, label: "test"},
		{round: RoundTestenv, plan: testenv, label: "test-env"},
	}, ex.start, rep.report, &out, nil)
	if !strings.Contains(out.String(), "scope: named 2 tests in 1 packages, ran 2 tests") {
		t.Errorf("summary did not union the package across rounds:\n%s", out.String())
	}
}

func TestFailingInvocationDoesNotStopLaterOnes(t *testing.T) {
	unit := roundPlan{invocations: []Invocation{
		{Round: RoundUnit, Packages: []string{"./a"}, Args: unitArgs(4, "", []string{"./a"})},
		{Round: RoundUnit, Packages: []string{"./b"}, Args: unitArgs(4, "", []string{"./b"})},
	}}
	ex := &fakeExec{responses: []fakeResponse{{stream: "{}", waitErr: fmt.Errorf("failed")}, {stream: "{}"}}}
	rep := &fakeReport{tallies: []tally{{Ran: 1}, {Ran: 2}}}
	var out bytes.Buffer
	code := runPlan("", []roundSpec{{round: RoundUnit, plan: unit, label: "test"}}, ex.start, rep.report, &out, nil)
	if code == 0 {
		t.Error("exit = 0, want nonzero for a failed invocation")
	}
	if len(ex.calls) != 2 {
		t.Errorf("started %d invocations, want the second after the first failed", len(ex.calls))
	}
	if !strings.Contains(out.String(), "ran 3 tests") {
		t.Errorf("summary did not sum the second invocation:\n%s", out.String())
	}
}

func TestUnmetExpectationFailsTheRun(t *testing.T) {
	unit := roundPlan{invocations: []Invocation{{
		Round:    RoundUnit,
		Packages: []string{"./a"},
		Args:     unitArgs(4, "", []string{"./a"}),
	}}}
	ex := &fakeExec{responses: []fakeResponse{{stream: "{}"}}}
	rep := &fakeReport{errs: map[int]error{0: fmt.Errorf("expected ./a TestX, but it did not run")}}
	var out bytes.Buffer
	if code := runPlan("", []roundSpec{{round: RoundUnit, plan: unit, label: "test"}}, ex.start, rep.report, &out, nil); code == 0 {
		t.Error("exit = 0, want nonzero when a report met an unmet expectation")
	}
}

func TestUnitAllRunsNothingFails(t *testing.T) {
	unit := roundPlan{minOne: true, invocations: []Invocation{{
		Round:    RoundUnit,
		Packages: []string{"./..."},
		Args:     unitArgs(4, "", []string{"./..."}),
	}}}
	ex := &fakeExec{responses: []fakeResponse{{stream: "{}"}}}
	rep := &fakeReport{tallies: []tally{{Ran: 0}}}
	var out bytes.Buffer
	code := runPlan("unit ./...\n", []roundSpec{{round: RoundUnit, plan: unit, label: "test"}}, ex.start, rep.report, &out, nil)
	if code == 0 {
		t.Error("exit = 0, want nonzero when unit ./... ran no test")
	}
	if !strings.Contains(out.String(), "scope: unit ran no test") {
		t.Errorf("output does not say the round ran no test:\n%s", out.String())
	}
}

func TestE2EWithNoEntriesPrintsOneLine(t *testing.T) {
	ex := &fakeExec{}
	rep := &fakeReport{}
	var out bytes.Buffer
	code := runPlan("", []roundSpec{{
		round:     RoundE2E,
		plan:      roundPlan{},
		label:     "e2e",
		progress:  true,
		noEntries: "scope: no e2e entries; nothing to run",
	}}, ex.start, rep.report, &out, nil)
	if code != 0 {
		t.Errorf("exit = %d, want 0", code)
	}
	if !strings.Contains(out.String(), "scope: no e2e entries; nothing to run") {
		t.Errorf("output lacks the no-entries line:\n%s", out.String())
	}
	if strings.Contains(out.String(), "scope: named") {
		t.Errorf("no-entries output carries a zero summary line:\n%s", out.String())
	}
	if len(ex.calls) != 0 {
		t.Errorf("started %d invocations, want none", len(ex.calls))
	}
}

func TestArgsReachTheRunnerSeparately(t *testing.T) {
	long := "^(" + strings.Join(repeatName("TestX", 1000), "|") + ")$"
	if len(long) <= 4096 {
		t.Fatalf("the test regex is only %d bytes", len(long))
	}
	args := unitArgs(4, long, []string{"./p"})
	unit := roundPlan{invocations: []Invocation{{
		Round:        RoundUnit,
		Args:         args,
		Packages:     []string{"./p"},
		Named:        1000,
		Expectations: []expectation{{pkg: "./p", test: "TestX"}},
	}}}
	ex := &fakeExec{responses: []fakeResponse{{stream: "{}"}}}
	rep := &fakeReport{tallies: []tally{{Ran: 1}}}
	var out bytes.Buffer
	runPlan("", []roundSpec{{round: RoundUnit, plan: unit, label: "test"}}, ex.start, rep.report, &out, nil)

	if len(ex.calls) != 1 {
		t.Fatalf("started %d invocations, want 1", len(ex.calls))
	}
	got := ex.calls[0].Args
	if len(got) != len(args) {
		t.Fatalf("args = %v, want %v", got, args)
	}
	found := false
	for _, a := range got {
		if a == long {
			found = true
		}
	}
	if !found {
		t.Error("the long -run regex did not arrive as one argument")
	}
}

// repeatName returns n copies of name, each a little different so runRegex does
// not collapse them.
func repeatName(name string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%04d", name, i)
	}
	return out
}

func TestScopeErrorCallsNoRunner(t *testing.T) {
	path := writeScope(t, "unit ./missing\n")
	var stdout, stderr bytes.Buffer
	code := run([]string{"-mode", "test", "-scope", path}, &stdout, &stderr, newFakeLister())
	if code != 2 {
		t.Fatalf("exit = %d, want 2", code)
	}
	if strings.Contains(stdout.String(), "scope:") {
		t.Errorf("a refused scope reached the runner:\n%s", stdout.String())
	}
}

// TestRealReporterDrivesRealTestreport checks the real -expect and -tally
// wiring: testreport fails an unmet expectation naming the test, and a met one
// reads back nonzero Named and Ran in the tally.
func TestRealReporterDrivesRealTestreport(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatalf("filepath.Abs: %v", err)
	}
	streamJSON := `{"Action":"run","Package":"p","Test":"TestA"}` + "\n" +
		`{"Action":"pass","Package":"p","Test":"TestA"}` + "\n" +
		`{"Action":"pass","Package":"p"}` + "\n"
	r := realReporter{Dir: root, Timeout: 3 * time.Minute}

	var met bytes.Buffer
	got, err := r.report(&met, "test", false, strings.NewReader(streamJSON), []expectation{{pkg: "p", test: "TestA"}})
	if err != nil {
		t.Fatalf("met expectation failed: %v\n%s", err, met.String())
	}
	if got.Named == 0 || got.Ran == 0 {
		t.Errorf("tally = %+v, want nonzero Named and Ran", got)
	}
	// The runner sums the tally testreport writes; a renamed JSON field on
	// either side would leave Packages empty here while the summary reads zero.
	if len(got.Packages) != 1 || got.Packages[0] != "p" {
		t.Errorf("tally packages = %v, want [p]; the two tally structs disagree on the JSON field", got.Packages)
	}

	var unmet bytes.Buffer
	if _, err := r.report(&unmet, "test", false, strings.NewReader(streamJSON), []expectation{{pkg: "p", test: "TestMissing"}}); err == nil {
		t.Fatalf("unmet expectation did not fail; output:\n%s", unmet.String())
	}
	if !strings.Contains(unmet.String(), "expected p TestMissing, but it did not run") {
		t.Errorf("report does not name the unmet test:\n%s", unmet.String())
	}
}

// eofReader records whether it reached EOF, standing in for the pipe of a go
// test process that a report did not read.
type eofReader struct {
	r   *strings.Reader
	eof bool
}

func (e *eofReader) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err == io.EOF {
		e.eof = true
	}
	return n, err
}

// silentReport returns without reading the stream, as realReporter does when it
// cannot make its temporary directory.
type silentReport struct{}

func (silentReport) report(io.Writer, string, bool, io.Reader, []expectation) (tally, error) {
	return tally{}, fmt.Errorf("cannot make a temporary directory")
}

// TestRunPlanDrainsAnUnreadStream checks that a report which returned before
// reading cannot leave go test blocked on a full pipe.
func TestRunPlanDrainsAnUnreadStream(t *testing.T) {
	reader := &eofReader{r: strings.NewReader("{}")}
	unit := roundPlan{invocations: []Invocation{{
		Round:    RoundUnit,
		Packages: []string{"./a"},
		Args:     unitArgs(4, "", []string{"./a"}),
	}}}
	ex := &fakeExec{responses: []fakeResponse{{reader: reader}}}
	var out bytes.Buffer
	runPlan("", []roundSpec{{round: RoundUnit, plan: unit, label: "test"}}, ex.start, silentReport{}.report, &out, nil)
	if !reader.eof {
		t.Error("runPlan left the stream unread; go test would block on a full pipe")
	}
}

// TestScopeSignalsIncludeSIGHUP checks that the signals main notifies on include
// SIGHUP, so a hangup sent to the runner alone reaches the test binary.
func TestScopeSignalsIncludeSIGHUP(t *testing.T) {
	found := false
	for _, s := range scopeSignals {
		if s == syscall.SIGHUP {
			found = true
		}
	}
	if !found {
		t.Errorf("scopeSignals = %v, want SIGHUP", scopeSignals)
	}
}

// signalExec sends one signal during its first invocation and waits until the
// relay has recorded the stop, so the test does not race the relay goroutine.
type signalExec struct {
	relay *sigRelay
	sigs  chan os.Signal
	calls int
}

func (s *signalExec) start(Invocation, *pidBox) (io.Reader, func() error, error) {
	s.calls++
	if s.calls == 1 {
		s.sigs <- syscall.SIGTERM
		<-s.relay.stopped
	}
	return strings.NewReader("{}"), func() error { return nil }, nil
}

// TestRunPlanStopsAfterCurrentInvocationOnSignal checks that a signal ends the
// plan after the invocation running when it arrives: the next one does not
// start and the run is nonzero.
func TestRunPlanStopsAfterCurrentInvocationOnSignal(t *testing.T) {
	sigs := make(chan os.Signal)
	relay := newSigRelay(sigs)
	relay.start()
	defer relay.stop()

	unit := roundPlan{invocations: []Invocation{
		{Round: RoundUnit, Packages: []string{"./a"}, Args: unitArgs(4, "", []string{"./a"})},
		{Round: RoundUnit, Packages: []string{"./b"}, Args: unitArgs(4, "", []string{"./b"})},
	}}
	ex := &signalExec{relay: relay, sigs: sigs}
	rep := &fakeReport{tallies: []tally{{Ran: 1}, {Ran: 1}}}
	var out bytes.Buffer

	code := runPlan("", []roundSpec{{round: RoundUnit, plan: unit, label: "test"}}, ex.start, rep.report, &out, relay)
	if code == 0 {
		t.Error("exit = 0, want nonzero after a stop")
	}
	if ex.calls != 1 {
		t.Errorf("started %d invocations, want 1 (the signal stops the plan after the current one)", ex.calls)
	}
}

// TestHasUnitEntry checks that a scope with no unit entry is told apart from one
// whose tests only land in the testenv round.
func TestHasUnitEntry(t *testing.T) {
	cases := []struct {
		name string
		cs   *checkedScope
		want bool
	}{
		{"e2e only", &checkedScope{e2eNamed: map[string][]string{"./test/e2e": {"TestTop"}}}, false},
		{"unit all", &checkedScope{unitAll: true}, true},
		{"whole package", &checkedScope{unitWhole: []string{"./a"}}, true},
		{"named plain", &checkedScope{unitNamed: map[string][]string{"./a": {"TestA"}}}, true},
		{"named tagged only", &checkedScope{testenvNamed: map[string][]string{"./b": {"TestHook"}}}, true},
	}
	for _, tc := range cases {
		if got := hasUnitEntry(tc.cs); got != tc.want {
			t.Errorf("%s: hasUnitEntry = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestRunPrintsNoUnitEntryLine runs a scope with only an e2e entry through the
// command. The unit and testenv plans are empty, so nothing runs, but test-scope
// must say there is no unit entry and must not print a zero summary.
func TestRunPrintsNoUnitEntryLine(t *testing.T) {
	path := writeScope(t, "e2e ./test/e2e TestTop\n")
	var stdout, stderr bytes.Buffer
	code := run([]string{"-mode", "test", "-scope", path}, &stdout, &stderr, newFakeLister())
	if code != 0 {
		t.Fatalf("exit = %d, want 0; stderr:\n%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "scope: no unit entries; nothing to run") {
		t.Errorf("output lacks the no-unit-entries line:\n%s", stdout.String())
	}
	if strings.Contains(stdout.String(), "scope: named") {
		t.Errorf("output carries a zero summary line:\n%s", stdout.String())
	}
}

// TestScopeSignalHelper is the child the group-signal test starts. It begins a
// grandchild of its own; both wait for SIGTERM and record it. The test binary
// re-executes itself with -test.run selecting only this function, so a normal
// run skips it.
func TestScopeSignalHelper(t *testing.T) {
	if os.Getenv("TEST_SCOPE_SIGNAL_HELPER") != "1" {
		t.Skip("child process for the group-signal test")
	}
	dir := os.Getenv("TEST_SCOPE_SIGNAL_DIR")
	if os.Getenv("TEST_SCOPE_SIGNAL_GRANDCHILD") == "1" {
		recordSignal(dir, "grandchild")
		return
	}
	gc := exec.Command(os.Args[0], "-test.run=^TestScopeSignalHelper$")
	gc.Env = append(os.Environ(), "TEST_SCOPE_SIGNAL_GRANDCHILD=1")
	gc.Stdout = os.Stdout
	gc.Stderr = os.Stderr
	if err := gc.Start(); err != nil {
		os.Exit(2)
	}
	waitForFileOrExit(filepath.Join(dir, "grandchild.ready"))
	recordSignal(dir, "child")
	_ = gc.Wait()
}

// recordSignal reports the process is ready, waits for SIGTERM, and records it.
func recordSignal(dir, role string) {
	sigc := make(chan os.Signal, 1)
	signal.Notify(sigc, syscall.SIGTERM)
	if err := os.WriteFile(filepath.Join(dir, role+".ready"), nil, 0o644); err != nil {
		os.Exit(2)
	}
	select {
	case s := <-sigc:
		_ = os.WriteFile(filepath.Join(dir, role+".got"), []byte(s.String()), 0o644)
	case <-time.After(20 * time.Second):
		os.Exit(3)
	}
}

func waitForFileOrExit(path string) {
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	os.Exit(4)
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

// TestSendGroupSignalReachesTheChildGroup checks that sendGroupSignal reaches a
// process group, not one pid: the helper's grandchild, a member of the same
// group, must record the signal too.
func TestSendGroupSignalReachesTheChildGroup(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestScopeSignalHelper$")
	cmd.Env = append(os.Environ(), "TEST_SCOPE_SIGNAL_HELPER=1", "TEST_SCOPE_SIGNAL_DIR="+dir)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start the helper: %v", err)
	}
	waitForFile(t, filepath.Join(dir, "child.ready"))
	sendGroupSignal(cmd.Process.Pid, syscall.SIGTERM)
	_ = cmd.Wait()
	for _, role := range []string{"child", "grandchild"} {
		data, err := os.ReadFile(filepath.Join(dir, role+".got"))
		if err != nil {
			t.Errorf("%s did not record the signal: %v", role, err)
			continue
		}
		if strings.TrimSpace(string(data)) != "terminated" {
			t.Errorf("%s recorded %q, want terminated", role, strings.TrimSpace(string(data)))
		}
	}
}
