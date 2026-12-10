package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"
)

// noneScopeLine is what the runner prints for a scope whose only entry is
// none: both test-scope and e2e-scope say in one line that it names no test.
const noneScopeLine = "scope: none; the scope names no test"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, realLister{}))
}

// runNone reports that a none scope names no test and runs nothing.
func runNone(scopeText string, out io.Writer) int {
	return runPlan(scopeText, []roundSpec{{noEntries: noneScopeLine}}, realExecer{}.start, realReporter{}.report, out, nil)
}

// run is the whole command. It returns the process exit status so a test can
// call it directly and see the 2 a refused scope produces. go run reports any
// non-zero status as 1, so the Makefile maps a failed check to 2 itself.
func run(args []string, stdout, stderr io.Writer, l lister) int {
	fs := flag.NewFlagSet("test-scope", flag.ContinueOnError)
	fs.SetOutput(stderr)
	check := fs.Bool("check", false, "check the scope file and exit 0 or 2")
	scopePath := fs.String("scope", "", "scope file to check or run")
	mode := fs.String("mode", "test", "round to run: test (unit and testenv) or e2e")
	jobs := fs.Int("jobs", 0, "unit and testenv round -p and -parallel")
	e2eJobs := fs.Int("e2e-jobs", 0, "e2e round -p and -parallel")
	timeout := fs.String("timeout", "", "e2e go test -timeout")
	tier := fs.String("tier", "", "e2e tier: gate (the default) or full")
	fullTierPath := fs.String("full-tier", "scripts/e2e-shards/e2e-full-tier.txt", "full-tier list the gate tier skips")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	file := *scopePath
	if *check && file == "" && fs.NArg() == 1 {
		file = fs.Arg(0)
	}
	if file == "" {
		_, _ = fmt.Fprintln(stderr, "test-scope: no scope file: pass -scope <file> or a path after -check")
		return 2
	}
	if fs.NArg() > 0 && (!*check || *scopePath != "") {
		_, _ = fmt.Fprintf(stderr, "test-scope: unexpected argument %q\n", fs.Arg(0))
		return 2
	}

	data, err := os.ReadFile(file)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "test-scope: %v\n", err)
		return 2
	}

	cs, errs := checkScope(file, data, l)
	if len(errs) > 0 {
		for _, e := range errs {
			_, _ = fmt.Fprintf(stderr, "test-scope: %s\n", e)
		}
		return 2
	}
	if *check {
		return 0
	}

	// The runner keeps running through a terminal's interrupt so testreport can
	// print its summary after the child go test stops. Each invocation runs in
	// its own process group, so the relay forwards every signal, SIGINT
	// included, to that group; without it a hangup sent to the runner alone
	// would leave the child group running. The relay also stops the run after
	// the current invocation so its temporary directory is removed.
	signals := make(chan os.Signal, 4)
	signal.Notify(signals, scopeSignals...)
	defer signal.Stop(signals)
	relay := newSigRelay(signals)
	relay.start()
	defer relay.stop()

	opts := planOptions{UnitJobs: *jobs, E2EJobs: *e2eJobs, E2ETimeout: *timeout, Tier: *tier}
	switch *mode {
	case "test", "":
		if cs.none {
			return runNone(string(data), stdout)
		}
		if opts.UnitJobs <= 0 {
			opts.UnitJobs = 4
		}
		if !hasUnitEntry(cs) {
			specs := []roundSpec{{
				round:     RoundUnit,
				plan:      roundPlan{},
				label:     "test",
				noEntries: "scope: no unit entries; nothing to run",
			}}
			return runPlan(string(data), specs, realExecer{}.start, realReporter{}.report, stdout, relay)
		}
		unit, testenv, _ := buildPlan(cs, opts)
		specs := []roundSpec{
			{round: RoundUnit, plan: unit, label: "test"},
			{round: RoundTestenv, plan: testenv, label: "test-env"},
		}
		return runPlan(string(data), specs, realExecer{}.start, realReporter{}.report, stdout, relay)
	case "e2e":
		if cs.none {
			return runNone(string(data), stdout)
		}
		if opts.E2EJobs <= 0 {
			opts.E2EJobs = 4
		}
		if opts.E2ETimeout == "" {
			opts.E2ETimeout = "70m"
		}
		if opts.Tier == "" {
			opts.Tier = "gate"
		}
		// The report process must outlast the go test child, which -timeout
		// stops, so its bound follows E2E_TIMEOUT rather than a fixed default.
		e2eTimeout, err := time.ParseDuration(opts.E2ETimeout)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "test-scope: -timeout %q: %v\n", opts.E2ETimeout, err)
			return 2
		}
		if opts.Tier != "full" && opts.Tier != "gate" {
			_, _ = fmt.Fprintf(stderr, "test-scope: -tier must be gate or full, not %q\n", opts.Tier)
			return 2
		}
		if opts.Tier == "gate" {
			names, err := readFullTier(*fullTierPath)
			if err != nil {
				_, _ = fmt.Fprintf(stderr, "test-scope: %v\n", err)
				return 2
			}
			opts.FullTier = names
		}
		_, _, e2e := buildPlan(cs, opts)
		specs := []roundSpec{{
			round:     RoundE2E,
			plan:      e2e,
			label:     "e2e",
			progress:  true,
			noEntries: "scope: no e2e entries; nothing to run",
		}}
		reporter := realReporter{Timeout: e2eReportTimeout(e2eTimeout)}
		return runPlan(string(data), specs, realExecer{}.start, reporter.report, stdout, relay)
	default:
		_, _ = fmt.Fprintf(stderr, "test-scope: -mode must be test or e2e, not %q\n", *mode)
		return 2
	}
}

// readFullTier reads the test names of the full-tier list, whose lines are
// "<package> <test>".
func readFullTier(path string) ([]string, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		names = append(names, fields[1])
	}
	return names, nil
}
