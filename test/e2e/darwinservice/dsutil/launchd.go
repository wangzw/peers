//go:build e2e_darwin

package dsutil

import (
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

var pidPattern = regexp.MustCompile(`(?m)^\s*pid = (\d+)$`)

// Query reports launchctl print's output for a domain and label and whether
// the query succeeded. A caller whose domain needs privileges supplies its own
// query.
type Query func(domain, label string) (string, bool)

// LaunchctlPrint queries the caller's own launchd domain without privileges.
func LaunchctlPrint(domain, label string) (string, bool) {
	out, err := exec.Command("launchctl", "print", domain+"/"+label).CombinedOutput()
	return string(out), err == nil
}

// UserDomain returns the account's gui domain, failing when launchd has none.
func UserDomain(t *testing.T) string {
	t.Helper()
	uid := os.Getuid()
	domain := fmt.Sprintf("gui/%d", uid)
	if _, err := exec.Command("launchctl", "print", domain).Output(); err != nil {
		t.Fatalf("the runner has no %s, so a user install must fail", domain)
	}
	return domain
}

// PID returns the pid launchd reports for the job, or 0 when it is not loaded.
func PID(q Query, domain, label string) int {
	out, loaded := q(domain, label)
	if !loaded {
		return 0
	}
	match := pidPattern.FindStringSubmatch(out)
	if match == nil {
		return 0
	}
	pid, err := strconv.Atoi(match[1])
	if err != nil {
		return 0
	}
	return pid
}

// WaitForPID waits for launchd to start the job and returns its pid.
func WaitForPID(t *testing.T, q Query, domain, label string, bound time.Duration) int {
	t.Helper()
	var pid int
	WaitFor(t, bound, "launchd to start "+label+" in "+domain, func() (bool, string) {
		pid = PID(q, domain, label)
		return pid != 0, fmt.Sprintf("pid = %d", pid)
	})
	return pid
}

// WaitForNewPID waits for launchd to run the job with a pid other than old.
func WaitForNewPID(t *testing.T, q Query, domain, label string, old int, bound time.Duration) int {
	t.Helper()
	var pid int
	WaitFor(t, bound, fmt.Sprintf("launchd to replace pid %d in %s", old, domain), func() (bool, string) {
		pid = PID(q, domain, label)
		return pid != 0 && pid != old, fmt.Sprintf("pid = %d, want a pid different from %d", pid, old)
	})
	return pid
}

// WaitForGone waits for the job to disappear from domain.
func WaitForGone(t *testing.T, q Query, domain, label string, bound time.Duration) {
	t.Helper()
	WaitFor(t, bound, "the service to disappear from "+domain, func() (bool, string) {
		pid := PID(q, domain, label)
		return pid == 0, fmt.Sprintf("pid = %d", pid)
	})
}

// AssertUnloaded checks once, not by polling, that domain no longer knows the
// job: the service commands return only after the unload, so polling here
// would hide a missing wait.
func AssertUnloaded(t *testing.T, q Query, domain, label string) {
	t.Helper()
	if out, loaded := q(domain, label); loaded {
		t.Errorf("launchd still reports the service in %s after the command returned: %s", domain, strings.TrimSpace(out))
	}
}

var launchdArgumentsPattern = regexp.MustCompile(`(?ms)^\s*arguments = \{\n(.*?)^\s*\}`)

// launchdEnvironmentPattern captures the environment block of launchctl print;
// the line must start with "environment", so the inherited and default
// environment blocks do not match.
var launchdEnvironmentPattern = regexp.MustCompile(`(?ms)^\s*environment = \{\n(.*?)^\s*\}`)

// LaunchdArguments parses the arguments block of launchctl print's output.
func LaunchdArguments(out string) []string {
	match := launchdArgumentsPattern.FindStringSubmatch(out)
	if match == nil {
		return nil
	}
	var args []string
	for _, line := range strings.Split(match[1], "\n") {
		if line = strings.TrimSpace(line); line != "" {
			args = append(args, line)
		}
	}
	return args
}

// LaunchdEnvironment parses the environment block of launchctl print's output.
func LaunchdEnvironment(out string) map[string]string {
	match := launchdEnvironmentPattern.FindStringSubmatch(out)
	if match == nil {
		return nil
	}
	env := map[string]string{}
	for _, line := range strings.Split(match[1], "\n") {
		name, value, ok := strings.Cut(strings.TrimSpace(line), " => ")
		if ok {
			env[name] = value
		}
	}
	return env
}

// WaitForArguments waits for launchd to load want as the job's arguments.
func WaitForArguments(t *testing.T, q Query, domain, label, what string, want []string, bound time.Duration) {
	t.Helper()
	WaitFor(t, bound, what, func() (bool, string) {
		out, loaded := q(domain, label)
		if !loaded {
			return false, "the job is not loaded"
		}
		got := LaunchdArguments(out)
		return slices.Equal(got, want), fmt.Sprintf("arguments = %q", got)
	})
}

// WaitForEnvironment waits for launchd to load name=want in the job's
// environment.
func WaitForEnvironment(t *testing.T, q Query, domain, label, name, want string, bound time.Duration) {
	t.Helper()
	WaitFor(t, bound, "launchd to load "+name+"="+want, func() (bool, string) {
		out, loaded := q(domain, label)
		if !loaded {
			return false, "the job is not loaded"
		}
		env := LaunchdEnvironment(out)
		return env[name] == want, fmt.Sprintf("%s = %q", name, env[name])
	})
}
