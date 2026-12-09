//go:build e2e_darwin

// Package dsutil holds the helpers the user-level and system-level macOS
// service tests share. Nothing here escalates privileges or reads a root-owned
// path; launchd queries take the domain and label from the caller, and a
// caller whose domain needs privileges supplies its own query.
package dsutil

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/progname"
)

// Result is a finished command's output and exit status.
type Result struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

// Run runs name with args and returns its output. A non-zero exit status is
// reported in Result; failing to start the command fails the test.
func Run(t *testing.T, name string, args ...string) Result {
	t.Helper()
	return runCmd(t, name, args, exec.Command(name, args...))
}

// RunProgram runs client as prog, so the binary selects prog's command tree
// without a link. A non-zero exit status is reported in Result; failing to start
// the command fails the test.
func RunProgram(t *testing.T, client, prog string, args ...string) Result {
	t.Helper()
	return runCmd(t, client, args, progname.Command(context.Background(), client, prog, args...))
}

func runCmd(t *testing.T, name string, args []string, cmd *exec.Cmd) Result {
	t.Helper()
	out, err := cmd.Output()
	res := Result{Stdout: string(out)}
	if err == nil {
		return res
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running %s %v: %v", name, args, err)
	}
	res.ExitCode = exitErr.ExitCode()
	res.Stderr = string(exitErr.Stderr)
	return res
}

// RunWithin runs name with args under a deadline, so a stuck command fails the
// test with its output instead of hanging it.
func RunWithin(t *testing.T, bound time.Duration, name string, args ...string) Result {
	t.Helper()
	return RunWithinEnv(t, bound, nil, name, args...)
}

// RunWithinEnv is RunWithin with extra environment entries appended to the
// test's environment.
func RunWithinEnv(t *testing.T, bound time.Duration, env []string, name string, args ...string) Result {
	t.Helper()
	return runWithin(t, bound, env, name, args, func(ctx context.Context, env []string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, name, args...)
		cmd.Env = append(os.Environ(), env...)
		return cmd
	})
}

// RunWithinEnvProgram is RunWithinEnv that runs client as prog, so the binary
// selects prog's command tree without a link.
func RunWithinEnvProgram(t *testing.T, bound time.Duration, env []string, client, prog string, args ...string) Result {
	t.Helper()
	return runWithin(t, bound, env, client, args, func(ctx context.Context, env []string) *exec.Cmd {
		cmd := progname.Command(ctx, client, prog, args...)
		cmd.Env = append(os.Environ(), env...)
		return cmd
	})
}

func runWithin(t *testing.T, bound time.Duration, env []string, name string, args []string, build func(context.Context, []string) *exec.Cmd) Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()

	cmd := build(ctx, env)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	res := Result{Stdout: stdout.String(), Stderr: stderr.String()}
	if err == nil {
		return res
	}
	if ctx.Err() != nil {
		t.Fatalf("running %s %v did not finish within %s\nstdout:\n%s\nstderr:\n%s",
			name, args, bound, res.Stdout, res.Stderr)
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running %s %v: %v", name, args, err)
	}
	res.ExitCode = exitErr.ExitCode()
	return res
}
