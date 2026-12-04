package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
)

func init() {
	register("traced-exec", cmdTracedExec)
}

// traceDirEnv names the directory holding one trace per traced process. When it
// is empty the command execs the target directly, so a probe that does not
// trace runs the same command on macOS.
const traceDirEnv = "RS_TRACE_DIR"

// straceOptions starts the tracee rather than attaching to it, which needs no
// privilege under yama ptrace_scope=1. -D leaves the tracee the session's
// direct child with its own pid, so the adapter is still found by its command
// line and its parent is still the session. -I 1 leaves strace's fatal signals
// unblocked, so the probe can end the trace with a signal to the tracer in the
// same account; with the default for -o FILE PROG they would be blocked.
var straceOptions = []string{"-D", "-I", "1", "-f", "-qq", "-xx", "-s", "1048576"}

// traceSyscalls is the set rsprobe authwitness reads: the connect and the
// write that carries the auth line and the message. mcp-toggle adds signals so
// it can read the SIGKILL.
const traceSyscalls = "connect,write,writev,sendto,sendmsg,close"

// cmdTracedExec runs a command under strace when RS_TRACE_DIR names a
// directory, and directly otherwise. It replaces its own process, so the
// target keeps the pid the session started.
func cmdTracedExec(args []string) error {
	fs := flag.NewFlagSet("traced-exec", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	signals := fs.Bool("signals", false, "trace signal delivery")
	if err := fs.Parse(args); err != nil {
		return err
	}
	argv := fs.Args()
	if len(argv) == 0 {
		return errors.New("traced-exec requires a command after --")
	}

	dir := os.Getenv(traceDirEnv)
	if dir == "" {
		path, err := exec.LookPath(argv[0])
		if err != nil {
			return err
		}
		return syscall.Exec(path, argv, os.Environ())
	}
	return execTraced(dir, *signals, argv)
}

func execTraced(dir string, signals bool, target []string) error {
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return fmt.Errorf("%s %q is not a directory", traceDirEnv, dir)
	}
	// Fail visibly rather than run untraced when the variable is set.
	strace, err := exec.LookPath("strace")
	if err != nil {
		return fmt.Errorf("%s is set but strace cannot run: %w", traceDirEnv, err)
	}
	tracePath := filepath.Join(dir, fmt.Sprintf("%d.trace", os.Getpid()))
	args := append([]string{"strace"}, straceOptions...)
	if signals {
		// -ttt puts each line's epoch time in microseconds, the same clock as
		// sigstub's t_wall_ns, so mcp-toggle can measure intervals from it.
		args = append(args, "-ttt")
	} else {
		args = append(args, "-e", "signal=none")
	}
	args = append(args, "-e", "trace="+traceSyscalls, "-o", tracePath, "--")
	args = append(args, target...)
	return syscall.Exec(strace, args, os.Environ())
}
