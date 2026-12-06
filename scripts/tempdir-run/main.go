// Command tempdir-run runs a command under temporary directories it owns.
//
// A recursive deletion names only fixed literal absolute paths (CLAUDE.md,
// "Recursive deletion"). Work whose file names a shell script cannot list in
// advance therefore runs under this program rather than in a shell temporary
// directory: the program creates one directory per -env NAME with os.MkdirTemp,
// runs COMMAND with each NAME set to its directory, and removes exactly the
// paths its own os.MkdirTemp calls returned. The shell it starts deletes
// nothing.
//
// Usage:
//
//	tempdir-run -env NAME [-env NAME ...] -- COMMAND [ARG ...]
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"regexp"
	"strings"
	"syscall"

	"github.com/wangzw/peers/internal/procsig"
)

// envName is the shape of a NAME that can be set in COMMAND's environment.
var envName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// tempPattern keeps a directory name no longer than mktemp -d's default
// tmp.XXXXXXXXXX, so a Unix socket path under it keeps its length.
const tempPattern = "tmp.*"

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// printf writes one line to w and ignores the error, as a closed stderr is not
// a failure of the work.
func printf(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, format, args...)
}

// envNames collects repeated -env flags.
type envNames []string

func (n *envNames) String() string { return strings.Join(*n, ",") }

func (n *envNames) Set(value string) error {
	*n = append(*n, value)
	return nil
}

// run does the work and returns the process status: COMMAND's status, 128 plus
// the signal number when a signal ended COMMAND, 1 when a directory could not
// be removed although COMMAND succeeded, or 2 for a usage or setup failure.
func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("tempdir-run", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.Usage = func() {
		_, _ = fmt.Fprintln(stderr, "usage: tempdir-run -env NAME [-env NAME ...] -- COMMAND [ARG ...]")
	}
	var names envNames
	flags.Var(&names, "env", "name of an environment variable set to a fresh temporary directory (repeatable)")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if err := validateNames(names); err != nil {
		printf(stderr, "tempdir-run: %v\n", err)
		return 2
	}
	command := flags.Args()
	if len(command) == 0 {
		flags.Usage()
		return 2
	}

	// Signals are registered before any directory is made and before COMMAND
	// starts, so a signal that arrives early is buffered and still reaches
	// COMMAND.
	sigs := make(chan os.Signal, 4)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGINT)
	defer signal.Stop(sigs)

	dirs, status := createDirs(names, stderr)
	if status != 0 {
		return status
	}
	env := childEnv(names, dirs)

	cmd := exec.Command(command[0], command[1:]...)
	cmd.Env = env
	cmd.Stdin = stdin
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		removeDirs(dirs, stderr)
		printf(stderr, "tempdir-run: cannot start %s: %v\n", command[0], err)
		return 2
	}

	done := make(chan struct{})
	go relaySignals(sigs, cmd.Process.Pid, done)
	status = waitStatus(cmd, command[0], stderr)
	close(done)

	if !removeDirs(dirs, stderr) && status == 0 {
		status = 1
	}
	return status
}

// validateNames reports the first usage error in the -env values.
func validateNames(names []string) error {
	if len(names) == 0 {
		return errors.New("at least one -env NAME is required")
	}
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if !envName.MatchString(name) {
			return fmt.Errorf("%q is not a valid environment variable name", name)
		}
		if seen[name] {
			return fmt.Errorf("-env %s is given more than once", name)
		}
		seen[name] = true
	}
	return nil
}

// createDirs makes one directory per name. On failure it removes the
// directories it already made and returns status 2.
func createDirs(names []string, stderr io.Writer) ([]string, int) {
	dirs := make([]string, 0, len(names))
	for _, name := range names {
		dir, err := os.MkdirTemp("", tempPattern)
		if err != nil {
			removeDirs(dirs, stderr)
			printf(stderr, "tempdir-run: cannot create a temporary directory for %s: %v\n", name, err)
			return nil, 2
		}
		dirs = append(dirs, dir)
	}
	return dirs, 0
}

// childEnv builds COMMAND's environment: the inherited one without the names
// this program sets, then each NAME set to its directory.
func childEnv(names, dirs []string) []string {
	replaced := make(map[string]bool, len(names))
	for _, name := range names {
		replaced[name] = true
	}
	env := make([]string, 0, len(os.Environ())+len(dirs))
	for _, kv := range os.Environ() {
		key := kv
		if i := strings.IndexByte(kv, '='); i >= 0 {
			key = kv[:i]
		}
		if replaced[key] {
			continue
		}
		env = append(env, kv)
	}
	for i, name := range names {
		env = append(env, name+"="+dirs[i])
	}
	return env
}

// relaySignals forwards SIGTERM and SIGHUP from sigs to COMMAND through
// procsig, which refuses a pid that cannot name one process. SIGINT is not
// forwarded: COMMAND shares this program's process group, so a terminal's
// SIGINT reaches it directly, and this program waits for it instead of exiting
// first. The goroutine returns when done is closed.
func relaySignals(sigs <-chan os.Signal, pid int, done <-chan struct{}) {
	for {
		select {
		case sig := <-sigs:
			term, ok := sig.(syscall.Signal)
			if !ok || term == syscall.SIGINT {
				continue
			}
			_ = procsig.SendSignal(pid, term)
		case <-done:
			return
		}
	}
}

// waitStatus waits for COMMAND and returns the status this program exits with.
func waitStatus(cmd *exec.Cmd, name string, stderr io.Writer) int {
	err := cmd.Wait()
	if err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		printf(stderr, "tempdir-run: waiting for %s: %v\n", name, err)
		return 1
	}
	if status, ok := exitErr.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return 128 + int(status.Signal())
	}
	return exitErr.ExitCode()
}

// removeDirs removes every directory the program created. It reports each
// failure and returns false when one occurred.
func removeDirs(dirs []string, stderr io.Writer) bool {
	ok := true
	for _, dir := range dirs {
		if err := os.RemoveAll(dir); err != nil {
			printf(stderr, "tempdir-run: cannot remove %s: %v\n", dir, err)
			ok = false
		}
	}
	return ok
}
