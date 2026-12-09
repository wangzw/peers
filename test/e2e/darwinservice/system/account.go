//go:build e2e_darwin

package system

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/darwinservice/dsutil"
	"github.com/wangzw/peers/test/e2e/darwinservice/sysfixture"
)

// runAs starts name with args as acct. The child's environment is the test's
// with HOME, USER and LOGNAME replaced, and its credential is the account's uid
// and primary gid with the primary gid alone as groups: the system Broker reads
// only the uid and gid of a caller, the helper resolves the account's groups
// itself, and macOS refuses more than 16 groups in setgroups.
// REQ-broker-config-096: the system-level macOS service runs as root; this
// helper drops to the account it serves.
func runAs(t *testing.T, acct sysfixture.Account, name string, args ...string) dsutil.Result {
	t.Helper()
	return runCmdAs(t, acct, name, args, exec.Command(name, args...))
}

// runAsProgram is runAs with name's argv[0] set to prog, so the binary selects
// prog's command tree without a link.
func runAsProgram(t *testing.T, acct sysfixture.Account, name, prog string, args ...string) dsutil.Result {
	t.Helper()
	return runCmdAs(t, acct, name, args, progname.Command(context.Background(), name, prog, args...))
}

func runCmdAs(t *testing.T, acct sysfixture.Account, name string, args []string, cmd *exec.Cmd) dsutil.Result {
	t.Helper()
	cmd.Env = accountEnv(acct)
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{
		Uid:    uint32(acct.UID),
		Gid:    uint32(acct.GID),
		Groups: []uint32{uint32(acct.GID)},
	}}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	res := dsutil.Result{Stdout: stdout.String(), Stderr: stderr.String()}
	if err == nil {
		return res
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running %s %v as %s: %v", name, args, acct.Name, err)
	}
	res.ExitCode = exitErr.ExitCode()
	return res
}

func accountEnv(acct sysfixture.Account) []string {
	env := os.Environ()
	out := make([]string, 0, len(env)+3)
	for _, entry := range env {
		if name, _, ok := strings.Cut(entry, "="); ok {
			switch name {
			case "HOME", "USER", "LOGNAME":
				continue
			}
		}
		out = append(out, entry)
	}
	return append(out,
		"HOME="+acct.Home,
		"USER="+acct.Name,
		"LOGNAME="+acct.Name,
	)
}
