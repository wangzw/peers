package helper

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/wangzw/peers/internal/broker/helperpb"
	"github.com/wangzw/peers/internal/broker/lookupgate"
	"golang.org/x/sys/unix"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func accessTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func skipUnlessAccessChecksAreMeaningful(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("access checks are meaningful only for a non-root account; covered by test/e2e/system")
	}
}

func writeAccessTestFile(t *testing.T, dir, name string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
	return path
}

func runAccessCheck(t *testing.T, req *helperpb.AccessCheckRequest) (*helperpb.AccessCheckResponse, error) {
	t.Helper()
	var in bytes.Buffer
	if err := newMsgWriter(&in).write(req); err != nil {
		t.Fatalf("encoding request: %v", err)
	}
	var out bytes.Buffer
	if err := RunAccessCheck(&in, &out); err != nil {
		return nil, err
	}
	var resp helperpb.AccessCheckResponse
	if err := newMsgReader(&out).read(&resp); err != nil {
		t.Fatalf("decoding response: %v", err)
	}
	return &resp, nil
}

// TestRunAccessCheckReadWrite checks that read and write checks agree with the
// file mode.
func TestRunAccessCheckReadWrite(t *testing.T) {
	skipUnlessAccessChecksAreMeaningful(t)

	dir := t.TempDir()
	cases := []struct {
		name  string
		mode  os.FileMode
		read  bool
		write bool
	}{
		{"read-only", 0o400, true, false},
		{"read-write", 0o600, true, true},
		{"owner-rwx-other-rwx", 0o757, true, true},
		{"owner-rwx-group-rx", 0o750, true, true},
		{"none", 0o000, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeAccessTestFile(t, dir, tc.name, tc.mode)
			checks := []struct {
				name   string
				access helperpb.Access
				want   bool
			}{
				{"read", helperpb.Access_ACCESS_READ, tc.read},
				{"write", helperpb.Access_ACCESS_WRITE, tc.write},
			}
			for _, check := range checks {
				resp, err := runAccessCheck(t, &helperpb.AccessCheckRequest{
					ProtocolVersion: helperpb.ProtocolVersion,
					Path:            path,
					Access:          check.access,
				})
				if err != nil {
					t.Fatalf("%s: %v", check.name, err)
				}
				if got := resp.GetAllowed(); got != check.want {
					t.Errorf("%s: allowed = %v, want %v", check.name, got, check.want)
				}
				if got := resp.GetError(); got != "" {
					t.Errorf("%s: error = %q, want empty", check.name, got)
				}
			}
		})
	}
}

// TestRunAccessCheckMissingFileDenied checks that a missing file is a denial,
// not a failed check.
func TestRunAccessCheckMissingFileDenied(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.yaml")
	resp, err := runAccessCheck(t, &helperpb.AccessCheckRequest{
		ProtocolVersion: helperpb.ProtocolVersion,
		Path:            path,
		Access:          helperpb.Access_ACCESS_READ,
	})
	if err != nil {
		t.Fatalf("RunAccessCheck: %v", err)
	}
	if resp.GetAllowed() {
		t.Error("allowed = true for a missing file, want false")
	}
	if got := resp.GetError(); got != "" {
		t.Errorf("error = %q, want empty: a missing file is a denial, not a failed check", got)
	}
}

// TestRunAccessCheckPathTooLongIsError checks that a path the kernel refuses
// for its length is a failed check, not a denial.
func TestRunAccessCheckPathTooLongIsError(t *testing.T) {
	resp, err := runAccessCheck(t, &helperpb.AccessCheckRequest{
		ProtocolVersion: helperpb.ProtocolVersion,
		Path:            strings.Repeat("a", 4097),
		Access:          helperpb.Access_ACCESS_READ,
	})
	if err != nil {
		t.Fatalf("RunAccessCheck: %v", err)
	}
	if resp.GetAllowed() {
		t.Error("allowed = true for a path the kernel cannot resolve, want false")
	}
	if got := resp.GetError(); got == "" {
		t.Error("error is empty, want the kernel's reason: a failed check is not a denial")
	}
}

// TestRunAccessCheckReportsUID checks that the response carries the process's
// uid and the protocol version.
func TestRunAccessCheckReportsUID(t *testing.T) {
	resp, err := runAccessCheck(t, &helperpb.AccessCheckRequest{
		ProtocolVersion: helperpb.ProtocolVersion,
		Path:            filepath.Join(t.TempDir(), "config.yaml"),
		Access:          helperpb.Access_ACCESS_READ,
	})
	if err != nil {
		t.Fatalf("RunAccessCheck: %v", err)
	}
	if got, want := resp.GetUid(), uint32(os.Getuid()); got != want {
		t.Errorf("uid = %d, want %d", got, want)
	}
	if got := resp.GetProtocolVersion(); got != helperpb.ProtocolVersion {
		t.Errorf("protocol version = %d, want %d", got, helperpb.ProtocolVersion)
	}
}

// TestRunAccessCheckRejectsBadRequest checks that an unsupported protocol
// version or an unspecified access is refused with an error.
func TestRunAccessCheckRejectsBadRequest(t *testing.T) {
	cases := []struct {
		name string
		req  *helperpb.AccessCheckRequest
	}{
		{
			name: "wrong protocol version",
			req: &helperpb.AccessCheckRequest{
				ProtocolVersion: helperpb.ProtocolVersion + 1,
				Path:            "/config.yaml",
				Access:          helperpb.Access_ACCESS_READ,
			},
		},
		{
			name: "unspecified access",
			req: &helperpb.AccessCheckRequest{
				ProtocolVersion: helperpb.ProtocolVersion,
				Path:            "/config.yaml",
				Access:          helperpb.Access_ACCESS_UNSPECIFIED,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := runAccessCheck(t, tc.req)
			if err != nil {
				t.Fatalf("RunAccessCheck: %v", err)
			}
			if resp.GetAllowed() {
				t.Error("allowed = true, want false for a bad request")
			}
			if got := resp.GetError(); got == "" {
				t.Error("error is empty, want the reason for the rejection")
			}
			if got := resp.GetUid(); got != uint32(os.Getuid()) {
				t.Errorf("uid = %d, want %d", got, uint32(os.Getuid()))
			}
		})
	}
}

// TestRunAccessCheckEmptyInputIsError checks that reading no request fails and
// writes no response.
func TestRunAccessCheckEmptyInputIsError(t *testing.T) {
	var out bytes.Buffer
	err := RunAccessCheck(bytes.NewReader(nil), &out)
	if err == nil {
		t.Fatal("RunAccessCheck on empty stdin returned nil, want an error")
	}
	if out.Len() != 0 {
		t.Errorf("wrote %d bytes after failing to read a request, want 0", out.Len())
	}
}

func countingStart(inner func(context.Context, Account) (*Process, error)) (func(context.Context, Account) (*Process, error), *atomic.Int32) {
	var count atomic.Int32
	return func(ctx context.Context, acct Account) (*Process, error) {
		count.Add(1)
		return inner(ctx, acct)
	}, &count
}

func pipeStart(t *testing.T, respond func(*helperpb.AccessCheckRequest) (*helperpb.AccessCheckResponse, bool)) (func(context.Context, Account) (*Process, error), *atomic.Int32) {
	t.Helper()
	var kills atomic.Int32
	start := func(context.Context, Account) (*Process, error) {
		reqR, reqW := io.Pipe()
		respR, respW := io.Pipe()
		go func() {
			var req helperpb.AccessCheckRequest
			if err := newMsgReader(reqR).read(&req); err != nil {
				return
			}
			resp, ok := respond(&req)
			if !ok {
				return
			}
			_ = newMsgWriter(respW).write(resp)
		}()
		kill := func() error {
			kills.Add(1)
			_ = reqW.Close()
			_ = respW.Close()
			return nil
		}
		return &Process{
			Stdin:  reqW,
			Stdout: respR,
			Wait:   func() error { return nil },
			Kill:   kill,
		}, nil
	}
	return start, &kills
}

// TestAccessCheckCommandExecsAsRootWithAccountIdentity checks that the command
// execs as root with the account identity in the environment and no stderr.
func TestAccessCheckCommandExecsAsRootWithAccountIdentity(t *testing.T) {
	acct := Account{
		Name:   "alice",
		UID:    1001,
		GID:    1002,
		Groups: []uint32{27, 109, 1002},
		Home:   "/home/alice",
	}
	cmd := accessCheckCommand("/usr/bin/peers", acct)

	if cmd.SysProcAttr == nil {
		t.Fatal("SysProcAttr is nil")
	}
	if cmd.SysProcAttr.Credential != nil {
		t.Errorf("Credential = %+v, want nil: the check must exec as root and drop only its effective identity",
			cmd.SysProcAttr.Credential)
	}
	if cmd.Stderr != nil {
		t.Error("Stderr is set, want nil so the child cannot write into the Broker's log")
	}

	wantEnv := []string{
		"HOME=/home/alice",
		"USER=alice",
		"LOGNAME=alice",
		"PATH=/usr/bin:/bin:/usr/sbin:/sbin",
		accessCheckUIDEnv + "=1001",
		accessCheckGIDEnv + "=1002",
		accessCheckGroupsEnv + "=27,109,1002",
	}
	if !slices.Equal(cmd.Env, wantEnv) {
		t.Errorf("Env = %q, want %q", cmd.Env, wantEnv)
	}
}

// TestCheckSpawnsEveryCall checks that each Check runs its own process and no
// result is cached.
func TestCheckSpawnsEveryCall(t *testing.T) {
	skipUnlessAccessChecksAreMeaningful(t)

	path := writeAccessTestFile(t, t.TempDir(), "config.yaml", 0o400)
	start, calls := countingStart(testExecStart(t, "access-check"))
	checker := &AccessChecker{Start: start, Logger: accessTestLogger()}
	uid := uint32(os.Getuid())

	want := []bool{true, false, false}
	for i, wantAllowed := range want {
		if i == 1 {
			if err := os.Chmod(path, 0o000); err != nil {
				t.Fatalf("chmod: %v", err)
			}
		}
		allowed, err := checker.Check(context.Background(), uid, path, AccessRead)
		if err != nil {
			t.Fatalf("check %d: %v", i+1, err)
		}
		if allowed != wantAllowed {
			t.Errorf("check %d: allowed = %v, want %v", i+1, allowed, wantAllowed)
		}
	}
	if got := calls.Load(); got != 3 {
		t.Errorf("started %d check processes, want 3: results must not be cached", got)
	}
}

// TestCheckUnknownAccountDenied checks that a uid with no account entry is
// denied without a process and logs access_check_unknown_account.
func TestCheckUnknownAccountDenied(t *testing.T) {
	var started atomic.Int32
	var logBuf bytes.Buffer
	checker := &AccessChecker{
		Lookup: func(uint32) (Account, error) {
			return Account{}, fmt.Errorf("account database: %w", ErrNoAccount)
		},
		Start: func(context.Context, Account) (*Process, error) {
			started.Add(1)
			return nil, errors.New("must not start a check process")
		},
		Logger: slog.New(slog.NewTextHandler(&logBuf, nil)),
	}

	allowed, err := checker.Check(context.Background(), 424242, "/config.yaml", AccessRead)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if allowed {
		t.Error("allowed = true for a nonexistent account, want false")
	}
	if started.Load() != 0 {
		t.Error("started a check process for a nonexistent account")
	}
	if !strings.Contains(logBuf.String(), "access_check_unknown_account") {
		t.Errorf("log %q does not record msg=access_check_unknown_account", logBuf.String())
	}
}

// TestCheckUIDMismatchIsError checks that a result reported by another uid is
// an error.
func TestCheckUIDMismatchIsError(t *testing.T) {
	uid := uint32(os.Getuid())
	start, _ := pipeStart(t, func(*helperpb.AccessCheckRequest) (*helperpb.AccessCheckResponse, bool) {
		return &helperpb.AccessCheckResponse{
			ProtocolVersion: helperpb.ProtocolVersion,
			Uid:             uid + 1,
			Allowed:         true,
		}, true
	})
	checker := &AccessChecker{Start: start, Timeout: time.Second, Logger: accessTestLogger()}

	allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
	if err == nil {
		t.Fatalf("Check = (%v, nil), want an error: the result came from another account", allowed)
	}
}

// TestCheckTimeout checks that a check gives up at its timeout and kills the
// process.
func TestCheckTimeout(t *testing.T) {
	uid := uint32(os.Getuid())
	start, kills := pipeStart(t, func(*helperpb.AccessCheckRequest) (*helperpb.AccessCheckResponse, bool) {
		return nil, false
	})
	const timeout = 100 * time.Millisecond
	checker := &AccessChecker{Start: start, Timeout: timeout, Logger: accessTestLogger()}

	// The check must give up at its own timeout. Waiting that bound plus the
	// package fallback catches a check that ignores the timeout without making
	// the assertion depend on scheduling.
	type result struct {
		allowed bool
		err     error
	}
	done := make(chan result, 1)
	go func() {
		allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
		done <- result{allowed, err}
	}()
	var res result
	select {
	case res = <-done:
	case <-time.After(timeout + processTimeout):
		t.Fatalf("Check did not give up near the %v timeout", timeout)
	}
	if res.err == nil {
		t.Fatalf("Check = (%v, nil), want a timeout error", res.allowed)
	}
	if kills.Load() == 0 {
		t.Error("the check process was not killed on timeout")
	}
}

// TestCheckRealProcess checks the real access-check subcommand against a
// read-only file.
func TestCheckRealProcess(t *testing.T) {
	skipUnlessAccessChecksAreMeaningful(t)

	path := writeAccessTestFile(t, t.TempDir(), "config.yaml", 0o400)
	checker := &AccessChecker{Start: testExecStart(t, "access-check"), Logger: accessTestLogger()}
	uid := uint32(os.Getuid())

	allowed, err := checker.Check(context.Background(), uid, path, AccessRead)
	if err != nil {
		t.Fatalf("read check: %v", err)
	}
	if !allowed {
		t.Error("read check on a 0400 file = false, want true")
	}

	allowed, err = checker.Check(context.Background(), uid, path, AccessWrite)
	if err != nil {
		t.Fatalf("write check: %v", err)
	}
	if allowed {
		t.Error("write check on a 0400 file = true, want false")
	}
}

// TestCheckWithoutExecutableIsError checks that a checker with no Exe and no
// Start fails.
func TestCheckWithoutExecutableIsError(t *testing.T) {
	checker := &AccessChecker{Logger: accessTestLogger()}
	allowed, err := checker.Check(context.Background(), uint32(os.Getuid()), "/config.yaml", AccessRead)
	if err == nil {
		t.Fatalf("Check = (%v, nil), want an error when neither Exe nor Start is set", allowed)
	}
}

// TestCheckHelperReportedErrorIsError checks that an error the check process
// reports is a failed check, not a denial.
func TestCheckHelperReportedErrorIsError(t *testing.T) {
	uid := uint32(os.Geteuid())
	start, _ := pipeStart(t, func(*helperpb.AccessCheckRequest) (*helperpb.AccessCheckResponse, bool) {
		return &helperpb.AccessCheckResponse{
			ProtocolVersion: helperpb.ProtocolVersion,
			Uid:             uid,
			Error:           "boom",
		}, true
	})
	checker := &AccessChecker{
		Lookup:  func(uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
		Start:   start,
		Timeout: time.Second,
		Logger:  accessTestLogger(),
	}

	allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
	if err == nil {
		t.Fatalf("Check = (%v, nil), want the check process's error", allowed)
	}
	if !strings.Contains(err.Error(), "boom") {
		t.Errorf("Check error = %v, want it to carry %q", err, "boom")
	}
	if allowed {
		t.Error("allowed = true when the check process reported an error")
	}
}

// TestCheckErrorIsNotAllowed checks that a response carrying an error is never
// an allow, even with Allowed true.
func TestCheckErrorIsNotAllowed(t *testing.T) {
	uid := uint32(os.Geteuid())
	start, _ := pipeStart(t, func(*helperpb.AccessCheckRequest) (*helperpb.AccessCheckResponse, bool) {
		return &helperpb.AccessCheckResponse{
			ProtocolVersion: helperpb.ProtocolVersion,
			Uid:             uid,
			Allowed:         true,
			Error:           "boom",
		}, true
	})
	checker := &AccessChecker{
		Lookup:  func(uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
		Start:   start,
		Timeout: time.Second,
		Logger:  accessTestLogger(),
	}

	allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
	if err == nil {
		t.Fatalf("Check = (%v, nil), want the reported error", allowed)
	}
	if allowed {
		t.Error("allowed = true when the response carried an error")
	}
}

// TestCheckLookupFailureIsError checks that an account lookup failure fails the
// check without spawning a process.
func TestCheckLookupFailureIsError(t *testing.T) {
	var started atomic.Int32
	checker := &AccessChecker{
		Lookup: func(uint32) (Account, error) { return Account{}, errors.New("group db") },
		Start: func(context.Context, Account) (*Process, error) {
			started.Add(1)
			return nil, errors.New("must not start a check process")
		},
		Logger: accessTestLogger(),
	}

	allowed, err := checker.Check(context.Background(), 424242, "/config.yaml", AccessRead)
	if err == nil {
		t.Fatalf("Check = (%v, nil), want the account lookup error", allowed)
	}
	if !strings.Contains(err.Error(), "group db") {
		t.Errorf("Check error = %v, want it to carry %q", err, "group db")
	}
	if got := started.Load(); got != 0 {
		t.Errorf("started %d check processes, want 0 after a failed lookup", got)
	}
}

func inProcessStart(t *testing.T) func(context.Context, Account) (*Process, error) {
	t.Helper()
	return func(context.Context, Account) (*Process, error) {
		reqR, reqW := io.Pipe()
		respR, respW := io.Pipe()
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = RunAccessCheck(reqR, respW)
			_ = respW.Close()
		}()
		return &Process{
			Stdin:  reqW,
			Stdout: respR,
			Wait:   func() error { <-done; return nil },
			Kill:   func() error { _ = reqW.Close(); _ = respW.Close(); return nil },
		}, nil
	}
}

// TestCheckFaccessat2RefusedIsError checks that a kernel refusing faccessat2
// makes the check fail instead of falling back to the permission bits.
func TestCheckFaccessat2RefusedIsError(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{"ENOSYS", unix.ENOSYS},
		{"EPERM", unix.EPERM},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			restore := accessCheckSyscall
			accessCheckSyscall = func(string, uint32) error { return tc.err }
			t.Cleanup(func() { accessCheckSyscall = restore })

			uid := uint32(os.Geteuid())
			checker := &AccessChecker{
				Lookup:  func(uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
				Start:   inProcessStart(t),
				Timeout: time.Second,
				Logger:  accessTestLogger(),
			}

			allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
			if err == nil {
				t.Fatalf("Check = (%v, nil), want an error when faccessat2 is refused", allowed)
			}
			if !strings.Contains(err.Error(), tc.err.Error()) {
				t.Errorf("Check error = %v, want it to carry %q", err, tc.err.Error())
			}
			if allowed {
				t.Error("allowed = true when faccessat2 is refused")
			}
		})
	}
}

// TestBecomeAccountSkipsTheCurrentIdentity checks that a check for the current
// effective identity does not touch the group table.
func TestBecomeAccountSkipsTheCurrentIdentity(t *testing.T) {
	groups := make([]uint32, 64)
	for i := range groups {
		groups[i] = uint32(i)
	}
	if err := becomeAccount(uint32(os.Geteuid()), uint32(os.Getegid()), groups); err != nil {
		t.Fatalf("becomeAccount for the current identity: %v", err)
	}
}

// TestBecomeAccountRejectsADifferentGID checks that an equal uid alone does not
// skip the switch.
func TestBecomeAccountRejectsADifferentGID(t *testing.T) {
	skipUnlessAccessChecksAreMeaningful(t)
	if err := becomeAccount(uint32(os.Geteuid()), uint32(os.Getegid())+1, nil); err == nil {
		t.Fatal("becomeAccount with the current uid and a different gid: got nil, want an error")
	}
}

// clearAccessIdentityEnv removes the access-check identity variables for the
// duration of the test; t.Setenv cannot unset a variable.
func clearAccessIdentityEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{accessCheckUIDEnv, accessCheckGIDEnv, accessCheckGroupsEnv} {
		value, ok := os.LookupEnv(name)
		if err := os.Unsetenv(name); err != nil {
			t.Fatalf("unsetting %s: %v", name, err)
		}
		if ok {
			t.Cleanup(func() { _ = os.Setenv(name, value) })
		}
	}
}

// TestParseIDList checks that the group list from the environment parses as decimal ids and reports a bad field with its text.
func TestParseIDList(t *testing.T) {
	cases := []struct {
		name    string
		value   string
		want    []uint32
		errText string
	}{
		{"empty", "", nil, ""},
		{"one id", "27", []uint32{27}, ""},
		{"several ids", "27,109,1002", []uint32{27, 109, 1002}, ""},
		{"not a number", "27,x", nil, `"x"`},
		{"empty field", "27,,109", nil, `""`},
		{"negative", "-1", nil, `"-1"`},
		{"overflow", "4294967296", nil, `"4294967296"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseIDList(tc.value)
			if tc.errText != "" {
				if err == nil {
					t.Fatalf("parseIDList(%q) = %v, nil; want an error", tc.value, got)
				}
				if !strings.Contains(err.Error(), tc.errText) {
					t.Errorf("parseIDList(%q) error = %v, want it to name %s", tc.value, err, tc.errText)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseIDList(%q): %v", tc.value, err)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("parseIDList(%q) = %v, want %v", tc.value, got, tc.want)
			}
		})
	}
}

// TestEnterAccountFromEnv checks that the identity from the environment is skipped when unset or current and reported before any switch when unparsable.
func TestEnterAccountFromEnv(t *testing.T) {
	t.Run("no identity", func(t *testing.T) {
		clearAccessIdentityEnv(t)
		if err := enterAccountFromEnv(); err != nil {
			t.Fatalf("enterAccountFromEnv with no identity variables: %v", err)
		}
	})
	t.Run("bad uid", func(t *testing.T) {
		clearAccessIdentityEnv(t)
		t.Setenv(accessCheckUIDEnv, "not-a-number")
		err := enterAccountFromEnv()
		if err == nil || !strings.Contains(err.Error(), "account uid") {
			t.Fatalf("enterAccountFromEnv error = %v, want the unparsable uid", err)
		}
	})
	t.Run("current identity", func(t *testing.T) {
		clearAccessIdentityEnv(t)
		t.Setenv(accessCheckUIDEnv, fmt.Sprint(os.Geteuid()))
		t.Setenv(accessCheckGIDEnv, fmt.Sprint(os.Getegid()))
		t.Setenv(accessCheckGroupsEnv, "1")
		if err := enterAccountFromEnv(); err != nil {
			t.Fatalf("enterAccountFromEnv for the current identity: %v", err)
		}
	})
	t.Run("bad groups", func(t *testing.T) {
		clearAccessIdentityEnv(t)
		t.Setenv(accessCheckUIDEnv, fmt.Sprint(os.Geteuid()))
		t.Setenv(accessCheckGIDEnv, fmt.Sprint(os.Getegid()))
		t.Setenv(accessCheckGroupsEnv, "1,nope")
		err := enterAccountFromEnv()
		if err == nil || !strings.Contains(err.Error(), "account groups") {
			t.Fatalf("enterAccountFromEnv error = %v, want the unparsable group list", err)
		}
	})
}

// TestRunAccessCheckReportsIdentitySwitchFailure checks that a failed identity switch is reported in the response and never as allowed.
func TestRunAccessCheckReportsIdentitySwitchFailure(t *testing.T) {
	clearAccessIdentityEnv(t)
	t.Setenv(accessCheckUIDEnv, fmt.Sprint(os.Geteuid()))
	t.Setenv(accessCheckGIDEnv, fmt.Sprint(os.Getegid()))
	t.Setenv(accessCheckGroupsEnv, "bogus")

	var out bytes.Buffer
	err := RunAccessCheck(bytes.NewReader(nil), &out)
	if err == nil {
		t.Fatal("RunAccessCheck returned nil after the identity switch failed")
	}
	if !strings.Contains(err.Error(), "account groups") {
		t.Errorf("RunAccessCheck error = %v, want the group list failure", err)
	}

	var resp helperpb.AccessCheckResponse
	if decErr := newMsgReader(&out).read(&resp); decErr != nil {
		t.Fatalf("decoding the reported failure: %v", decErr)
	}
	if resp.GetAllowed() {
		t.Error("allowed = true after the identity switch failed")
	}
	if got := resp.GetError(); !strings.Contains(got, "account groups") {
		t.Errorf("response error = %q, want the group list failure", got)
	}
	if got, want := resp.GetUid(), uint32(os.Geteuid()); got != want {
		t.Errorf("response uid = %d, want the process's effective uid %d", got, want)
	}
	if got, want := resp.GetProtocolVersion(), helperpb.ProtocolVersion; got != want {
		t.Errorf("response protocol version = %d, want %d", got, want)
	}
}

// writeErrorWriter fails every write.
type writeErrorWriter struct{}

func (writeErrorWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

// TestRunAccessCheckWriteFailures checks that a response which cannot be written is returned as an error for both a result and a switch report.
func TestRunAccessCheckWriteFailures(t *testing.T) {
	t.Run("check result", func(t *testing.T) {
		clearAccessIdentityEnv(t)
		var in bytes.Buffer
		if err := newMsgWriter(&in).write(&helperpb.AccessCheckRequest{
			ProtocolVersion: helperpb.ProtocolVersion,
			Path:            filepath.Join(t.TempDir(), "config.yaml"),
			Access:          helperpb.Access_ACCESS_READ,
		}); err != nil {
			t.Fatalf("encoding the request: %v", err)
		}
		err := RunAccessCheck(&in, writeErrorWriter{})
		if err == nil || !strings.Contains(err.Error(), "writing response") {
			t.Fatalf("RunAccessCheck error = %v, want the failed response write", err)
		}
	})
	t.Run("identity switch report", func(t *testing.T) {
		clearAccessIdentityEnv(t)
		t.Setenv(accessCheckUIDEnv, fmt.Sprint(os.Geteuid()))
		t.Setenv(accessCheckGIDEnv, fmt.Sprint(os.Getegid()))
		t.Setenv(accessCheckGroupsEnv, "bogus")

		err := RunAccessCheck(bytes.NewReader(nil), writeErrorWriter{})
		if err == nil || !strings.Contains(err.Error(), "reporting it") {
			t.Fatalf("RunAccessCheck error = %v, want the failed report write", err)
		}
	})
}

// TestCheckDefaultLoggerDeniesUnknownAccount checks that a checker without a logger denies an unknown account and records its uid through slog.Default.
func TestCheckDefaultLoggerDeniesUnknownAccount(t *testing.T) {
	old := slog.Default()
	var logged bytes.Buffer
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })

	checker := &AccessChecker{
		Lookup:  func(uint32) (Account, error) { return Account{}, ErrNoAccount },
		Timeout: processTimeout,
	}
	allowed, err := checker.Check(context.Background(), 9001, "/config.yaml", AccessRead)
	if err != nil {
		t.Fatalf("Check with a default logger: %v", err)
	}
	if allowed {
		t.Error("allowed = true for an unknown account")
	}
	for _, want := range []string{"access_check_unknown_account", "uid=9001"} {
		if !strings.Contains(logged.String(), want) {
			t.Errorf("default logger output %q does not contain %q", logged.String(), want)
		}
	}
}

// TestCheckAccountSlotTableFullIsError checks that a new account is refused with errAccessSlotTableFull and starts no process when every slot entry is held.
func TestCheckAccountSlotTableFullIsError(t *testing.T) {
	uid := uint32(500000)
	var started atomic.Int32
	checker := &AccessChecker{
		Lookup: func(uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
		Start: func(context.Context, Account) (*Process, error) {
			started.Add(1)
			return nil, errors.New("must not start")
		},
		Timeout:       processTimeout,
		Logger:        accessTestLogger(),
		MaxConcurrent: 8,
		MaxPerAccount: 2,
	}

	slots := checker.slotSet()
	ctx := context.Background()
	held := make([]*accessAccountSlot, 0, maxAccessAccounts)
	for i := 0; i < maxAccessAccounts; i++ {
		entry, err := slots.acquireAccount(ctx, uint32(i+1))
		if err != nil {
			t.Fatalf("account %d: %v", i+1, err)
		}
		held = append(held, entry)
	}
	t.Cleanup(func() {
		for _, entry := range held {
			slots.releaseAccount(entry)
		}
	})

	allowed, err := checker.Check(ctx, uid, "/config.yaml", AccessRead)
	if err == nil || allowed {
		t.Fatalf("Check = (%v, %v), want a refused check when the slot table is full", allowed, err)
	}
	if !errors.Is(err, errAccessSlotTableFull) {
		t.Errorf("Check error = %v, want it to wrap %v", err, errAccessSlotTableFull)
	}
	if got := started.Load(); got != 0 {
		t.Errorf("started %d check processes after the slot table refused the check, want 0", got)
	}
}

// waitAccessSlotHeld waits until a check holds uid's account slot, which means
// it has resolved the account and is waiting for a global slot.
func waitAccessSlotHeld(t *testing.T, slots *accessSlots, uid uint32) {
	t.Helper()
	deadline := time.Now().Add(processTimeout)
	for {
		slots.mu.Lock()
		entry := slots.accounts[uid]
		held := entry != nil && len(entry.slots) > 0
		slots.mu.Unlock()
		if held {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("uid %d did not take its account slot within %s", uid, processTimeout)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestCheckGlobalSlotWaitTimesOut checks that a check holding its account slot fails with ErrNoCheckSlot when its context ends during the global slot wait.
func TestCheckGlobalSlotWaitTimesOut(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	releaseAll := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)

	started := make(chan uint32, 4)
	checker := &AccessChecker{
		Lookup:        func(uid uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
		Start:         accessGateStart(started, release),
		Timeout:       processTimeout,
		Logger:        accessTestLogger(),
		MaxConcurrent: 1,
		MaxPerAccount: 2,
	}

	first := checkAsync(checker, 1000)
	waitStartedAccount(t, started)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	blocked := make(chan checkResult, 1)
	go func() {
		allowed, err := checker.Check(ctx, 1001, "/config.yaml", AccessRead)
		blocked <- checkResult{allowed: allowed, err: err}
	}()

	// Cancel only once the check holds its account slot, so the failure comes
	// from the global slot wait rather than from the lookup gate.
	waitAccessSlotHeld(t, checker.slotSet(), 1001)
	cancel()

	var res checkResult
	select {
	case res = <-blocked:
	case <-time.After(processTimeout):
		t.Fatal("Check did not return after its context was cancelled")
	}
	if res.err == nil || res.allowed {
		t.Fatalf("Check = (%v, %v), want a failed check when no global slot freed up", res.allowed, res.err)
	}
	if !errors.Is(res.err, ErrNoCheckSlot) {
		t.Errorf("Check error = %v, want it to wrap ErrNoCheckSlot", res.err)
	}
	if !strings.Contains(res.err.Error(), "no check slot became free") {
		t.Errorf("Check error = %v, want it to name the missing check slot", res.err)
	}
	select {
	case uid := <-started:
		t.Errorf("uid %d started a check while the only global slot was taken", uid)
	default:
	}

	releaseAll()
	if res := <-first; res.err != nil {
		t.Errorf("first check: %v", res.err)
	}
}

// TestCheckStartProcessFailure checks that a check whose process cannot start fails with the start error and is never allowed.
func TestCheckStartProcessFailure(t *testing.T) {
	uid := uint32(os.Geteuid())
	checker := &AccessChecker{
		Exe:     filepath.Join(t.TempDir(), "no-such-peers"),
		Lookup:  func(uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
		Timeout: processTimeout,
		Logger:  accessTestLogger(),
	}

	allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
	if err == nil || allowed {
		t.Fatalf("Check = (%v, %v), want a failed check when the process cannot start", allowed, err)
	}
	if !strings.Contains(err.Error(), "starting the process") {
		t.Errorf("Check error = %v, want it to name the start step", err)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Check error = %v, want it to carry the missing executable", err)
	}
}

// TestCheckRequestWriteFailure checks that a check whose request cannot be written kills and reaps the process and reports the write failure.
func TestCheckRequestWriteFailure(t *testing.T) {
	uid := uint32(os.Geteuid())
	var kills, waits atomic.Int32
	reqR, reqW := io.Pipe()
	t.Cleanup(func() { _ = reqR.Close() })
	if err := reqW.Close(); err != nil {
		t.Fatalf("closing the request pipe: %v", err)
	}
	start := func(context.Context, Account) (*Process, error) {
		return &Process{
			Stdin:  reqW,
			Stdout: bytes.NewReader(nil),
			Wait:   func() error { waits.Add(1); return nil },
			Kill:   func() error { kills.Add(1); return nil },
		}, nil
	}
	checker := &AccessChecker{
		Lookup:  func(uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
		Start:   start,
		Timeout: processTimeout,
		Logger:  accessTestLogger(),
	}

	allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
	if err == nil || allowed {
		t.Fatalf("Check = (%v, %v), want a failed check when the request cannot be written", allowed, err)
	}
	if !strings.Contains(err.Error(), "sending the request") {
		t.Errorf("Check error = %v, want it to name the request write", err)
	}
	if got := kills.Load(); got != 1 {
		t.Errorf("killed the check process %d times, want 1", got)
	}
	if got := waits.Load(); got != 1 {
		t.Errorf("reaped the check process %d times, want 1", got)
	}
}

// TestCheckResultReadFailure checks that a check process closing stdout without a response fails the check and is killed and reaped.
func TestCheckResultReadFailure(t *testing.T) {
	uid := uint32(os.Geteuid())
	var kills, waits atomic.Int32
	start := func(context.Context, Account) (*Process, error) {
		reqR, reqW := io.Pipe()
		respR, respW := io.Pipe()
		go func() {
			var req helperpb.AccessCheckRequest
			if err := newMsgReader(reqR).read(&req); err != nil {
				return
			}
			_ = respW.Close()
		}()
		return &Process{
			Stdin:  reqW,
			Stdout: respR,
			Wait:   func() error { waits.Add(1); return nil },
			Kill: func() error {
				kills.Add(1)
				_ = reqW.Close()
				_ = respW.Close()
				return nil
			},
		}, nil
	}
	checker := &AccessChecker{
		Lookup:  func(uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
		Start:   start,
		Timeout: processTimeout,
		Logger:  accessTestLogger(),
	}

	allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
	if err == nil || allowed {
		t.Fatalf("Check = (%v, %v), want a failed check when the result cannot be read", allowed, err)
	}
	if !strings.Contains(err.Error(), "reading the result") {
		t.Errorf("Check error = %v, want it to name the result read", err)
	}
	if got := kills.Load(); got != 1 {
		t.Errorf("killed the check process %d times, want 1", got)
	}
	if got := waits.Load(); got != 1 {
		t.Errorf("reaped the check process %d times, want 1", got)
	}
}

// TestCheckProtocolVersionMismatch checks that a response for another protocol version is rejected instead of read as an allow.
func TestCheckProtocolVersionMismatch(t *testing.T) {
	uid := uint32(os.Geteuid())
	start, _ := pipeStart(t, func(*helperpb.AccessCheckRequest) (*helperpb.AccessCheckResponse, bool) {
		return &helperpb.AccessCheckResponse{
			ProtocolVersion: helperpb.ProtocolVersion + 1,
			Uid:             uid,
			Allowed:         true,
		}, true
	})
	checker := &AccessChecker{
		Lookup:  func(uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
		Start:   start,
		Timeout: processTimeout,
		Logger:  accessTestLogger(),
	}

	allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
	if err == nil || allowed {
		t.Fatalf("Check = (%v, %v), want a failed check for another protocol version", allowed, err)
	}
	if !strings.Contains(err.Error(), "reported protocol version") {
		t.Errorf("Check error = %v, want it to name the protocol version", err)
	}
}

// TestCheckWaitFailure checks that a check process which answers correctly but exits unsuccessfully fails the check with its exit error.
func TestCheckWaitFailure(t *testing.T) {
	uid := uint32(os.Geteuid())
	waitErr := errors.New("exit status 1")
	start := func(context.Context, Account) (*Process, error) {
		reqR, reqW := io.Pipe()
		respR, respW := io.Pipe()
		go func() {
			var req helperpb.AccessCheckRequest
			if err := newMsgReader(reqR).read(&req); err != nil {
				return
			}
			_ = newMsgWriter(respW).write(&helperpb.AccessCheckResponse{
				ProtocolVersion: helperpb.ProtocolVersion,
				Uid:             uid,
				Allowed:         true,
			})
			_ = respW.Close()
		}()
		return &Process{
			Stdin:  reqW,
			Stdout: respR,
			Wait:   func() error { return waitErr },
			Kill:   func() error { _ = reqW.Close(); _ = respW.Close(); return nil },
		}, nil
	}
	checker := &AccessChecker{
		Lookup:  func(uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
		Start:   start,
		Timeout: processTimeout,
		Logger:  accessTestLogger(),
	}

	allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
	if err == nil || allowed {
		t.Fatalf("Check = (%v, %v), want a failed check when the process exits unsuccessfully", allowed, err)
	}
	if !errors.Is(err, waitErr) {
		t.Errorf("Check error = %v, want it to carry the exit status", err)
	}
	if !strings.Contains(err.Error(), "the check process failed") {
		t.Errorf("Check error = %v, want it to name the exit", err)
	}
}

// TestCheckLookupGateWaitsUntilCancelled checks that a check which cannot enter the lookup gate fails with DeadlineExceeded before resolving the account.
func TestCheckLookupGateWaitsUntilCancelled(t *testing.T) {
	releases := make([]func(), 0, lookupgate.Concurrency)
	for i := 0; i < lookupgate.Concurrency; i++ {
		release, err := lookupgate.Acquire(context.Background())
		if err != nil {
			t.Fatalf("taking lookup slot %d: %v", i+1, err)
		}
		releases = append(releases, release)
	}
	t.Cleanup(func() {
		for _, release := range releases {
			release()
		}
	})

	var lookups atomic.Int32
	checker := &AccessChecker{
		Lookup:  func(uint32) (Account, error) { lookups.Add(1); return Account{}, nil },
		Timeout: processTimeout,
		Logger:  accessTestLogger(),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	allowed, err := checker.Check(ctx, 9002, "/config.yaml", AccessRead)
	if err == nil || allowed {
		t.Fatalf("Check = (%v, %v), want a failed check when the lookup gate stays full", allowed, err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Check error = %v, want it to carry the lookup deadline", err)
	}
	if got := lookups.Load(); got != 0 {
		t.Errorf("ran %d account lookups after the gate wait expired, want 0", got)
	}
}

// TestHumanDuration checks the wording humanDuration gives the check budget.
func TestHumanDuration(t *testing.T) {
	cases := []struct {
		d    time.Duration
		want string
	}{
		{0, "1 second"},
		{500 * time.Millisecond, "1 second"},
		{time.Second, "1 second"},
		{1500 * time.Millisecond, "2 seconds"},
		{2 * time.Second, "2 seconds"},
		{90 * time.Second, "90 seconds"},
	}
	for _, tc := range cases {
		if got := humanDuration(tc.d); got != tc.want {
			t.Errorf("humanDuration(%v) = %q, want %q", tc.d, got, tc.want)
		}
	}
}

// TestCheckAccessCheckStartRunsTheCheckProcess checks that the default start path runs the access-check subcommand and returns its answer.
func TestCheckAccessCheckStartRunsTheCheckProcess(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	uid, gid := uint32(os.Geteuid()), uint32(os.Getegid())
	path := writeAccessTestFile(t, t.TempDir(), "config.yaml", 0o600)
	checker := &AccessChecker{
		Exe: exe,
		Lookup: func(uint32) (Account, error) {
			return Account{Name: "test", UID: uid, GID: gid, Groups: []uint32{gid}, Home: t.TempDir()}, nil
		},
		Timeout: processTimeout,
		Logger:  accessTestLogger(),
	}

	allowed, err := checker.Check(context.Background(), uid, path, AccessRead)
	if err != nil {
		t.Fatalf("Check through the default start path: %v", err)
	}
	if !allowed {
		t.Error("allowed = false for a file the account can read, want true")
	}
}

// TestAccessCheckStartStdinPipeFailure checks that a start whose first pipe cannot be created returns that error and no process.
func TestAccessCheckStartStdinPipeFailure(t *testing.T) {
	boom := errors.New("stdin pipe failure")
	stubHelperPipe(t, 1, boom)

	proc, err := accessCheckStart("unused")(context.Background(), Account{UID: uint32(os.Geteuid())})
	if proc != nil {
		t.Fatal("accessCheckStart returned a process after the stdin pipe failed")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("accessCheckStart error = %v, want the stdin pipe error", err)
	}
}

// TestAccessCheckStartStdoutPipeFailure checks that a start whose second pipe cannot be created closes both ends of the stdin pipe.
func TestAccessCheckStartStdoutPipeFailure(t *testing.T) {
	boom := errors.New("stdout pipe failure")
	rec := stubHelperPipe(t, 2, boom)

	proc, err := accessCheckStart("unused")(context.Background(), Account{UID: uint32(os.Geteuid())})
	if proc != nil {
		t.Fatal("accessCheckStart returned a process after the stdout pipe failed")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("accessCheckStart error = %v, want the stdout pipe error", err)
	}
	if len(rec.pipes) != 1 {
		t.Fatalf("created %d stdin pipes, want 1", len(rec.pipes))
	}
	assertPipeClosed(t, "stdin writer", rec.pipes[0][1])
	assertPipeClosed(t, "stdin read end", rec.pipes[0][0])
}

func accessGateStart(started chan<- uint32, release <-chan struct{}) func(context.Context, Account) (*Process, error) {
	return func(ctx context.Context, acct Account) (*Process, error) {
		started <- acct.UID
		reqR, reqW := io.Pipe()
		respR, respW := io.Pipe()
		go func() {
			var req helperpb.AccessCheckRequest
			if err := newMsgReader(reqR).read(&req); err != nil {
				return
			}
			select {
			case <-release:
			case <-ctx.Done():
				return
			}
			_ = newMsgWriter(respW).write(&helperpb.AccessCheckResponse{
				ProtocolVersion: helperpb.ProtocolVersion,
				Uid:             acct.UID,
				Allowed:         true,
			})
			_ = respW.Close()
		}()
		return &Process{
			Stdin:  reqW,
			Stdout: respR,
			Wait:   func() error { return nil },
			Kill:   func() error { _ = reqW.Close(); _ = respW.Close(); return nil },
		}, nil
	}
}

// TestCheckLimitsConcurrentChecksPerAccount checks that the zero-value checker
// allows at most two checks per account at once.
func TestCheckLimitsConcurrentChecksPerAccount(t *testing.T) {
	uid := uint32(1000)
	const checks = 5
	const maxPerAccount = 2

	started := make(chan uint32, checks)
	release := make(chan struct{})
	checker := &AccessChecker{
		Lookup:  func(uint32) (Account, error) { return Account{UID: uid}, nil },
		Start:   accessGateStart(started, release),
		Timeout: 5 * time.Second,
		Logger:  accessTestLogger(),
	}

	var wg sync.WaitGroup
	results := make(chan error, checks)
	for i := 0; i < checks; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
			switch {
			case err != nil:
				results <- err
			case !allowed:
				results <- errors.New("check was denied")
			}
		}()
	}

	waitStarted := func(count int) {
		for i := 0; i < count; i++ {
			select {
			case <-started:
			case <-time.After(processTimeout):
				close(release)
				wg.Wait()
				t.Fatalf("only %d of %d checks started within %v, want %d", i, checks, processTimeout, count)
			}
		}
	}

	waitStarted(maxPerAccount)
	// The window is the assertion: a third check that started would send to
	// started.
	select {
	case <-started:
		close(release)
		wg.Wait()
		t.Fatal("a third check for the same account started while two were still running: the per-account limit is not enforced")
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	wg.Wait()
	close(results)
	for err := range results {
		t.Errorf("check: %v", err)
	}
}

type checkResult struct {
	allowed bool
	err     error
}

func checkAsync(checker *AccessChecker, uid uint32) <-chan checkResult {
	out := make(chan checkResult, 1)
	go func() {
		allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
		out <- checkResult{allowed: allowed, err: err}
	}()
	return out
}

func waitStartedAccount(t *testing.T, started <-chan uint32) uint32 {
	t.Helper()
	select {
	case uid := <-started:
		return uid
	case <-time.After(processTimeout):
		t.Fatalf("no check started within %s", processTimeout)
		return 0
	}
}

// TestCheckPerAccountSlotsLeaveGlobalSlotsForOthers checks that a check takes
// its account slot before the global slot, so one account cannot hold every
// global slot.
func TestCheckPerAccountSlotsLeaveGlobalSlotsForOthers(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	releaseAll := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)

	started := make(chan uint32, 16)
	looked := make(chan struct{}, 8)
	checker := &AccessChecker{
		Lookup: func(uid uint32) (Account, error) {
			looked <- struct{}{}
			return Account{UID: uid}, nil
		},
		Start:         accessGateStart(started, release),
		Timeout:       5 * time.Second,
		Logger:        accessTestLogger(),
		MaxConcurrent: 4,
		MaxPerAccount: 2,
	}

	var results []<-chan checkResult
	for i := 0; i < 4; i++ {
		results = append(results, checkAsync(checker, 1000))
	}
	// Wait until every check of the first account has passed the account lookup
	// and is about to take its slots.
	for i := 0; i < 4; i++ {
		select {
		case <-looked:
		case <-time.After(processTimeout):
			releaseAll()
			t.Fatalf("only %d checks reached the slot acquisition", i)
		}
	}
	seen := map[uint32]int{}
	for i := 0; i < 2; i++ {
		seen[waitStartedAccount(t, started)]++
	}
	if seen[1000] != 2 {
		t.Fatalf("uid 1000 started %d checks, want its per-account share of 2", seen[1000])
	}
	// Waiting for the second account's checks to start is the assertion: their
	// two free global slots are still there only if the first account's waiters
	// never took them.
	for i := 0; i < 2; i++ {
		results = append(results, checkAsync(checker, 1001))
	}
	for i := 0; i < 2; i++ {
		uid := waitStartedAccount(t, started)
		if uid != 1001 {
			releaseAll()
			t.Fatalf("started uid %d, want the second account 1001", uid)
		}
	}

	releaseAll()
	for _, r := range results {
		res := <-r
		if res.err != nil {
			t.Errorf("check: %v", res.err)
		} else if !res.allowed {
			t.Error("check was denied")
		}
	}
}

// TestCheckGlobalSlotWaitsForASlotToFree checks that a check waits for a
// global slot and starts once one is released.
func TestCheckGlobalSlotWaitsForASlotToFree(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	releaseAll := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)

	started := make(chan uint32, 16)
	checker := &AccessChecker{
		Lookup:        func(uid uint32) (Account, error) { return Account{UID: uid}, nil },
		Start:         accessGateStart(started, release),
		Timeout:       5 * time.Second,
		Logger:        accessTestLogger(),
		MaxConcurrent: 2,
		MaxPerAccount: 2,
	}

	first := checkAsync(checker, 1000)
	second := checkAsync(checker, 1001)
	waitStartedAccount(t, started)
	waitStartedAccount(t, started)

	third := checkAsync(checker, 1002)
	// The window is the assertion: with both global slots taken, a third start
	// would send to started.
	select {
	case uid := <-started:
		t.Fatalf("uid %d started while both global slots were taken", uid)
	case <-time.After(100 * time.Millisecond):
	}

	releaseAll()
	if uid := waitStartedAccount(t, started); uid != 1002 {
		t.Fatalf("started uid %d, want the waiting account 1002", uid)
	}
	for _, r := range []<-chan checkResult{first, second, third} {
		if res := <-r; res.err != nil {
			t.Errorf("check: %v", res.err)
		}
	}
}

// TestCheckNoSlotWithinBudgetFails checks that a check which cannot take a slot
// before its deadline fails and logs access_check_busy once.
func TestCheckNoSlotWithinBudgetFails(t *testing.T) {
	uid := uint32(1000)
	release := make(chan struct{})
	var once sync.Once
	releaseAll := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)

	started := make(chan uint32, 4)
	var logBuf bytes.Buffer
	checker := &AccessChecker{
		Lookup:        func(uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
		Start:         accessGateStart(started, release),
		Timeout:       5 * time.Second,
		Logger:        slog.New(slog.NewTextHandler(&logBuf, nil)),
		MaxConcurrent: 8,
		MaxPerAccount: 1,
	}

	first := checkAsync(checker, uid)
	waitStartedAccount(t, started)

	// A shorter caller deadline bounds this check so the busy path is reached
	// while the first check still holds the account's only slot.
	busyCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	allowed, err := checker.Check(busyCtx, uid, "/config.yaml", AccessRead)
	if err == nil {
		t.Fatalf("Check = (%v, nil), want an error when the account's slot stays taken", allowed)
	}
	if allowed {
		t.Error("allowed = true after the slot wait expired")
	}
	if !strings.Contains(err.Error(), "no check slot became free") {
		t.Errorf("Check error = %v, want it to name the missing check slot", err)
	}
	if !errors.Is(err, ErrNoCheckSlot) {
		t.Errorf("Check error = %v, want it to wrap ErrNoCheckSlot", err)
	}
	select {
	case <-started:
		t.Error("a check process started after the slot wait expired")
	default:
	}
	if got := strings.Count(logBuf.String(), "access_check_busy"); got != 1 {
		t.Errorf("logged access_check_busy %d times, want 1", got)
	}

	releaseAll()
	if res := <-first; res.err != nil {
		t.Errorf("first check: %v", res.err)
	}
}

// TestCheckBusyLogOncePerMinute checks that access_check_busy is written at
// most once per minute.
func TestCheckBusyLogOncePerMinute(t *testing.T) {
	uid := uint32(1000)
	release := make(chan struct{})
	var once sync.Once
	releaseAll := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)

	started := make(chan uint32, 4)
	var logBuf bytes.Buffer
	now := time.Unix(1000, 0)
	checker := &AccessChecker{
		Lookup:        func(uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
		Start:         accessGateStart(started, release),
		Timeout:       5 * time.Second,
		Logger:        slog.New(slog.NewTextHandler(&logBuf, nil)),
		MaxConcurrent: 8,
		MaxPerAccount: 1,
		now:           func() time.Time { return now },
	}

	first := checkAsync(checker, uid)
	waitStartedAccount(t, started)

	// A shorter caller deadline reaches the busy path quickly while the first
	// check keeps the account's only slot.
	busy := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		_, err := checker.Check(ctx, uid, "/config.yaml", AccessRead)
		return err
	}
	for i := 0; i < 3; i++ {
		if err := busy(); err == nil {
			t.Fatal("Check succeeded while the account's only slot was taken")
		}
	}
	if got := strings.Count(logBuf.String(), "access_check_busy"); got != 1 {
		t.Errorf("logged access_check_busy %d times within one minute, want 1", got)
	}

	now = now.Add(61 * time.Second)
	if err := busy(); err == nil {
		t.Fatal("Check succeeded while the account's only slot was taken")
	}
	if got := strings.Count(logBuf.String(), "access_check_busy"); got != 2 {
		t.Errorf("logged access_check_busy %d times after the minute passed, want 2", got)
	}

	releaseAll()
	<-first
}

// TestCheckTimeoutReleasesItsSlot checks that a check abandoned at its timeout
// returns its slot.
func TestCheckTimeoutReleasesItsSlot(t *testing.T) {
	uid := uint32(1000)
	start, kills := pipeStart(t, func(*helperpb.AccessCheckRequest) (*helperpb.AccessCheckResponse, bool) {
		return nil, false
	})
	checker := &AccessChecker{
		Lookup:        func(uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
		Start:         start,
		Timeout:       50 * time.Millisecond,
		Logger:        accessTestLogger(),
		MaxConcurrent: 8,
		MaxPerAccount: 1,
	}

	allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
	if err == nil || allowed {
		t.Fatalf("Check = (%v, %v), want a timeout error", allowed, err)
	}
	if kills.Load() == 0 {
		t.Error("the timed-out check process was not killed")
	}

	checker.Start, _ = pipeStart(t, func(*helperpb.AccessCheckRequest) (*helperpb.AccessCheckResponse, bool) {
		return &helperpb.AccessCheckResponse{
			ProtocolVersion: helperpb.ProtocolVersion,
			Uid:             uid,
			Allowed:         true,
		}, true
	})
	allowed, err = checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
	if err != nil {
		t.Fatalf("check after a timed-out one: %v", err)
	}
	if !allowed {
		t.Error("check after a timed-out one was denied, want allowed: its slot was not returned")
	}
}

// TestCheckUnknownAccountsShareSlots checks that uids with no account entry
// share the unknown-account bucket while a real account keeps its own.
func TestCheckUnknownAccountsShareSlots(t *testing.T) {
	checker := &AccessChecker{MaxConcurrent: 8, MaxPerAccount: 2}
	slots := checker.slotSet()
	ctx := context.Background()

	first, err := slots.acquireAccount(ctx, unknownCheckAccount)
	if err != nil {
		t.Fatalf("first unknown slot: %v", err)
	}
	second, err := slots.acquireAccount(ctx, unknownCheckAccount)
	if err != nil {
		t.Fatalf("second unknown slot: %v", err)
	}

	// A third unknown check must fail rather than wait out the full budget.
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	_, err = slots.acquireAccount(short, unknownCheckAccount)
	cancel()
	if err == nil {
		t.Fatal("a third unknown check took a slot while two were in use")
	}

	known, err := slots.acquireAccount(ctx, 1000)
	if err != nil {
		t.Fatalf("known account slot while the unknown bucket is full: %v", err)
	}
	slots.releaseAccount(known)
	slots.releaseAccount(first)
	slots.releaseAccount(second)

	slots.mu.Lock()
	size := len(slots.accounts)
	slots.mu.Unlock()
	if size != 2 {
		t.Fatalf("the account slot table holds %d entries, want the shared bucket and the known account", size)
	}
}

// TestCheckRejectsLookupFailureWithoutSlot checks that a lookup failure fails
// closed and creates no slot entry.
func TestCheckRejectsLookupFailureWithoutSlot(t *testing.T) {
	boom := errors.New("account database unavailable")
	checker := &AccessChecker{
		Lookup:  func(uint32) (Account, error) { return Account{}, boom },
		Timeout: 5 * time.Second,
		Logger:  accessTestLogger(),
	}

	allowed, err := checker.Check(context.Background(), 7000, "/config.yaml", AccessRead)
	if err == nil || allowed {
		t.Fatalf("Check = (%v, %v), want a failed, denied check", allowed, err)
	}
	if !errors.Is(err, boom) {
		t.Fatalf("Check error = %v, want the lookup failure", err)
	}

	slots := checker.slotSet()
	slots.mu.Lock()
	size := len(slots.accounts)
	slots.mu.Unlock()
	if size != 0 {
		t.Fatalf("the account slot table holds %d entries after a failed lookup, want 0", size)
	}
}

// TestCheckUnknownAccountUsesSharedBucketOnly checks that many unknown uids
// share one slot entry.
func TestCheckUnknownAccountUsesSharedBucketOnly(t *testing.T) {
	checker := &AccessChecker{
		Lookup: func(uid uint32) (Account, error) {
			return Account{}, fmt.Errorf("%w: uid %d", ErrNoAccount, uid)
		},
		Timeout:       5 * time.Second,
		Logger:        accessTestLogger(),
		MaxConcurrent: 8,
		MaxPerAccount: 2,
	}

	for i := 0; i < 5; i++ {
		allowed, err := checker.Check(context.Background(), uint32(300000+i), "/config.yaml", AccessRead)
		if err != nil || allowed {
			t.Fatalf("unknown-account check %d = (%v, %v), want denied without an error", i, allowed, err)
		}
	}

	slots := checker.slotSet()
	slots.mu.Lock()
	defer slots.mu.Unlock()
	if len(slots.accounts) != 1 {
		t.Fatalf("the account slot table holds %d entries for five unknown uids, want 1", len(slots.accounts))
	}
	if _, ok := slots.accounts[unknownCheckAccount]; !ok {
		t.Fatal("the unknown uids did not share unknownCheckAccount's entry")
	}
}

// TestCheckSlotTableDropsIdleAccounts checks that an account idle past
// accessAccountIdleTTL is dropped from the slot table.
func TestCheckSlotTableDropsIdleAccounts(t *testing.T) {
	now := time.Unix(1000, 0)
	started := make(chan uint32, 32)
	release := make(chan struct{})
	close(release)
	checker := &AccessChecker{
		Lookup:        func(uid uint32) (Account, error) { return Account{UID: uid, GID: uid}, nil },
		Start:         accessGateStart(started, release),
		Timeout:       5 * time.Second,
		Logger:        accessTestLogger(),
		MaxConcurrent: 8,
		MaxPerAccount: 2,
		now:           func() time.Time { return now },
	}

	for _, uid := range []uint32{2000, 2001, 2002} {
		if allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead); err != nil || !allowed {
			t.Fatalf("check for uid %d = (%v, %v), want allowed", uid, allowed, err)
		}
	}
	slots := checker.slotSet()
	slots.mu.Lock()
	before := len(slots.accounts)
	slots.mu.Unlock()
	if before != 3 {
		t.Fatalf("the account slot table holds %d entries, want 3", before)
	}

	now = now.Add(accessAccountIdleTTL + time.Second)
	if allowed, err := checker.Check(context.Background(), 2003, "/config.yaml", AccessRead); err != nil || !allowed {
		t.Fatalf("check for uid 2003 = (%v, %v), want allowed", allowed, err)
	}

	slots.mu.Lock()
	after := len(slots.accounts)
	_, kept := slots.accounts[2000]
	slots.mu.Unlock()
	if kept {
		t.Fatal("an account entry idle past the TTL survived the sweep")
	}
	if after != 1 {
		t.Fatalf("the account slot table holds %d entries after the sweep, want only the new account", after)
	}
}

// TestCheckLookupConcurrencyCapped checks that account lookups run at most four
// at once.
func TestCheckLookupConcurrencyCapped(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	releaseAll := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)

	var running, peak atomic.Int32
	started := make(chan uint32, 64)
	checker := &AccessChecker{
		Lookup: func(uid uint32) (Account, error) {
			n := running.Add(1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			started <- uid
			<-release
			running.Add(-1)
			return Account{}, fmt.Errorf("%w: uid %d", ErrNoAccount, uid)
		},
		Timeout:       5 * time.Second,
		Logger:        accessTestLogger(),
		MaxConcurrent: 100,
		MaxPerAccount: 100,
	}

	const checks = 20
	results := make([]<-chan checkResult, 0, checks)
	for i := 0; i < checks; i++ {
		results = append(results, checkAsync(checker, uint32(400000+i)))
	}
	for i := 0; i < 4; i++ {
		waitStartedAccount(t, started)
	}
	// The window is the assertion: a fifth lookup that ran at once would send to
	// started.
	select {
	case <-started:
		releaseAll()
		for _, r := range results {
			<-r
		}
		t.Fatal("a fifth account database lookup ran at once")
	case <-time.After(100 * time.Millisecond):
	}
	if got := peak.Load(); got > 4 {
		releaseAll()
		for _, r := range results {
			<-r
		}
		t.Fatalf("peak concurrent lookups = %d, want at most 4", got)
	}

	releaseAll()
	for _, r := range results {
		if res := <-r; res.err != nil {
			t.Errorf("check: %v", res.err)
		}
	}
}

// TestAccessSlotTableIsBounded checks that the slot table refuses a new account
// at 4096 entries and makes room after a slot is returned.
func TestAccessSlotTableIsBounded(t *testing.T) {
	const wantMax = 4096
	now := time.Unix(1000, 0)
	slots := newAccessSlots(8, 2, func() time.Time { return now })
	ctx := context.Background()

	held := make(map[uint32]*accessAccountSlot, wantMax)
	for i := 0; i < wantMax; i++ {
		entry, err := slots.acquireAccount(ctx, uint32(i+1))
		if err != nil {
			t.Fatalf("account %d: %v", i+1, err)
		}
		held[uint32(i+1)] = entry
	}
	if got := len(slots.accounts); got != wantMax {
		t.Fatalf("table holds %d entries, want %d", got, wantMax)
	}

	const extra = uint32(1 << 20)
	if _, err := slots.acquireAccount(ctx, extra); !errors.Is(err, errAccessSlotTableFull) {
		t.Fatalf("acquiring a %dth account = %v, want %v", wantMax+1, err, errAccessSlotTableFull)
	}
	if _, ok := slots.accounts[extra]; ok {
		t.Fatal("a refused account got a table entry")
	}

	slots.releaseAccount(held[1])
	if _, err := slots.acquireAccount(ctx, extra); err != nil {
		t.Fatalf("acquiring an account after a slot was returned: %v", err)
	}
	if got := len(slots.accounts); got != wantMax {
		t.Fatalf("table holds %d entries after replacing an idle one, want %d", got, wantMax)
	}
}

// TestCheckUnknownAccountLogOncePerMinute checks that
// access_check_unknown_account is written at most once a minute.
func TestCheckUnknownAccountLogOncePerMinute(t *testing.T) {
	uid := uint32(7000)
	var logBuf bytes.Buffer
	now := time.Unix(1000, 0)
	checker := &AccessChecker{
		Lookup:  func(uint32) (Account, error) { return Account{}, ErrNoAccount },
		Timeout: 5 * time.Second,
		Logger:  slog.New(slog.NewTextHandler(&logBuf, nil)),
		now:     func() time.Time { return now },
	}

	check := func(uid uint32) {
		t.Helper()
		allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
		if err != nil {
			t.Fatalf("Check for uid %d: %v", uid, err)
		}
		if allowed {
			t.Fatalf("unknown account %d was allowed", uid)
		}
	}
	for i := 0; i < 3; i++ {
		check(uid)
	}
	if got := strings.Count(logBuf.String(), "access_check_unknown_account"); got != 1 {
		t.Fatalf("logged access_check_unknown_account %d times within one minute, want 1", got)
	}

	now = now.Add(61 * time.Second)
	check(uid)
	if got := strings.Count(logBuf.String(), "access_check_unknown_account"); got != 2 {
		t.Fatalf("logged access_check_unknown_account %d times after the minute passed, want 2", got)
	}
}

// TestCheckUnknownAccountLogsOnceAcrossUIDs checks that rotating through many
// unknown uids writes one access_check_unknown_account record.
func TestCheckUnknownAccountLogsOnceAcrossUIDs(t *testing.T) {
	var logBuf bytes.Buffer
	now := time.Unix(1000, 0)
	checker := &AccessChecker{
		Lookup:  func(uint32) (Account, error) { return Account{}, ErrNoAccount },
		Timeout: 5 * time.Second,
		Logger:  slog.New(slog.NewTextHandler(&logBuf, nil)),
		now:     func() time.Time { return now },
	}

	const uids = 1000
	for i := 0; i < uids; i++ {
		uid := uint32(200000 + i)
		allowed, err := checker.Check(context.Background(), uid, "/config.yaml", AccessRead)
		if err != nil {
			t.Fatalf("Check for unknown uid %d: %v", uid, err)
		}
		if allowed {
			t.Fatalf("unknown account %d was allowed", uid)
		}
	}
	if got := strings.Count(logBuf.String(), "access_check_unknown_account"); got != 1 {
		t.Fatalf("logged access_check_unknown_account %d times for %d unknown uids, want 1", got, uids)
	}
}

// TestReleaseAccountDoesNotTouchAReplacementEntry checks that a slot is
// returned to the entry it was taken from, not to a replacement built under the
// same key.
func TestReleaseAccountDoesNotTouchAReplacementEntry(t *testing.T) {
	now := time.Unix(1000, 0)
	slots := newAccessSlots(8, 1, func() time.Time { return now })
	ctx := context.Background()

	old, err := slots.acquireAccount(ctx, 7)
	if err != nil {
		t.Fatalf("acquiring the first entry: %v", err)
	}

	slots.mu.Lock()
	delete(slots.accounts, 7)
	fresh := &accessAccountSlot{slots: make(chan struct{}, 1), idleAt: now}
	fresh.slots <- struct{}{}
	slots.accounts[7] = fresh
	slots.mu.Unlock()

	slots.releaseAccount(old)

	if got := len(fresh.slots); got != 1 {
		t.Fatalf("the replacement entry holds %d slots after the old entry was released, want 1", got)
	}
}

// assertPipeOpen fails t unless f is still open.
func assertPipeOpen(t *testing.T, name string, f *os.File) {
	t.Helper()
	if _, err := f.Stat(); err != nil {
		t.Errorf("%s was closed before the child was reaped: %v", name, err)
	}
}

// assertPipeClosed fails t unless f was already closed by the code under test.
func assertPipeClosed(t *testing.T, name string, f *os.File) {
	t.Helper()
	if err := f.Close(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("%s was not closed: Close = %v", name, err)
	}
}

// helperPipeRecorder records the pipes a stubbed helperPipe created.
type helperPipeRecorder struct {
	pipes [][2]*os.File
}

// stubHelperPipe replaces helperPipe so that its nth call (n = call) fails with
// err, recording the pipes the earlier calls created.
func stubHelperPipe(t *testing.T, call int, err error) *helperPipeRecorder {
	t.Helper()
	orig := helperPipe
	rec := &helperPipeRecorder{}
	calls := 0
	helperPipe = func() (*os.File, *os.File, error) {
		calls++
		if calls == call {
			return nil, nil, err
		}
		r, w, pipeErr := os.Pipe()
		if pipeErr != nil {
			return nil, nil, pipeErr
		}
		rec.pipes = append(rec.pipes, [2]*os.File{r, w})
		return r, w, nil
	}
	t.Cleanup(func() { helperPipe = orig })
	return rec
}

// TestAccessCheckStartStartFailureClosesPipes checks that a failed Start closes both ends of both pipes it created.
func TestAccessCheckStartStartFailureClosesPipes(t *testing.T) {
	rec := stubHelperPipe(t, 0, nil)
	exe := filepath.Join(t.TempDir(), "missing-peers")

	proc, err := accessCheckStart(exe)(context.Background(), Account{UID: uint32(os.Geteuid())})
	if proc != nil {
		t.Fatal("accessCheckStart returned a process after Start failed")
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("accessCheckStart error = %v, want the exec failure", err)
	}
	if len(rec.pipes) != 2 {
		t.Fatalf("created %d pipes, want 2", len(rec.pipes))
	}
	assertPipeClosed(t, "stdin read end", rec.pipes[0][0])
	assertPipeClosed(t, "stdin writer", rec.pipes[0][1])
	assertPipeClosed(t, "stdout read end", rec.pipes[1][0])
	assertPipeClosed(t, "stdout writer", rec.pipes[1][1])
}

// TestAccessCheckStartClosesChildEnds checks that a started check closes the child ends of both pipes and, after Wait, the parent ends.
func TestAccessCheckStartClosesChildEnds(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	rec := stubHelperPipe(t, 0, nil)
	acct := Account{UID: uint32(os.Geteuid()), GID: uint32(os.Getegid())}

	proc, err := accessCheckStart(exe)(context.Background(), acct)
	if err != nil {
		t.Fatalf("accessCheckStart: %v", err)
	}
	t.Cleanup(func() {
		_ = proc.Kill()
		_ = proc.Wait()
	})
	if len(rec.pipes) != 2 {
		t.Fatalf("created %d pipes, want 2", len(rec.pipes))
	}
	stdin, stdout := rec.pipes[0], rec.pipes[1]
	assertPipeClosed(t, "stdin read end", stdin[0])
	assertPipeClosed(t, "stdout writer", stdout[1])
	assertPipeOpen(t, "stdin writer", stdin[1])
	assertPipeOpen(t, "stdout read end", stdout[0])

	_ = proc.Kill()
	_ = proc.Wait()
	assertPipeClosed(t, "stdin writer", stdin[1])
	assertPipeClosed(t, "stdout read end", stdout[0])
}

// processTimeout is the fallback for a wait that will never complete; the success path never spends it, so a larger value costs nothing.
const processTimeout = 30 * time.Second

func testRoleEnv(role string) []string {
	env := make([]string, 0, len(os.Environ())+1)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "PEERS_TEST_HELPER_ROLE=") {
			continue
		}
		env = append(env, kv)
	}
	return append(env, "PEERS_TEST_HELPER_ROLE="+role)
}

type testRoleProcess struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.Reader

	stdinOnce sync.Once
	waitOnce  sync.Once
	waitErr   error
}

func startTestRole(t *testing.T, role string) *testRoleProcess {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	cmd := exec.Command(exe)
	cmd.Env = testRoleEnv(role)
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe for %s child: %v", role, err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe for %s child: %v", role, err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting %s child: %v", role, err)
	}
	p := &testRoleProcess{cmd: cmd, stdin: stdin, stdout: stdout}
	t.Cleanup(func() {
		p.closeStdin()
		_ = cmd.Process.Kill()
		_ = p.wait()
	})
	return p
}

func (p *testRoleProcess) closeStdin() {
	p.stdinOnce.Do(func() { _ = p.stdin.Close() })
}

func (p *testRoleProcess) wait() error {
	p.waitOnce.Do(func() { p.waitErr = p.cmd.Wait() })
	return p.waitErr
}

func (p *testRoleProcess) waitWithin(t *testing.T) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- p.wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(processTimeout):
		_ = p.cmd.Process.Kill()
		if err := <-done; err != nil {
			t.Logf("test child exited after kill: %v", err)
		}
		t.Fatalf("test child did not exit within %v", processTimeout)
		return nil
	}
}

// TestProcessAccessCheckAllowedAndDenied checks that the access-check child allows the same read-only (0400) file for read and refuses it for write.
func TestProcessAccessCheckAllowedAndDenied(t *testing.T) {
	skipUnlessAccessChecksAreMeaningful(t)

	path := writeAccessTestFile(t, t.TempDir(), "config.yaml", 0o400)
	cases := []struct {
		name   string
		access helperpb.Access
		want   bool
	}{
		{"read", helperpb.Access_ACCESS_READ, true},
		{"write", helperpb.Access_ACCESS_WRITE, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := runAccessCheckChild(t, &helperpb.AccessCheckRequest{
				ProtocolVersion: helperpb.ProtocolVersion,
				Path:            path,
				Access:          tc.access,
			})
			if got := resp.GetAllowed(); got != tc.want {
				t.Errorf("allowed = %v, want %v", got, tc.want)
			}
			if got := resp.GetError(); got != "" {
				t.Errorf("error = %q, want empty", got)
			}
			if got, want := resp.GetUid(), uint32(os.Getuid()); got != want {
				t.Errorf("uid = %d, want %d", got, want)
			}
			if got, want := resp.GetProtocolVersion(), helperpb.ProtocolVersion; got != want {
				t.Errorf("protocol version = %d, want %d", got, want)
			}
		})
	}
}

func runAccessCheckChild(t *testing.T, req *helperpb.AccessCheckRequest) *helperpb.AccessCheckResponse {
	t.Helper()
	child := startTestRole(t, "access-check")
	if err := newMsgWriter(child.stdin).write(req); err != nil {
		t.Fatalf("writing request: %v", err)
	}
	child.closeStdin()

	var resp helperpb.AccessCheckResponse
	done := make(chan error, 1)
	go func() { done <- newMsgReader(child.stdout).read(&resp) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("reading response: %v", err)
		}
	case <-time.After(processTimeout):
		t.Fatal("timed out waiting for the access check response")
	}
	if err := child.waitWithin(t); err != nil {
		t.Fatalf("access check exited with %v", err)
	}
	return &resp
}
