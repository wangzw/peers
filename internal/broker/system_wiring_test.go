package broker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/wangzw/peers/internal/broker/helper"
	"github.com/wangzw/peers/internal/broker/localpb"
)

type helperAccessCall struct {
	uid  uint32
	path string
	need helper.Access
}

type fakeHelperAccess struct {
	mu      sync.Mutex
	results []fakeAccessResult
	next    int
	calls   []helperAccessCall
}

type fakeAccessResult struct {
	allowed bool
	err     error
}

func (f *fakeHelperAccess) Check(_ context.Context, uid uint32, path string, need helper.Access) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, helperAccessCall{uid: uid, path: path, need: need})
	if f.next >= len(f.results) {
		return true, nil
	}
	r := f.results[f.next]
	f.next++
	return r.allowed, r.err
}

func (f *fakeHelperAccess) snapshot() []helperAccessCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]helperAccessCall(nil), f.calls...)
}

// TestSystemCheckerMapsResults checks that the helper's allowed flag and error
// reach the caller unchanged.
func TestSystemCheckerMapsResults(t *testing.T) {
	checkErr := errors.New("uid mismatch")
	access := &fakeHelperAccess{results: []fakeAccessResult{
		{allowed: true},
		{allowed: false},
		{allowed: false, err: checkErr},
	}}
	checker := systemChecker{c: access}

	ctx := context.Background()
	granted, err := checker.Check(ctx, Caller{UID: 1001}, "/etc/peers/config.yaml", AccessRead)
	if !granted || err != nil {
		t.Fatalf("first Check = (%v, %v), want (true, nil)", granted, err)
	}
	granted, err = checker.Check(ctx, Caller{UID: 1001}, "/etc/peers/config.yaml", AccessWrite)
	if granted || err != nil {
		t.Fatalf("second Check = (%v, %v), want (false, nil)", granted, err)
	}
	granted, err = checker.Check(ctx, Caller{UID: 1001}, "/etc/peers/config.yaml", AccessWrite)
	if granted || !errors.Is(err, checkErr) {
		t.Fatalf("third Check = (%v, %v), want (false, %v)", granted, err, checkErr)
	}
}

// TestSystemCheckerPassesPathAndAccess checks that read and write levels map to
// the helper's levels and AccessNone skips the check.
func TestSystemCheckerPassesPathAndAccess(t *testing.T) {
	access := &fakeHelperAccess{}
	checker := systemChecker{c: access}
	ctx := context.Background()

	const path = "/etc/peers/config.yaml"
	if _, err := checker.Check(ctx, Caller{UID: 1001}, path, AccessWrite); err != nil {
		t.Fatalf("Check(write): %v", err)
	}
	if _, err := checker.Check(ctx, Caller{UID: 1001}, path, AccessRead); err != nil {
		t.Fatalf("Check(read): %v", err)
	}
	granted, err := checker.Check(ctx, Caller{UID: 1001}, path, AccessNone)
	if !granted || err != nil {
		t.Fatalf("Check(none) = (%v, %v), want (true, nil)", granted, err)
	}
	calls := access.snapshot()
	if len(calls) != 2 {
		t.Fatalf("checker called %d times, want 2", len(calls))
	}
	if calls[0].uid != 1001 || calls[0].path != path || calls[0].need != helper.AccessWrite {
		t.Errorf("first call = %+v, want uid 1001, path %q, helper.AccessWrite", calls[0], path)
	}
	if calls[1].uid != 1001 || calls[1].path != path || calls[1].need != helper.AccessRead {
		t.Errorf("second call = %+v, want uid 1001, path %q, helper.AccessRead", calls[1], path)
	}
}

// TestSystemCheckerRejectsUnknownAccess checks that an unknown access level
// fails without reaching the helper.
func TestSystemCheckerRejectsUnknownAccess(t *testing.T) {
	access := &fakeHelperAccess{}
	checker := systemChecker{c: access}

	granted, err := checker.Check(context.Background(), Caller{UID: 1001}, "/etc/peers/config.yaml", Access(99))
	if err == nil {
		t.Fatal("Check accepted an unknown access level")
	}
	if granted {
		t.Error("Check returned true with the error")
	}
	if calls := access.snapshot(); len(calls) != 0 {
		t.Errorf("helper checker called %d times for an unknown level, want 0", len(calls))
	}
}

// TestSystemAssemblerFillsDeps checks that the system assembler installs
// AllowCaller and Assembly.Access and returns no component.
func TestSystemAssemblerFillsDeps(t *testing.T) {
	checker := &wiringChecker{granted: true}
	var gotExe string
	called := false
	a := systemAssembler{
		executable: func() (string, error) { return "/bin/true", nil },
		newDeps: func(exe string, _ *slog.Logger) accessChecker {
			called = true
			gotExe = exe
			return checker
		},
	}
	deps := &Deps{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	asm := &Assembly{}

	comps, err := a.Assemble(context.Background(), nil, deps, asm)
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if len(comps) != 0 {
		t.Fatalf("Assemble returned %d components, want none", len(comps))
	}
	if !called {
		t.Fatal("newDeps was not called")
	}
	if gotExe != "/bin/true" {
		t.Errorf("newDeps exe = %q, want /bin/true", gotExe)
	}
	if deps.AllowCaller == nil || !deps.AllowCaller(Caller{UID: 4242}) {
		t.Error("Deps.AllowCaller does not allow account 4242")
	}
	if asm.Access != accessChecker(checker) {
		t.Error("Assemble did not put the checker in Assembly.Access")
	}

	boom := errors.New("executable is gone")
	failing := systemAssembler{
		executable: func() (string, error) { return "", boom },
		newDeps: func(string, *slog.Logger) accessChecker {
			t.Error("newDeps was called after locating the executable failed")
			return nil
		},
	}
	if _, err := failing.Assemble(context.Background(), nil, &Deps{}, &Assembly{}); !errors.Is(err, boom) {
		t.Fatalf("Assemble error = %v, want %v", err, boom)
	}
}

// TestSystemAssemblerResolvesTheClientBinary checks that the assembler hands
// the checker the client binary a program-name link points to, not the link.
func TestSystemAssemblerResolvesTheClientBinary(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "peers")
	if err := os.WriteFile(target, []byte("binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "peers-broker")
	if err := os.Symlink("peers", link); err != nil {
		t.Fatal(err)
	}

	var gotExe string
	a := systemAssembler{
		executable: func() (string, error) { return link, nil },
		newDeps: func(exe string, _ *slog.Logger) accessChecker {
			gotExe = exe
			return &wiringChecker{granted: true}
		},
	}
	deps := &Deps{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if _, err := a.Assemble(context.Background(), nil, deps, &Assembly{}); err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if gotExe != target {
		t.Errorf("newDeps exe = %q, want the resolved client binary %q", gotExe, target)
	}
}

// TestSystemAssemblerRefusesADanglingClientLink checks that a program-name link
// that does not resolve fails the assembly as a failed executable lookup.
func TestSystemAssemblerRefusesADanglingClientLink(t *testing.T) {
	link := filepath.Join(t.TempDir(), "peers-broker")
	if err := os.Symlink("missing-peers", link); err != nil {
		t.Fatal(err)
	}

	a := systemAssembler{
		executable: func() (string, error) { return link, nil },
		newDeps: func(string, *slog.Logger) accessChecker {
			t.Error("newDeps was called for a link that does not resolve")
			return &wiringChecker{granted: true}
		},
	}
	deps := &Deps{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	_, err := a.Assemble(context.Background(), nil, deps, &Assembly{})
	if err == nil {
		t.Fatal("Assemble succeeded with a dangling client link")
	}
	if !strings.HasPrefix(err.Error(), "locating the peers executable:") {
		t.Errorf("error = %q, want the locating error", err)
	}
}

// TestNewSystemDepsFillsAccessCheckLimits checks that the access checker carries
// the Broker's check limits rather than the helper defaults.
func TestNewSystemDepsFillsAccessCheckLimits(t *testing.T) {
	checker := newSystemDeps("/bin/true", slog.New(slog.NewTextHandler(io.Discard, nil)))

	sc, ok := checker.(systemChecker)
	if !ok {
		t.Fatalf("checker is %T, want systemChecker", checker)
	}
	ac, ok := sc.c.(*helper.AccessChecker)
	if !ok {
		t.Fatalf("wrapped checker is %T, want *helper.AccessChecker", sc.c)
	}
	if ac.MaxConcurrent != accessChecksConcurrent {
		t.Errorf("MaxConcurrent = %d, want %d", ac.MaxConcurrent, accessChecksConcurrent)
	}
	if ac.MaxPerAccount != accessChecksPerAccount {
		t.Errorf("MaxPerAccount = %d, want %d", ac.MaxPerAccount, accessChecksPerAccount)
	}
}

// TestAssemblersForPrependsSystem checks that a system run gets the system
// assembler first and a user run keeps the caller's list.
func TestAssemblersForPrependsSystem(t *testing.T) {
	x := &configWiring{}

	got := assemblersFor(RunOptions{Assemblers: []Assembler{x}}, true)
	if len(got) != 2 {
		t.Fatalf("assemblersFor returned %d assemblers, want 2", len(got))
	}
	if _, ok := got[0].(systemAssembler); !ok {
		t.Errorf("first assembler is %T, want systemAssembler", got[0])
	}
	if got[1] != Assembler(x) {
		t.Error("the caller's assembler is not second")
	}

	got = assemblersFor(RunOptions{Assemblers: []Assembler{x}}, false)
	if len(got) != 1 || got[0] != Assembler(x) {
		t.Fatalf("user-mode assemblersFor = %v, want only the caller's assembler", got)
	}

	got = assemblersFor(RunOptions{Assemblers: []Assembler{}}, true)
	if len(got) != 1 {
		t.Fatalf("system-mode empty assemblers = %d, want 1", len(got))
	}
	if _, ok := got[0].(systemAssembler); !ok {
		t.Errorf("empty list's only assembler is %T, want systemAssembler", got[0])
	}
}

// TestConfigWiringUsesAssemblyAccess checks that a denied Assembly.Access refuses
// SetConfig while a nil one allows reads.
func TestConfigWiringUsesAssemblyAccess(t *testing.T) {
	t.Run("denied", func(t *testing.T) {
		denied := &wiringChecker{granted: false}
		tb := newTestBroker(t, func(d *Deps) {
			newWiringComponents(t, d.Config, d, &Assembly{Access: denied}, nil)
		})
		ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
		defer cancel()
		_, err := tb.client.SetConfig(ctx, &localpb.SetConfigRequest{Key: "broker.alias", Value: "build-box"})
		wantErrorDetail(t, err, localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED)
	})

	t.Run("nil allows", func(t *testing.T) {
		tb := newTestBroker(t, func(d *Deps) {
			newWiringComponents(t, d.Config, d, &Assembly{}, nil)
		})
		ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
		defer cancel()
		resp, err := tb.client.GetConfig(ctx, &localpb.GetConfigRequest{Key: "broker.alias"})
		if err != nil {
			t.Fatalf("GetConfig with a nil Assembly.Access: %v", err)
		}
		if entries := resp.GetEntries(); len(entries) != 1 {
			t.Fatalf("GetConfig returned %d entries, want 1", len(entries))
		}
	})
}

// TestAllowCallerOverridesSameAccount checks that AllowCaller overrides the
// default same-account restriction.
func TestAllowCallerOverridesSameAccount(t *testing.T) {
	readOther := func(net.Conn) (Caller, error) { return Caller{UID: 4242}, nil }

	t.Run("default rejects another account", func(t *testing.T) {
		tb := newTestBroker(t, func(d *Deps) {
			d.Geteuid = func() int { return 1000 }
			d.ReadPeerCred = readOther
		})
		if _, err := callTestHello(t, tb.client, localpb.ProtocolVersion); err == nil {
			t.Fatal("Hello succeeded for an account the Broker does not serve")
		}
	})

	t.Run("AllowCaller accepts every account", func(t *testing.T) {
		tb := newTestBroker(t, func(d *Deps) {
			d.Geteuid = func() int { return 1000 }
			d.ReadPeerCred = readOther
			d.AllowCaller = func(Caller) bool { return true }
		})
		if _, err := callTestHello(t, tb.client, localpb.ProtocolVersion); err != nil {
			t.Fatalf("Hello with AllowCaller: %v", err)
		}
	})
}
