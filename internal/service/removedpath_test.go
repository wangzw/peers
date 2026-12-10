package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// removedPathTarget creates a stand-in for the system-level binary.
func removedPathTarget(t *testing.T) string {
	t.Helper()
	target := filepath.Join(t.TempDir(), "peers")
	removedPathWrite(t, target, "system binary")
	return target
}

func removedPathWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("cannot create %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("cannot write %s: %v", path, err)
	}
}

func removedPathUnit(execStart string) string {
	return "[Unit]\nDescription=peers\n\n[Service]\nType=simple\nExecStart=" + execStart + "\nRestart=always\n"
}

func removedPathPlist(args ...string) string {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	b.WriteString(`<plist version="1.0">` + "\n<dict>\n")
	b.WriteString("\t<key>Label</key>\n\t<string>io.github.wangzw.peers</string>\n")
	b.WriteString("\t<key>ProgramArguments</key>\n\t<array>\n")
	for _, arg := range args {
		b.WriteString("\t\t<string>" + escapeXML(arg) + "</string>\n")
	}
	b.WriteString("\t</array>\n</dict>\n</plist>\n")
	return b.String()
}

func removedPathLinuxUnitPath(home string, kind Kind) string {
	if kind == KindRelay {
		return filepath.Join(home, ".config", "systemd", "user", "peers-relay.service")
	}
	return filepath.Join(home, ".config", "systemd", "user", "peers.service")
}

func removedPathDarwinPlistPath(home string, kind Kind) string {
	label := Label
	if kind == KindRelay {
		label = RelayLabel
	}
	return filepath.Join(home, "Library", "LaunchAgents", label+".plist")
}

func removedPathRun(t *testing.T, goos string, accounts []Account, target string) ([]RemovedPathDefinition, []RemovedPathProblem) {
	t.Helper()
	opts := Options{
		GOOS:  goos,
		Level: LevelSystem,
		ListAccounts: func(context.Context) ([]Account, error) {
			return accounts, nil
		},
	}
	return FindRemovedPathDefinitions(context.Background(), opts, target)
}

// TestFindRemovedPathDefinitionsLinuxQualifies checks that a Linux unit starting
// the target under service qualifies for its slot, with the Broker and the
// relay alike.
func TestFindRemovedPathDefinitionsLinuxQualifies(t *testing.T) {
	target := removedPathTarget(t)
	cases := []struct {
		kind    Kind
		exec    string
		program string
	}{
		{KindBroker, "-" + target + " service run --allow-degraded", "peers-broker"},
		{KindRelay, target + " service run --relay", "peers-relay"},
	}
	for _, tc := range cases {
		t.Run(tc.kind.String(), func(t *testing.T) {
			home := t.TempDir()
			path := removedPathLinuxUnitPath(home, tc.kind)
			removedPathWrite(t, path, removedPathUnit(tc.exec))
			defs, problems := removedPathRun(t, "linux", []Account{{Name: "alice", UID: 1000, Home: home}}, target)
			if len(problems) != 0 {
				t.Fatalf("problems = %v, want none", problems)
			}
			want := RemovedPathDefinition{Account: "alice", Kind: tc.kind, Path: path, Binary: target, Program: tc.program}
			if len(defs) != 1 || defs[0] != want {
				t.Fatalf("defs = %+v, want [%+v]", defs, want)
			}
		})
	}
}

// TestFindRemovedPathDefinitionsLinuxIgnoresNewFormAndOtherFiles checks that a
// unit whose second word is not service and a unit starting another file do not
// qualify.
func TestFindRemovedPathDefinitionsLinuxIgnoresNewFormAndOtherFiles(t *testing.T) {
	target := removedPathTarget(t)
	link := filepath.Join(filepath.Dir(target), "peers-broker")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("cannot create the link: %v", err)
	}
	other := filepath.Join(t.TempDir(), "other-peers")
	removedPathWrite(t, other, "another binary")

	cases := []struct {
		name string
		exec string
	}{
		{"new form", link + " run --allow-degraded"},
		{"other file", other + " service run"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			removedPathWrite(t, removedPathLinuxUnitPath(home, KindBroker), removedPathUnit(tc.exec))
			defs, problems := removedPathRun(t, "linux", []Account{{Name: "alice", UID: 1000, Home: home}}, target)
			if len(problems) != 0 {
				t.Fatalf("problems = %v, want none", problems)
			}
			if len(defs) != 0 {
				t.Fatalf("defs = %+v, want none", defs)
			}
		})
	}
}

// TestFindRemovedPathDefinitionsLinuxFollowsTargetLink checks that a symbolic
// link to the target as the first word qualifies.
func TestFindRemovedPathDefinitionsLinuxFollowsTargetLink(t *testing.T) {
	target := removedPathTarget(t)
	link := filepath.Join(t.TempDir(), "system-peers")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("cannot create the link: %v", err)
	}
	home := t.TempDir()
	path := removedPathLinuxUnitPath(home, KindBroker)
	removedPathWrite(t, path, removedPathUnit(link+" service run --allow-degraded"))
	defs, problems := removedPathRun(t, "linux", []Account{{Name: "alice", UID: 1000, Home: home}}, target)
	if len(problems) != 0 {
		t.Fatalf("problems = %v, want none", problems)
	}
	want := RemovedPathDefinition{Account: "alice", Kind: KindBroker, Path: path, Binary: link, Program: "peers-broker"}
	if len(defs) != 1 || defs[0] != want {
		t.Fatalf("defs = %+v, want [%+v]", defs, want)
	}
}

// TestFindRemovedPathDefinitionsLinuxReadsQuotedAndEscapedPath checks that a
// quoted first word with a space and a doubled percent sign qualifies.
func TestFindRemovedPathDefinitionsLinuxReadsQuotedAndEscapedPath(t *testing.T) {
	target := filepath.Join(t.TempDir(), "with space", "pe%ers")
	removedPathWrite(t, target, "system binary")
	exec := `"` + strings.ReplaceAll(target, "%", "%%") + `" service run --allow-degraded`
	home := t.TempDir()
	path := removedPathLinuxUnitPath(home, KindBroker)
	removedPathWrite(t, path, removedPathUnit(exec))
	defs, problems := removedPathRun(t, "linux", []Account{{Name: "alice", UID: 1000, Home: home}}, target)
	if len(problems) != 0 {
		t.Fatalf("problems = %v, want none", problems)
	}
	want := RemovedPathDefinition{Account: "alice", Kind: KindBroker, Path: path, Binary: target, Program: "peers-broker"}
	if len(defs) != 1 || defs[0] != want {
		t.Fatalf("defs = %+v, want [%+v]", defs, want)
	}
}

// TestFindRemovedPathDefinitionsDarwin checks that an old-form plist qualifies
// for both kinds and a new-form plist does not.
func TestFindRemovedPathDefinitionsDarwin(t *testing.T) {
	target := removedPathTarget(t)
	link := filepath.Join(filepath.Dir(target), "peers-broker")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("cannot create the link: %v", err)
	}
	oldBroker := t.TempDir()
	removedPathWrite(t, removedPathDarwinPlistPath(oldBroker, KindBroker), removedPathPlist(target, "service", "run", "--allow-degraded"))
	newBroker := t.TempDir()
	removedPathWrite(t, removedPathDarwinPlistPath(newBroker, KindBroker), removedPathPlist(link, "run", "--allow-degraded"))
	oldRelay := t.TempDir()
	removedPathWrite(t, removedPathDarwinPlistPath(oldRelay, KindRelay), removedPathPlist(target, "service", "run", "--relay"))

	defs, problems := removedPathRun(t, "darwin", []Account{
		{Name: "alice", Home: oldBroker},
		{Name: "bob", Home: newBroker},
		{Name: "carol", Home: oldRelay},
	}, target)
	if len(problems) != 0 {
		t.Fatalf("problems = %v, want none", problems)
	}
	want := []RemovedPathDefinition{
		{Account: "alice", Kind: KindBroker, Path: removedPathDarwinPlistPath(oldBroker, KindBroker), Binary: target, Program: "peers-broker"},
		{Account: "carol", Kind: KindRelay, Path: removedPathDarwinPlistPath(oldRelay, KindRelay), Binary: target, Program: "peers-relay"},
	}
	if len(defs) != len(want) {
		t.Fatalf("defs = %+v, want %+v", defs, want)
	}
	for i := range want {
		if defs[i] != want[i] {
			t.Errorf("defs[%d] = %+v, want %+v", i, defs[i], want[i])
		}
	}
}

// TestFindRemovedPathDefinitionsSkipsRoot checks that uid 0 on Linux and the
// account named root on macOS are skipped although their definition qualifies.
func TestFindRemovedPathDefinitionsSkipsRoot(t *testing.T) {
	target := removedPathTarget(t)
	cases := []struct {
		name  string
		goos  string
		acct  func(home string) Account
		plant func(home string)
	}{
		{"linux uid 0", "linux", func(home string) Account { return Account{Name: "toor", UID: 0, Home: home} },
			func(home string) {
				removedPathWrite(t, removedPathLinuxUnitPath(home, KindBroker), removedPathUnit(target+" service run --allow-degraded"))
			}},
		{"darwin root", "darwin", func(home string) Account { return Account{Name: "root", Home: home} },
			func(home string) {
				removedPathWrite(t, removedPathDarwinPlistPath(home, KindBroker), removedPathPlist(target, "service", "run", "--allow-degraded"))
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			tc.plant(home)
			defs, problems := removedPathRun(t, tc.goos, []Account{tc.acct(home)}, target)
			if len(problems) != 0 || len(defs) != 0 {
				t.Fatalf("defs = %+v, problems = %v, want none", defs, problems)
			}
		})
	}
}

// TestFindRemovedPathDefinitionsSkipsInvalidHome checks that an empty, relative
// or root home is skipped.
func TestFindRemovedPathDefinitionsSkipsInvalidHome(t *testing.T) {
	target := removedPathTarget(t)
	work := t.TempDir()
	t.Chdir(work)
	removedPathWrite(t, filepath.Join(work, ".config", "systemd", "user", "peers.service"),
		removedPathUnit(target+" service run --allow-degraded"))
	removedPathWrite(t, filepath.Join(work, "relative", "home", ".config", "systemd", "user", "peers.service"),
		removedPathUnit(target+" service run --allow-degraded"))
	accounts := []Account{
		{Name: "empty", UID: 1000, Home: ""},
		{Name: "relative", UID: 1001, Home: "relative/home"},
		{Name: "slash", UID: 1002, Home: "/"},
	}
	defs, problems := removedPathRun(t, "linux", accounts, target)
	if len(problems) != 0 || len(defs) != 0 {
		t.Fatalf("defs = %+v, problems = %v, want none", defs, problems)
	}
}

// TestFindRemovedPathDefinitionsSkipsDuplicateHome checks that a home an earlier
// account had is checked once.
func TestFindRemovedPathDefinitionsSkipsDuplicateHome(t *testing.T) {
	target := removedPathTarget(t)
	home := t.TempDir()
	removedPathWrite(t, removedPathLinuxUnitPath(home, KindBroker), removedPathUnit(target+" service run --allow-degraded"))
	defs, problems := removedPathRun(t, "linux", []Account{
		{Name: "first", UID: 1000, Home: home},
		{Name: "second", UID: 1001, Home: home},
	}, target)
	if len(problems) != 0 {
		t.Fatalf("problems = %v, want none", problems)
	}
	if len(defs) != 1 || defs[0].Account != "first" {
		t.Fatalf("defs = %+v, want the first account's definition only", defs)
	}
}

// TestFindRemovedPathDefinitionsSilent checks that a missing home, a missing
// definition and a home root cannot reach are skipped without a problem.
func TestFindRemovedPathDefinitionsSilent(t *testing.T) {
	target := removedPathTarget(t)
	missingHome := filepath.Join(t.TempDir(), "absent")
	emptyHome := t.TempDir()

	defs, problems := removedPathRun(t, "linux", []Account{
		{Name: "missinghome", UID: 1000, Home: missingHome},
		{Name: "nodefinition", UID: 1001, Home: emptyHome},
	}, target)
	if len(problems) != 0 || len(defs) != 0 {
		t.Fatalf("defs = %+v, problems = %v, want none", defs, problems)
	}

	t.Run("unreachable home", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root can read a mode-000 home, so the test cannot show it skipped")
		}
		home := t.TempDir()
		removedPathWrite(t, removedPathLinuxUnitPath(home, KindBroker), removedPathUnit(target+" service run --allow-degraded"))
		if err := os.Chmod(home, 0o000); err != nil {
			t.Fatalf("cannot make the home unreachable: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(home, 0o700) })
		defs, problems := removedPathRun(t, "linux", []Account{{Name: "blocked", UID: 1000, Home: home}}, target)
		if len(problems) != 0 || len(defs) != 0 {
			t.Fatalf("defs = %+v, problems = %v, want none", defs, problems)
		}
	})
}

// TestFindRemovedPathDefinitionsSilentNotDirectory checks that a definition
// below a regular file, which a stat reports as not a directory, is skipped
// without a problem.
func TestFindRemovedPathDefinitionsSilentNotDirectory(t *testing.T) {
	target := removedPathTarget(t)
	home := t.TempDir()
	if err := os.WriteFile(filepath.Join(home, ".config"), []byte("not a directory"), 0o644); err != nil {
		t.Fatalf("cannot write the file standing where .config belongs: %v", err)
	}
	defs, problems := removedPathRun(t, "linux", []Account{{Name: "alice", UID: 1000, Home: home}}, target)
	if len(problems) != 0 || len(defs) != 0 {
		t.Fatalf("defs = %+v, problems = %v, want none", defs, problems)
	}
}

// TestFindRemovedPathDefinitionsProblemFIFO checks that a FIFO at the definition
// path is reported and does not block the check.
func TestFindRemovedPathDefinitionsProblemFIFO(t *testing.T) {
	target := removedPathTarget(t)
	home := t.TempDir()
	path := removedPathLinuxUnitPath(home, KindBroker)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("cannot create the slot directory: %v", err)
	}
	if err := syscall.Mkfifo(path, 0o644); err != nil {
		t.Skipf("cannot create a FIFO: %v", err)
	}
	opts := Options{
		GOOS:  "linux",
		Level: LevelSystem,
		ListAccounts: func(context.Context) ([]Account, error) {
			return []Account{{Name: "alice", UID: 1000, Home: home}}, nil
		},
	}
	done := make(chan struct{})
	var problems []RemovedPathProblem
	go func() {
		_, problems = FindRemovedPathDefinitions(context.Background(), opts, target)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the check did not return within 2 seconds for a FIFO definition")
	}
	if len(problems) != 1 || problems[0].Path != path {
		t.Fatalf("problems = %+v, want one problem naming %s", problems, path)
	}
}

// TestFindRemovedPathDefinitionsProblemSymlink checks that a symbolic link at the
// definition path is reported and not followed.
func TestFindRemovedPathDefinitionsProblemSymlink(t *testing.T) {
	target := removedPathTarget(t)
	home := t.TempDir()
	path := removedPathLinuxUnitPath(home, KindBroker)
	removedPathWrite(t, path+".real", removedPathUnit(target+" service run --allow-degraded"))
	if err := os.Symlink(path+".real", path); err != nil {
		t.Fatalf("cannot create the link: %v", err)
	}
	defs, problems := removedPathRun(t, "linux", []Account{{Name: "alice", UID: 1000, Home: home}}, target)
	if len(defs) != 0 {
		t.Fatalf("defs = %+v, want none", defs)
	}
	if len(problems) != 1 || problems[0].Path != path || !strings.Contains(problems[0].Reason, "symbolic link") {
		t.Fatalf("problems = %+v, want one symbolic-link problem naming %s", problems, path)
	}
}

// TestFindRemovedPathDefinitionsProblemOversized checks that a definition over
// 64 KiB is reported.
func TestFindRemovedPathDefinitionsProblemOversized(t *testing.T) {
	target := removedPathTarget(t)
	home := t.TempDir()
	path := removedPathLinuxUnitPath(home, KindBroker)
	removedPathWrite(t, path, removedPathUnit(target+" service run --allow-degraded")+strings.Repeat("#", maxDefinitionBytes))
	defs, problems := removedPathRun(t, "linux", []Account{{Name: "alice", UID: 1000, Home: home}}, target)
	if len(defs) != 0 {
		t.Fatalf("defs = %+v, want none", defs)
	}
	if len(problems) != 1 || problems[0].Path != path || !strings.Contains(problems[0].Reason, "larger than") {
		t.Fatalf("problems = %+v, want one size problem naming %s", problems, path)
	}
}

// TestFindRemovedPathDefinitionsProblemNoExecStart checks that a unit with no
// ExecStart in its [Service] section is reported.
func TestFindRemovedPathDefinitionsProblemNoExecStart(t *testing.T) {
	target := removedPathTarget(t)
	home := t.TempDir()
	path := removedPathLinuxUnitPath(home, KindBroker)
	removedPathWrite(t, path, "[Service]\nType=simple\nRestart=always\n")
	defs, problems := removedPathRun(t, "linux", []Account{{Name: "alice", UID: 1000, Home: home}}, target)
	if len(defs) != 0 {
		t.Fatalf("defs = %+v, want none", defs)
	}
	if len(problems) != 1 || problems[0].Path != path || !strings.Contains(problems[0].Reason, "ExecStart") {
		t.Fatalf("problems = %+v, want one ExecStart problem naming %s", problems, path)
	}
}

// TestFindRemovedPathDefinitionsProblemDarwinParse checks that an unparseable
// plist is reported with its path, which the reason does not repeat.
func TestFindRemovedPathDefinitionsProblemDarwinParse(t *testing.T) {
	target := removedPathTarget(t)
	home := t.TempDir()
	path := removedPathDarwinPlistPath(home, KindBroker)
	removedPathWrite(t, path, "<plist><dict></plist>")
	defs, problems := removedPathRun(t, "darwin", []Account{{Name: "alice", Home: home}}, target)
	if len(defs) != 0 {
		t.Fatalf("defs = %+v, want none", defs)
	}
	if len(problems) != 1 || problems[0].Path != path {
		t.Fatalf("problems = %+v, want one problem naming %s", problems, path)
	}
	if strings.Contains(problems[0].Reason, path) {
		t.Errorf("reason %q repeats the definition path", problems[0].Reason)
	}
}

// TestFindRemovedPathDefinitionsProblemListingFails checks that a failed account
// listing is one problem with no path.
func TestFindRemovedPathDefinitionsProblemListingFails(t *testing.T) {
	target := removedPathTarget(t)
	opts := Options{
		GOOS:         "linux",
		Level:        LevelSystem,
		ListAccounts: func(context.Context) ([]Account, error) { return nil, errors.New("getent failed") },
	}
	defs, problems := FindRemovedPathDefinitions(context.Background(), opts, target)
	if len(defs) != 0 {
		t.Fatalf("defs = %+v, want none", defs)
	}
	if len(problems) != 1 || problems[0].Path != "" || !strings.Contains(problems[0].Reason, "getent failed") {
		t.Fatalf("problems = %+v, want one listing problem", problems)
	}
}

// TestFindRemovedPathDefinitionsProblemListingBound checks that the default
// listing stops at its bound and reports it.
func TestFindRemovedPathDefinitionsProblemListingBound(t *testing.T) {
	oldBound := accountListBound
	oldCommand := accountListCommand
	accountListBound = 50 * time.Millisecond
	accountListCommand = func(ctx context.Context, name string, args ...string) ([]byte, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	t.Cleanup(func() {
		accountListBound = oldBound
		accountListCommand = oldCommand
	})
	opts := Options{GOOS: "linux", Level: LevelSystem}
	started := time.Now()
	defs, problems := FindRemovedPathDefinitions(context.Background(), opts, removedPathTarget(t))
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("the bounded listing took %s, want it to stop at its bound", elapsed)
	}
	if len(defs) != 0 {
		t.Fatalf("defs = %+v, want none", defs)
	}
	if len(problems) != 1 || problems[0].Path != "" || problems[0].Reason != "did not finish within 5 seconds" {
		t.Fatalf("problems = %+v, want one listing problem naming the bound", problems)
	}
}

// TestFindRemovedPathDefinitionsProblemListingCommandFails checks that a failed
// platform listing is one problem whose reason is the command's error, not a
// second prefix around it.
func TestFindRemovedPathDefinitionsProblemListingCommandFails(t *testing.T) {
	oldCommand := accountListCommand
	accountListCommand = func(context.Context, string, ...string) ([]byte, error) {
		return nil, errors.New("exit status 1")
	}
	t.Cleanup(func() { accountListCommand = oldCommand })
	opts := Options{GOOS: "linux", Level: LevelSystem}
	defs, problems := FindRemovedPathDefinitions(context.Background(), opts, removedPathTarget(t))
	if len(defs) != 0 {
		t.Fatalf("defs = %+v, want none", defs)
	}
	if len(problems) != 1 || problems[0].Path != "" || problems[0].Reason != "exit status 1" {
		t.Fatalf("problems = %+v, want one listing problem with the command's reason", problems)
	}
}

// TestFindRemovedPathDefinitionsStopsAtEndedContext checks that a context that
// has already ended returns at once without listing.
func TestFindRemovedPathDefinitionsStopsAtEndedContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	listed := false
	opts := Options{
		GOOS:         "linux",
		Level:        LevelSystem,
		ListAccounts: func(context.Context) ([]Account, error) { listed = true; return nil, nil },
	}
	defs, problems := FindRemovedPathDefinitions(ctx, opts, removedPathTarget(t))
	if listed {
		t.Error("the check listed accounts after its context ended")
	}
	if len(defs) != 0 || len(problems) != 0 {
		t.Fatalf("defs = %+v, problems = %v, want none", defs, problems)
	}
}

// TestFindRemovedPathDefinitionsStopsWhenTheContextEndsDuringTheCheck checks
// that the account loop stops once the context ends after the listing, naming
// none of the accounts it had not reached.
func TestFindRemovedPathDefinitionsStopsWhenTheContextEndsDuringTheCheck(t *testing.T) {
	target := removedPathTarget(t)
	home := t.TempDir()
	removedPathWrite(t, removedPathLinuxUnitPath(home, KindBroker), removedPathUnit(target+" service run --allow-degraded"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	opts := Options{
		GOOS:  "linux",
		Level: LevelSystem,
		ListAccounts: func(context.Context) ([]Account, error) {
			cancel()
			return []Account{{Name: "alice", UID: 1000, Home: home}}, nil
		},
	}
	defs, problems := FindRemovedPathDefinitions(ctx, opts, target)
	if len(defs) != 0 || len(problems) != 0 {
		t.Fatalf("defs = %+v, problems = %v, want none", defs, problems)
	}
}

// TestFindRemovedPathDefinitionsSorts checks that findings are sorted by account
// name and within an account the Broker before the relay.
func TestFindRemovedPathDefinitionsSorts(t *testing.T) {
	target := removedPathTarget(t)
	homeM := t.TempDir()
	homeA := t.TempDir()
	for _, home := range []string{homeM, homeA} {
		removedPathWrite(t, removedPathLinuxUnitPath(home, KindBroker), removedPathUnit(target+" service run --allow-degraded"))
		removedPathWrite(t, removedPathLinuxUnitPath(home, KindRelay), removedPathUnit(target+" service run --relay"))
	}
	defs, problems := removedPathRun(t, "linux", []Account{
		{Name: "mary", UID: 1000, Home: homeM},
		{Name: "alice", UID: 1001, Home: homeA},
	}, target)
	if len(problems) != 0 {
		t.Fatalf("problems = %v, want none", problems)
	}
	var got []string
	for _, def := range defs {
		got = append(got, def.Account+"/"+def.Kind.String())
	}
	want := []string{"alice/Broker", "alice/relay", "mary/Broker", "mary/relay"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

// TestRemovedPathParsePasswd checks that getent passwd parsing takes the name,
// uid and home and skips blank and malformed lines.
func TestRemovedPathParsePasswd(t *testing.T) {
	out := "root:x:0:0:root:/root:/bin/bash\n" +
		"alice:x:1000:1000:Alice:/home/alice:/bin/sh\n" +
		"\n" +
		"badline\n" +
		"bob:x:notanumber:1001::/home/bob:/bin/sh\n" +
		"carol:x:1002:1002::/home/carol:/bin/sh\r\n"
	got := parsePasswd(out)
	want := []Account{
		{Name: "root", UID: 0, Home: "/root"},
		{Name: "alice", UID: 1000, Home: "/home/alice"},
		{Name: "carol", UID: 1002, Home: "/home/carol"},
	}
	if len(got) != len(want) {
		t.Fatalf("accounts = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("accounts[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// TestRemovedPathParseDSClUsers checks that dscl output parsing takes a name and
// a home per line and skips blank and malformed lines.
func TestRemovedPathParseDSClUsers(t *testing.T) {
	out := "root /var/root\n" +
		"alice /Users/alice\n" +
		"\n" +
		"too many fields here\n" +
		"bob /Users/bob\n"
	got := parseDSClUsers(out)
	want := []Account{
		{Name: "root", Home: "/var/root"},
		{Name: "alice", Home: "/Users/alice"},
		{Name: "bob", Home: "/Users/bob"},
	}
	if len(got) != len(want) {
		t.Fatalf("accounts = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("accounts[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// TestFindRemovedPathDefinitionsListsWithPlatformCommand checks that a nil seam
// lists the accounts with getent passwd on Linux and dscl on macOS, reading only
// standard output.
func TestFindRemovedPathDefinitionsListsWithPlatformCommand(t *testing.T) {
	target := removedPathTarget(t)
	home := t.TempDir()
	removedPathWrite(t, removedPathLinuxUnitPath(home, KindBroker), removedPathUnit(target+" service run --allow-degraded"))
	cases := []struct {
		goos  string
		want  []string
		reply string
		defs  int
	}{
		{"linux", []string{"getent", "passwd"}, "alice:x:1000:1000::" + home + ":/bin/sh\n", 1},
		{"darwin", []string{"dscl", ".", "-list", "/Users", "NFSHomeDirectory"}, "alice " + home + "\n", 0},
	}
	for _, tc := range cases {
		t.Run(tc.goos, func(t *testing.T) {
			oldCommand := accountListCommand
			var got [][]string
			accountListCommand = func(ctx context.Context, name string, args ...string) ([]byte, error) {
				got = append(got, append([]string{name}, args...))
				return []byte(tc.reply), nil
			}
			t.Cleanup(func() { accountListCommand = oldCommand })

			opts := Options{GOOS: tc.goos, Level: LevelSystem}
			defs, problems := FindRemovedPathDefinitions(context.Background(), opts, target)
			if len(problems) != 0 {
				t.Fatalf("problems = %v, want none", problems)
			}
			if len(defs) != tc.defs {
				t.Fatalf("defs = %+v, want %d", defs, tc.defs)
			}
			if len(got) != 1 || strings.Join(got[0], " ") != strings.Join(tc.want, " ") {
				t.Fatalf("listing commands = %v, want one %v", got, tc.want)
			}
		})
	}
}

// TestFindRemovedPathDefinitionsWritesNothing checks that the check changes no
// planted file and runs no service-manager command.
func TestFindRemovedPathDefinitionsWritesNothing(t *testing.T) {
	target := removedPathTarget(t)
	home := t.TempDir()
	unitPath := removedPathLinuxUnitPath(home, KindBroker)
	relayPath := removedPathLinuxUnitPath(home, KindRelay)
	removedPathWrite(t, unitPath, removedPathUnit(target+" service run --allow-degraded"))
	removedPathWrite(t, relayPath, removedPathUnit(target+" service run --relay"))

	before := removedPathSnapshot(t, target, unitPath, relayPath)

	oldCommand := accountListCommand
	var listed [][]string
	accountListCommand = func(ctx context.Context, name string, args ...string) ([]byte, error) {
		listed = append(listed, append([]string{name}, args...))
		return []byte("alice:x:1000:1000::" + home + ":/bin/sh\n"), nil
	}
	t.Cleanup(func() { accountListCommand = oldCommand })

	var ran [][]string
	opts := Options{
		GOOS:  "linux",
		Level: LevelSystem,
		Run: func(name string, args ...string) ([]byte, error) {
			ran = append(ran, append([]string{name}, args...))
			return nil, errors.New("no command may run")
		},
	}
	defs, problems := FindRemovedPathDefinitions(context.Background(), opts, target)
	if len(problems) != 0 {
		t.Fatalf("problems = %v, want none", problems)
	}
	if len(defs) != 2 {
		t.Fatalf("defs = %+v, want two", defs)
	}
	if len(ran) != 0 {
		t.Errorf("commands run = %v, want only the account listing", ran)
	}
	if len(listed) != 1 || strings.Join(listed[0], " ") != "getent passwd" {
		t.Fatalf("listing commands = %v, want one getent passwd", listed)
	}
	if got := removedPathSnapshot(t, target, unitPath, relayPath); !removedPathSameFiles(before, got) {
		t.Fatalf("the check changed a file: before %+v, after %+v", before, got)
	}
}

type removedPathFileState struct {
	content string
	mode    os.FileMode
	modTime time.Time
}

func removedPathSnapshot(t *testing.T, paths ...string) map[string]removedPathFileState {
	t.Helper()
	states := make(map[string]removedPathFileState, len(paths))
	for _, path := range paths {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("cannot stat %s: %v", path, err)
		}
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("cannot read %s: %v", path, err)
		}
		states[path] = removedPathFileState{content: string(content), mode: info.Mode().Perm(), modTime: info.ModTime()}
	}
	return states
}

func removedPathSameFiles(before, after map[string]removedPathFileState) bool {
	if len(before) != len(after) {
		return false
	}
	for path, state := range before {
		got, ok := after[path]
		if !ok || got.content != state.content || got.mode != state.mode || !got.modTime.Equal(state.modTime) {
			return false
		}
	}
	return true
}
