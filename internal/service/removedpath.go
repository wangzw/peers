package service

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// maxDefinitionBytes is the largest user-level definition the removed-path
// check reads.
const maxDefinitionBytes = 64 << 10

// Account is one account as the account listing reports it.
type Account struct {
	Name string // the account name
	UID  int    // the user id on Linux; unused on macOS, whose listing carries none
	Home string // the home directory
}

// RemovedPathDefinition is one other account's user-level service definition
// that starts the system-level binary with a command path the installed
// release no longer accepts.
type RemovedPathDefinition struct {
	Account string // the account whose definition it is
	Kind    Kind   // the service kind of the definition's slot
	Path    string // the definition file
	Binary  string // the first word of the start command, as the definition names it
	Program string // the program whose install rewrites the definition
}

// RemovedPathProblem is something the check could not do. It changes neither the
// findings nor the caller's outcome. A problem with an empty Path is the account
// list itself.
type RemovedPathProblem struct {
	Account string // the account whose definition could not be checked
	Path    string // the definition file that could not be checked; empty for the account list
	Reason  string // what failed
}

// FindRemovedPathDefinitions returns the user-level definitions of the accounts
// ctx lets it list that start target with the command group of v0.5.0 to
// v0.10.0, sorted by account name and then the Broker before
// the relay, together with the problems it met. The accounts are listed through
// o.ListAccounts when it is set and the platform command otherwise. It writes
// nothing, runs no service-manager command and stops when ctx ends.
func FindRemovedPathDefinitions(ctx context.Context, o Options, target string) (defs []RemovedPathDefinition, problems []RemovedPathProblem) {
	if ctx.Err() != nil {
		return nil, nil
	}
	accounts, err := listAccounts(ctx, o)
	if err != nil {
		return nil, []RemovedPathProblem{{Reason: err.Error()}}
	}
	seenHomes := make(map[string]bool, len(accounts))
	for _, acct := range accounts {
		if ctx.Err() != nil {
			break
		}
		if !checkableAccount(o, acct, seenHomes) {
			continue
		}
		seenHomes[acct.Home] = true
		for _, kind := range []Kind{KindBroker, KindRelay} {
			def, problem, ok := checkAccountSlot(o, acct, kind, target)
			if problem != nil {
				problems = append(problems, *problem)
			}
			if ok {
				defs = append(defs, def)
			}
		}
	}
	sort.SliceStable(defs, func(i, j int) bool {
		if defs[i].Account != defs[j].Account {
			return defs[i].Account < defs[j].Account
		}
		return defs[i].Kind < defs[j].Kind
	})
	return defs, problems
}

// checkableAccount reports whether acct's user level is looked at: root has
// none, a home must be an absolute path other than /, and an account sharing a
// home with an earlier one is checked once.
func checkableAccount(o Options, acct Account, seenHomes map[string]bool) bool {
	if acct.Name == "" {
		return false
	}
	switch o.GOOS {
	case "linux":
		if acct.UID == 0 {
			return false
		}
	case "darwin":
		if acct.Name == "root" {
			return false
		}
	}
	if acct.Home == "" || acct.Home == "/" || !filepath.IsAbs(acct.Home) {
		return false
	}
	return !seenHomes[acct.Home]
}

func checkAccountSlot(o Options, acct Account, kind Kind, target string) (RemovedPathDefinition, *RemovedPathProblem, bool) {
	slotOpts := o
	slotOpts.Kind = kind
	slotOpts.Level = LevelUser
	slotOpts.Home = acct.Home
	slotOpts.XDGConfigHome = ""
	path, err := unitPath(slotOpts)
	if err != nil {
		return RemovedPathDefinition{}, &RemovedPathProblem{Account: acct.Name, Reason: err.Error()}, false
	}
	content, exists, err := readDefinitionFile(path)
	if err != nil {
		return RemovedPathDefinition{}, &RemovedPathProblem{Account: acct.Name, Path: path, Reason: err.Error()}, false
	}
	if !exists {
		return RemovedPathDefinition{}, nil, false
	}
	words, err := definitionStartCommand(o, content)
	if err != nil {
		return RemovedPathDefinition{}, &RemovedPathProblem{Account: acct.Name, Path: path, Reason: err.Error()}, false
	}
	if !removedCommandPath(words, target) {
		return RemovedPathDefinition{}, nil, false
	}
	return RemovedPathDefinition{
		Account: acct.Name,
		Kind:    kind,
		Path:    path,
		Binary:  words[0],
		Program: kind.Program(),
	}, nil, true
}

// readDefinitionFile reads the definition at path without following a symbolic
// link or blocking on a special file. exists is false for a path that is
// missing or that cannot be reached (a missing directory, permission denied),
// which the check skips without a word; a file that exists but is not a regular
// file, cannot be read or exceeds maxDefinitionBytes is an error.
func readDefinitionFile(path string) (content []byte, exists bool, err error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		switch {
		case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ENOTDIR),
			errors.Is(err, syscall.EACCES), errors.Is(err, syscall.EPERM):
			return nil, false, nil
		case errors.Is(err, syscall.ELOOP):
			return nil, true, errors.New("the file is a symbolic link")
		default:
			return nil, true, err
		}
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, true, err
	}
	if !info.Mode().IsRegular() {
		return nil, true, errors.New("the file is not a regular file")
	}
	if info.Size() > maxDefinitionBytes {
		return nil, true, fmt.Errorf("the file is larger than %d bytes", maxDefinitionBytes)
	}
	content, err = io.ReadAll(io.LimitReader(f, maxDefinitionBytes+1))
	if err != nil {
		return nil, true, fmt.Errorf("cannot read it: %w", err)
	}
	return content, true, nil
}

func definitionStartCommand(o Options, content []byte) ([]string, error) {
	switch o.GOOS {
	case "linux":
		words := declaredExecStart(string(content))
		if len(words) == 0 {
			return nil, errors.New("the definition declares no ExecStart= in its [Service] section")
		}
		return words, nil
	case "darwin":
		args, found, err := launchdProgramArguments(string(content))
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, errors.New("the definition declares no ProgramArguments array")
		}
		return args, nil
	}
	return nil, fmt.Errorf("cannot read a start command on platform %q", o.GOOS)
}

// launchdProgramArguments returns every item of the plist's ProgramArguments
// array. found is false when the array is absent.
func launchdProgramArguments(content string) (args []string, found bool, err error) {
	dec := xml.NewDecoder(strings.NewReader(content))
	afterKey := false
	inArray := false
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return args, found, nil
		}
		if err != nil {
			return nil, false, fmt.Errorf("cannot parse the definition: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "key":
				var text string
				if err := dec.DecodeElement(&text, &t); err != nil {
					return nil, false, fmt.Errorf("cannot parse the definition: %w", err)
				}
				afterKey = strings.TrimSpace(text) == "ProgramArguments"
			case "array":
				if afterKey {
					inArray = true
					found = true
					afterKey = false
				}
			case "string":
				if !inArray {
					continue
				}
				var text string
				if err := dec.DecodeElement(&text, &t); err != nil {
					return nil, false, fmt.Errorf("cannot parse the definition: %w", err)
				}
				args = append(args, text)
			}
		case xml.EndElement:
			if t.Name.Local == "array" {
				inArray = false
			}
		}
	}
}

// removedCommandPath reports whether words start target under the command group
// service, which releases v0.5.0 to v0.10.0 accepted.
func removedCommandPath(words []string, target string) bool {
	if len(words) < 2 || words[1] != "service" {
		return false
	}
	return sameFile(words[0], target)
}

func sameFile(a, b string) bool {
	aInfo, err := os.Stat(a)
	if err != nil {
		return false
	}
	bInfo, err := os.Stat(b)
	if err != nil {
		return false
	}
	return os.SameFile(aInfo, bInfo)
}

// accountListBoundText spells accountListBound in the listing's bound problem.
const accountListBoundText = "5 seconds"

var (
	// accountListBound bounds the default account listing.
	accountListBound = 5 * time.Second
	// accountListCommand runs the account listing command.
	accountListCommand = runAccountListCommand
)

func runAccountListCommand(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	err := cmd.Run()
	return stdout.Bytes(), err
}

func listAccounts(ctx context.Context, o Options) ([]Account, error) {
	if o.ListAccounts != nil {
		return o.ListAccounts(ctx)
	}
	return listHostAccounts(ctx, o)
}

// listHostAccounts lists the accounts the platform enumerates, reading the
// command's standard output only. The error is the reason the caller's note
// gives, without a prefix of its own.
func listHostAccounts(ctx context.Context, o Options) ([]Account, error) {
	ctx, cancel := context.WithTimeout(ctx, accountListBound)
	defer cancel()
	var (
		out []byte
		err error
	)
	switch o.GOOS {
	case "linux":
		out, err = accountListCommand(ctx, "getent", "passwd")
	case "darwin":
		out, err = accountListCommand(ctx, "dscl", ".", "-list", "/Users", "NFSHomeDirectory")
	default:
		return nil, fmt.Errorf("the account listing is not available on platform %q", o.GOOS)
	}
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return nil, errors.New("did not finish within " + accountListBoundText)
		}
		return nil, err
	}
	if o.GOOS == "linux" {
		return parsePasswd(string(out)), nil
	}
	return parseDSClUsers(string(out)), nil
}

// parsePasswd parses getent passwd: name:password:uid:gid:gecos:home:shell.
func parsePasswd(out string) []Account {
	var accounts []Account
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Split(strings.TrimRight(line, "\r"), ":")
		if len(fields) < 7 || fields[0] == "" {
			continue
		}
		uid, err := strconv.Atoi(fields[2])
		if err != nil {
			continue
		}
		accounts = append(accounts, Account{Name: fields[0], UID: uid, Home: fields[5]})
	}
	return accounts
}

// parseDSClUsers parses dscl . -list /Users NFSHomeDirectory: a name and a home
// per line.
func parseDSClUsers(out string) []Account {
	var accounts []Account
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		accounts = append(accounts, Account{Name: fields[0], Home: fields[1]})
	}
	return accounts
}
