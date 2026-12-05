package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/wangzw/peers/internal/accountdb"
)

// relayAccountRecordPath is the file that records which of the relay account
// and its group a peers installation created.
const relayAccountRecordPath = "/var/lib/peers/relay-account"

// macOS system account ids lie in this range; the relay account and its group
// take the first one free as both.
const (
	relayAccountFirstID = 200
	relayAccountLastID  = 400
)

// RelayAccount describes the unprivileged account a system-level relay runs as
// and the group of its own.
type RelayAccount struct {
	User    string // the account name
	Group   string // the relay group, the account's primary group
	UID     uint32 // the account's user id
	GID     uint32 // the relay group's group id
	Created bool   // this call created the account
}

// EnsureRelayAccount creates the relay group and account when they do not
// exist, reuses ones that satisfy the installation's rules, and records what
// the installation created. It runs at the system level as root only.
//
// An existing account is reused only when its user id is not 0; an existing
// group only when no member other than the account belongs to it, counting its
// member list and every account whose primary group it is. A missing account is
// created with the relay group as its primary group. The record is written
// after each creation, so a later installation adds a line and never removes
// one.
func EnsureRelayAccount(ctx context.Context, opts Options) (RelayAccount, error) {
	if err := ctx.Err(); err != nil {
		return RelayAccount{}, err
	}
	if opts.Level != LevelSystem {
		return RelayAccount{}, errors.New("the relay account exists only at the system level")
	}
	if opts.EUID != 0 {
		return RelayAccount{}, fmt.Errorf("creating the relay account must run as root; the effective user id is %d", opts.EUID)
	}
	if opts.Relay.Account == nil {
		return RelayAccount{}, errors.New("the Account relay hook is not set")
	}
	userName, groupName := opts.Relay.Account()
	if userName == "" || groupName == "" {
		return RelayAccount{}, errors.New("the relay account and its group must have names")
	}

	account, found, err := lookupRelayAccount(opts, userName)
	if err != nil {
		return RelayAccount{}, err
	}
	if found && account.UID == 0 {
		return RelayAccount{}, fmt.Errorf("cannot use the existing account %s as the relay account: its user id is 0", userName)
	}

	gid, groupExists, err := lookupGroup(opts, groupName)
	if err != nil {
		return RelayAccount{}, err
	}
	if found {
		// The relay account is reused only when the relay group of the same name
		// is its primary group; otherwise it is refused like the other reuse
		// cases and nothing changes.
		if !groupExists {
			return RelayAccount{}, fmt.Errorf(
				"cannot use the existing account %s as the relay account: its primary group %s does not exist",
				userName, groupName)
		}
		if int(account.GID) != gid {
			return RelayAccount{}, fmt.Errorf(
				"cannot use the existing account %s as the relay account: its primary group id is %d, not the relay group %s (%d)",
				userName, account.GID, groupName, gid)
		}
	}
	if groupExists {
		others, err := relayGroupOtherMembers(opts, groupName, gid, userName)
		if err != nil {
			return RelayAccount{}, err
		}
		if len(others) > 0 {
			return RelayAccount{}, fmt.Errorf(
				"cannot use the existing group %s as the relay group: it has members other than %s: %s; a member of the relay group reads the relay's configuration and key hashes",
				groupName, userName, joinAnd(others))
		}
	}

	if !found {
		if err := checkRelayAccountTools(opts, userName, groupName); err != nil {
			return RelayAccount{}, err
		}
	}

	if !groupExists {
		if _, err := createRelayGroup(opts, groupName); err != nil {
			return RelayAccount{}, err
		}
		if err := recordRelayAccountCreation(opts, "group", groupName); err != nil {
			return RelayAccount{}, err
		}
	}

	created := false
	if !found {
		if err := createRelayUser(opts, userName, groupName); err != nil {
			return RelayAccount{}, err
		}
		created = true
		if err := recordRelayAccountCreation(opts, "account", userName); err != nil {
			return RelayAccount{}, err
		}
		account, found, err = lookupRelayAccount(opts, userName)
		if err != nil {
			return RelayAccount{}, err
		}
		if !found {
			return RelayAccount{}, fmt.Errorf("cannot create the relay account %s: it is still missing afterwards", userName)
		}
	}

	gid, groupExists, err = lookupGroup(opts, groupName)
	if err != nil {
		return RelayAccount{}, err
	}
	if !groupExists {
		return RelayAccount{}, fmt.Errorf("cannot create the relay group %s: it is still missing afterwards", groupName)
	}
	return RelayAccount{User: userName, Group: groupName, UID: account.UID, GID: uint32(gid), Created: created}, nil
}

// lookupRelayAccount looks the relay account up through the Options seam, or
// through the account database when no seam is set. A missing account is
// reported with found false.
func lookupRelayAccount(opts Options, name string) (accountdb.User, bool, error) {
	lookup := opts.LookupAccount
	if lookup == nil {
		lookup = accountdb.LookupName
	}
	user, err := lookup(name)
	if errors.Is(err, accountdb.ErrNotFound) {
		return accountdb.User{}, false, nil
	}
	if err != nil {
		return accountdb.User{}, false, fmt.Errorf("cannot look up the account %q: %w", name, err)
	}
	return user, true, nil
}

// relayGroupOtherMembers lists the accounts that belong to the relay group
// besides the relay account itself.
func relayGroupOtherMembers(opts Options, name string, gid int, account string) ([]string, error) {
	members, err := groupMembers(opts, name)
	if err != nil {
		return nil, err
	}
	primary, err := primaryGroupAccounts(opts, gid)
	if err != nil {
		return nil, err
	}
	var others []string
	for _, member := range append(members, primary...) {
		if member != account {
			others = append(others, member)
		}
	}
	return sortedMemberNames(others), nil
}

// checkRelayAccountTools refuses to create the account when either command the
// creation runs is missing, before anything is written.
func checkRelayAccountTools(opts Options, user, group string) error {
	if opts.GOOS == "darwin" {
		// macOS creates the account with dscl, so no Linux tool is needed.
		return nil
	}
	if opts.LookPath == nil {
		return nil
	}
	for _, tool := range []string{"groupadd", "useradd"} {
		if _, err := opts.LookPath(tool); err != nil {
			return fmt.Errorf(
				"cannot create the relay account: groupadd and useradd were not found; create the group %s and the account %s with %s as its primary group and a user id other than 0, then run sudo peers service install --relay again",
				group, user, group)
		}
	}
	return nil
}

// createRelayGroup creates the relay group and returns its group id.
func createRelayGroup(opts Options, name string) (int, error) {
	if opts.GOOS == "darwin" {
		return createRelayGroupDarwin(opts, name)
	}
	if err := runRelayAccountCommand(opts, "groupadd", "--system", name); err != nil {
		return 0, err
	}
	gid, exists, err := lookupGroup(opts, name)
	if err != nil {
		return 0, err
	}
	if !exists {
		return 0, fmt.Errorf("cannot create the relay group %s: it is still missing afterwards", name)
	}
	return gid, nil
}

// createRelayGroupDarwin creates the group with the first id free as both a
// user id and a group id.
func createRelayGroupDarwin(opts Options, name string) (int, error) {
	gid, err := firstFreeRelayAccountID(opts)
	if err != nil {
		return 0, err
	}
	for _, argv := range [][]string{
		{"dscl", ".", "-create", "/Groups/" + name},
		{"dscl", ".", "-create", "/Groups/" + name, "PrimaryGroupID", strconv.Itoa(gid)},
		{"dscl", ".", "-create", "/Groups/" + name, "RealName", "peers relay"},
	} {
		if err := runRelayAccountCommand(opts, argv...); err != nil {
			return 0, err
		}
	}
	return gid, nil
}

// createRelayUser creates the relay account with the relay group as its
// primary group.
func createRelayUser(opts Options, user, group string) error {
	if opts.GOOS == "darwin" {
		return createRelayUserDarwin(opts, user, group)
	}
	return runRelayAccountCommand(opts, "useradd",
		"--system", "--gid", group, "--home-dir", "/var/lib/peers-relay",
		"--no-create-home", "--shell", "/usr/sbin/nologin",
		"--comment", "peers relay", user)
}

// createRelayUserDarwin creates the account with the relay group's id as both
// its user id and its primary group id. When another account already uses that
// id as its user id, the account takes the first free id in the range instead,
// because a user id must be unique, while the group keeps its id.
func createRelayUserDarwin(opts Options, user, group string) error {
	gid, exists, err := lookupGroup(opts, group)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("cannot create the relay account %s: its group %s does not exist", user, group)
	}
	uid := gid
	userIDs, err := darwinIDSet(opts, "/Users", "UniqueID")
	if err != nil {
		return err
	}
	if userIDs[gid] {
		uid, err = firstFreeRelayAccountID(opts)
		if err != nil {
			return err
		}
	}
	uidText := strconv.Itoa(uid)
	gidText := strconv.Itoa(gid)
	for _, argv := range [][]string{
		{"dscl", ".", "-create", "/Users/" + user},
		{"dscl", ".", "-create", "/Users/" + user, "UniqueID", uidText},
		{"dscl", ".", "-create", "/Users/" + user, "PrimaryGroupID", gidText},
		{"dscl", ".", "-create", "/Users/" + user, "NFSHomeDirectory", "/var/lib/peers-relay"},
		{"dscl", ".", "-create", "/Users/" + user, "UserShell", "/usr/bin/false"},
		{"dscl", ".", "-create", "/Users/" + user, "RealName", "peers relay"},
		{"dscl", ".", "-create", "/Users/" + user, "IsHidden", "1"},
	} {
		if err := runRelayAccountCommand(opts, argv...); err != nil {
			return err
		}
	}
	return nil
}

// darwinIDSet returns the ids in use in the given directory listing's value
// column, for example every account's UniqueID.
func darwinIDSet(opts Options, dir, attribute string) (map[int]bool, error) {
	out, err := opts.Run("dscl", ".", "-list", dir, attribute)
	if err != nil {
		return nil, commandError("cannot list "+dir, out, err)
	}
	ids := make(map[int]bool)
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		id, err := strconv.Atoi(fields[len(fields)-1])
		if err != nil {
			continue
		}
		ids[id] = true
	}
	return ids, nil
}

// firstFreeRelayAccountID returns the first id in the system account range that
// no account and no group uses.
func firstFreeRelayAccountID(opts Options) (int, error) {
	used := make(map[int]bool)
	for _, list := range []struct{ dir, attribute string }{
		{"/Users", "UniqueID"},
		{"/Groups", "PrimaryGroupID"},
	} {
		ids, err := darwinIDSet(opts, list.dir, list.attribute)
		if err != nil {
			return 0, err
		}
		for id := range ids {
			used[id] = true
		}
	}
	for id := relayAccountFirstID; id <= relayAccountLastID; id++ {
		if !used[id] {
			return id, nil
		}
	}
	return 0, fmt.Errorf("cannot create the relay account: no user id from %d to %d is free", relayAccountFirstID, relayAccountLastID)
}

// runRelayAccountCommand runs one command that changes the account database.
func runRelayAccountCommand(opts Options, argv ...string) error {
	cmdline := strings.Join(argv, " ")
	out, err := opts.Run(argv[0], argv[1:]...)
	if err != nil {
		return commandError("cannot run "+cmdline, out, err)
	}
	return nil
}

// recordRelayAccountCreation adds one line to the relay account record,
// written atomically and owned by root. An existing line is kept as it is, so a
// later installation adds a line and never removes one.
func recordRelayAccountCreation(opts Options, kind, name string) error {
	if err := os.MkdirAll(rooted(opts, systemDataDir), 0o700); err != nil {
		return fmt.Errorf("cannot create directory %s: %w", systemDataDir, err)
	}
	path := rooted(opts, relayAccountRecordPath)
	var lines []string
	data, err := os.ReadFile(path)
	switch {
	case err == nil && len(strings.TrimSpace(string(data))) > 0:
		lines = strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	case err != nil && !errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("cannot read %s: %w", relayAccountRecordPath, err)
	}
	line := kind + " " + name
	if slices.Contains(lines, line) {
		return nil
	}
	lines = append(lines, line)
	if err := writeFileAtomic(path, strings.Join(lines, "\n")+"\n", 0o600); err != nil {
		return err
	}
	return nil
}
