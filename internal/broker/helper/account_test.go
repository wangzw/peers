package helper

import (
	"errors"
	"fmt"
	"os"
	"os/user"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/accountdb"
)

// TestLookupAccountLookupFailureIsNotMissing checks that a failing uid lookup is an error, not ErrNoAccount, and names the uid.
func TestLookupAccountLookupFailureIsNotMissing(t *testing.T) {
	old := lookupUIDFromDB
	t.Cleanup(func() { lookupUIDFromDB = old })

	lookupUIDFromDB = func(uint32) (accountdb.User, error) {
		return accountdb.User{}, errors.New("account database unavailable")
	}

	_, err := LookupAccount(7)
	if err == nil {
		t.Fatal("LookupAccount succeeded with a failing account lookup")
	}
	if errors.Is(err, ErrNoAccount) {
		t.Errorf("LookupAccount error = %v, want a failed lookup, not ErrNoAccount", err)
	}
	if got := err.Error(); !strings.Contains(got, "cannot look up uid 7") {
		t.Errorf("LookupAccount error = %q, want it to name the uid", got)
	}
}

// TestLookupAccountMissingGroupsIsNoAccount checks that a group table the account database does not have makes the account ErrNoAccount.
func TestLookupAccountMissingGroupsIsNoAccount(t *testing.T) {
	oldUID, oldGroups := lookupUIDFromDB, groupIDsFromDB
	t.Cleanup(func() { lookupUIDFromDB, groupIDsFromDB = oldUID, oldGroups })

	lookupUIDFromDB = func(uint32) (accountdb.User, error) {
		return accountdb.User{Name: "alice", UID: 7, GID: 9, Home: "/home/alice"}, nil
	}
	groupIDsFromDB = func(accountdb.User) ([]uint32, error) {
		return nil, fmt.Errorf("%w: group 9", accountdb.ErrNotFound)
	}

	_, err := LookupAccount(7)
	if !errors.Is(err, ErrNoAccount) {
		t.Errorf("LookupAccount error = %v, want ErrNoAccount", err)
	}
}

// TestLookupAccountTemporaryFailureIsNotMissing checks that a failed group
// lookup is an error, not ErrNoAccount.
func TestLookupAccountTemporaryFailureIsNotMissing(t *testing.T) {
	oldUID, oldGroups := lookupUIDFromDB, groupIDsFromDB
	t.Cleanup(func() { lookupUIDFromDB, groupIDsFromDB = oldUID, oldGroups })

	lookupUIDFromDB = func(uint32) (accountdb.User, error) {
		return accountdb.User{Name: "alice", UID: 7, GID: 9, Home: "/home/alice"}, nil
	}
	groupIDsFromDB = func(accountdb.User) ([]uint32, error) {
		return nil, errors.New("account database unavailable")
	}

	_, err := LookupAccount(7)
	if err == nil {
		t.Fatal("LookupAccount succeeded with a failing group lookup")
	}
	if errors.Is(err, ErrNoAccount) {
		t.Errorf("LookupAccount error = %v, want a failed check, not ErrNoAccount", err)
	}
}

// TestLookupAccountMissingUIDIsNoAccount checks that a uid the account database
// does not have maps to ErrNoAccount.
func TestLookupAccountMissingUIDIsNoAccount(t *testing.T) {
	old := lookupUIDFromDB
	t.Cleanup(func() { lookupUIDFromDB = old })

	lookupUIDFromDB = func(uid uint32) (accountdb.User, error) {
		return accountdb.User{}, fmt.Errorf("%w: uid %d", accountdb.ErrNotFound, uid)
	}

	_, err := LookupAccount(7)
	if !errors.Is(err, ErrNoAccount) {
		t.Errorf("LookupAccount error = %v, want ErrNoAccount", err)
	}
}

// TestLookupAccountCurrentUser checks the entry LookupAccount returns for this
// process's uid.
func TestLookupAccountCurrentUser(t *testing.T) {
	uid := uint32(os.Getuid())
	acct, err := LookupAccount(uid)
	if err != nil {
		t.Fatalf("LookupAccount(%d): %v", uid, err)
	}
	if acct.UID != uid {
		t.Errorf("UID = %d, want %d", acct.UID, uid)
	}
	if gid := uint32(os.Getgid()); acct.GID != gid {
		t.Errorf("GID = %d, want %d", acct.GID, gid)
	}
	if acct.Name == "" {
		t.Error("Name is empty")
	}
	if !slices.Contains(acct.Groups, acct.GID) {
		t.Errorf("Groups = %v, want it to contain the primary group %d", acct.Groups, acct.GID)
	}
}

// TestLookupAccountUnknownUID checks that an unused uid maps to ErrNoAccount.
func TestLookupAccountUnknownUID(t *testing.T) {
	const first, last = uint32(0x7ffffff0), uint32(0x7ffffffe)
	for uid := first; uid <= last; uid++ {
		if _, err := user.LookupId(strconv.FormatUint(uint64(uid), 10)); err == nil {
			continue
		}
		_, err := LookupAccount(uid)
		if !errors.Is(err, ErrNoAccount) {
			t.Fatalf("LookupAccount(%d) error = %v, want ErrNoAccount", uid, err)
		}
		return
	}
	t.Skip("every probed uid exists in the account database")
}

// TestAccessCheckCommandEnvironmentIsMinimal checks that the access-check child
// gets only HOME, USER, LOGNAME, PATH and the identity it needs, and runs from
// /.
func TestAccessCheckCommandEnvironmentIsMinimal(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", "/run/user/0")
	t.Setenv("TMPDIR", "/tmp/root")
	t.Setenv("CLAUDE_CODE_MESSAGING_SOCKET", "/s")

	acct := Account{
		Name:   "alice",
		UID:    1000,
		GID:    1001,
		Groups: []uint32{1001, 1002},
		Home:   "/home/alice",
	}
	cmd := accessCheckCommand("/usr/bin/peers", acct)

	want := []string{
		"HOME=/home/alice",
		"USER=alice",
		"LOGNAME=alice",
		"PATH=/usr/bin:/bin:/usr/sbin:/sbin",
		accessCheckUIDEnv + "=1000",
		accessCheckGIDEnv + "=1001",
		accessCheckGroupsEnv + "=1001,1002",
	}
	if !slices.Equal(cmd.Env, want) {
		t.Errorf("Env = %q, want %q", cmd.Env, want)
	}
	if cmd.Dir != "/" {
		t.Errorf("Dir = %q, want %q", cmd.Dir, "/")
	}
}

// TestAccessCheckCommandStartsAsClient checks that the child's Path is the
// given executable and its argv[0] is peers, whatever name the file has.
func TestAccessCheckCommandStartsAsClient(t *testing.T) {
	acct := Account{Name: "alice", UID: 1000, GID: 1001, Home: "/home/alice"}
	for _, exe := range []string{"/x/peers", "/x/peers-broker"} {
		cmd := accessCheckCommand(exe, acct)
		if cmd.Path != exe {
			t.Errorf("Path = %q, want %q", cmd.Path, exe)
		}
		want := []string{"peers", "internal", "access-check"}
		if len(cmd.Args) != len(want) {
			t.Fatalf("%s: Args = %q, want %q", exe, cmd.Args, want)
		}
		for i := range want {
			if cmd.Args[i] != want[i] {
				t.Errorf("%s: Args[%d] = %q, want %q", exe, i, cmd.Args[i], want[i])
			}
		}
	}
}
