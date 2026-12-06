package sysfixture

import (
	"fmt"
	"os"
	"os/user"
	"strconv"
)

// Account is the ordinary account the system suite drops privileges to.
type Account struct {
	Name string
	UID  int
	GID  int
	Home string
}

// TestAccount returns the account TestAccountEnv names with an empty reason,
// or an empty record and a non-empty reason when the variable is unset, names
// no account, or names an account whose uid is 0. An account whose uid is 0
// sees what root sees, so it cannot stand in for an ordinary account.
func TestAccount() (Account, string) {
	name := os.Getenv(TestAccountEnv)
	if name == "" {
		return Account{}, fmt.Sprintf("%s is not set; set it to an ordinary account so the tests that run as one can check the user level", TestAccountEnv)
	}
	record, err := user.Lookup(name)
	if err != nil {
		return Account{}, fmt.Sprintf("%s names no account %q: %v; set it to an ordinary account", TestAccountEnv, name, err)
	}
	uid, err := strconv.Atoi(record.Uid)
	if err != nil {
		return Account{}, fmt.Sprintf("the uid of %q is %q, not a number", name, record.Uid)
	}
	gid, err := strconv.Atoi(record.Gid)
	if err != nil {
		return Account{}, fmt.Sprintf("the gid of %q is %q, not a number", name, record.Gid)
	}
	if uid == 0 {
		return Account{}, fmt.Sprintf("%s names %q, whose uid is 0; set it to an ordinary account, because an account whose uid is 0 sees what root sees", TestAccountEnv, name)
	}
	return Account{Name: name, UID: uid, GID: gid, Home: record.HomeDir}, ""
}
