// This file carries no e2e build tag so that the account checks compile and are
// tested without docker.

package syscontainer

import (
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"strconv"
	"strings"
)

// runAccountEUID and runAccountEGID read the account the process runs as; a
// seam so the account-check tests state an account instead of depending on the
// process (and on whether that process is root).
var (
	runAccountEUID = os.Geteuid
	runAccountEGID = os.Getegid
)

// checkRunAccount fails when the process does not run as the account the host
// asked for. A numeric uid[:gid] spec is resolved through NSS, so an account
// the image keeps only in extrausers, such as diruser, works. A spec that
// resolves to uid 0 is refused (only AsRoot names root), and one that names a
// gid must match the process's egid as well as its uid.
func checkRunAccount() error {
	spec := os.Getenv(runAccountEnv)
	if spec == "" {
		return nil
	}
	euid := runAccountEUID()
	if spec == "root" {
		if euid != 0 {
			return fmt.Errorf("the run asked for account root but the process runs as uid %d", euid)
		}
		return nil
	}
	uid, gid, hasGID, err := resolveAccountSpec(spec)
	if err != nil {
		return fmt.Errorf("resolving the run account %q: %w", spec, err)
	}
	if uid == 0 {
		return fmt.Errorf("the run asked for account %q, which resolves to uid 0; only AsRoot names root", spec)
	}
	if uint32(euid) != uid {
		return fmt.Errorf("the run asked for account %q (uid %d) but the process runs as uid %d", spec, uid, euid)
	}
	if hasGID {
		if egid := uint32(runAccountEGID()); egid != gid {
			return fmt.Errorf("the run asked for account %q (gid %d) but the process runs with gid %d", spec, gid, egid)
		}
	}
	return nil
}

// resolveAccountSpec parses spec and resolves its uid and optional gid through
// NSS. It refuses a gid that resolves to 0; a uid of 0 is left for the caller
// to name, because both the host and the container refuse it.
func resolveAccountSpec(spec string) (uid, gid uint32, hasGID bool, err error) {
	parsed, err := parseAccountSpec(spec)
	if err != nil {
		return 0, 0, false, err
	}
	uid, err = resolveAccountUID(parsed.uidPart)
	if err != nil {
		return 0, 0, false, err
	}
	if parsed.hasGID {
		gid, err = resolveAccountGID(parsed.gidPart)
		if err != nil {
			return 0, 0, false, err
		}
		if gid == 0 {
			return 0, 0, false, fmt.Errorf("the gid resolves to 0")
		}
		hasGID = true
	}
	return uid, gid, hasGID, nil
}

func resolveAccountUID(part string) (uint32, error) {
	if isAllDigits(part) {
		if _, err := systemAccountByUID(part); err != nil {
			return 0, err
		}
		n, err := strconv.ParseUint(part, 10, 32)
		if err != nil {
			return 0, fmt.Errorf("uid %q: %w", part, err)
		}
		return uint32(n), nil
	}
	_, uid, _, err := systemAccount(part)
	return uid, err
}

func resolveAccountGID(part string) (uint32, error) {
	if isAllDigits(part) {
		if _, err := systemGroupByGID(part); err != nil {
			return 0, err
		}
		n, err := strconv.ParseUint(part, 10, 32)
		if err != nil {
			return 0, fmt.Errorf("gid %q: %w", part, err)
		}
		return uint32(n), nil
	}
	_, gid, err := systemGroup(part)
	return gid, err
}

// systemAccount looks account up in the account database; the test binary is
// built without cgo, so os/user sees only /etc/passwd and getent reaches the
// other NSS sources the image configures.
func systemAccount(account string) (*user.User, uint32, uint32, error) {
	u, err := user.Lookup(account)
	if err != nil {
		u, err = getentUser(account)
		if err != nil {
			return nil, 0, 0, err
		}
	}
	uid, err := strconv.ParseUint(u.Uid, 10, 32)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("account %q has a non-numeric uid %q", account, u.Uid)
	}
	gid, err := strconv.ParseUint(u.Gid, 10, 32)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("account %q has a non-numeric gid %q", account, u.Gid)
	}
	return u, uint32(uid), uint32(gid), nil
}

func getentUser(account string) (*user.User, error) {
	out, err := exec.Command("getent", "passwd", account).Output()
	if err != nil {
		return nil, fmt.Errorf("getent passwd %s: %w", account, err)
	}
	line := strings.TrimSuffix(string(out), "\n")
	fields := strings.Split(line, ":")
	if strings.Contains(line, "\n") || len(fields) != 7 || fields[0] != account {
		return nil, fmt.Errorf("getent passwd %s: unexpected output %q", account, line)
	}
	return &user.User{
		Username: fields[0],
		Uid:      fields[2],
		Gid:      fields[3],
		Name:     fields[4],
		HomeDir:  fields[5],
	}, nil
}

// systemAccountByUID resolves a numeric uid through NSS, reaching getent for a
// uid that os/user without cgo cannot see.
func systemAccountByUID(uid string) (*user.User, error) {
	if u, err := user.LookupId(uid); err == nil {
		return u, nil
	}
	return getentUserByID(uid)
}

func getentUserByID(uid string) (*user.User, error) {
	out, err := exec.Command("getent", "passwd", uid).Output()
	if err != nil {
		return nil, fmt.Errorf("getent passwd %s: %w", uid, err)
	}
	line := strings.TrimSuffix(string(out), "\n")
	fields := strings.Split(line, ":")
	if strings.Contains(line, "\n") || len(fields) != 7 || fields[2] != uid {
		return nil, fmt.Errorf("getent passwd %s: unexpected output %q", uid, line)
	}
	return &user.User{
		Username: fields[0],
		Uid:      fields[2],
		Gid:      fields[3],
		Name:     fields[4],
		HomeDir:  fields[5],
	}, nil
}

// systemGroup resolves a group name through NSS, reaching getent for a group
// os/user without cgo cannot see.
func systemGroup(name string) (*user.Group, uint32, error) {
	g, err := user.LookupGroup(name)
	if err != nil {
		g, err = getentGroup(name)
		if err != nil {
			return nil, 0, err
		}
	}
	gid, err := strconv.ParseUint(g.Gid, 10, 32)
	if err != nil {
		return nil, 0, fmt.Errorf("group %q has a non-numeric gid %q", name, g.Gid)
	}
	return g, uint32(gid), nil
}

func getentGroup(name string) (*user.Group, error) {
	out, err := exec.Command("getent", "group", name).Output()
	if err != nil {
		return nil, fmt.Errorf("getent group %s: %w", name, err)
	}
	line := strings.TrimSuffix(string(out), "\n")
	fields := strings.Split(line, ":")
	if strings.Contains(line, "\n") || len(fields) != 4 || fields[0] != name {
		return nil, fmt.Errorf("getent group %s: unexpected output %q", name, line)
	}
	return &user.Group{Name: fields[0], Gid: fields[2]}, nil
}

// systemGroupByGID resolves a numeric gid through NSS.
func systemGroupByGID(gid string) (*user.Group, error) {
	if g, err := user.LookupGroupId(gid); err == nil {
		return g, nil
	}
	return getentGroupByID(gid)
}

func getentGroupByID(gid string) (*user.Group, error) {
	out, err := exec.Command("getent", "group", gid).Output()
	if err != nil {
		return nil, fmt.Errorf("getent group %s: %w", gid, err)
	}
	line := strings.TrimSuffix(string(out), "\n")
	fields := strings.Split(line, ":")
	if strings.Contains(line, "\n") || len(fields) != 4 || fields[2] != gid {
		return nil, fmt.Errorf("getent group %s: unexpected output %q", gid, line)
	}
	return &user.Group{Name: fields[0], Gid: fields[2]}, nil
}
