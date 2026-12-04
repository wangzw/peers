// This file carries no e2e build tag so the account check runs with make test,
// without docker.

package syscontainer

import (
	"os"
	"strconv"
	"strings"
	"testing"
)

func TestCheckRunAccount(t *testing.T) {
	t.Run("unset", func(t *testing.T) {
		t.Setenv(runAccountEnv, "")
		if err := checkRunAccount(); err != nil {
			t.Fatalf("checkRunAccount with no account: %v", err)
		}
	})

	t.Run("root", func(t *testing.T) {
		t.Setenv(runAccountEnv, "root")
		err := checkRunAccount()
		if os.Geteuid() == 0 {
			if err != nil {
				t.Fatalf("checkRunAccount rejected root while running as root: %v", err)
			}
			return
		}
		if err == nil {
			t.Fatalf("checkRunAccount accepted root while running as uid %d", os.Geteuid())
		}
	})

	t.Run("numeric uid of the caller", func(t *testing.T) {
		uid := strconv.Itoa(os.Geteuid())
		if _, err := systemAccountByUID(uid); err != nil {
			t.Skipf("the caller's uid %s does not resolve through NSS: %v", uid, err)
		}
		t.Setenv(runAccountEnv, uid)
		if err := checkRunAccount(); err != nil {
			t.Fatalf("checkRunAccount rejected the caller's own uid %s: %v", uid, err)
		}
	})

	// A uid that resolves to 0 must fail through the uid-zero branch, not through
	// the uid mismatch, so the message names that branch.
	t.Run("uid zero", func(t *testing.T) {
		t.Setenv(runAccountEnv, "0")
		err := checkRunAccount()
		if err == nil || !strings.Contains(err.Error(), "resolves to uid 0") {
			t.Fatalf("checkRunAccount(\"0\") = %v, want an error naming uid 0", err)
		}
	})

	t.Run("gid zero", func(t *testing.T) {
		t.Setenv(runAccountEnv, "2100:0")
		err := checkRunAccount()
		if err == nil || !strings.Contains(err.Error(), "gid must not be 0") {
			t.Fatalf("checkRunAccount(\"2100:0\") = %v, want an error naming the gid", err)
		}
	})

	t.Run("signed zero", func(t *testing.T) {
		t.Setenv(runAccountEnv, "+0")
		err := checkRunAccount()
		if err == nil || !strings.Contains(err.Error(), "neither decimal digits nor a name") {
			t.Fatalf("checkRunAccount(\"+0\") = %v, want a malformed-spec error", err)
		}
	})

	// A gid that differs from the process's egid must fail through the egid
	// branch, so the message names the gid mismatch.
	t.Run("gid mismatch", func(t *testing.T) {
		uid := strconv.Itoa(os.Geteuid())
		if _, err := systemAccountByUID(uid); err != nil {
			t.Skipf("the caller's uid %s does not resolve through NSS: %v", uid, err)
		}
		gid, ok := anotherResolvableGID(uint32(os.Getegid()))
		if !ok {
			t.Skip("no second gid resolves through NSS")
		}
		t.Setenv(runAccountEnv, uid+":"+gid)
		if err := checkRunAccount(); err == nil || !strings.Contains(err.Error(), "runs with gid") {
			t.Fatalf("checkRunAccount(%q) = %v, want a gid mismatch", uid+":"+gid, err)
		}
	})

	// A gid that resolves to 0 must fail through resolveAccountSpec's gid-zero
	// branch, so the message names that branch rather than the mismatch. The
	// group that owns gid 0 is root on Linux and wheel on macOS, so the name is
	// looked up rather than hard-coded.
	t.Run("gid root", func(t *testing.T) {
		uid := strconv.Itoa(os.Geteuid())
		if _, err := systemAccountByUID(uid); err != nil {
			t.Skipf("the caller's uid %s does not resolve through NSS: %v", uid, err)
		}
		group, err := systemGroupByGID("0")
		if err != nil {
			t.Skipf("gid 0 does not resolve through NSS: %v", err)
		}
		spec := uid + ":" + group.Name
		t.Setenv(runAccountEnv, spec)
		if err := checkRunAccount(); err == nil || !strings.Contains(err.Error(), "gid resolves to 0") {
			t.Fatalf("checkRunAccount(%q) = %v, want a gid resolving to 0", spec, err)
		}
	})
}

// anotherResolvableGID returns a gid that resolves through NSS and differs from
// egid, so a gid-mismatch test has a real group to name.
func anotherResolvableGID(egid uint32) (string, bool) {
	for _, g := range []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "12", "13", "100", "1000"} {
		if n, err := strconv.ParseUint(g, 10, 32); err == nil && uint32(n) == egid {
			continue
		}
		if _, err := systemGroupByGID(g); err == nil {
			return g, true
		}
	}
	return "", false
}
