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
	uid := resolvableNonRootUID(t)
	acct, err := systemAccountByUID(uid)
	if err != nil {
		t.Fatalf("resolving the test uid %s: %v", uid, err)
	}
	euid, err := strconv.Atoi(acct.Uid)
	if err != nil {
		t.Fatalf("the test account's uid %q is not numeric: %v", acct.Uid, err)
	}
	egid, err := strconv.Atoi(acct.Gid)
	if err != nil {
		t.Fatalf("the test account's gid %q is not numeric: %v", acct.Gid, err)
	}
	setRunAccount(t, euid, egid)

	t.Run("unset", func(t *testing.T) {
		t.Setenv(runAccountEnv, "")
		if err := checkRunAccount(); err != nil {
			t.Fatalf("checkRunAccount with no account: %v", err)
		}
	})

	t.Run("root", func(t *testing.T) {
		t.Setenv(runAccountEnv, "root")
		setRunAccount(t, 0, 0)
		if err := checkRunAccount(); err != nil {
			t.Fatalf("checkRunAccount rejected root while the process account is uid 0: %v", err)
		}
		setRunAccount(t, euid, egid)
		if err := checkRunAccount(); err == nil {
			t.Fatalf("checkRunAccount accepted root while the process account is uid %d", euid)
		}
	})

	t.Run("numeric uid of the caller", func(t *testing.T) {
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
		gid, ok := anotherResolvableGID(uint32(egid))
		if !ok {
			t.Skip("no second gid resolves through NSS")
		}
		t.Setenv(runAccountEnv, uid+":"+gid)
		if err := checkRunAccount(); err == nil || !strings.Contains(err.Error(), "runs with gid") {
			t.Fatalf("checkRunAccount(%q) = %v, want a gid mismatch", uid+":"+gid, err)
		}
	})

	// The spec names the caller's own gid while the egid seam reports another
	// one, so the uid matches and only the gid check can reject the run. Unlike
	// the case above, this needs no second group to resolve through NSS.
	t.Run("seam egid differs from the named gid", func(t *testing.T) {
		if _, err := systemGroupByGID(acct.Gid); err != nil {
			t.Skipf("the account's gid %s does not resolve through NSS: %v", acct.Gid, err)
		}
		spec := uid + ":" + acct.Gid
		setRunAccount(t, euid, egid+1)
		t.Setenv(runAccountEnv, spec)
		if err := checkRunAccount(); err == nil || !strings.Contains(err.Error(), "runs with gid") {
			t.Fatalf("checkRunAccount(%q) with egid %d = %v, want a gid mismatch", spec, egid+1, err)
		}
	})

	// A gid that resolves to 0 must fail through resolveAccountSpec's gid-zero
	// branch, so the message names that branch rather than the mismatch. The
	// group that owns gid 0 is root on Linux and wheel on macOS, so the name is
	// looked up rather than hard-coded.
	t.Run("gid root", func(t *testing.T) {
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

// setRunAccount makes the account check read euid and egid for the rest of the
// test or subtest, restoring the seam when it ends.
func setRunAccount(t *testing.T, euid, egid int) {
	t.Helper()
	oldEUID, oldEGID := runAccountEUID, runAccountEGID
	runAccountEUID = func() int { return euid }
	runAccountEGID = func() int { return egid }
	t.Cleanup(func() { runAccountEUID, runAccountEGID = oldEUID, oldEGID })
}

// resolvableNonRootUID returns a numeric uid that resolves through NSS and is
// not 0, so the account-check tests state the account they run as instead of
// depending on the account that runs them.
func resolvableNonRootUID(t *testing.T) string {
	t.Helper()
	var candidates []string
	if uid := os.Geteuid(); uid != 0 {
		candidates = append(candidates, strconv.Itoa(uid))
	}
	candidates = append(candidates, "1000", "501", "1001", "65534", "1002")
	for _, u := range candidates {
		if _, err := systemAccountByUID(u); err == nil {
			return u
		}
	}
	t.Skip("no non-root uid resolves through NSS")
	return ""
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
