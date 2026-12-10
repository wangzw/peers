package node

import (
	"strings"
	"testing"
)

// TestBaseEnvSetsSSLCertDir checks that the environment points SSL_CERT_DIR at
// the trust directory and that an empty value in Extra or more removes it.
func TestBaseEnvSetsSSLCertDir(t *testing.T) {
	base := BaseEnv{Home: "/home/peer", Path: "/usr/bin"}
	want := "SSL_CERT_DIR=" + TrustDir
	env := base.Build(nil)
	found := false
	for _, entry := range env {
		if entry == want {
			found = true
		}
	}
	if !found {
		t.Fatalf("environment = %v, want it to hold %q", env, want)
	}

	base.Extra = map[string]string{"SSL_CERT_DIR": ""}
	if env := base.Build(nil); hasEnv(env, "SSL_CERT_DIR") {
		t.Errorf("environment with an empty Extra value = %v, want no SSL_CERT_DIR", env)
	}

	base.Extra = nil
	if env := base.Build(map[string]string{"SSL_CERT_DIR": ""}); hasEnv(env, "SSL_CERT_DIR") {
		t.Errorf("environment with an empty more value = %v, want no SSL_CERT_DIR", env)
	}
}

func hasEnv(env []string, name string) bool {
	for _, entry := range env {
		if strings.HasPrefix(entry, name+"=") {
			return true
		}
	}
	return false
}

// TestBaseEnvSetsInboundLimitInterval checks that the environment sets the long
// inbound quota refill interval.
func TestBaseEnvSetsInboundLimitInterval(t *testing.T) {
	env := BaseEnv{Home: "/home/peer", Path: "/usr/bin"}.Build(nil)
	want := testInboundLimitIntervalEnv + "=" + testInboundLimitInterval
	for _, entry := range env {
		if strings.HasPrefix(entry, testInboundLimitIntervalEnv+"=") {
			if entry != want {
				t.Fatalf("environment holds %q, want %q", entry, want)
			}
			return
		}
	}
	t.Fatalf("environment does not hold %q", want)
}

// TestBaseEnvCarriesGitCeiling checks that the ceiling the gate exported
// reaches the processes under test, and that no empty value is set when the
// gate did not export one.
func TestBaseEnvCarriesGitCeiling(t *testing.T) {
	const ceiling = "/src/.tmp/tmp.123"
	t.Setenv(GitCeilingEnv, ceiling)

	env := BaseEnv{Home: "/home/peer", Path: "/usr/bin"}.Build(nil)
	want := GitCeilingEnv + "=" + ceiling
	found := false
	for _, entry := range env {
		if entry == want {
			found = true
		}
	}
	if !found {
		t.Fatalf("environment = %v, want it to hold %q", env, want)
	}

	if env := (BaseEnv{Home: "/home/peer", Path: "/usr/bin"}).Build(map[string]string{GitCeilingEnv: ""}); hasEnv(env, GitCeilingEnv) {
		t.Errorf("environment with an empty more value = %v, want no %s", env, GitCeilingEnv)
	}

	t.Setenv(GitCeilingEnv, "")
	if env := (BaseEnv{Home: "/home/peer", Path: "/usr/bin"}).Build(nil); hasEnv(env, GitCeilingEnv) {
		t.Errorf("environment = %v, want no %s when the gate exported none", env, GitCeilingEnv)
	}
}
