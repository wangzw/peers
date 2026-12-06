// This file carries no e2e build tag so that the run options and the compose
// arguments they compose are tested without docker.

package syscontainer

import (
	"os"
	"slices"
	"strings"
	"testing"
)

// composePrefix is the compose project and file prefix every run starts from.
var composePrefix = []string{"compose", "-p", "proj", "-f", "/tmp/compose.yaml"}

func TestRunOptionsDefaultAccount(t *testing.T) {
	cfg, err := resolveRunOptions()
	if err != nil {
		t.Fatalf("resolveRunOptions: %v", err)
	}
	if cfg.account != "peer" {
		t.Fatalf("default account = %q, want peer", cfg.account)
	}

	cases := []struct {
		name    string
		kind    runKind
		service string
		want    []string
	}{
		{
			name:    "plain",
			kind:    runKindRun,
			service: "plain",
			want: append(append([]string{}, composePrefix...),
				"run", "--rm", "-T", "-u", "peer", "-e", "PEERS_E2E_RUN_ACCOUNT=peer", "plain", "test.bin"),
		},
		{
			name:    "systemd",
			kind:    runKindExec,
			service: "systemd",
			want: append(append([]string{}, composePrefix...),
				"exec", "-T", "-u", "peer", "-e", "PEERS_E2E_RUN_ACCOUNT=peer", "systemd", "test.bin"),
		},
		{
			name:    "pair",
			kind:    runKindExec,
			service: "hostB",
			want: append(append([]string{}, composePrefix...),
				"exec", "-T", "-u", "peer", "-e", "PEERS_E2E_RUN_ACCOUNT=peer", "hostB", "test.bin"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := composeRunArgs(composePrefix, tc.kind, tc.service, cfg.account, nil, []string{"test.bin"})
			if !slices.Equal(got, tc.want) {
				t.Fatalf("composeRunArgs = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestRunOptionsAsUser(t *testing.T) {
	cfg, err := resolveRunOptions(AsUser("other"))
	if err != nil {
		t.Fatalf("resolveRunOptions: %v", err)
	}
	if cfg.account != "other" {
		t.Fatalf("account = %q, want other", cfg.account)
	}
	got := composeRunArgs(composePrefix, runKindRun, "plain", cfg.account, nil, []string{"test.bin"})
	want := append(append([]string{}, composePrefix...),
		"run", "--rm", "-T", "-u", "other", "-e", "PEERS_E2E_RUN_ACCOUNT=other", "plain", "test.bin")
	if !slices.Equal(got, want) {
		t.Fatalf("composeRunArgs = %v, want %v", got, want)
	}
}

func TestRunOptionsAsNumericUser(t *testing.T) {
	// A numeric uid:gid spec is how an extrausers account such as diruser
	// reaches docker, whose -u does not resolve NSS names.
	cfg, err := resolveRunOptions(AsUser("2100:2100"))
	if err != nil {
		t.Fatalf("resolveRunOptions: %v", err)
	}
	if cfg.account != "2100:2100" {
		t.Fatalf("account = %q, want 2100:2100", cfg.account)
	}
	got := composeRunArgs(composePrefix, runKindRun, "plain", cfg.account, nil, []string{"test.bin"})
	want := append(append([]string{}, composePrefix...),
		"run", "--rm", "-T", "-u", "2100:2100", "-e", "PEERS_E2E_RUN_ACCOUNT=2100:2100", "plain", "test.bin")
	if !slices.Equal(got, want) {
		t.Fatalf("composeRunArgs = %v, want %v", got, want)
	}
}

func TestRunOptionsAsRoot(t *testing.T) {
	cfg, err := resolveRunOptions(AsRoot("REQ-broker-config-118"))
	if err != nil {
		t.Fatalf("resolveRunOptions: %v", err)
	}
	if cfg.account != "root" {
		t.Fatalf("account = %q, want root", cfg.account)
	}
	got := composeRunArgs(composePrefix, runKindExec, "systemd", cfg.account, nil, []string{"test.bin"})
	want := append(append([]string{}, composePrefix...),
		"exec", "-T", "-u", "root", "-e", "PEERS_E2E_RUN_ACCOUNT=root", "systemd", "test.bin")
	if !slices.Equal(got, want) {
		t.Fatalf("composeRunArgs = %v, want %v", got, want)
	}
}

func TestRunEnvEntriesFollow(t *testing.T) {
	cfg, err := resolveRunOptions(AsUser("peer"), RunEnv("PORT=1234", "EXTRA=1"))
	if err != nil {
		t.Fatalf("resolveRunOptions: %v", err)
	}
	got := composeRunArgs(composePrefix, runKindRun, "plain", cfg.account, cfg.extraEnv, []string{"test.bin"})
	want := append(append([]string{}, composePrefix...),
		"run", "--rm", "-T", "-u", "peer", "-e", "PEERS_E2E_RUN_ACCOUNT=peer",
		"-e", "PORT=1234", "-e", "EXTRA=1", "plain", "test.bin")
	if !slices.Equal(got, want) {
		t.Fatalf("composeRunArgs = %v, want %v", got, want)
	}
}

func TestWaitTCPOption(t *testing.T) {
	cfg, err := resolveRunOptions(RunEnv("PORT=1234"), WaitTCP("release:18080", "release"))
	if err != nil {
		t.Fatalf("resolveRunOptions: %v", err)
	}
	if cfg.waitTarget != "release:18080" || cfg.waitLogsService != "release" {
		t.Fatalf("wait option = (%q, %q), want (release:18080, release)", cfg.waitTarget, cfg.waitLogsService)
	}
	if cfg.account != "peer" {
		t.Fatalf("account = %q, want peer", cfg.account)
	}
	if !slices.Equal(cfg.extraEnv, []string{"PORT=1234"}) {
		t.Fatalf("extraEnv = %v, want [PORT=1234]", cfg.extraEnv)
	}
}

func TestWaitTCPNeedsSystemd(t *testing.T) {
	cfg, err := resolveRunOptions(WaitTCP("release:18080", "release"))
	if err != nil {
		t.Fatalf("resolveRunOptions: %v", err)
	}
	if err := validateRunConfig(Systemd, cfg); err != nil {
		t.Fatalf("validateRunConfig(Systemd) with WaitTCP = %v, want nil", err)
	}
	for _, svc := range []Service{Plain, "hostB"} {
		err := validateRunConfig(svc, cfg)
		if err == nil {
			t.Fatalf("validateRunConfig(%q) with WaitTCP returned nil, want an error", svc)
		}
		if !strings.Contains(err.Error(), "WaitTCP") {
			t.Errorf("validateRunConfig(%q) error %q does not name WaitTCP", svc, err)
		}
	}

	plain, err := resolveRunOptions()
	if err != nil {
		t.Fatalf("resolveRunOptions: %v", err)
	}
	if err := validateRunConfig(Plain, plain); err != nil {
		t.Fatalf("validateRunConfig(Plain) without WaitTCP = %v, want nil", err)
	}
}

func TestWaitTCPRejectedForPairRun(t *testing.T) {
	cfg, err := resolveRunOptions(WaitTCP("release:18080", "release"))
	if err != nil {
		t.Fatalf("resolveRunOptions: %v", err)
	}
	err = validatePairRunConfig(cfg)
	if err == nil {
		t.Fatalf("validatePairRunConfig with WaitTCP returned nil, want an error")
	}
	if !strings.Contains(err.Error(), "RunPairTest") || !strings.Contains(err.Error(), "WaitTCP") {
		t.Errorf("validatePairRunConfig error %q does not name RunPairTest and WaitTCP", err)
	}

	plain, err := resolveRunOptions()
	if err != nil {
		t.Fatalf("resolveRunOptions: %v", err)
	}
	if err := validatePairRunConfig(plain); err != nil {
		t.Fatalf("validatePairRunConfig without WaitTCP = %v, want nil", err)
	}
}

func TestRunOptionsRefusals(t *testing.T) {
	cases := []struct {
		name string
		opts []RunOption
	}{
		{"as user and as root", []RunOption{AsUser("other"), AsRoot("REQ-broker-config-118")}},
		{"malformed root id", []RunOption{AsRoot("not-a-requirement")}},
		{"empty root id", []RunOption{AsRoot("")}},
		{"empty user", []RunOption{AsUser("")}},
		{"user names root", []RunOption{AsUser("root")}},
		{"user names uid zero", []RunOption{AsUser("0")}},
		{"user names uid zero and gid", []RunOption{AsUser("0:0")}},
		{"user gid is zero", []RunOption{AsUser("2100:0")}},
		{"user signed zero", []RunOption{AsUser("+0")}},
		{"user uid zero digits", []RunOption{AsUser("00")}},
		{"user gid zero digits", []RunOption{AsUser("2100:00")}},
		{"user gid names root", []RunOption{AsUser("2100:root")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := resolveRunOptions(tc.opts...); err == nil {
				t.Fatalf("resolveRunOptions(%v) succeeded, want an error", tc.name)
			}
		})
	}
}

func TestRequirementID(t *testing.T) {
	valid := []string{"REQ-broker-config-118", "REQ-update-038", "REQ-relay-001", "REQ-agent-messaging-074"}
	invalid := []string{"REQ-broker-config-118x", "req-broker-config-118", "REQ-broker-config-18", "REQ--118", "REQ-118"}
	for _, id := range valid {
		if !requirementID.MatchString(id) {
			t.Errorf("requirementID does not match %q", id)
		}
	}
	for _, id := range invalid {
		if requirementID.MatchString(id) {
			t.Errorf("requirementID matches %q", id)
		}
	}
}

func TestRoleOptionsResolvePerRole(t *testing.T) {
	cfg, err := resolvePairRunOptions(
		RoleOptions(RoleA, AsUser("peer")),
		RoleOptions(RoleB, AsUser("other")),
	)
	if err != nil {
		t.Fatalf("resolvePairRunOptions: %v", err)
	}
	a, err := roleRunConfig(cfg, RoleA)
	if err != nil {
		t.Fatalf("roleRunConfig(RoleA): %v", err)
	}
	b, err := roleRunConfig(cfg, RoleB)
	if err != nil {
		t.Fatalf("roleRunConfig(RoleB): %v", err)
	}
	if a.account != "peer" || b.account != "other" {
		t.Fatalf("accounts = (%q, %q), want (peer, other)", a.account, b.account)
	}

	gotA := composeRunArgs(composePrefix, runKindExec, "systemd", a.account, a.extraEnv, []string{"test.bin"})
	wantA := append(append([]string{}, composePrefix...),
		"exec", "-T", "-u", "peer", "-e", "PEERS_E2E_RUN_ACCOUNT=peer", "systemd", "test.bin")
	if !slices.Equal(gotA, wantA) {
		t.Fatalf("role A args = %v, want %v", gotA, wantA)
	}
	gotB := composeRunArgs(composePrefix, runKindExec, "systemd", b.account, b.extraEnv, []string{"test.bin"})
	wantB := append(append([]string{}, composePrefix...),
		"exec", "-T", "-u", "other", "-e", "PEERS_E2E_RUN_ACCOUNT=other", "systemd", "test.bin")
	if !slices.Equal(gotB, wantB) {
		t.Fatalf("role B args = %v, want %v", gotB, wantB)
	}
}

func TestRoleOptionsDefaultPeer(t *testing.T) {
	cfg, err := resolvePairRunOptions()
	if err != nil {
		t.Fatalf("resolvePairRunOptions: %v", err)
	}
	for _, role := range []Role{RoleA, RoleB} {
		rc, err := roleRunConfig(cfg, role)
		if err != nil {
			t.Fatalf("roleRunConfig(%s): %v", role, err)
		}
		if rc.account != "peer" {
			t.Fatalf("role %s account = %q, want peer", role, rc.account)
		}
	}
}

func TestRoleOptionsRoleAsRoot(t *testing.T) {
	cfg, err := resolvePairRunOptions(
		RoleOptions(RoleA, AsRoot("REQ-broker-config-118")),
		RoleOptions(RoleB, AsUser("peer")),
	)
	if err != nil {
		t.Fatalf("resolvePairRunOptions: %v", err)
	}
	a, err := roleRunConfig(cfg, RoleA)
	if err != nil {
		t.Fatalf("roleRunConfig(RoleA): %v", err)
	}
	b, err := roleRunConfig(cfg, RoleB)
	if err != nil {
		t.Fatalf("roleRunConfig(RoleB): %v", err)
	}
	if a.account != "root" || b.account != "peer" {
		t.Fatalf("accounts = (%q, %q), want (root, peer)", a.account, b.account)
	}
}

func TestRoleOptionsSharedAccountWhenRoleNamesNone(t *testing.T) {
	cfg, err := resolvePairRunOptions(AsUser("other"))
	if err != nil {
		t.Fatalf("resolvePairRunOptions: %v", err)
	}
	a, err := roleRunConfig(cfg, RoleA)
	if err != nil {
		t.Fatalf("roleRunConfig(RoleA): %v", err)
	}
	if a.account != "other" {
		t.Fatalf("account = %q, want other", a.account)
	}
}

func TestRoleOptionsSharedAndRoleConflict(t *testing.T) {
	cfg, err := resolvePairRunOptions(AsUser("other"), RoleOptions(RoleA, AsUser("peer")))
	if err != nil {
		t.Fatalf("resolvePairRunOptions: %v", err)
	}
	_, err = roleRunConfig(cfg, RoleA)
	if err == nil {
		t.Fatalf("roleRunConfig(RoleA) accepted a role and a shared account")
	}
	if !strings.Contains(err.Error(), "names an account while the shared options name one too") {
		t.Fatalf("error = %q, want it to name the shared-and-role account conflict", err)
	}
}

func TestRoleOptionsRefusedByRun(t *testing.T) {
	if _, err := resolveRunOptions(RoleOptions(RoleA, AsUser("peer"))); err == nil {
		t.Fatalf("resolveRunOptions accepted RoleOptions")
	}
}

func TestRoleOptionsRefusals(t *testing.T) {
	cases := []struct {
		name string
		opts []RunOption
		want string
	}{
		{"nested RoleOptions", []RunOption{
			RoleOptions(RoleA, RoleOptions(RoleB, AsUser("other"))),
		}, "another RoleOptions"},
		{"WaitTCP in a role", []RunOption{
			RoleOptions(RoleA, WaitTCP("release:18080", "release")),
		}, "WaitTCP"},
		{"RunHostname in a role", []RunOption{
			RoleOptions(RoleA, RunHostname("hostA")),
		}, "RunHostname"},
		{"bad role", []RunOption{
			RoleOptions("C", AsUser("peer")),
		}, "RoleA or RoleB"},
		{"duplicate role", []RunOption{
			RoleOptions(RoleA, AsUser("peer")),
			RoleOptions(RoleA, AsUser("other")),
		}, "more than once"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := resolvePairRunOptions(tc.opts...)
			if err == nil {
				_, err = roleRunConfig(cfg, RoleA)
				if err == nil {
					_, _, err = resolveAccountPairRoles(cfg)
				}
			}
			if err == nil {
				t.Fatalf("%s was accepted", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want it to contain %q", err, tc.want)
			}
		})
	}
}

func TestRunAccountPairRefusesSameAccount(t *testing.T) {
	// A gid part does not make the spec a different account: peer and peer:peer
	// resolve to the same uid.
	cases := []struct {
		name string
		a, b string
	}{
		{"same name", "peer", "peer"},
		{"name with a gid", "peer", "peer:peer"},
		{"numeric with a gid", "2100", "2100:2100"},
		// The image's other account has uid 2000, so a numeric uid and a name
		// that cannot be resolved on the host must not be accepted as two
		// accounts.
		{"name and the number it resolves to", "other", "2000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := resolvePairRunOptions(
				RoleOptions(RoleA, AsUser(tc.a)),
				RoleOptions(RoleB, AsUser(tc.b)),
			)
			if err != nil {
				t.Fatalf("resolvePairRunOptions: %v", err)
			}
			if _, _, err := resolveAccountPairRoles(cfg); err == nil {
				t.Fatalf("resolveAccountPairRoles accepted roles A=%q and B=%q, which name one account", tc.a, tc.b)
			}
		})
	}
}

func TestRunHostnameValidation(t *testing.T) {
	valid := []string{
		"hostA", "host-a", "a1", "X", "123",
		"hostA.example.com", "a-b.c-d.e", "a.b.c.d",
		strings.Repeat("a", 63),
		strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." + strings.Repeat("d", 61),
	}
	for _, name := range valid {
		if err := validateHostname(name); err != nil {
			t.Errorf("validateHostname(%q) = %v, want nil", name, err)
		}
	}
	invalid := []string{
		"", "-a", "a-", "a_b", "a b", "a/b",
		strings.Repeat("a", 64),
		".a", "a.", "a..b",
		"-a.b", "a.-b",
		strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." + strings.Repeat("d", 62),
	}
	for _, name := range invalid {
		if err := validateHostname(name); err == nil {
			t.Errorf("validateHostname(%q) = nil, want an error", name)
		}
	}
}

func TestHostnameOverride(t *testing.T) {
	cases := []struct {
		name string
		want string
	}{
		{"hostA", "services:\n  systemd:\n    hostname: \"hostA\"\n"},
		// These labels are valid DNS names but would parse as a number, a bool
		// and null in an unquoted YAML scalar.
		{"123", "services:\n  systemd:\n    hostname: \"123\"\n"},
		{"true", "services:\n  systemd:\n    hostname: \"true\"\n"},
		{"null", "services:\n  systemd:\n    hostname: \"null\"\n"},
	}
	for _, tc := range cases {
		if got := string(hostnameOverride(Systemd, tc.name)); got != tc.want {
			t.Errorf("hostnameOverride(%q) = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestRunHostnameRefusedForPairRun(t *testing.T) {
	cfg, err := resolvePairRunOptions(RunHostname("hostA"))
	if err != nil {
		t.Fatalf("resolvePairRunOptions: %v", err)
	}
	if err := validatePairRunConfig(cfg); err == nil {
		t.Fatalf("validatePairRunConfig accepted RunHostname")
	}
}

func TestRunRefusesRoleOptions(t *testing.T) {
	if _, err := resolveRunOptions(RoleOptions(RoleA, AsRoot("REQ-broker-config-118"))); err == nil {
		t.Fatalf("resolveRunOptions accepted RoleOptions")
	}
}

func TestReadinessExecRunsAsPeer(t *testing.T) {
	got := readinessExecArgs(composePrefix, "systemd", "is-system-running", "--wait")
	want := append(append([]string{}, composePrefix...),
		"exec", "-T", "-u", "peer", "systemd", "systemctl", "is-system-running", "--wait")
	if !slices.Equal(got, want) {
		t.Fatalf("readinessExecArgs = %v, want %v", got, want)
	}
	got = readinessExecArgs(composePrefix, "hostB", "is-system-running")
	want = append(append([]string{}, composePrefix...),
		"exec", "-T", "-u", "peer", "hostB", "systemctl", "is-system-running")
	if !slices.Equal(got, want) {
		t.Fatalf("readinessExecArgs = %v, want %v", got, want)
	}
}

// TestRoleRunEnvDoesNotShareBackingArray pins that each role appends to its own
// environment: the shared extraEnv has spare capacity, so a copy that shared its
// backing array would let RoleB's last entry overwrite RoleA's.
func TestRoleRunEnvDoesNotShareBackingArray(t *testing.T) {
	shared := runConfig{account: defaultRunAccount}
	shared.extraEnv = make([]string, 3, 4)
	copy(shared.extraEnv, []string{"S1=1", "S2=2", "S3=3"})
	if len(shared.extraEnv) != 3 || cap(shared.extraEnv) != 4 {
		t.Fatalf("shared extraEnv len=%d cap=%d, want 3 and 4", len(shared.extraEnv), cap(shared.extraEnv))
	}
	shared.roleOptions = []roleOption{
		{role: RoleA, opts: []RunOption{RunEnv("R=a")}},
		{role: RoleB, opts: []RunOption{RunEnv("R=b")}},
	}
	a, err := roleRunConfig(shared, RoleA)
	if err != nil {
		t.Fatalf("roleRunConfig(RoleA): %v", err)
	}
	b, err := roleRunConfig(shared, RoleB)
	if err != nil {
		t.Fatalf("roleRunConfig(RoleB): %v", err)
	}
	if got := lastEntry(a.extraEnv); got != "R=a" {
		t.Fatalf("role A extraEnv ends with %q, want R=a; extraEnv=%v", got, a.extraEnv)
	}
	if got := lastEntry(b.extraEnv); got != "R=b" {
		t.Fatalf("role B extraEnv ends with %q, want R=b; extraEnv=%v", got, b.extraEnv)
	}
}

func lastEntry(entries []string) string {
	if len(entries) == 0 {
		return ""
	}
	return entries[len(entries)-1]
}

func TestPairRoleRunArgsPerRole(t *testing.T) {
	a := runConfig{account: "peer", extraEnv: []string{"A=1"}}
	b := runConfig{account: "other", extraEnv: []string{"B=2"}}
	argv := []string{"test.bin"}
	forward := []string{"F=1"}
	pairExtra := []string{"P=9"}

	wantFor := func(role Role, account, ownEnv string) []string {
		return append(append([]string{}, composePrefix...),
			"exec", "-T", "-u", account, "-e", "PEERS_E2E_RUN_ACCOUNT="+account,
			"-e", "F=1",
			"-e", PairRoleEnv+"="+string(role),
			"-e", pairSharedEnv+"="+PairSharedMount,
			"-e", "P=9",
			"-e", ownEnv,
			"systemd", "test.bin")
	}

	gotA := pairRoleRunArgs(composePrefix, "systemd", RoleA, a, PairSharedMount, pairExtra, forward, argv)
	if want := wantFor(RoleA, "peer", "A=1"); !slices.Equal(gotA, want) {
		t.Fatalf("role A args = %v, want %v", gotA, want)
	}
	gotB := pairRoleRunArgs(composePrefix, "systemd", RoleB, b, PairSharedMount, pairExtra, forward, argv)
	if want := wantFor(RoleB, "other", "B=2"); !slices.Equal(gotB, want) {
		t.Fatalf("role B args = %v, want %v", gotB, want)
	}
}

func TestAppendHostnameComposeFile(t *testing.T) {
	dir := t.TempDir()
	files, err := appendHostnameComposeFile([]string{"compose.yaml"}, dir, Systemd, "hostA")
	if err != nil {
		t.Fatalf("appendHostnameComposeFile: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("files = %v, want the hostname override appended", files)
	}
	data, err := os.ReadFile(files[1])
	if err != nil {
		t.Fatalf("reading the hostname override: %v", err)
	}
	if got, want := string(data), string(hostnameOverride(Systemd, "hostA")); got != want {
		t.Fatalf("hostname override = %q, want %q", got, want)
	}

	none, err := appendHostnameComposeFile([]string{"compose.yaml"}, dir, Systemd, "")
	if err != nil {
		t.Fatalf("appendHostnameComposeFile with no hostname: %v", err)
	}
	if len(none) != 1 {
		t.Fatalf("files = %v, want no override for an empty hostname", none)
	}
}
