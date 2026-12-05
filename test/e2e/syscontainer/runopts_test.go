// This file carries no e2e build tag so that the run options and the compose
// arguments they compose are tested without docker.

package syscontainer

import (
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
