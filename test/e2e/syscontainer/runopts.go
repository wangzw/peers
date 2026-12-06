// This file carries no e2e build tag so that the run options and the compose
// arguments they compose compile and are tested without docker.

package syscontainer

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// Service names the compose service a test runs in.
type Service string

const (
	// Plain is a container that runs an ordinary init and starts nothing.
	Plain Service = "plain"
	// Systemd is a privileged container whose process 1 is systemd.
	Systemd Service = "systemd"
)

// defaultRunAccount is the account a run uses when no option names one. A test
// runs as an ordinary account by default; a run as root names the requirement
// that calls for it through AsRoot.
const defaultRunAccount = "peer"

// probeAccount is the ordinary account the readiness probes run as, so no
// harness exec relies on the image's default user.
const probeAccount = "peer"

// sudoSecurePath is the PATH sudo under the image's sudoers drop-in gives a root
// command, and the PATH SudoEnv sets. image_consistency_test.go checks the
// drop-in against it.
const sudoSecurePath = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

// readinessExecArgs builds the compose exec that runs systemctl in service as
// probeAccount. The caller appends the systemctl arguments.
func readinessExecArgs(compose []string, service string, systemctl ...string) []string {
	args := append([]string(nil), compose...)
	args = append(args, "exec", "-T", "-u", probeAccount, service, "systemctl")
	return append(args, systemctl...)
}

// runAccountEnv carries the account a run must execute as into the container.
// The inner test process checks its effective uid against it at start, so a run
// that lost its -u fails at once instead of exercising the wrong account.
const runAccountEnv = "PEERS_E2E_RUN_ACCOUNT"

// requirementID matches a requirement id of the form REQ-<area>-<nnn>, where
// the area may itself contain hyphens, as in REQ-broker-config-118.
var requirementID = regexp.MustCompile(`^REQ-[a-z0-9]+(?:-[a-z0-9]+)*-[0-9]{3}$`)

// RunOption changes the account and environment a container run uses.
type RunOption func(*runConfig)

// runConfig is the account and extra environment a run applies once its
// options are resolved, plus the readiness wait a Systemd run performs before
// the inner test starts, the hostname the container carries, and the per-role
// options a pair run applies to each role.
type runConfig struct {
	account  string
	asUser   bool
	asRoot   string
	rootSet  bool
	extraEnv []string
	// noRelayAccount selects the system image built without the relay account
	// and group, for the tests that exercise creating them.
	noRelayAccount  bool
	waitTarget      string
	waitLogsService string
	hostname        string
	roleOptions     []roleOption
}

// roleOption holds the options one role of a pair run applies. RoleOptions
// stores them; roleRunConfig applies them once the shared options are resolved.
type roleOption struct {
	role Role
	opts []RunOption
}

// RoleOptions returns options that apply to one role of a pair run started by
// RunPairTest or RunAccountPair. role is RoleA or RoleB, and opts may hold
// AsUser, AsRoot and RunEnv. A role's account comes from its RoleOptions or,
// when it names none, from the shared options, else "peer". Run refuses
// RoleOptions, and a role's options refuse WaitTCP, RunHostname and another
// RoleOptions.
func RoleOptions(role Role, opts ...RunOption) RunOption {
	return func(c *runConfig) {
		c.roleOptions = append(c.roleOptions, roleOption{role: role, opts: opts})
	}
}

// RunHostname makes the container of Run or RunAccountPair carry hostname name,
// one or more DNS labels joined by "." (each label letters, digits and '-', at
// most 63 characters, not starting or ending with '-'; at most 253 in all).
// RunPairTest refuses it.
func RunHostname(name string) RunOption {
	return func(c *runConfig) {
		c.hostname = name
	}
}

// validateHostname checks that name is a hostname of one or more DNS labels
// joined by ".".
func validateHostname(name string) error {
	if name == "" {
		return fmt.Errorf("RunHostname needs a name")
	}
	if len(name) > 253 {
		return fmt.Errorf("RunHostname %q is longer than 253 characters", name)
	}
	for _, label := range strings.Split(name, ".") {
		if err := validateDNSLabel(label); err != nil {
			return fmt.Errorf("RunHostname %q: %w", name, err)
		}
	}
	return nil
}

// validateDNSLabel checks one DNS label: letters, digits and '-', at most 63
// characters, not starting or ending with '-'.
func validateDNSLabel(label string) error {
	if label == "" {
		return fmt.Errorf("a label is empty")
	}
	if len(label) > 63 {
		return fmt.Errorf("label %q is longer than 63 characters", label)
	}
	if label[0] == '-' || label[len(label)-1] == '-' {
		return fmt.Errorf("label %q must not start or end with '-'", label)
	}
	for i := 0; i < len(label); i++ {
		c := label[i]
		letter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		if !letter && (c < '0' || c > '9') && c != '-' {
			return fmt.Errorf("label %q holds %q, which is not a letter, a digit or '-'", label, string(c))
		}
	}
	return nil
}

// hostnameOverride returns a compose override that sets service's hostname. The
// value is quoted so a label such as "123", "true" or "null" stays a string
// instead of becoming a number, a bool or null to the compose parser.
func hostnameOverride(service Service, name string) []byte {
	return []byte("services:\n  " + string(service) + ":\n    hostname: " + strconv.Quote(name) + "\n")
}

// appendHostnameComposeFile writes the compose override that gives service
// hostname into dir and appends it to composeFiles; an empty hostname appends
// nothing.
func appendHostnameComposeFile(composeFiles []string, dir string, service Service, hostname string) ([]string, error) {
	if hostname == "" {
		return composeFiles, nil
	}
	path := filepath.Join(dir, "compose.hostname.yaml")
	if err := os.WriteFile(path, hostnameOverride(service, hostname), 0o644); err != nil {
		return nil, err
	}
	return append(composeFiles, path), nil
}

// pairRoleRunArgs builds the compose arguments that run argv in service as role's
// resolved config for a pair exchange through sharedDir. forward is the
// container's forwarded environment and pairExtra is PairOptions.ExtraEnv, so a
// role carries the pair role, the shared directory, the pair environment, its
// own RunEnv entries and the container environment.
func pairRoleRunArgs(compose []string, service Service, role Role, cfg runConfig, sharedDir string, pairExtra, forward, argv []string) []string {
	extra := []string{
		PairRoleEnv + "=" + string(role),
		pairSharedEnv + "=" + sharedDir,
	}
	extra = append(extra, pairExtra...)
	extra = append(extra, cfg.extraEnv...)
	all := append(append([]string(nil), forward...), extra...)
	return composeRunArgs(compose, runKindExec, string(service), cfg.account, all, argv)
}

// AsUser runs the test as account, an ordinary account. Without AsUser or
// AsRoot a run uses "peer".
func AsUser(account string) RunOption {
	return func(c *runConfig) {
		c.account = account
		c.asUser = true
	}
}

// AsRoot runs the test as root for the behaviour requirement req calls for.
// req must name a requirement under docs/prd; every root run names one, and the
// root guard checks that the requirement exists.
func AsRoot(req string) RunOption {
	return func(c *runConfig) {
		c.asRoot = req
		c.rootSet = true
	}
}

// RunEnv adds NAME=value entries to the container's environment and to the
// inner test process, such as an address or port the host chose at run time.
func RunEnv(entries ...string) RunOption {
	return func(c *runConfig) {
		c.extraEnv = append(c.extraEnv, entries...)
	}
}

// WaitTCP makes a Systemd run wait until a container of the run's service
// reaches target, a host:port on the compose network, before it starts the
// inner test. logsService names the compose service whose logs explain a
// failure to reach it.
func WaitTCP(target, logsService string) RunOption {
	return func(c *runConfig) {
		c.waitTarget = target
		c.waitLogsService = logsService
	}
}

// WithoutRelayAccount runs the test in the system image built without the relay
// account and group, so a test exercises creating them. The default image
// carries them for the scenarios that need a system relay but do not test
// creating it.
func WithoutRelayAccount() RunOption {
	return func(c *runConfig) {
		c.noRelayAccount = true
	}
}

// resolveRunOptions applies opts over the default account and rejects options
// that contradict each other or name a malformed requirement. It refuses
// RoleOptions, which only a pair run accepts. The caller fails the test on the
// host before any container starts.
func resolveRunOptions(opts ...RunOption) (runConfig, error) {
	cfg := runConfig{account: defaultRunAccount}
	for _, opt := range opts {
		opt(&cfg)
	}
	if len(cfg.roleOptions) > 0 {
		return cfg, fmt.Errorf("RoleOptions applies only to RunPairTest and RunAccountPair, not Run")
	}
	if err := validateAccountOptions(&cfg); err != nil {
		return cfg, err
	}
	if cfg.hostname != "" {
		if err := validateHostname(cfg.hostname); err != nil {
			return cfg, err
		}
	}
	return cfg, nil
}

// resolvePairRunOptions applies opts over the default account for a pair run and
// validates the shared part, leaving the per-role options for roleRunConfig. The
// caller fails the test on the host before any container starts.
func resolvePairRunOptions(opts ...RunOption) (runConfig, error) {
	cfg := runConfig{account: defaultRunAccount}
	for _, opt := range opts {
		opt(&cfg)
	}
	if err := validateAccountOptions(&cfg); err != nil {
		return cfg, err
	}
	if cfg.hostname != "" {
		if err := validateHostname(cfg.hostname); err != nil {
			return cfg, err
		}
	}
	seen := map[Role]bool{}
	for _, ro := range cfg.roleOptions {
		if ro.role != RoleA && ro.role != RoleB {
			return cfg, fmt.Errorf("RoleOptions needs RoleA or RoleB, got %q", ro.role)
		}
		if seen[ro.role] {
			return cfg, fmt.Errorf("RoleOptions given more than once for role %s", ro.role)
		}
		seen[ro.role] = true
	}
	return cfg, nil
}

// resolveAccountPairRoles resolves both roles of a RunAccountPair and refuses
// two roles that resolve to the same account.
func resolveAccountPairRoles(shared runConfig) (runConfig, runConfig, error) {
	a, err := roleRunConfig(shared, RoleA)
	if err != nil {
		return runConfig{}, runConfig{}, err
	}
	b, err := roleRunConfig(shared, RoleB)
	if err != nil {
		return runConfig{}, runConfig{}, err
	}
	if sameAccount(a.account, b.account) {
		return runConfig{}, runConfig{}, fmt.Errorf("RunAccountPair needs two different accounts, but roles A and B both resolve to %q", a.account)
	}
	return a, b, nil
}

// sameAccount reports whether two run account specs may name one account. It
// compares numeric uids by value, so "2100" and "2100:2100" are one account, and
// names by spelling; a spec's gid part does not make it a different account. A
// name and a number are treated as one account: the name cannot be resolved on
// the host that starts the container, and in the image it may well be the
// account that number names, so the pair is refused rather than risk one
// process per role resolving to one account.
func sameAccount(x, y string) bool {
	xs, xerr := parseAccountSpec(x)
	ys, yerr := parseAccountSpec(y)
	if xerr != nil || yerr != nil {
		return x == y
	}
	xn, yn := isAllDigits(xs.uidPart), isAllDigits(ys.uidPart)
	if xn && yn {
		xi, xerr := strconv.Atoi(xs.uidPart)
		yi, yerr := strconv.Atoi(ys.uidPart)
		return xerr == nil && yerr == nil && xi == yi
	}
	if xn != yn {
		return true
	}
	return xs.uidPart == ys.uidPart
}

// roleRunConfig resolves role's account and environment against the shared
// config. A role names WaitTCP, RunHostname or another RoleOptions is refused,
// as is one that names an account while the shared options name one too.
func roleRunConfig(shared runConfig, role Role) (runConfig, error) {
	var probe runConfig
	for _, ro := range shared.roleOptions {
		if ro.role != role {
			continue
		}
		for _, opt := range ro.opts {
			opt(&probe)
		}
	}
	if len(probe.roleOptions) > 0 {
		return runConfig{}, fmt.Errorf("RoleOptions for role %s holds another RoleOptions", role)
	}
	if probe.waitTarget != "" {
		return runConfig{}, fmt.Errorf("RoleOptions for role %s holds WaitTCP, which a pair run does not support", role)
	}
	if probe.hostname != "" {
		return runConfig{}, fmt.Errorf("RoleOptions for role %s holds RunHostname, which applies to the whole container", role)
	}
	sharedNamesAccount := shared.asUser || shared.rootSet
	roleNamesAccount := probe.asUser || probe.rootSet
	if sharedNamesAccount && roleNamesAccount {
		return runConfig{}, fmt.Errorf("role %s names an account while the shared options name one too", role)
	}

	cfg := shared
	// Copy the shared environment so one role's RunEnv append cannot write into
	// the shared backing array and overwrite another role's last entry.
	cfg.extraEnv = append([]string(nil), shared.extraEnv...)
	cfg.roleOptions = nil
	for _, ro := range shared.roleOptions {
		if ro.role != role {
			continue
		}
		for _, opt := range ro.opts {
			opt(&cfg)
		}
	}
	if err := validateAccountOptions(&cfg); err != nil {
		return runConfig{}, fmt.Errorf("role %s: %w", role, err)
	}
	return cfg, nil
}

// validateAccountOptions resolves the AsUser or AsRoot choice into cfg.account
// and rejects options that contradict each other or name a malformed account or
// requirement.
func validateAccountOptions(cfg *runConfig) error {
	switch {
	case cfg.asUser && cfg.rootSet:
		return fmt.Errorf("AsUser and AsRoot cannot be combined")
	case cfg.asUser:
		if cfg.account == "" {
			return fmt.Errorf("AsUser needs an account name")
		}
		parsed, err := parseAccountSpec(cfg.account)
		if err != nil {
			return fmt.Errorf("AsUser: %w", err)
		}
		if accountSpecIsRoot(cfg.account) {
			return fmt.Errorf("AsUser must name an ordinary account, not root; use AsRoot(\"REQ-...\")")
		}
		if parsed.hasGID && parsed.gidPart == "root" {
			return fmt.Errorf("AsUser gid must not name root, which is gid 0")
		}
	case cfg.rootSet:
		if !requirementID.MatchString(cfg.asRoot) {
			return fmt.Errorf("AsRoot needs a requirement id of the form REQ-<area>-<nnn>, got %q", cfg.asRoot)
		}
		cfg.account = "root"
	}
	return nil
}

// validateRunConfig rejects a run config the service cannot honour: only a
// Systemd run starts its container before the inner test, so only it can wait
// for the address WaitTCP names.
func validateRunConfig(svc Service, cfg runConfig) error {
	if cfg.waitTarget != "" && svc != Systemd {
		return fmt.Errorf("WaitTCP needs the Systemd service, not %q", svc)
	}
	return nil
}

// validatePairRunConfig rejects a pair run config the pair cannot honour: a
// pair starts two hosts and neither waits for an address before the inner
// test, so WaitTCP has no meaning there; it starts two hosts of one project and
// has no single container to rename, so RunHostname has none either.
func validatePairRunConfig(cfg runConfig) error {
	if cfg.waitTarget != "" {
		return fmt.Errorf("RunPairTest does not support WaitTCP")
	}
	if cfg.hostname != "" {
		return fmt.Errorf("RunPairTest does not support RunHostname; use Run or RunAccountPair")
	}
	return nil
}

// accountSpec is a parsed run account spec: a uid part and an optional gid part.
type accountSpec struct {
	uidPart string
	gidPart string
	hasGID  bool
}

// parseAccountSpec parses a name or a numeric uid[:gid] run account spec. Each
// part is either decimal digits or a name of letters, digits, '_', '-' and '.'
// that does not start with a digit. A given gid may not be 0; a sign, a space
// or an extra ':' is refused. A uid of 0 parses but is refused by the caller, so
// the host and the container can name it in their own words.
func parseAccountSpec(spec string) (accountSpec, error) {
	parts := strings.Split(spec, ":")
	if spec == "" || len(parts) > 2 {
		return accountSpec{}, fmt.Errorf("a run account must be a name or uid[:gid], got %q", spec)
	}
	if err := checkAccountAtom(parts[0], "uid"); err != nil {
		return accountSpec{}, fmt.Errorf("%q: %w", spec, err)
	}
	s := accountSpec{uidPart: parts[0]}
	if len(parts) == 2 {
		if err := checkAccountAtom(parts[1], "gid"); err != nil {
			return accountSpec{}, fmt.Errorf("%q: %w", spec, err)
		}
		if isAllDigits(parts[1]) {
			if n, err := strconv.Atoi(parts[1]); err == nil && n == 0 {
				return accountSpec{}, fmt.Errorf("%q: the gid must not be 0", spec)
			}
		}
		s.gidPart = parts[1]
		s.hasGID = true
	}
	return s, nil
}

func checkAccountAtom(part, kind string) error {
	if part == "" {
		return fmt.Errorf("the %s is empty", kind)
	}
	if isAllDigits(part) {
		return nil
	}
	if !isAccountName(part) {
		return fmt.Errorf("the %s %q is neither decimal digits nor a name", kind, part)
	}
	return nil
}

func isAccountName(s string) bool {
	for i, r := range s {
		letter := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_'
		rest := letter || (r >= '0' && r <= '9') || r == '-' || r == '.'
		if !rest || (i == 0 && !letter) {
			return false
		}
	}
	return s != ""
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// accountSpecIsRoot reports whether a run account spec names root, either by the
// name root or a numeric uid of 0. AsUser must not name root; only AsRoot does,
// with a requirement id.
func accountSpecIsRoot(spec string) bool {
	if spec == "root" {
		return true
	}
	s, err := parseAccountSpec(spec)
	if err != nil {
		return false
	}
	if s.uidPart == "root" {
		return true
	}
	n, err := strconv.Atoi(s.uidPart)
	return err == nil && n == 0
}

// runKind selects how a run starts its container.
type runKind int

const (
	// runKindRun starts a fresh container for the run, as Plain does.
	runKindRun runKind = iota
	// runKindExec runs inside a container started before the run, as Systemd
	// and both pair hosts do.
	runKindExec
)

// composeRunArgs builds the docker compose arguments that run argv in service
// as account. compose is the "compose -p <project> -f <file>..." prefix, and
// every forward entry becomes an -e pair. The account reaches docker as -u, and
// runAccountEnv carries it into the container for the inner uid check.
func composeRunArgs(compose []string, kind runKind, service, account string, forward, argv []string) []string {
	args := append([]string(nil), compose...)
	switch kind {
	case runKindRun:
		args = append(args, "run", "--rm", "-T")
	case runKindExec:
		args = append(args, "exec", "-T")
	}
	args = append(args, "-u", account, "-e", runAccountEnv+"="+account)
	for _, entry := range forward {
		args = append(args, "-e", entry)
	}
	args = append(args, service)
	return append(args, argv...)
}
