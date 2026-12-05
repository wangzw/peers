// This file carries no e2e build tag so that the run options and the compose
// arguments they compose compile and are tested without docker.

package syscontainer

import (
	"fmt"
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
// the inner test starts.
type runConfig struct {
	account         string
	asUser          bool
	asRoot          string
	rootSet         bool
	extraEnv        []string
	waitTarget      string
	waitLogsService string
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

// resolveRunOptions applies opts over the default account and rejects options
// that contradict each other or name a malformed requirement. The caller fails
// the test on the host before any container starts.
func resolveRunOptions(opts ...RunOption) (runConfig, error) {
	cfg := runConfig{account: defaultRunAccount}
	for _, opt := range opts {
		opt(&cfg)
	}
	switch {
	case cfg.asUser && cfg.rootSet:
		return cfg, fmt.Errorf("AsUser and AsRoot cannot be combined")
	case cfg.asUser:
		if cfg.account == "" {
			return cfg, fmt.Errorf("AsUser needs an account name")
		}
		parsed, err := parseAccountSpec(cfg.account)
		if err != nil {
			return cfg, fmt.Errorf("AsUser: %w", err)
		}
		if accountSpecIsRoot(cfg.account) {
			return cfg, fmt.Errorf("AsUser must name an ordinary account, not root; use AsRoot(\"REQ-...\")")
		}
		if parsed.hasGID && parsed.gidPart == "root" {
			return cfg, fmt.Errorf("AsUser gid must not name root, which is gid 0")
		}
	case cfg.rootSet:
		if !requirementID.MatchString(cfg.asRoot) {
			return cfg, fmt.Errorf("AsRoot needs a requirement id of the form REQ-<area>-<nnn>, got %q", cfg.asRoot)
		}
		cfg.account = "root"
	}
	return cfg, nil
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
// test, so WaitTCP has no meaning there.
func validatePairRunConfig(cfg runConfig) error {
	if cfg.waitTarget != "" {
		return fmt.Errorf("RunPairTest does not support WaitTCP")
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
