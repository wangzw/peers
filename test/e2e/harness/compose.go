package harness

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
	"gopkg.in/yaml.v3"
)

// agentSocketBound is the fallback for the wait for a node agent's control socket after compose up returns; no product timer governs a test-only process, so it reuses EventTimeout.
const agentSocketBound = EventTimeout

// ComposeUpAttempts is how many times a compose project is started when its
// subnet overlaps a network Docker already has; each retry takes a fresh
// subnet. The system containers' compose up shares this count.
const ComposeUpAttempts = 8

// CoverMountPath is where the coverage directory named by CoverageDirEnv is
// mounted inside a container.
const CoverMountPath = "/e2e-cover"

const coverOverrideName = "compose.cover.yaml"

// DialProxySocket is where the dial proxy listens inside every container.
const DialProxySocket = "/ctl/dial.sock"

// dialProxyComposeEnv names the compose variable that carries the dial proxy
// socket path into a container.
const dialProxyComposeEnv = "E2E_DIAL_PROXY"

// CoverOverride returns a compose override that bind-mounts, for every service
// named in services, a directory of that service's own at CoverMountPath, and
// sets CoverageDirEnv and GOCOVERDIR to that path there. Each directory is
// created beneath hostDir with a unique name per call and service, so two
// containers never write their Go counters to one directory: their pid
// namespaces repeat pids, and Go names a counter file after the pid and the
// nanosecond, so two such processes can pick the same temporary file name.
// The directory is mode 0777 like hostDir so the container's account can write
// it, and it inherits hostDir's default ACL. The inherited access ACL leaves
// the group class unwritable, because hostDir's default ACL carries no group
// permission and the later chmod changes only the mask. That is enough for
// every account that writes coverage: the named-user entry for the invoking
// uid admits the container's peer account, which the images build with the
// host's UID and GID, and root writes regardless of the permission bits. No
// container account writes coverage with a different uid and the invoking
// user's GID, so nothing relies on the group entry. extraVolumes adds further
// host:container[:mode] volume entries to the named services.
func CoverOverride(hostDir string, services []string, extraVolumes map[string][]string) ([]byte, error) {
	type serviceOverride struct {
		Environment map[string]string `yaml:"environment"`
		Volumes     []string          `yaml:"volumes"`
	}
	doc := struct {
		Services map[string]serviceOverride `yaml:"services"`
	}{Services: make(map[string]serviceOverride, len(services))}
	for _, name := range services {
		// MkdirTemp creates the directory 0700 and the process umask can narrow
		// a mode the caller passes, so the mode is set afterwards.
		dir, err := os.MkdirTemp(hostDir, name+"-*")
		if err != nil {
			return nil, fmt.Errorf("creating the coverage directory for service %s: %w", name, err)
		}
		if err := os.Chmod(dir, 0o777); err != nil {
			return nil, fmt.Errorf("setting the mode of the coverage directory for service %s: %w", name, err)
		}
		// Mark the directory as one the harness created on the host, so the
		// processes inside the container write into it rather than each create a
		// directory a container account owns and this account cannot chmod in the
		// round's cleanup.
		if err := node.MarkCoverShared(dir); err != nil {
			return nil, fmt.Errorf("marking the coverage directory for service %s as shared: %w", name, err)
		}
		volumes := []string{dir + ":" + CoverMountPath}
		volumes = append(volumes, extraVolumes[name]...)
		doc.Services[name] = serviceOverride{
			Environment: map[string]string{
				CoverageDirEnv: CoverMountPath,
				"GOCOVERDIR":   CoverMountPath,
			},
			Volumes: volumes,
		}
	}
	return yaml.Marshal(doc)
}

// Topology describes one compose project: which file to start, which services it has, which network each service is addressed on, and what to do once the containers are running.
type Topology struct {
	file string
	// nodes are the compose service names, in start order.
	nodes    []string
	networks map[string]string
	env      map[string]string
	// envFunc adds compose variables computed for this project; it runs on every
	// Up, so values that must differ per project are not shared between two
	// concurrent projects in one test process.
	envFunc func(t *testing.T, c *Cluster) map[string]string
	// faults builds the dial-target plan the topology registers with Cut; nil
	// when the topology cannot be cut.
	faults func(addr func(node, network string) string) faultPlan
	// views is each node's initial network view, written once every node agent
	// answers and before init runs. A node the map does not name gets the empty
	// view.
	views map[string]NetView
	// init runs once every node agent answers, before Up returns.
	init func(t *testing.T, c *Cluster)
	// hostImages runs the named host on another image instead of the build
	// under test.
	hostImages map[string]string
}

// WithHostImage runs host on image instead of the build under test.
func (t Topology) WithHostImage(host, image string) Topology {
	images := make(map[string]string, len(t.hostImages)+1)
	for name, img := range t.hostImages {
		images[name] = img
	}
	images[host] = image
	t.hostImages = images
	return t
}

// hostnameEnvVar is the compose variable the topologies read for hostA's
// hostname.
const hostnameEnvVar = "HOSTA_NAME"

// WithHostname sets hostA's hostname for this project only. hostA is the only
// host this method sets; any other host panics. The receiver is not modified,
// as WithHostImage.
func (t Topology) WithHostname(host, name string) Topology {
	if host != "hostA" {
		panic(fmt.Sprintf("harness.Topology.WithHostname: host must be hostA, got %q", host))
	}
	env := make(map[string]string, len(t.env)+1)
	for key, value := range t.env {
		env[key] = value
	}
	env[hostnameEnvVar] = name
	t.env = env
	return t
}

// TopoSingle is one host on one internal network. Its view is empty: the
// network has no default route, and a test that needs an address writes one.
var TopoSingle = Topology{
	file:     "single.yaml",
	nodes:    []string{"hostA"},
	networks: map[string]string{"hostA": "net"},
	views:    map[string]NetView{"hostA": {}},
	envFunc: func(t *testing.T, c *Cluster) map[string]string {
		return map[string]string{"SINGLE_NET_SUBNET": c.allocPrivateSubnet(t)}
	},
}

// Cluster is one running compose project. A test drives its nodes through the
// same Node and Session types as a local node.
type Cluster struct {
	t            *testing.T
	project      string
	composeFiles []string
	env          []string
	image        string
	// topology is the topology this cluster was started from; PublicAddr reads it.
	topology Topology

	ctlDirs map[string]string
	order   []string

	mu                 sync.Mutex
	nodes              map[string]*Node
	clients            map[string]*ctl.Client
	containerIDs       map[string]string
	forwards           map[forwardKey]*Forward
	testGateways       map[testGatewayKey]*TestGateway
	testConnectProxies map[testConnectProxyKey]*TestConnectProxy
	// hookless records the nodes that run without a dial proxy because its
	// image is an older release.
	hookless map[string]bool
	netViews map[string]NetView
	// releases free the subnet blocks and prefixes this project reserved; they
	// run after the network is removed.
	releases []func()
	// down is true once Down has begun, so a forwarder's cleanup stops calling
	// into a project that is already being torn down.
	down bool

	downOnce    sync.Once
	cleanupOnce sync.Once
}

// Up starts the compose project described by topo and returns it once every
// node agent answers. The project is torn down when the test ends.
func Up(t *testing.T, topo Topology) *Cluster {
	t.Helper()
	if len(topo.nodes) == 0 {
		t.Fatalf("harness: topology %q has no nodes", topo.file)
	}

	image := Image(t)
	project := projectName(t.Name())
	dir := t.TempDir()
	source, err := composeSourcePath(topo.file)
	if err != nil {
		t.Fatalf("harness: locating compose file %s: %v", topo.file, err)
	}
	composeData, err := os.ReadFile(source)
	if err != nil {
		t.Fatalf("harness: reading compose file %s: %v", topo.file, err)
	}
	services, err := composeServices(composeData)
	if err != nil {
		t.Fatalf("harness: parsing compose file %s: %v", topo.file, err)
	}
	composePath := filepath.Join(dir, "compose.yaml")
	if err := os.WriteFile(composePath, composeData, 0o644); err != nil {
		t.Fatalf("harness: writing %s: %v", composePath, err)
	}
	overridePath := ""
	if coverDir := CoverageDir(); coverDir != "" {
		override, err := CoverOverride(coverDir, services, nil)
		if err != nil {
			t.Fatalf("harness: building the coverage override for %s: %v", topo.file, err)
		}
		overridePath = filepath.Join(dir, coverOverrideName)
		if err := os.WriteFile(overridePath, override, 0o644); err != nil {
			t.Fatalf("harness: writing %s: %v", overridePath, err)
		}
	}
	overrideFiles := overrideFileIfAny(overridePath)
	if len(topo.hostImages) > 0 {
		images, err := hostImageOverride(topo.hostImages)
		if err != nil {
			t.Fatalf("harness: building the image override for %s: %v", topo.file, err)
		}
		imagePath := filepath.Join(dir, "images.override.yaml")
		if err := os.WriteFile(imagePath, images, 0o644); err != nil {
			t.Fatalf("harness: writing %s: %v", imagePath, err)
		}
		overrideFiles = append(overrideFiles, imagePath)
	}

	c := &Cluster{
		t:            t,
		project:      project,
		composeFiles: append([]string{composePath}, overrideFiles...),
		image:        image,
		topology:     topo,
		ctlDirs:      map[string]string{},
		order:        append([]string(nil), topo.nodes...),
		nodes:        map[string]*Node{},
		clients:      map[string]*ctl.Client{},
		containerIDs: map[string]string{},
		hookless:     hooklessNodes(topo.hostImages),
	}

	// Each node gets a control directory mounted at /ctl; it is created once,
	// not per up attempt, so the mount path stays stable across a retry.
	for _, node := range topo.nodes {
		c.ctlDirs[node] = newControlDir(t)
	}
	// Compose substitutes the variables of every declared service, including
	// one a profile keeps stopped, so a service the topology does not start
	// still needs a control-directory variable.
	for _, service := range services {
		if _, ok := c.ctlDirs[service]; ok {
			continue
		}
		c.ctlDirs[service] = newControlDir(t)
	}

	// Register the teardown after the temporary directories so it runs before
	// their cleanup removes the mounted directories, and before the up attempts
	// so a failed attempt still collects its artifacts and removes its network.
	registerProjectTeardown(t, c.cleanup, c.releaseSubnets)

	// A block reserved for this project can still overlap a network an older run
	// left behind; each attempt asks envFunc for a fresh block, and a failed
	// block stays reserved until the test ends so the next attempt cannot pick it
	// again.
	var out []byte
	for attempt := 1; ; attempt++ {
		c.env = c.buildEnv(t, topo)
		up := c.composeCommand("up", "-d", "--wait", "--wait-timeout", "60")
		var err error
		out, err = up.CombinedOutput()
		if err == nil {
			break
		}
		if attempt < ComposeUpAttempts && SubnetOverlap(out) {
			_, _ = c.composeCommand("down", "-v", "--remove-orphans", "--timeout", "1").CombinedOutput()
			continue
		}
		// Mark the test failed before tearing down, so the cleanup collects the
		// artifacts while the network still exists.
		t.Fail()
		c.cleanup()
		t.Fatalf("harness: starting compose project %s: %v\n%s", project, err, strings.TrimSpace(string(out)))
	}

	for _, node := range topo.nodes {
		node := node
		socket := filepath.Join(c.ctlDirs[node], "ctl.sock")
		client := ctl.Dial(socket)
		c.clients[node] = client
		Eventually(t, agentSocketBound, "node agent "+node, func() (bool, string) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if _, err := client.Procs(ctx, ctl.ProcsRequest{Kind: "all"}); err != nil {
				return false, err.Error()
			}
			return true, ""
		})
	}

	// The view must exist before any Broker starts on a node whose container sets
	// NetDirEnv, so it is written once the agents answer and before init.
	for _, node := range topo.nodes {
		c.SetNetView(t, node, topo.views[node])
	}

	if topo.init != nil {
		topo.init(t, c)
	}
	if topo.faults != nil {
		registerFaults(c, topo.faults(c.Addr))
	}
	return c
}

func (c *Cluster) buildEnv(t *testing.T, topo Topology) []string {
	env := []string{"E2E_IMAGE=" + c.image}
	names := make([]string, 0, len(c.ctlDirs))
	for name := range c.ctlDirs {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		env = append(env, "CTL_"+strings.ToUpper(name)+"="+c.ctlDirs[name])
	}
	for name, value := range topo.env {
		env = append(env, name+"="+value)
	}
	if topo.envFunc != nil {
		for name, value := range topo.envFunc(t, c) {
			env = append(env, name+"="+value)
		}
	}
	// The harness value comes last, so it wins over one in the caller's shell.
	env = append(env, dialProxyComposeEnv+"="+DialProxySocket)
	return append(os.Environ(), env...)
}

// SubnetOverlap reports whether out is a compose error caused by a subnet that
// overlaps a network Docker already has.
func SubnetOverlap(out []byte) bool {
	return strings.Contains(strings.ToLower(string(out)), "overlap")
}

func composeServices(data []byte) ([]string, error) {
	var doc struct {
		Services map[string]any `yaml:"services"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(doc.Services))
	for name := range doc.Services {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// Project returns the compose project name.
func (c *Cluster) Project() string {
	return c.project
}

// Node returns the node named name. The same Node is returned on every call.
func (c *Cluster) Node(name string) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n, ok := c.nodes[name]; ok {
		return n
	}
	dir, ok := c.ctlDirs[name]
	if !ok {
		c.t.Fatalf("harness: cluster %s has no node %q", c.project, name)
		return nil
	}
	n := &Node{impl: &remoteNode{
		t:       c.t,
		name:    name,
		socket:  filepath.Join(dir, "ctl.sock"),
		client:  c.clients[name],
		homeDir: "/home/peer",
	}}
	c.nodes[name] = n
	return n
}

// newControlDir returns the host directory mounted at /ctl on a node. The node
// agent's control socket sits at ctl.sock inside it and the test dials the same
// path on the host, so that path must fit the kernel's sun_path limit. It is
// created through socktest.Dir rather than t.TempDir, whose path carries the
// test name and overflows under a short TMPDIR and a long test name.
func newControlDir(tb testing.TB) string {
	tb.Helper()
	return socktest.Dir(tb)
}

// CTLDir returns the host directory mounted at /ctl on node.
func (c *Cluster) CTLDir(t testing.TB, node string) string {
	t.Helper()
	dir, ok := c.ctlDirs[node]
	if !ok {
		t.Fatalf("harness: cluster %s has no node %q", c.project, node)
	}
	return dir
}

// Hookless reports whether node runs without a dial proxy: its image or binary
// is an older release the product hook cannot reach.
func (c *Cluster) Hookless(node string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hookless[node]
}

// Addr returns the IPv4 address of node on network.
func (c *Cluster) Addr(node, network string) string {
	return c.address(node, network, "IPAddress")
}

// Addr6 returns the global IPv6 address of node on network.
func (c *Cluster) Addr6(node, network string) string {
	return c.address(node, network, "GlobalIPv6Address")
}

// GatewayOK reports the IPv4 gateway Docker gave node on network and whether it
// named one. An internal network, and isolated gateway mode in particular,
// names none.
func (c *Cluster) GatewayOK(node, network string) (string, bool) {
	addr, err := c.inspectNetworkField(node, network, "Gateway")
	if err != nil {
		c.t.Fatalf("harness: inspecting node %s on network %s: %v", node, network, err)
	}
	return gatewayAddr(addr)
}

// gatewayAddr reports value and whether it names an IP address. A non-empty
// value is not enough: Docker 29.1.3 renders the absent gateway of an internal
// network as the literal "invalid IP".
func gatewayAddr(value string) (string, bool) {
	if _, err := netip.ParseAddr(value); err != nil {
		return "", false
	}
	return value, true
}

// Networks returns the compose networks node is attached to, without the project
// prefix, sorted by name.
func (c *Cluster) Networks(node string) []string {
	format := `{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{"\n"}}{{end}}`
	cmd := exec.Command("docker", "inspect", "--format", format, c.containerID(node))
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if err != nil {
		c.t.Fatalf("harness: inspecting the networks of node %s: %v\n%s", node, err, strings.TrimSpace(string(out)))
		return nil
	}
	prefix := c.project + "_"
	names := make([]string, 0, 4)
	for _, name := range strings.Fields(string(out)) {
		names = append(names, strings.TrimPrefix(name, prefix))
	}
	sort.Strings(names)
	return names
}

func (c *Cluster) address(node, network, field string) string {
	addr, err := c.inspectNetworkField(node, network, field)
	if err != nil {
		c.t.Fatalf("harness: inspecting node %s on network %s: %v", node, network, err)
		return ""
	}
	if addr == "" {
		c.t.Fatalf("harness: node %s has no %s on network %s", node, field, network)
	}
	return addr
}

// inspectNetworkField returns the value Docker reports for field of node on
// network, and "" when it reports none. The error carries the command output.
func (c *Cluster) inspectNetworkField(node, network, field string) (string, error) {
	format := fmt.Sprintf("{{with index .NetworkSettings.Networks %q}}{{.%s}}{{end}}", c.project+"_"+network, field)
	cmd := exec.Command("docker", "inspect", "--format", format, c.containerID(node))
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%w\n%s", err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)), nil
}

// Down tears the project down. It is idempotent and also runs from the test
// cleanup.
func (c *Cluster) Down() {
	c.downOnce.Do(func() {
		c.mu.Lock()
		c.down = true
		c.mu.Unlock()
		cmd := c.composeCommand("down", "-v", "--remove-orphans", "--timeout", DownTimeout())
		if out, err := cmd.CombinedOutput(); err != nil {
			c.t.Errorf("harness: tearing down compose project %s: %v\n%s", c.project, err, strings.TrimSpace(string(out)))
		}
	})
}

// downed reports whether Down has begun.
func (c *Cluster) downed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.down
}

// composeCommand builds one docker compose invocation for this project with every
// compose file named.
func (c *Cluster) composeCommand(args ...string) *exec.Cmd {
	argv := []string{"compose", "-p", c.project}
	for _, file := range c.composeFiles {
		argv = append(argv, "-f", file)
	}
	argv = append(argv, args...)
	cmd := exec.Command("docker", argv...)
	cmd.Env = c.env
	return cmd
}

// ExecAs runs argv in node as account and returns its exit status and output.
// Each environment entry is passed as -e K=V in key order. A failure of docker
// compose to start the command fails the test instead of being returned as the
// command's exit status; a test that asserts a specific non-zero status must
// also check Stderr, because compose's own failures (a missing service, a
// stopped node) exit 1 too. An account that is empty, root or malformed fails
// the test before anything runs.
func (c *Cluster) ExecAs(t testing.TB, node, account string, env map[string]string, argv ...string) ExecResult {
	t.Helper()
	if !execAsAccountOK(account) {
		t.Fatalf("harness: ExecAs: %q is not an account ExecAs may run as (not empty, root or colon-named)", account)
	}
	if len(argv) == 0 {
		t.Fatalf("harness: ExecAs needs a command")
	}
	cmd := c.composeCommand(execAsArgs(node, account, env, argv)...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err == nil {
		return ExecResult{Stdout: stdout.String(), Stderr: stderr.String()}
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("harness: running %v as %s in %s: %v", argv, account, node, err)
	}
	if code := exitErr.ExitCode(); dockerCouldNotStart(code) {
		t.Fatalf("harness: running %v as %s in %s: docker compose could not start the command (exit %d): %s",
			argv, account, node, code, strings.TrimSpace(stderr.String()))
	}
	return ExecResult{ExitCode: exitErr.ExitCode(), Stdout: stdout.String(), Stderr: stderr.String()}
}

// dockerCouldNotStart reports whether docker's exit status means it never ran
// the command: 125 is a daemon error, 126 the command cannot be invoked and 127
// it cannot be found.
func dockerCouldNotStart(code int) bool {
	return code >= 125 && code <= 127
}

// execAsAccountOK reports whether account is one ExecAs may run as: a non-empty
// account name or uid that is neither root (its name, uid 0 or a user:group pair)
// nor malformed.
func execAsAccountOK(account string) bool {
	if account == "" || account == "root" || strings.Contains(account, ":") {
		return false
	}
	if n, err := strconv.Atoi(account); err == nil {
		return n != 0
	}
	return accountNameShape(account)
}

// accountNameShape reports whether name has the shape of a POSIX account name:
// at most 32 characters, a lowercase letter or underscore first, then lowercase
// letters, digits, underscores and hyphens.
func accountNameShape(name string) bool {
	if name == "" || len(name) > 32 {
		return false
	}
	for i, r := range name {
		switch {
		case r >= 'a' && r <= 'z' || r == '_':
		case i > 0 && (r >= '0' && r <= '9' || r == '-'):
		default:
			return false
		}
	}
	return true
}

// execAsArgs builds the compose arguments that run argv in node as account,
// with every environment entry as one -e K=V in key order.
func execAsArgs(node, account string, env map[string]string, argv []string) []string {
	args := []string{"exec", "-T", "-u", account}
	keys := make([]string, 0, len(env))
	for key := range env {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		args = append(args, "-e", key+"="+env[key])
	}
	args = append(args, node)
	return append(args, argv...)
}

// execAsOK is ExecAs that returns its output and error instead of failing the
// test, for evidence collection where the node may have stopped.
func (c *Cluster) execAsOK(node, account string, argv ...string) (string, error) {
	if len(argv) == 0 {
		return "", fmt.Errorf("harness: execAsOK needs a command")
	}
	cmd := c.composeCommand(execAsArgs(node, account, nil, argv)...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("%w: %s", err, strings.TrimSpace(stdout.String()+stderr.String()))
	}
	return stdout.String(), nil
}

// artifactCommands returns the read-only commands collectArtifacts runs in every
// node.
func artifactCommands() [][]string {
	return [][]string{
		{"ip", "addr"},
		{"ip", "route"},
	}
}

// artifactAccount returns the user collectArtifacts runs as: the image account's
// numeric uid, which the base image and an account image share. imageUIDGID maps
// a root test process to 1000, so it is never root.
func artifactAccount() string {
	uid, _ := imageUIDGID()
	return strconv.Itoa(uid)
}

func overrideFileIfAny(path string) []string {
	if path == "" {
		return nil
	}
	return []string{path}
}

func (c *Cluster) containerID(node string) string {
	c.mu.Lock()
	id, ok := c.containerIDs[node]
	c.mu.Unlock()
	if ok {
		return id
	}

	cmd := c.composeCommand("ps", "-q", node)
	out, err := cmd.CombinedOutput()
	if err != nil {
		c.t.Fatalf("harness: finding container for node %s: %v\n%s", node, err, strings.TrimSpace(string(out)))
		return ""
	}
	id = strings.TrimSpace(string(out))
	if i := strings.IndexByte(id, '\n'); i >= 0 {
		id = id[:i]
	}
	if id == "" {
		c.t.Fatalf("harness: node %s is not running", node)
		return ""
	}
	c.mu.Lock()
	c.containerIDs[node] = id
	c.mu.Unlock()
	return id
}

// cleanupRegistrar is the part of testing.TB the project teardown needs, so a
// test can check the order the teardown runs in.
type cleanupRegistrar interface {
	Cleanup(func())
}

// registerProjectTeardown registers the subnet release before the project
// cleanup, so LIFO runs the cleanup first: it collects the failure artifacts and
// removes the network, and the release frees the subnets after that.
func registerProjectTeardown(r cleanupRegistrar, cleanup, release func()) {
	r.Cleanup(release)
	r.Cleanup(cleanup)
}

// allocRoutedSubnets reserves a routed block for this project and keeps its
// release until the project teardown.
func (c *Cluster) allocRoutedSubnets(t *testing.T) [3]string {
	subnets, release := reserveRoutedBlock(t)
	c.releases = append(c.releases, release)
	return subnets
}

// allocPrivateSubnet reserves a private subnet for this project and keeps its
// release until the project teardown.
func (c *Cluster) allocPrivateSubnet(t *testing.T) string {
	subnet, release := reservePrivateSubnet(t)
	c.releases = append(c.releases, release)
	return subnet
}

// releaseSubnets frees every subnet this project reserved. It runs after the
// cleanup, so the network is removed before a subnet is handed to another
// project.
func (c *Cluster) releaseSubnets() {
	for _, release := range c.releases {
		release()
	}
}

func (c *Cluster) cleanup() {
	c.cleanupOnce.Do(c.teardown)
}

func (c *Cluster) teardown() {
	faultPlanMu.Lock()
	delete(faultPlans, c)
	delete(activeBlocks, c)
	faultPlanMu.Unlock()
	if c.t.Failed() {
		c.collectArtifacts()
	}
	c.mu.Lock()
	clients := c.clients
	c.clients = nil
	c.mu.Unlock()
	for _, client := range clients {
		client.Close()
	}
	c.Down()
}

func (c *Cluster) collectArtifacts() {
	dest := os.Getenv("E2E_ARTIFACTS")
	if dest == "" {
		for _, node := range c.order {
			for _, name := range c.nodeLogNames(node) {
				if data, err := os.ReadFile(filepath.Join(c.ctlDirs[node], name)); err == nil {
					c.t.Logf("harness: node %s, %s (tail):\n%s", node, name, tail(string(redactSecrets(data)), 50))
				}
			}
		}
		out, _ := c.composeCommand("logs", "--no-color", "--tail", "50").CombinedOutput()
		c.t.Logf("harness: compose logs (tail):\n%s", out)
		return
	}

	dir := filepath.Join(dest, c.project)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		c.t.Errorf("harness: creating artifact directory %s: %v", dir, err)
		return
	}
	for _, node := range c.order {
		for _, name := range c.nodeLogNames(node) {
			source := filepath.Join(c.ctlDirs[node], name)
			data, err := os.ReadFile(source)
			if err != nil {
				continue
			}
			writeArtifact(c.t, dir, node+"-"+name, data)
		}
		for _, command := range artifactCommands() {
			out, _ := c.execAsOK(node, artifactAccount(), command...)
			name := node + "-" + strings.Join(command, "-") + ".txt"
			writeArtifact(c.t, dir, name, []byte(out))
		}
	}
	out, _ := c.composeCommand("logs", "--no-color").CombinedOutput()
	writeArtifact(c.t, dir, "compose.log", out)
}

func (c *Cluster) nodeLogNames(node string) []string {
	entries, err := os.ReadDir(c.ctlDirs[node])
	if err != nil {
		return nil
	}
	var names []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		names = append(names, entry.Name())
	}
	return names
}

func tail(text string, n int) string {
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

var (
	projectNameMu   sync.Mutex
	projectNameLast string
	projectNameSeq  atomic.Uint64
)

// projectName derives a compose project name from a test name:
// ape2e-<owner marker>-<slug, at most 32 characters>-<six hex digits>. The owner
// marker lets a cleanup tell a live suite's project from one a killed suite left
// behind, and two consecutive calls do not return the same name.
func projectName(testName string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(testName) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	slug := strings.Trim(b.String(), "-")
	if len(slug) > 32 {
		slug = strings.Trim(slug[:32], "-")
	}
	if slug == "" {
		slug = "e2e"
	}

	projectNameMu.Lock()
	defer projectNameMu.Unlock()
	for {
		name := "ape2e-" + currentOwner().String() + "-" + slug + "-" + randomHex6()
		if name != projectNameLast {
			projectNameLast = name
			return name
		}
	}
}

func randomHex6() string {
	var b [3]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("%06x", projectNameSeq.Add(1)&0xffffff)
}

// hostImageOverride renders a compose override that runs each named service on
// its image instead of the build under test.
func hostImageOverride(images map[string]string) ([]byte, error) {
	type service struct {
		Image       string            `yaml:"image"`
		Environment map[string]string `yaml:"environment,omitempty"`
	}
	doc := struct {
		Services map[string]service `yaml:"services"`
	}{Services: make(map[string]service, len(images))}
	for host, image := range images {
		svc := service{Image: image}
		// A release image runs the working tree's e2e-node, which needs to know
		// the release so a session starts the mcp subcommand with the
		// arguments that release accepts. Its product binary is an older
		// release that ignores the dial proxy, so the node starts none.
		if release := releaseOfImage(image); release != "" {
			svc.Environment = map[string]string{
				node.ReleaseEnv:     release,
				dialProxyComposeEnv: "",
			}
		}
		doc.Services[host] = svc
	}
	return yaml.Marshal(doc)
}

// hooklessNodes reports which nodes run without the dial proxy: those whose
// image is an older release. A node on any other image, including the
// account-image build, keeps the proxy.
func hooklessNodes(images map[string]string) map[string]bool {
	hookless := make(map[string]bool)
	for host, image := range images {
		if releaseOfImage(image) != "" {
			hookless[host] = true
		}
	}
	return hookless
}
