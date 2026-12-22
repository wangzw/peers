package harness

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/wangzw/peers/test/e2e/node"
)

// TestProjectName fixes the compose project name format, which carries the
// owner marker, and requires two consecutive names to differ.
func TestProjectName(t *testing.T) {
	pattern := regexp.MustCompile(`^ape2e-[0-9]+-[0-9]+-pidns[0-9]+-[a-z0-9-]{1,32}-[0-9a-f]{6}$`)

	first := projectName("TestJourneyPairBrokers/alias conflict")
	if !pattern.MatchString(first) {
		t.Fatalf("projectName = %q, want a match for %s", first, pattern)
	}
	second := projectName("TestJourneyPairBrokers/alias conflict")
	if first == second {
		t.Fatalf("projectName returned %q twice; the names must differ", first)
	}
}

// TestComposeServices checks that every service of flat.yaml is reported, including the profiled hosts a smaller TopoFlat does not start.
func TestComposeServices(t *testing.T) {
	path, err := composeSourcePath("flat.yaml")
	if err != nil {
		t.Fatalf("locating flat.yaml: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading flat.yaml: %v", err)
	}
	got, err := composeServices(data)
	if err != nil {
		t.Fatalf("composeServices: %v", err)
	}
	want := []string{"hostA", "hostB", "hostC", "hostD", "hostE", "hostF", "hostG"}
	if !slices.Equal(got, want) {
		t.Fatalf("composeServices = %v, want %v", got, want)
	}
}

// TestCoverOverride checks that every service mounts a coverage directory of
// its own created beneath the round directory, that the directory is writable
// by group and other as the round directory is, that two calls for one service
// get different directories, and that the extra volumes follow.
func TestCoverOverride(t *testing.T) {
	hostDir := t.TempDir()
	const extraMount = "/host/conf:/etc/conf:ro"
	data, err := CoverOverride(hostDir, []string{"hostA", "hostB"},
		map[string][]string{"hostB": {extraMount}})
	if err != nil {
		t.Fatalf("CoverOverride: %v", err)
	}

	var doc struct {
		Services map[string]struct {
			Environment map[string]string `yaml:"environment"`
			Volumes     []string          `yaml:"volumes"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("parsing the override %q: %v", data, err)
	}
	if len(doc.Services) != 2 {
		t.Fatalf("override declares %d services, want 2", len(doc.Services))
	}
	mounts := map[string]string{}
	for _, name := range []string{"hostA", "hostB"} {
		service, ok := doc.Services[name]
		if !ok {
			t.Fatalf("override has no service %q", name)
		}
		for _, variable := range []string{CoverageDirEnv, "GOCOVERDIR"} {
			if got := service.Environment[variable]; got != CoverMountPath {
				t.Errorf("service %s: %s = %q, want %q", name, variable, got, CoverMountPath)
			}
		}
		if len(service.Volumes) == 0 {
			t.Fatalf("service %s mounts no volume", name)
		}
		first := service.Volumes[0]
		source, ok := strings.CutSuffix(first, ":"+CoverMountPath)
		if !ok {
			t.Fatalf("service %s: first volume %q does not mount %s", name, first, CoverMountPath)
		}
		if filepath.Dir(source) != hostDir {
			t.Errorf("service %s: mount source %q is not directly beneath %q", name, source, hostDir)
		}
		st, err := os.Stat(source)
		if err != nil {
			t.Errorf("service %s: mount source %q: %v", name, source, err)
		} else if mode := st.Mode().Perm(); mode != 0o777 {
			t.Errorf("service %s: mount source %q mode = %04o, want 0777", name, source, mode)
		}
		mounts[name] = source
		if name == "hostB" {
			want := []string{first, extraMount}
			if !slices.Equal(service.Volumes, want) {
				t.Errorf("service hostB volumes = %v, want %v", service.Volumes, want)
			}
		} else if len(service.Volumes) != 1 {
			t.Errorf("service hostA volumes = %v, want exactly the coverage mount", service.Volumes)
		}
	}
	if mounts["hostA"] == mounts["hostB"] {
		t.Errorf("services hostA and hostB share the mount source %q", mounts["hostA"])
	}

	// One call per project means a service repeats across calls; each call must
	// get a directory of its own, or two projects would share a directory.
	data2, err := CoverOverride(hostDir, []string{"hostA"}, nil)
	if err != nil {
		t.Fatalf("CoverOverride second call: %v", err)
	}
	var doc2 struct {
		Services map[string]struct {
			Volumes []string `yaml:"volumes"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(data2, &doc2); err != nil {
		t.Fatalf("parsing the second override %q: %v", data2, err)
	}
	if len(doc2.Services["hostA"].Volumes) == 0 {
		t.Fatal("second call mounts no volume for hostA")
	}
	second, _ := strings.CutSuffix(doc2.Services["hostA"].Volumes[0], ":"+CoverMountPath)
	if second == mounts["hostA"] {
		t.Errorf("two calls for hostA returned the same mount source %q", second)
	}
	if filepath.Dir(second) != hostDir {
		t.Errorf("second call: mount source %q is not directly beneath %q", second, hostDir)
	}
}

// TestComposeCommandCarriesEveryFile checks that a cluster passes each compose file it was built with.
func TestComposeCommandCarriesEveryFile(t *testing.T) {
	c := &Cluster{
		project:      "proj",
		composeFiles: []string{"/tmp/base.yaml", "/tmp/override.yaml"},
		env:          os.Environ(),
	}
	got := c.composeCommand("ps", "-aq").Args
	want := []string{
		"docker", "compose", "-p", "proj",
		"-f", "/tmp/base.yaml", "-f", "/tmp/override.yaml", "ps", "-aq",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("composeCommand = %v, want %v", got, want)
	}

	c.composeFiles = []string{"/tmp/base.yaml"}
	got = c.composeCommand("down").Args
	want = []string{"docker", "compose", "-p", "proj", "-f", "/tmp/base.yaml", "down"}
	if !slices.Equal(got, want) {
		t.Fatalf("composeCommand without an override = %v, want %v", got, want)
	}
}

// TestExecAsCommandCarriesAccountEnvAndArgv checks that ExecAs runs through
// compose exec as the account, passes the environment entries in key order and
// names the node before the command.
func TestExecAsCommandCarriesAccountEnvAndArgv(t *testing.T) {
	c := &Cluster{
		project:      "proj",
		composeFiles: []string{"/tmp/base.yaml", "/tmp/override.yaml"},
		env:          os.Environ(),
	}
	env := map[string]string{
		"HOME":  "/home/other",
		"EXTRA": "value",
	}
	got := c.composeCommand(execAsArgs("hostA", "other", env, []string{"e2e-node", "oneshot-session"})...).Args
	want := []string{
		"docker", "compose", "-p", "proj",
		"-f", "/tmp/base.yaml", "-f", "/tmp/override.yaml",
		"exec", "-T", "-u", "other",
		"-e", "EXTRA=value", "-e", "HOME=/home/other",
		"hostA", "e2e-node", "oneshot-session",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("execAsArgs = %v, want %v", got, want)
	}
}

// TestExecAsAccountGuardsRootAndMalformed checks the accounts ExecAs accepts and
// refuses: it never runs as root, as an empty or colon-named user, or as a
// malformed name.
func TestExecAsAccountGuardsRootAndMalformed(t *testing.T) {
	cases := []struct {
		account string
		want    bool
	}{
		{"other", true},
		{"peer", true},
		{"alice", true},
		{"1000", true},
		{"", false},
		{"root", false},
		{"0", false},
		{"00", false},
		{"0:0", false},
		{"root:x", false},
		{"a;b", false},
		{"a/b", false},
		{"Alice", false},
		{"2alice", false},
	}
	for _, tc := range cases {
		if got := execAsAccountOK(tc.account); got != tc.want {
			t.Errorf("execAsAccountOK(%q) = %v, want %v", tc.account, got, tc.want)
		}
	}
}

// TestDockerCouldNotStart checks the exit statuses docker uses for its own
// failure to start a command.
func TestDockerCouldNotStart(t *testing.T) {
	cases := []struct {
		code int
		want bool
	}{{124, false}, {125, true}, {126, true}, {127, true}, {128, false}}
	for _, tc := range cases {
		if got := dockerCouldNotStart(tc.code); got != tc.want {
			t.Errorf("dockerCouldNotStart(%d) = %v, want %v", tc.code, got, tc.want)
		}
	}
}

// TestExecAsArgsPreservesValuesAndArgv checks that environment values are passed
// verbatim, an empty environment adds no -e, and an argv starting with a dash
// follows the node name unchanged.
func TestExecAsArgsPreservesValuesAndArgv(t *testing.T) {
	env := map[string]string{
		"WITH SPACE": "a b c",
		"EQUAL":      "k=v=w",
		"SUBST":      "$(x)",
	}
	got := execAsArgs("hostA", "other", env, []string{"-x", "cmd"})
	want := []string{
		"exec", "-T", "-u", "other",
		"-e", "EQUAL=k=v=w", "-e", "SUBST=$(x)", "-e", "WITH SPACE=a b c",
		"hostA", "-x", "cmd",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("execAsArgs with values = %v, want %v", got, want)
	}

	got = execAsArgs("hostA", "other", nil, []string{"id"})
	want = []string{"exec", "-T", "-u", "other", "hostA", "id"}
	if !slices.Equal(got, want) {
		t.Fatalf("execAsArgs with an empty environment = %v, want %v", got, want)
	}
}

// TestArtifactCommandsRunAsImageAccount checks that collectArtifacts runs as the
// image account's uid, never root, and no longer dumps a packet filter.
func TestArtifactCommandsRunAsImageAccount(t *testing.T) {
	account := artifactAccount()
	if account == "0" || account == "root" {
		t.Fatalf("collectArtifacts runs as %q, want the image account's uid, never root", account)
	}
	if _, err := strconv.Atoi(account); err != nil {
		t.Fatalf("artifactAccount() = %q, want a numeric uid", account)
	}

	var commands []string
	for _, command := range artifactCommands() {
		joined := strings.Join(command, " ")
		if strings.Contains(joined, "iptables-save") {
			t.Fatalf("collectArtifacts still runs %q", joined)
		}
		commands = append(commands, joined)
	}
	for _, want := range []string{"ip addr", "ip route"} {
		if !slices.Contains(commands, want) {
			t.Errorf("collectArtifacts does not run %q; it runs %v", want, commands)
		}
	}
}

// TestDownTimeout checks that teardown uses one second without coverage and twenty seconds with it.
func TestDownTimeout(t *testing.T) {
	cases := []struct {
		name     string
		coverDir string
		want     string
	}{
		{"coverage off", "", "1"},
		{"coverage on", "/tmp/cover", "20"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(CoverageDirEnv, tc.coverDir)
			if got := DownTimeout(); got != tc.want {
				t.Fatalf("DownTimeout() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestProjectNameTruncatesLongNames checks that a long or punctuation-heavy
// test name still yields a valid project name.
func TestProjectNameTruncatesLongNames(t *testing.T) {
	pattern := regexp.MustCompile(`^ape2e-[0-9]+-[0-9]+-pidns[0-9]+-[a-z0-9-]{1,32}-[0-9a-f]{6}$`)
	name := projectName(strings.Repeat("TestVeryLongName/", 20))
	if !pattern.MatchString(name) {
		t.Fatalf("projectName = %q, want a match for %s", name, pattern)
	}
}

// TestGatewayAddr checks that only a value Docker reports as an IP counts as a
// gateway. Docker 29.1.3 renders the absent gateway of an internal network as
// the literal "invalid IP", which a non-empty check takes for an address.
func TestGatewayAddr(t *testing.T) {
	cases := []struct {
		name   string
		value  string
		wantOK bool
	}{
		{"empty", "", false},
		{"docker invalid placeholder", "invalid IP", false},
		{"not an address", "not-an-ip", false},
		{"address with port", "172.19.0.1:22", false},
		{"whitespace", "   ", false},
		{"IPv4", "172.19.0.1", true},
		{"IPv6", "fd00::1", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := gatewayAddr(tc.value)
			if ok != tc.wantOK {
				t.Fatalf("gatewayAddr(%q) ok = %v, want %v", tc.value, ok, tc.wantOK)
			}
			if ok && got != tc.value {
				t.Fatalf("gatewayAddr(%q) = %q, want the value back", tc.value, got)
			}
		})
	}
}

// TestWithHostImage checks that WithHostImage names one service's image without
// changing the topology it was derived from, and that the override names that
// service only.
func TestWithHostImage(t *testing.T) {
	base := TopoSingle
	tagged := base.WithHostImage("hostA", "peers-e2e:legacy")
	if tagged.hostImages["hostA"] != "peers-e2e:legacy" {
		t.Fatalf("hostImages = %v, want hostA on the legacy image", tagged.hostImages)
	}
	if len(base.hostImages) != 0 {
		t.Fatalf("WithHostImage changed the original topology: %v", base.hostImages)
	}

	data, err := hostImageOverride(tagged.hostImages)
	if err != nil {
		t.Fatalf("hostImageOverride: %v", err)
	}
	var doc struct {
		Services map[string]struct {
			Image string `yaml:"image"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("decoding the override: %v", err)
	}
	if len(doc.Services) != 1 || doc.Services["hostA"].Image != "peers-e2e:legacy" {
		t.Fatalf("override services = %+v, want hostA on peers-e2e:legacy", doc.Services)
	}
}

// TestWithHostname checks that WithHostname names hostA for one project only,
// that the value wins over one in the process environment, and that any host
// other than hostA is refused.
func TestWithHostname(t *testing.T) {
	// A flat topology's own environment without its subnet function, which
	// would reserve a Docker network; this test must run in the unit job, where
	// Docker is absent.
	base := Topology{
		file:  "flat.yaml",
		nodes: []string{"hostA", "hostB"},
		env:   map[string]string{"COMPOSE_PROFILES": "2"},
	}
	tagged := base.WithHostname("hostA", "hostA.example.com")
	if tagged.env["HOSTA_NAME"] != "hostA.example.com" {
		t.Fatalf("env = %v, want HOSTA_NAME on the topology", tagged.env)
	}
	if _, ok := base.env["HOSTA_NAME"]; ok {
		t.Fatalf("WithHostname changed the original topology: %v", base.env)
	}
	if got, want := tagged.env["COMPOSE_PROFILES"], base.env["COMPOSE_PROFILES"]; got != want {
		t.Fatalf("COMPOSE_PROFILES = %q, want the original %q", got, want)
	}

	t.Setenv("HOSTA_NAME", "from-the-shell")
	c := &Cluster{t: t, image: "peers-e2e:test", ctlDirs: map[string]string{}}
	env := c.buildEnv(t, tagged)
	var got []string
	for _, entry := range env {
		if value, ok := strings.CutPrefix(entry, "HOSTA_NAME="); ok {
			got = append(got, value)
		}
	}
	if len(got) == 0 || got[len(got)-1] != "hostA.example.com" {
		t.Fatalf("environment HOSTA_NAME values = %v, want the last to be hostA.example.com", got)
	}

	defer func() {
		recovered := recover()
		if recovered == nil {
			t.Fatalf("WithHostname accepted hostB")
		}
		msg := fmt.Sprint(recovered)
		if !strings.Contains(msg, "host must be hostA") || !strings.Contains(msg, `got "hostB"`) {
			t.Fatalf("WithHostname panicked with %q, want a message naming the caller's mistake", msg)
		}
	}()
	base.WithHostname("hostB", "hostB.example.com")
}

// registerTestRelease records image as a release image, so releaseOfImage sees
// it without building anything.
func registerTestRelease(t *testing.T, image, release string) {
	t.Helper()
	releaseMu.Lock()
	releaseByImage[image] = release
	releaseMu.Unlock()
	t.Cleanup(func() {
		releaseMu.Lock()
		delete(releaseByImage, image)
		releaseMu.Unlock()
	})
}

// TestComposeFilesCarryDialProxy checks that every service of every container
// topology receives the dial proxy variable from the compose environment.
func TestComposeFilesCarryDialProxy(t *testing.T) {
	for _, file := range []string{"flat.yaml", "flatv6.yaml", "nat.yaml", "relay.yaml", "single.yaml", "portfwd.yaml", "mitm.yaml"} {
		t.Run(file, func(t *testing.T) {
			path, err := composeSourcePath(file)
			if err != nil {
				t.Fatalf("locating %s: %v", file, err)
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading %s: %v", file, err)
			}
			var doc struct {
				Services map[string]struct {
					Environment map[string]string `yaml:"environment"`
				} `yaml:"services"`
			}
			if err := yaml.Unmarshal(data, &doc); err != nil {
				t.Fatalf("decoding %s: %v", file, err)
			}
			if len(doc.Services) == 0 {
				t.Fatalf("%s declares no services", file)
			}
			for name, svc := range doc.Services {
				if _, ok := svc.Environment[dialProxyComposeEnv]; !ok {
					t.Fatalf("%s service %s does not pass %s", file, name, dialProxyComposeEnv)
				}
			}
		})
	}
}

// TestBuildEnvCarriesDialProxy checks that the project environment names the
// dial proxy socket, overriding one the caller's shell set.
func TestBuildEnvCarriesDialProxy(t *testing.T) {
	t.Setenv(dialProxyComposeEnv, "/caller/shell.sock")
	c := &Cluster{t: t, image: "peers-e2e:test", ctlDirs: map[string]string{"hostA": "/ctl-a"}}
	env := c.buildEnv(t, Topology{})
	var entries []string
	for _, entry := range env {
		if strings.HasPrefix(entry, dialProxyComposeEnv+"=") {
			entries = append(entries, entry)
		}
	}
	if len(entries) < 2 {
		t.Fatalf("dial proxy entries = %v, want the caller's value and the harness's", entries)
	}
	if last := entries[len(entries)-1]; last != dialProxyComposeEnv+"="+DialProxySocket {
		t.Fatalf("the last dial proxy entry = %q, want %s=%s", last, dialProxyComposeEnv, DialProxySocket)
	}
}

// fakeCleanupRegistrar records the functions a caller registers with Cleanup,
// in registration order.
type fakeCleanupRegistrar struct {
	funcs []func()
}

func (f *fakeCleanupRegistrar) Cleanup(fn func()) { f.funcs = append(f.funcs, fn) }

// TestProjectTeardownOrder checks the project cleanup is registered after the
// subnet release, so under LIFO it collects the failure artifacts and removes
// the network before the release frees the subnets.
func TestProjectTeardownOrder(t *testing.T) {
	var order []string
	reg := &fakeCleanupRegistrar{}
	registerProjectTeardown(reg,
		func() { order = append(order, "artifacts", "down") },
		func() { order = append(order, "release") },
	)
	for i := len(reg.funcs) - 1; i >= 0; i-- {
		reg.funcs[i]()
	}
	if got := strings.Join(order, ","); got != "artifacts,down,release" {
		t.Fatalf("teardown ran %q, want the cleanup before the release", got)
	}
}

// TestHostImageOverrideClearsDialProxyForRelease checks that only a release
// image starts without the dial proxy.
func TestHostImageOverrideClearsDialProxyForRelease(t *testing.T) {
	const releaseImage = "peers-e2e:release-test"
	registerTestRelease(t, releaseImage, "v0.6.3")

	data, err := hostImageOverride(map[string]string{
		"hostA": releaseImage,
		"hostB": "peers-e2e:account",
	})
	if err != nil {
		t.Fatalf("hostImageOverride: %v", err)
	}
	var doc struct {
		Services map[string]struct {
			Image       string            `yaml:"image"`
			Environment map[string]string `yaml:"environment"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("decoding the override: %v", err)
	}
	release := doc.Services["hostA"]
	if value, ok := release.Environment[dialProxyComposeEnv]; !ok || value != "" {
		t.Fatalf("release image environment = %v, want %s empty", release.Environment, dialProxyComposeEnv)
	}
	if got := release.Environment[node.ReleaseEnv]; got != "v0.6.3" {
		t.Fatalf("%s = %q, want v0.6.3", node.ReleaseEnv, got)
	}
	account := doc.Services["hostB"]
	if _, ok := account.Environment[dialProxyComposeEnv]; ok {
		t.Fatalf("non-release image environment = %v, want no %s override", account.Environment, dialProxyComposeEnv)
	}
}

// TestNewControlDirKeepsSocketWithinLimit checks that the directory mounted at
// /ctl keeps ctl.sock within the Unix socket path limit. A short TMPDIR is
// enough for a test-named directory to overflow it once the test name is long,
// so the directory must not carry that name.
func TestNewControlDirKeepsSocketWithinLimit(t *testing.T) {
	t.Setenv("GOTMPDIR", "")
	t.Setenv("TMPDIR", shortTmpdir(t, 26))

	t.Run(strings.Repeat("x", 90), func(t *testing.T) {
		socket := filepath.Join(newControlDir(t), "ctl.sock")
		if len(socket) > maxSocketPathBytes {
			t.Fatalf("control socket %q is %d bytes, over the %d-byte Unix socket limit",
				socket, len(socket), maxSocketPathBytes)
		}
	})
}

// shortTmpdir returns a directory of want bytes under the first temporary root
// short enough to hold it and writable here, and removes it at cleanup. The
// root is the process temporary directory when it fits, else /tmp, so the
// directory lies outside the repository either way.
func shortTmpdir(t *testing.T, want int) string {
	t.Helper()
	for _, root := range []string{os.TempDir(), "/tmp"} {
		if len(root)+1 >= want {
			continue
		}
		token := strconv.FormatInt(time.Now().UnixNano(), 36) + strconv.Itoa(os.Getpid())
		room := want - len(root) - 1
		if len(token) > room {
			token = token[len(token)-room:]
		}
		dir := filepath.Join(root, strings.Repeat("x", room-len(token))+token)
		//tmp:allow the short fallback when TMPDIR's control-socket path is too long
		if err := os.Mkdir(dir, 0o755); err != nil {
			continue
		}
		t.Cleanup(func() { _ = os.Remove(dir) })
		return dir
	}
	t.Fatalf("no temporary root holds a %d-byte directory", want)
	return ""
}

// TestHooklessNodes checks that only a release image's node is hookless.
func TestHooklessNodes(t *testing.T) {
	const releaseImage = "peers-e2e:release-test"
	registerTestRelease(t, releaseImage, "v0.6.3")

	got := hooklessNodes(map[string]string{
		"hostA": releaseImage,
		"hostB": "peers-e2e:account",
	})
	if !got["hostA"] {
		t.Fatal("hostA on a release image is not hookless")
	}
	if got["hostB"] {
		t.Fatal("hostB on the account image is hookless")
	}
}
