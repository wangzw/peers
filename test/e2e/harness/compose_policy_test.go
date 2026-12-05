package harness

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// forbiddenPackages are the network and capture packages a test image must not
// install. The list is a map so no Go literal starts with a program name.
var forbiddenPackages = map[string]bool{
	"iptables":  true,
	"ip6tables": true,
	"nftables":  true,
	"tcpdump":   true,
}

// installVerbs maps a package manager to the subcommand that installs packages.
var installVerbs = map[string]string{
	"apt":     "install",
	"apt-get": "install",
	"dnf":     "install",
	"yum":     "install",
	"apk":     "add",
}

// TestComposePolicyTree checks every test compose file and Dockerfile under
// test/e2e/compose against the test isolation policy: no service changes
// network configuration, every non-privileged service drops NET_RAW, no network
// uses the routed gateway mode, and no image installs a network or capture
// package. It needs no docker.
func TestComposePolicyTree(t *testing.T) {
	root, err := moduleRoot()
	if err != nil {
		t.Fatalf("module root: %v", err)
	}
	violations, err := composePolicyViolations(filepath.Join(root, "test", "e2e", "compose"))
	if err != nil {
		t.Fatalf("scanning the test compose files: %v", err)
	}
	for _, v := range violations {
		t.Errorf("%s", v)
	}
}

// TestComposePolicyFixtures checks that each rule reports a violation and that
// an ordinary service passes.
func TestComposePolicyFixtures(t *testing.T) {
	dir := t.TempDir()
	write := func(rel, content string) {
		t.Helper()
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", filepath.Dir(p), err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	write("sysctls.yaml", "services:\n  a:\n    image: x\n    cap_drop: [NET_RAW]\n    sysctls:\n      net.ipv4.ip_forward: 1\n")
	write("cap-add.yaml", "services:\n  a:\n    image: x\n    cap_drop: [NET_RAW]\n    cap_add: [NET_ADMIN]\n")
	write("missing-drop.yaml", "services:\n  a:\n    image: x\n")
	write("clean.yaml", "services:\n  clean:\n    image: x\n    cap_drop: [NET_RAW]\n")
	write("privileged.yaml", "services:\n  a:\n    image: x\n    privileged: true\n")
	write("routed.yaml", "services:\n  a:\n    image: x\n    cap_drop: [NET_RAW]\nnetworks:\n  net:\n    driver_opts:\n      com.docker.network.bridge.gateway_mode_ipv4: routed\n")
	write("Dockerfile", "FROM debian\nRUN apt-get install -y iptables\n")
	write("linux.Dockerfile", "FROM debian\nRUN apk add tcpdump=4.99\n")

	violations, err := composePolicyViolations(dir)
	if err != nil {
		t.Fatalf("composePolicyViolations: %v", err)
	}
	for _, want := range []string{
		"sysctls.yaml: service a: sysctls",
		"cap-add.yaml: service a: cap_add NET_ADMIN",
		"missing-drop.yaml: service a: missing cap_drop NET_RAW",
		"routed.yaml: network net: gateway_mode_ipv4 routed",
		"Dockerfile: installs iptables",
		"linux.Dockerfile: installs tcpdump",
	} {
		if !slices.ContainsFunc(violations, func(v string) bool { return strings.Contains(v, want) }) {
			t.Errorf("no violation contains %q; got %v", want, violations)
		}
	}
	for _, v := range violations {
		if strings.Contains(v, "service clean:") || strings.Contains(v, "service a: cap_drop") {
			t.Errorf("an allowed service was reported: %s", v)
		}
	}
}

// composePolicyViolations reports the policy violations under root. It parses
// every YAML file as a compose file and reads every Dockerfile.
func composePolicyViolations(root string) ([]string, error) {
	var out []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		switch {
		case strings.HasSuffix(path, ".yaml") || strings.HasSuffix(path, ".yml"):
			violations, err := composePolicyFile(path, data)
			if err != nil {
				return err
			}
			out = append(out, violations...)
		case d.Name() == "Dockerfile" || strings.HasSuffix(d.Name(), ".Dockerfile"):
			out = append(out, dockerfilePolicyViolations(path, string(data))...)
		}
		return nil
	})
	slices.Sort(out)
	return out, err
}

// composePolicyFile checks one compose document.
func composePolicyFile(path string, data []byte) ([]string, error) {
	var doc struct {
		Services map[string]struct {
			Sysctls    any      `yaml:"sysctls"`
			CapAdd     []string `yaml:"cap_add"`
			CapDrop    []string `yaml:"cap_drop"`
			Privileged bool     `yaml:"privileged"`
		} `yaml:"services"`
		Networks map[string]struct {
			DriverOpts map[string]string `yaml:"driver_opts"`
		} `yaml:"networks"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	var out []string
	for name, service := range doc.Services {
		if service.Sysctls != nil {
			out = append(out, fmt.Sprintf("%s: service %s: sysctls", path, name))
		}
		for _, capability := range service.CapAdd {
			switch upper := strings.ToUpper(capability); upper {
			case "NET_ADMIN", "NET_RAW":
				out = append(out, fmt.Sprintf("%s: service %s: cap_add %s", path, name, upper))
			}
		}
		if !service.Privileged && !slices.ContainsFunc(service.CapDrop, func(c string) bool {
			return strings.EqualFold(c, "NET_RAW")
		}) {
			out = append(out, fmt.Sprintf("%s: service %s: missing cap_drop NET_RAW", path, name))
		}
	}
	for name, network := range doc.Networks {
		for key, value := range network.DriverOpts {
			if strings.HasPrefix(key, "com.docker.network.bridge.gateway_mode_") && strings.EqualFold(value, "routed") {
				out = append(out, fmt.Sprintf("%s: network %s: %s routed", path, name, strings.TrimPrefix(key, "com.docker.network.bridge.")))
			}
		}
	}
	return out, nil
}

// dockerfilePolicyViolations reports a RUN line that installs a network or
// capture package.
func dockerfilePolicyViolations(path, text string) []string {
	var out []string
	joined := strings.ReplaceAll(text, "\\\n", " ")
	for _, line := range strings.Split(joined, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || !strings.EqualFold(fields[0], "RUN") {
			continue
		}
		for _, name := range installedPackages(fields[1:]) {
			if forbiddenPackages[name] {
				out = append(out, fmt.Sprintf("%s: installs %s", path, name))
			}
		}
	}
	return out
}

// installedPackages returns the package names of an install command, with any
// version suffix removed. Options are skipped.
func installedPackages(fields []string) []string {
	for i, field := range fields {
		want, ok := installVerbs[field]
		if !ok {
			continue
		}
		for j := i + 1; j < len(fields); j++ {
			if strings.HasPrefix(fields[j], "-") {
				continue
			}
			if fields[j] != want {
				break
			}
			var names []string
			for _, pkg := range fields[j+1:] {
				if strings.HasPrefix(pkg, "-") {
					continue
				}
				pkg = strings.Trim(pkg, `"'`)
				if k := strings.IndexAny(pkg, "=:"); k >= 0 {
					pkg = pkg[:k]
				}
				names = append(names, pkg)
			}
			return names
		}
	}
	return nil
}
