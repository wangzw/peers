package main

import (
	"bytes"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const (
	testReq    = "REQ-test-001"
	testReason = "the system helper runs as root"
)

// testPRD holds one requirement whose statement says root and one whose
// statement does not.
const testPRD = `### REQ-test-001

The system-level Broker runs its permission check in a helper running as root.

- **Acceptance**: the helper's process runs as root.

### REQ-test-002

A requirement with no privileged behaviour.

- **Acceptance**: nothing runs as root.
`

// fixture owns a temporary tree and a requirement directory.
type fixture struct {
	t    *testing.T
	root string
	prd  string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{t: t, root: t.TempDir(), prd: filepath.Join(t.TempDir(), "features")}
	f.writeAbsolute(filepath.Join(f.prd, "prd-test.md"), testPRD)
	return f
}

func (f *fixture) write(rel, content string) {
	f.t.Helper()
	f.writeAbsolute(filepath.Join(f.root, filepath.FromSlash(rel)), content)
}

func (f *fixture) writeAbsolute(p, content string) {
	f.t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		f.t.Fatalf("mkdir %s: %v", filepath.Dir(p), err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		f.t.Fatalf("write %s: %v", p, err)
	}
}

func (f *fixture) report() (string, int) {
	f.t.Helper()
	var buf bytes.Buffer
	n, err := run(f.root, f.prd, true, &buf)
	if err != nil {
		f.t.Fatalf("run: %v", err)
	}
	return buf.String(), n
}

func (f *fixture) check() (string, int) {
	f.t.Helper()
	var buf bytes.Buffer
	n, err := run(f.root, f.prd, false, &buf)
	if err != nil {
		f.t.Fatalf("run: %v", err)
	}
	return buf.String(), n
}

func ruleLines(out, rule string) []string {
	var lines []string
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, ": "+rule+": ") {
			lines = append(lines, line)
		}
	}
	return lines
}

func hasRule(out, rule string) bool {
	return len(ruleLines(out, rule)) > 0
}

// goFixture wraps a function body, with @@MARKER@@ where a line marker goes.
func goFixture(body string) string {
	return "package e2e\n\nimport (\n\t\"os\"\n\t\"os/exec\"\n\t\"syscall\"\n\t\"testing\"\n)\n\n" +
		"func use(t *testing.T, c *Cluster, cmd *exec.Cmd, bin string) {\n" + body + "\n}\n"
}

// withMarker reads a fixture template and applies one marker form. It reports
// whether a directory marker file must be written beside the fixture.
func withMarker(content, form string, hashComment bool) (string, bool) {
	linePrefix := "//"
	if hashComment {
		linePrefix = "#"
	}
	switch form {
	case "line":
		return strings.Replace(content, "@@MARKER@@", linePrefix+"rootreq:allow "+testReq+" "+testReason, 1), false
	case "file":
		content = strings.Replace(content, "@@MARKER@@", "", 1)
		return linePrefix + "rootreq:file " + testReq + " " + testReason + "\n" + content, false
	case "dir":
		// A .rootreq line exempts a file only when the file names its
		// requirement id, so the fixture names it in a comment.
		comment := "// "
		if hashComment {
			comment = "# "
		}
		content = strings.Replace(content, "@@MARKER@@", "", 1)
		return comment + "exercises " + testReq + "\n" + content, true
	default:
		return strings.Replace(content, "@@MARKER@@", "", 1), false
	}
}

func writeDirMarker(f *fixture, rel string) {
	dir := path.Dir(rel)
	f.write(path.Join(dir, ".rootreq"), testReq+" "+testReason+"\n")
	f.write("go.mod", "module github.com/wangzw/peers\n\ngo 1.24\n")
}

var markerForms = []string{"none", "line", "file", "dir"}

// TestNetworkProgramsHitAndNoMarkerExempts checks every class N program: it is
// a finding, and no marker form makes it disappear.
func TestNetworkProgramsHitAndNoMarkerExempts(t *testing.T) {
	programs := []string{
		"iptables", "ip6tables", "iptables-save", "iptables-restore", "nft",
		"tc", "sysctl", "tcpdump", "tshark", "dumpcap", "conntrack",
		"ipset", "ifconfig", "brctl",
	}
	for _, program := range programs {
		for _, form := range markerForms {
			t.Run(program+"/"+form, func(t *testing.T) {
				f := newFixture(t)
				rel := "test/e2e/case/prog_test.go"
				body := "@@MARKER@@\n\t_ = exec.Command(\"" + program + "\", \"-L\")"
				content, dirMarker := withMarker(goFixture(body), form, false)
				f.write(rel, content)
				if dirMarker {
					writeDirMarker(f, rel)
				}
				out, _ := f.report()
				if !hasRule(out, "network-command") {
					t.Fatalf("network-command missing for %s with %s marker:\n%s", program, form, out)
				}
			})
		}
	}
}

// TestIPAndSSRules checks the mutating ip subcommands and ss -K. A marker
// leaves every one of them a finding.
func TestIPAndSSRules(t *testing.T) {
	cases := []struct {
		call string
		rule string
		text string
	}{
		{`exec.Command("ip", "route", "replace", "default", "dev", "eth0")`, "ip-network-change", "ip route replace"},
		{`exec.Command("ip", "addr", "add", "10.0.0.1/24", "dev", "eth0")`, "ip-network-change", "ip addr add"},
		{`exec.Command("ip", "link", "set", "eth0", "down")`, "ip-network-change", "ip link set"},
		{`exec.Command("ss", "-K")`, "ss-kill", "ss -K"},
		{`exec.Command("ss", "-tK")`, "ss-kill", "ss -tK"},
	}
	for _, tc := range cases {
		for _, form := range markerForms {
			t.Run(tc.rule+"/"+form, func(t *testing.T) {
				f := newFixture(t)
				rel := "test/e2e/case/net_test.go"
				body := "@@MARKER@@\n\t_ = " + tc.call
				content, dirMarker := withMarker(goFixture(body), form, false)
				f.write(rel, content)
				if dirMarker {
					writeDirMarker(f, rel)
				}
				out, _ := f.report()
				lines := ruleLines(out, tc.rule)
				if len(lines) == 0 {
					t.Fatalf("%s missing with %s marker:\n%s", tc.rule, form, out)
				}
				if !strings.Contains(lines[0], tc.text) {
					t.Fatalf("%s finding = %q, want it to name %q", tc.rule, lines[0], tc.text)
				}
			})
		}
	}
}

// TestPacketCapture checks the Go capture imports and AF_PACKET. No marker
// exempts them.
func TestPacketCapture(t *testing.T) {
	cases := map[string]string{
		"gopacket": "package e2e\n@@MARKER@@\nimport _ \"github.com/google/gopacket\"\n",
		"pcap":     "package e2e\n@@MARKER@@\nimport _ \"github.com/google/gopacket/pcap\"\n",
		"afpacket": "package e2e\n\nimport \"syscall\"\n@@MARKER@@\nvar _ = syscall.AF_PACKET\n",
	}
	for name, template := range cases {
		for _, form := range markerForms {
			t.Run(name+"/"+form, func(t *testing.T) {
				f := newFixture(t)
				rel := "test/e2e/case/capture_test.go"
				content, dirMarker := withMarker(template, form, false)
				f.write(rel, content)
				if dirMarker {
					writeDirMarker(f, rel)
				}
				out, _ := f.report()
				if !hasRule(out, "packet-capture") {
					t.Fatalf("packet-capture missing with %s marker:\n%s", form, out)
				}
			})
		}
	}
}

// TestComposeRules checks the capability, sysctls, routed and privileged
// rules, including that cap_drop is allowed.
func TestComposeRules(t *testing.T) {
	classN := []struct {
		name string
		body string
		rule string
	}{
		{"cap-add-net-raw", "cap_add: [NET_RAW]", "compose-cap-add-network"},
		{"cap-add-net-admin", "cap_add: [NET_ADMIN]", "compose-cap-add-network"},
		{"sysctls", "sysctls:\n      net.ipv4.ip_forward: 1", "compose-sysctls"},
		{"routed", "driver_opts:\n      com.docker.network.bridge.gateway_mode_ipv4: routed", "compose-routed"},
		{"network-mode-host", "network_mode: host", "compose-network-mode-host"},
	}
	for _, tc := range classN {
		for _, form := range markerForms {
			t.Run(tc.name+"/"+form, func(t *testing.T) {
				f := newFixture(t)
				rel := "test/e2e/compose/x.yaml"
				content := "services:\n  a:\n    @@MARKER@@\n    " + tc.body + "\n"
				content, dirMarker := withMarker(content, form, true)
				f.write(rel, content)
				if dirMarker {
					writeDirMarker(f, rel)
				}
				out, _ := f.report()
				if !hasRule(out, tc.rule) {
					t.Fatalf("%s missing with %s marker:\n%s", tc.rule, form, out)
				}
			})
		}
	}

	t.Run("cap-drop-allowed", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/compose/x.yaml", "services:\n  a:\n    cap_drop: [NET_RAW]\n")
		out, n := f.report()
		if n != 0 {
			t.Fatalf("cap_drop produced findings:\n%s", out)
		}
	})
}

// TestDockerfileRules checks installing a capture tool and USER root.
func TestDockerfileRules(t *testing.T) {
	for _, pkg := range []string{"iptables", "tcpdump"} {
		for _, form := range markerForms {
			t.Run(pkg+"/"+form, func(t *testing.T) {
				f := newFixture(t)
				rel := "test/e2e/case/Dockerfile"
				content := "FROM scratch\n@@MARKER@@\nRUN apt-get install -y " + pkg + "\n"
				content, dirMarker := withMarker(content, form, true)
				f.write(rel, content)
				if dirMarker {
					writeDirMarker(f, rel)
				}
				out, _ := f.report()
				if !hasRule(out, "dockerfile-network-package") {
					t.Fatalf("dockerfile-network-package missing with %s marker:\n%s", form, out)
				}
			})
		}
	}

	// dockerfile-user-root is class R and is covered by TestRootRulesNeedMarker.

	// Only the final USER decides the image's identity. Switching to root for a
	// build step and back to the ordinary account leaves the image non-root.
	f := newFixture(t)
	f.write("test/e2e/case/Dockerfile", "FROM scratch\nUSER root\nRUN true\nUSER peer\n")
	out, _ := f.report()
	if hasRule(out, "dockerfile-user-root") {
		t.Fatalf("an image that switches back to an ordinary account was reported:\n%s", out)
	}

	f = newFixture(t)
	f.write("test/e2e/case/Dockerfile", "FROM scratch\nUSER peer\nUSER root\n")
	out, _ = f.report()
	if !strings.Contains(out, "test/e2e/case/Dockerfile:3: dockerfile-user-root:") {
		t.Fatalf("the final USER root was not reported on line 3:\n%s", out)
	}
}

// rootCase is one class R rule: a fixture that triggers it and the rule name.
type rootCase struct {
	name string
	rel  string
	body string
	rule string
	hash bool
}

func rootCases() []rootCase {
	return []rootCase{
		{
			name: "root-call", rel: "test/e2e/case/root_test.go", rule: "root-call",
			body: "@@MARKER@@\n\tc.Root(t, \"hostA\", \"ls\")",
		},
		{
			name: "root-user-flag", rel: "test/e2e/case/root_test.go", rule: "root-user-flag",
			body: "@@MARKER@@\n\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"true\")",
		},
		{
			name: "run-as-root", rel: "test/e2e/case/root_test.go", rule: "run-as-root",
			body: "@@MARKER@@\n\tRunAs(t, \"root\", nil, \"ls\")",
		},
		{
			name: "root-guard", rel: "test/e2e/case/root_test.go", rule: "root-guard",
			body: "@@MARKER@@\n\tif os.Geteuid() != 0 {\n\t\tt.Skip(\"requires root\")\n\t}",
		},
		{
			name: "root-syscall", rel: "test/e2e/case/root_test.go", rule: "root-syscall",
			body: "@@MARKER@@\n\t_ = syscall.Setgroups(nil)",
		},
		{
			name: "credential", rel: "test/e2e/case/root_test.go", rule: "credential",
			body: "@@MARKER@@\n\tcmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{}}",
		},
		{
			name: "compose-user", rel: "test/e2e/compose/x.yaml", rule: "compose-user-root", hash: true,
			body: "services:\n  a:\n    @@MARKER@@\n    user: root",
		},
		{
			name: "compose-privileged", rel: "test/e2e/compose/x.yaml", rule: "compose-privileged", hash: true,
			body: "services:\n  a:\n    @@MARKER@@\n    privileged: true",
		},
		{
			name: "dockerfile-user", rel: "test/e2e/case/Dockerfile", rule: "dockerfile-user-root", hash: true,
			body: "FROM scratch\n@@MARKER@@\nUSER root",
		},
		{
			name: "privileged-flag", rel: "test/e2e/case/root_test.go", rule: "privileged-flag",
			body: "@@MARKER@@\n\t_ = exec.Command(\"docker\", \"run\", \"--privileged\", \"img\")",
		},
		{
			name: "cap-add", rel: "test/e2e/case/root_test.go", rule: "cap-add",
			body: "@@MARKER@@\n\t_ = exec.Command(\"docker\", \"run\", \"--cap-add\", \"SYS_ADMIN\", \"img\")",
		},
		{
			name: "compose-cap-add", rel: "test/e2e/compose/x.yaml", rule: "compose-cap-add", hash: true,
			body: "services:\n  a:\n    @@MARKER@@\n    cap_add: [SYS_ADMIN]",
		},
	}
}

// TestRootRulesNeedMarker checks that every class R rule is a finding without a
// marker and passes with each marker form.
func TestRootRulesNeedMarker(t *testing.T) {
	for _, tc := range rootCases() {
		for _, form := range markerForms {
			t.Run(tc.name+"/"+form, func(t *testing.T) {
				f := newFixture(t)
				template := tc.body
				if !tc.hash {
					template = goFixture(tc.body)
				}
				content, dirMarker := withMarker(template, form, tc.hash)
				f.write(tc.rel, content)
				if dirMarker {
					writeDirMarker(f, tc.rel)
				}
				out, _ := f.report()
				switch form {
				case "none":
					if !hasRule(out, tc.rule) {
						t.Fatalf("%s missing without a marker:\n%s", tc.rule, out)
					}
				default:
					if hasRule(out, tc.rule) {
						t.Fatalf("%s still a finding with a %s marker:\n%s", tc.rule, form, out)
					}
					if hasRule(out, "marker-unused") {
						t.Fatalf("marker reported unused with %s form:\n%s", form, out)
					}
				}
			})
		}
	}
}

// TestMarkerProblems checks a marker without a reason, an unknown id, an id
// whose statement does not say root, and a marker that exempts nothing.
func TestMarkerProblems(t *testing.T) {
	tests := []struct {
		name   string
		marker string
		rule   string
	}{
		{"no-reason", "//rootreq:allow " + testReq, "marker-no-reason"},
		{"unknown-id", "//rootreq:allow REQ-nope-999 because", "marker-unknown-req"},
		{"not-root", "//rootreq:allow REQ-test-002 because", "marker-req-not-root"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			body := tc.marker + "\n\t_ = exec.Command(\"sudo\", \"true\")"
			f.write("test/e2e/case/root_test.go", goFixture(body))
			out, _ := f.report()
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing:\n%s", tc.rule, out)
			}
			if !hasRule(out, "sudo") {
				t.Fatalf("sudo finding was exempted by an invalid marker:\n%s", out)
			}
		})
	}

	t.Run("unused", func(t *testing.T) {
		f := newFixture(t)
		body := "//rootreq:allow " + testReq + " " + testReason + "\n\t_ = 1"
		f.write("test/e2e/case/root_test.go", goFixture(body))
		out, _ := f.report()
		if !hasRule(out, "marker-unused") {
			t.Fatalf("marker-unused missing:\n%s", out)
		}
	})
}

// TestMarkersOnlyInFirstCommentBlock checks that a file marker after the
// package clause is ignored.
func TestMarkersOnlyInFirstCommentBlock(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/root_test.go", "package e2e\n\n//rootreq:file "+testReq+" "+testReason+"\n\nimport \"os/exec\"\n\nfunc use() {\n\t_ = exec.Command(\"sudo\", \"true\")\n}\n")
	out, _ := f.report()
	if !hasRule(out, "sudo") {
		t.Fatalf("a file marker after the package clause exempted the finding:\n%s", out)
	}
}

// TestFalsePositives checks the precision rules the tree needs.
func TestFalsePositives(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/fp_test.go", `package e2e

import (
	"os"
	"os/exec"
	"path/filepath"
)

func use(t *testing.T, cmd *exec.Cmd, bin string) {
	want := 1
	if os.Geteuid() != 0 {
		want = 2
	}
	_ = want
	if cmd.SysProcAttr.Credential != nil {
		t.Log("set")
	}
	switchSetgroups = func(g []int) error { return nil }
	_ = filepath.Join(bin, "sudo")
	_ = append(steps, "sudo")
	_ = requireContains(t, out, "iptables")
	_ = []string{"root", "wheel", "staff", "sudo", "broker-ops"}
	_ = exec.Command("ip", "route", "show")
	_ = exec.Command("ip", "-o", "-4", "addr", "show", "to", "10.0.0.1")
	_ = exec.Command("ss", "-Htn")
}
`)
	out, n := f.report()
	if n != 0 {
		t.Fatalf("false positives:\n%s", out)
	}
}

// TestTextFalsePositives checks the shell side: a quoted sudo message, a
// read-only ip command and ss -Htn.
func TestTextFalsePositives(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/fp.sh", `#!/bin/sh
echo "sudo apt-get install -y acl"
ip route show
ip -o addr show to 10.0.0.1
ss -Htn
`)
	out, n := f.report()
	if n != 0 {
		t.Fatalf("false positives:\n%s", out)
	}
}

// TestTestAsRootFixedExemption checks the one root use the check accepts
// without a marker: the root user flag of the root Makefile's test-as-root
// recipe, and only that place.
func TestTestAsRootFixedExemption(t *testing.T) {
	t.Run("accepted", func(t *testing.T) {
		for _, flag := range []string{"--user root", "--user=root", "--user 0", "-u root", "-u 0"} {
			t.Run(strings.ReplaceAll(flag, " ", "_"), func(t *testing.T) {
				f := newFixture(t)
				f.write("Makefile", "test-as-root:\n\tdocker run --rm "+flag+" golang:1 true\n")
				out, n := f.report()
				if hasRule(out, "root-user-flag") {
					t.Fatalf("%q in the test-as-root recipe was a finding:\n%s", flag, out)
				}
				if !strings.Contains(out, "test-as-root-exemption: applied") {
					t.Fatalf("the fixed exemption was not reported as applied:\n%s", out)
				}
				if n != 0 {
					t.Fatalf("report returned %d findings, want 0:\n%s", n, out)
				}
			})
		}
	})

	t.Run("second-root-flag", func(t *testing.T) {
		f := newFixture(t)
		f.write("Makefile", "test-as-root:\n\tdocker run --user root -u 0 golang:1 true\n")
		out, _ := f.report()
		if !hasRule(out, "root-user-flag") {
			t.Fatalf("a second root flag in the test-as-root recipe was exempted; the fixed exemption covers one flag:\n%s", out)
		}
	})

	t.Run("gate-wrapper", func(t *testing.T) {
		f := newFixture(t)
		f.write("Makefile", "test-as-root:\n\t+$(MAKE) --no-print-directory tmpdir-check\n\t+$(MAKE) --no-print-directory gate-test-as-root\n\n_test-as-root:\n\tdocker run --rm --user root golang:1 true\n")
		out, n := f.report()
		if hasRule(out, "root-user-flag") {
			t.Fatalf("a root flag in the wrapped test-as-root body was a finding:\n%s", out)
		}
		if !strings.Contains(out, "test-as-root-exemption: applied") {
			t.Fatalf("the fixed exemption was not reported as applied:\n%s", out)
		}
		if n != 0 {
			t.Fatalf("report returned %d findings, want 0:\n%s", n, out)
		}
	})

	t.Run("wrapped-e2e-body-is-scanned", func(t *testing.T) {
		f := newFixture(t)
		f.write("Makefile", "e2e:\n\t+$(MAKE) --no-print-directory gate-e2e\n\n_e2e:\n\tsudo -n true\n")
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("a sudo call in a wrapped e2e body was not reported:\n%s", out)
		}
	})

	t.Run("another-target", func(t *testing.T) {
		f := newFixture(t)
		f.write("Makefile", "test-other:\n\tdocker run --user root golang:1 true\n")
		out, _ := f.report()
		if !hasRule(out, "root-user-flag") {
			t.Fatalf("a root flag outside test-as-root was exempted:\n%s", out)
		}
		if !hasRule(out, "test-as-root-missing") {
			t.Fatalf("the missing test-as-root target was not reported:\n%s", out)
		}
	})

	t.Run("test-makefile", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/Makefile", "test-as-root:\n\tdocker run --user root golang:1 true\n")
		out, _ := f.report()
		if !hasRule(out, "root-user-flag") {
			t.Fatalf("a test/ Makefile's test-as-root recipe was exempted:\n%s", out)
		}
		if strings.Contains(out, "test-as-root-exemption: applied") {
			t.Fatalf("a test/ Makefile claimed the fixed exemption:\n%s", out)
		}
	})

	t.Run("workflow", func(t *testing.T) {
		f := newFixture(t)
		f.write(".github/workflows/ci.yml", "jobs:\n  a:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: docker run --user root golang:1 true\n")
		out, _ := f.report()
		if !hasRule(out, "root-user-flag") {
			t.Fatalf("a workflow root flag was exempted:\n%s", out)
		}
	})

	t.Run("compose", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/compose/x.yaml", "services:\n  a:\n    command: [\"docker\", \"run\", \"--user\", \"root\", \"golang:1\"]\n")
		out, _ := f.report()
		if !hasRule(out, "root-user-flag") {
			t.Fatalf("a compose file root flag was exempted:\n%s", out)
		}
	})

	for _, tc := range []struct {
		name   string
		recipe string
		rule   string
	}{
		{"sudo", "\tsudo true\n\tdocker run --user root golang:1 true\n", "sudo"},
		{"privileged", "\tdocker run --privileged --user root golang:1 true\n", "privileged-flag"},
		{"cap-add", "\tdocker run --cap-add NET_ADMIN --user root golang:1 true\n", "cap-add-network"},
		{"network-host", "\tdocker run --network host --user root golang:1 true\n", "network-mode-host"},
	} {
		t.Run("other-finding/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("Makefile", "test-as-root:\n"+tc.recipe)
			out, _ := f.report()
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s in the test-as-root recipe was not a finding:\n%s", tc.rule, out)
			}
		})
	}

	t.Run("missing-target", func(t *testing.T) {
		f := newFixture(t)
		f.write("Makefile", "lint:\n\techo hi\n")
		out, n := f.report()
		if !hasRule(out, "test-as-root-missing") {
			t.Fatalf("a root Makefile with no test-as-root target passed:\n%s", out)
		}
		if strings.Contains(out, "test-as-root-exemption: applied") {
			t.Fatalf("a missing target claimed the fixed exemption:\n%s", out)
		}
		if n == 0 {
			t.Fatalf("report returned no finding:\n%s", out)
		}
	})

	t.Run("flagless-recipe", func(t *testing.T) {
		f := newFixture(t)
		f.write("Makefile", "test-as-root:\n\tdocker run golang:1 true\n")
		out, n := f.report()
		if !hasRule(out, "test-as-root-no-root-flag") {
			t.Fatalf("a flagless test-as-root recipe passed:\n%s", out)
		}
		if strings.Contains(out, "test-as-root-exemption: applied") {
			t.Fatalf("a flagless recipe claimed the fixed exemption:\n%s", out)
		}
		if n == 0 {
			t.Fatalf("report returned no finding:\n%s", out)
		}
	})
}

// TestTestAsRootFixedExemptionFailsRun checks that the missing or flagless
// recipe fails a normal run, not only the report.
func TestTestAsRootFixedExemptionFailsRun(t *testing.T) {
	for _, makefile := range []string{
		"lint:\n\techo hi\n",
		"test-as-root:\n\tdocker run golang:1 true\n",
	} {
		f := newFixture(t)
		f.write("Makefile", makefile)
		out, n := f.check()
		if n == 0 || !strings.Contains(out, "test-as-root-") {
			t.Fatalf("normal run did not fail on %q:\n%s", makefile, out)
		}
	}
}

// TestMakefileScope checks that only the test and e2e targets are scanned and
// that a quoted echo message is not a command.
func TestMakefileScope(t *testing.T) {
	f := newFixture(t)
	f.write("Makefile", "e2e:\n\techo \"sudo apt-get install -y acl\"\n\tsudo true\n")
	out, _ := f.report()
	lines := ruleLines(out, "sudo")
	if len(lines) != 1 || !strings.Contains(lines[0], "Makefile:3:") {
		t.Fatalf("sudo findings = %q, want only line 3", lines)
	}

	f = newFixture(t)
	f.write("Makefile", "lint:\n\tsudo true\n")
	out, _ = f.report()
	if hasRule(out, "sudo") {
		t.Fatalf("lint target was scanned:\n%s", out)
	}
}

// TestWorkflowStepReach checks that a marker on a step's name line covers the
// whole step and does not leak into the next one.
func TestWorkflowStepReach(t *testing.T) {
	const withMarker = `name: t
on: push
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      - name: system tests # rootreq:allow REQ-test-001 reason
        run: |
          echo hi
          docker exec -u root n true
`
	f := newFixture(t)
	f.write(".github/workflows/ci.yml", withMarker)
	out, _ := f.report()
	if hasRule(out, "root-user-flag") {
		t.Fatalf("the step marker did not cover the run block:\n%s", out)
	}

	f = newFixture(t)
	f.write(".github/workflows/ci.yml", strings.Replace(withMarker, " # rootreq:allow REQ-test-001 reason", "", 1))
	out, _ = f.report()
	if !hasRule(out, "root-user-flag") {
		t.Fatalf("root-user-flag missing without a step marker:\n%s", out)
	}

	const leaking = `name: t
on: push
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      - name: first # rootreq:allow REQ-test-001 reason
        run: echo ok
      - run: docker exec -u root n true
`
	f = newFixture(t)
	f.write(".github/workflows/ci.yml", leaking)
	out, _ = f.report()
	if !hasRule(out, "root-user-flag") {
		t.Fatalf("a marker leaked into the next step:\n%s", out)
	}

	const inline = `name: t
on: push
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      - run: docker exec -u root n true # rootreq:allow REQ-test-001 reason
`
	f = newFixture(t)
	f.write(".github/workflows/ci.yml", inline)
	out, _ = f.report()
	if hasRule(out, "root-user-flag") {
		t.Fatalf("an inline run marker did not cover its line:\n%s", out)
	}

	// An allow marker on its own line above a step covers only the line below
	// it, not the whole step, so a root finding in the run block stays.
	const aboveName = `name: t
on: push
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      # rootreq:allow REQ-test-001 reason
      - name: system tests
        run: docker exec -u root n true
`
	f = newFixture(t)
	f.write(".github/workflows/ci.yml", aboveName)
	out, _ = f.report()
	if !hasRule(out, "root-user-flag") {
		t.Fatalf("an own-line allow marker dropped a root finding:\n%s", out)
	}
	if !hasRule(out, "marker-unused") {
		t.Fatalf("an own-line allow marker that exempted nothing was not reported unused:\n%s", out)
	}
}

// TestReportExitsZero checks that -report prints counts and succeeds, and that
// a normal run reports the same findings for the caller to fail on.
func TestReportExitsZero(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/root_test.go", goFixture("\t_ = exec.Command(\"sudo\", \"true\")"))
	out, n := f.report()
	if n != 1 {
		t.Fatalf("report returned %d findings, want 1:\n%s", n, out)
	}
	if !strings.Contains(out, "sudo: 1 finding(s)") {
		t.Fatalf("report has no per-rule count:\n%s", out)
	}
	if !strings.Contains(out, "report only; not failing") {
		t.Fatalf("report has no final line:\n%s", out)
	}
	out, n = f.check()
	if n != 1 || !strings.Contains(out, "needs //rootreq:allow") {
		t.Fatalf("normal run = %d findings:\n%s", n, out)
	}

	f = newFixture(t)
	f.write("test/e2e/case/clean_test.go", "package e2e\n\nfunc ok() {}\n")
	out, n = f.check()
	if n != 0 || out != "" {
		t.Fatalf("clean tree = %d findings:\n%s", n, out)
	}
}

// TestDirMarkerStale checks that a directory marker covering no finding fails.
func TestDirMarkerStale(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/clean/.rootreq", testReq+" "+testReason+"\n")
	f.write("go.mod", "module github.com/wangzw/peers\n")
	f.write("test/e2e/clean/clean_test.go", "package e2e\n\nfunc ok() {}\n")
	out, _ := f.report()
	if !hasRule(out, "marker-unused") {
		t.Fatalf("stale directory marker not reported:\n%s", out)
	}
}

// TestInScope checks the paths the policy covers and the ones it leaves alone.
func TestInScope(t *testing.T) {
	covered := []string{
		"internal/foo/bar_test.go",
		"internal/foo/bar_testenv.go",
		"test/e2e/x.go",
		"internal/testkit/x.go",
		"pkg/peers/peerstest/x.go",
		"test/e2e/x.sh",
		"test/e2e/compose/x.yaml",
		"test/e2e/case/Dockerfile",
		"Makefile",
		".github/workflows/ci.yml",
		".github/actions/a/action.yml",
	}
	for _, rel := range covered {
		if !inScope(rel) {
			t.Errorf("inScope(%q) = false, want true", rel)
		}
	}
	uncovered := []string{
		"internal/foo/bar.go",
		"scripts/install.sh",
		"docs/adr/x.md",
		"test/e2e/data.json",
	}
	for _, rel := range uncovered {
		if inScope(rel) {
			t.Errorf("inScope(%q) = true, want false", rel)
		}
	}
}

// TestPeerstestScanned checks that a sudo call in pkg/peers/peerstest, the
// public fake Local server, is reported like one in the internal testkit.
func TestPeerstestScanned(t *testing.T) {
	f := newFixture(t)
	f.write("pkg/peers/peerstest/x.go", goFixture("\t_ = exec.Command(\"sudo\", \"true\")"))
	out, n := f.report()
	if n != 1 {
		t.Fatalf("report returned %d findings, want 1:\n%s", n, out)
	}
	if !hasRule(out, "sudo") {
		t.Fatalf("a sudo call under pkg/peers/peerstest was not reported:\n%s", out)
	}
}

// TestLiteralArguments checks the argument forms a command can take: an append
// of a []string, a Sprintf script, a literal command table and the shell path
// forms.
func TestLiteralArguments(t *testing.T) {
	tests := []struct {
		name string
		body string
		rule string
	}{
		{"append", `_ = append([]string{"iptables"}, args...)`, "network-command"},
		{"sprintf-script", `script := fmt.Sprintf("iptables -A OUTPUT -d %s -j DROP", gw)
	_ = exec.Command("sh", "-c", script)`, "network-command"},
		{"table", `commands := []string{"iptables", "-A", "OUTPUT", "-j", "DROP"}
	c.RootOK(t, "hostA", commands...)`, "network-command"},
		{"table-ip", `commands := []string{"ip", "route", "add", "default"}
	c.RootOK(t, "hostA", commands...)`, "ip-network-change"},
		{"append-sudo", `_ = append([]string{"sudo"}, args...)`, "sudo"},
		{"slash-sh-c", `_ = exec.Command("/bin/sh", "-c", "sudo true")`, "sudo"},
		{"sh-ec", `_ = exec.Command("sh", "-ec", "iptables -L")`, "network-command"},
		{"arbitrary-callee", `dsutil.Run(t, "sudo", "-n", "true")`, "sudo"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/args_test.go", goFixture("\t"+tc.body))
			out, _ := f.report()
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing:\n%s", tc.rule, out)
			}
		})
	}
}

// TestWrapperPrefixes checks the wrappers and prefixes before a command:
// sudo options, an assignment, timeout, docker exec, a Makefile @ prefix and a
// command substitution.
func TestWrapperPrefixes(t *testing.T) {
	const script = `sudo -n iptables -L
sudo -E ip route add default
FOO=1 sudo iptables -L
timeout 5 iptables -L
docker exec n ip route add default
@sudo true
out=$(sudo iptables -L)
`
	f := newFixture(t)
	f.write("test/e2e/case/wrap.sh", script)
	out, _ := f.report()
	if len(ruleLines(out, "sudo")) != 5 {
		t.Fatalf("sudo findings = %q, want 5:\n%s", ruleLines(out, "sudo"), out)
	}
	if len(ruleLines(out, "network-command")) != 4 {
		t.Fatalf("network findings = %q, want 4:\n%s", ruleLines(out, "network-command"), out)
	}
	if len(ruleLines(out, "ip-network-change")) != 2 {
		t.Fatalf("ip findings = %q, want 2:\n%s", ruleLines(out, "ip-network-change"), out)
	}

	t.Run("makefile-at", func(t *testing.T) {
		f := newFixture(t)
		f.write("Makefile", "e2e:\n\t@sudo true\n")
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("sudo missing for the @ prefix:\n%s", out)
		}
	})
}

// TestGoAnyPosition checks ip and ss matched anywhere in a call's arguments.
func TestGoAnyPosition(t *testing.T) {
	cases := []struct{ body, rule string }{
		{`_ = exec.Command("nsenter", "-t", "1", "ip", "route", "add", "default")`, "ip-network-change"},
		{`_ = exec.Command("x", "ss", "-K")`, "ss-kill"},
		{`_ = exec.Command("sudo", "-n", "iptables", "-L")`, "network-command"},
	}
	for _, tc := range cases {
		t.Run(tc.rule, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/pos_test.go", goFixture("\t"+tc.body))
			out, _ := f.report()
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing:\n%s", tc.rule, out)
			}
			if strings.Contains(tc.body, "nsenter") && !hasRule(out, "sudo") {
				t.Fatalf("the nsenter prefix was not also a sudo finding:\n%s", out)
			}
		})
	}
}

// TestAsRootRequirement checks the AsRoot argument cases. A malformed literal
// is a refusal fixture, because AsRoot rejects it before any run.
func TestAsRootRequirement(t *testing.T) {
	tests := []struct {
		name string
		body string
		rule string
	}{
		{"valid", `AsRoot("REQ-test-001")`, ""},
		{"malformed literal", `AsRoot("not-a-requirement")`, ""},
		{"empty literal", `AsRoot("")`, ""},
		{"unknown", `AsRoot("REQ-nope-999")`, "asroot-unknown-req"},
		{"not-root", `AsRoot("REQ-test-002")`, "asroot-req-not-root"},
		{"nonliteral", `AsRoot(req)`, "asroot-nonliteral"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/asroot_test.go", goFixture("\t"+tc.body))
			out, _ := f.report()
			if tc.rule == "" {
				if strings.Contains(out, ": asroot-") {
					t.Fatalf("valid AsRoot reported:\n%s", out)
				}
				return
			}
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing:\n%s", tc.rule, out)
			}
		})
	}
}

// TestNonASCIILineNumbers checks that a multibyte line does not shift the line
// number of a later finding. Seven check marks on one line make the byte and
// rune counts differ enough that a rune-indexed map reports the wrong line.
func TestNonASCIILineNumbers(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/fp.sh", `#!/bin/sh
# ✔✔✔✔✔✔✔ marks
iptables -L
echo done
`)
	out, _ := f.report()
	if !strings.Contains(out, "test/e2e/case/fp.sh:3: network-command:") {
		t.Fatalf("finding not on line 3:\n%s", out)
	}
}

// TestExtendedSyntax checks the extra spellings: container flags, the
// root-user forms, a /proc/sys/net write, the macOS firewall tools, ip
// abbreviations, syscalls and compose values.
func TestExtendedSyntax(t *testing.T) {
	sh := `docker run --privileged --network=host --cap-add NET_ADMIN --cap-add SYS_ADMIN --sysctl net.ipv4.ip_forward=1 img
docker exec -u 0 n true
docker exec --user root n true
docker exec --user=0 n true
docker exec --user=root n true
echo 1 > /proc/sys/net/ipv4/ip_forward
cat /proc/sys/net/ipv4/ip_forward
pfctl -f rules
dnctl list
networksetup -listallnetworkservices
`
	f := newFixture(t)
	f.write("test/e2e/case/ext.sh", sh)
	out, _ := f.report()
	for _, rule := range []string{"privileged-flag", "network-mode-host", "cap-add-network", "cap-add", "sysctl-flag", "proc-sys-net", "network-command"} {
		if !hasRule(out, rule) {
			t.Fatalf("%s missing:\n%s", rule, out)
		}
	}
	if len(ruleLines(out, "proc-sys-net")) != 1 {
		t.Fatalf("proc-sys-net = %q, want the write only", ruleLines(out, "proc-sys-net"))
	}
	if len(ruleLines(out, "root-user-flag")) < 3 {
		t.Fatalf("root-user-flag = %q, want the -u/--user forms", ruleLines(out, "root-user-flag"))
	}

	t.Run("ip-abbreviations", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/abbr_test.go", goFixture("\t_ = exec.Command(\"ip\", \"r\", \"add\", \"default\")\n\t_ = exec.Command(\"ip\", \"a\", \"add\", \"10.0.0.1/24\")\n\t_ = exec.Command(\"ip\", \"l\", \"set\", \"eth0\", \"down\")\n\t_ = exec.Command(\"ip\", \"-n\", \"ns\", \"route\", \"add\", \"default\")\n\t_ = exec.Command(\"ss\", \"--kill\")"))
		out, _ := f.report()
		if len(ruleLines(out, "ip-network-change")) != 4 {
			t.Fatalf("ip abbreviations = %q, want 4", ruleLines(out, "ip-network-change"))
		}
		if !hasRule(out, "ss-kill") {
			t.Fatalf("ss --kill missing:\n%s", out)
		}
	})

	t.Run("go-syscalls", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/sys_test.go", goFixture("\t_ = syscall.Seteuid(0)\n\t_ = syscall.Setresuid(0, 0, 0)\n\t_ = syscall.Setns(0, 0)"))
		out, _ := f.report()
		if len(ruleLines(out, "root-syscall")) != 3 {
			t.Fatalf("root-syscall = %q, want 3", ruleLines(out, "root-syscall"))
		}
	})

	t.Run("compose", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/compose/x.yaml", `services:
  a:
    user: "0:0"
  b:
    user: root:root
  c:
    privileged: True
  d:
    cap_add: ALL
  e:
    cap_add: [CAP_NET_ADMIN]
  f:
    cap_add: [cap_net_admin]
  g:
    cap_add: [SYS_ADMIN]
  h:
    user: "0"
`)
		out, _ := f.report()
		if len(ruleLines(out, "compose-user-root")) != 3 {
			t.Fatalf("compose-user-root = %q, want 3", ruleLines(out, "compose-user-root"))
		}
		if len(ruleLines(out, "compose-privileged")) != 1 {
			t.Fatalf("compose-privileged = %q, want 1", ruleLines(out, "compose-privileged"))
		}
		if len(ruleLines(out, "compose-cap-add-network")) != 3 {
			t.Fatalf("compose-cap-add-network = %q, want 3", ruleLines(out, "compose-cap-add-network"))
		}
		if len(ruleLines(out, "compose-cap-add")) != 1 {
			t.Fatalf("compose-cap-add = %q, want 1", ruleLines(out, "compose-cap-add"))
		}
	})

	t.Run("dockerfile-user-zero", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/Dockerfile", "FROM scratch\nUSER 0\n")
		out, _ := f.report()
		if !hasRule(out, "dockerfile-user-root") {
			t.Fatalf("USER 0 missing:\n%s", out)
		}
	})
}

// TestActionFile checks an inline run in a composite action and a folded run
// block.
func TestActionFile(t *testing.T) {
	t.Run("inline", func(t *testing.T) {
		f := newFixture(t)
		f.write(".github/actions/a/action.yml", "name: a\nruns:\n  using: composite\n  steps:\n    - run: sudo true\n")
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("inline action run not scanned:\n%s", out)
		}
	})
	t.Run("folded", func(t *testing.T) {
		f := newFixture(t)
		f.write(".github/workflows/ci.yml", "name: t\non: push\njobs:\n  b:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: >\n          echo hi\n          sudo true\n")
		out, _ := f.report()
		if !strings.Contains(out, ".github/workflows/ci.yml:9: sudo:") {
			t.Fatalf("folded run line wrong:\n%s", out)
		}
	})
}

// TestMarkerEdges checks the marker reach rules: an illegal directory marker,
// a relative -prd, a tail marker, a standalone marker and directory reach.
func TestMarkerEdges(t *testing.T) {
	t.Run("root-dir-marker", func(t *testing.T) {
		f := newFixture(t)
		f.write(".rootreq", testReq+" "+testReason+"\n")
		if _, err := run(f.root, f.prd, true, &bytes.Buffer{}); err == nil {
			t.Fatal("a .rootreq at the root was accepted")
		}
	})
	t.Run("dir-marker-outside-test", func(t *testing.T) {
		f := newFixture(t)
		f.write("cmd/.rootreq", testReq+" "+testReason+"\n")
		if _, err := run(f.root, f.prd, true, &bytes.Buffer{}); err == nil {
			t.Fatal("a .rootreq outside test/ was accepted")
		}
	})
	t.Run("prd-relative-to-root", func(t *testing.T) {
		f := newFixture(t)
		f.write("docs/prd/features/prd.md", testPRD)
		f.write("test/e2e/case/root_test.go", goFixture("//rootreq:allow "+testReq+" "+testReason+"\n\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"n\", \"true\")"))
		var buf bytes.Buffer
		if _, err := run(f.root, "docs/prd/features", true, &buf); err != nil {
			t.Fatalf("run: %v", err)
		}
		if hasRule(buf.String(), "marker-unknown-req") || hasRule(buf.String(), "root-user-flag") {
			t.Fatalf("relative -prd did not resolve:\n%s", buf.String())
		}
	})
	t.Run("tail-marker-covers-own-line", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/root_test.go", goFixture("\tx := 1 //rootreq:allow "+testReq+" "+testReason+"\n\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"n\", \"true\")"))
		out, _ := f.report()
		if !hasRule(out, "root-user-flag") {
			t.Fatalf("a tail marker exempted the next line:\n%s", out)
		}
	})
	t.Run("standalone-marker-covers-next-line", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/root_test.go", goFixture("//rootreq:allow "+testReq+" "+testReason+"\n\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"n\", \"true\")"))
		out, _ := f.report()
		if hasRule(out, "root-user-flag") {
			t.Fatalf("a standalone marker did not exempt the next line:\n%s", out)
		}
	})
	t.Run("dir-marker-subdir-not-sibling", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/system/.rootreq", testReq+" "+testReason+"\n")
		f.write("go.mod", "module github.com/wangzw/peers\n")
		f.write("test/e2e/system/a_test.go", goFixture("\t_ = \"REQ-test-001\"\n\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"n\", \"true\")"))
		f.write("test/e2e/systemx/b_test.go", goFixture("\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"n\", \"true\")"))
		out, _ := f.report()
		lines := ruleLines(out, "root-user-flag")
		if len(lines) != 1 || !strings.Contains(lines[0], "systemx/b_test.go") {
			t.Fatalf("directory reach = %q, want only the sibling:\n%s", lines, out)
		}
	})
}

// TestMixedMarkerIDs checks that one bad id invalidates the whole marker.
func TestMixedMarkerIDs(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/root_test.go", goFixture("//rootreq:allow "+testReq+" REQ-nope-999 because\n\t_ = exec.Command(\"sudo\", \"true\")"))
	out, _ := f.report()
	if !hasRule(out, "marker-unknown-req") {
		t.Fatalf("unknown id in a mixed marker not reported:\n%s", out)
	}
	if !hasRule(out, "sudo") {
		t.Fatalf("an invalid marker exempted the finding:\n%s", out)
	}
}

// TestSkipPath checks root-relative skips: only the top-level docs is skipped.
func TestSkipPath(t *testing.T) {
	skipped := []string{"docs", "docs/x", "third_party/x", "scripts/check-test-privilege", "scripts/check-test-privilege/x", ".workflow/scratch", ".tmp", ".tmp/tmp.123/TestSomething/001"}
	for _, rel := range skipped {
		if !skipPath(rel) {
			t.Errorf("skipPath(%q) = false, want true", rel)
		}
	}
	kept := []string{"test/docs/x", "internal/docs/x", "scripts/check-test-privilege-other", "internal/.tmp/x"}
	for _, rel := range kept {
		if skipPath(rel) {
			t.Errorf("skipPath(%q) = true, want false", rel)
		}
	}
}

// TestTmpDirectoryIsSkipped checks the planted-file side of the skip: a test
// the scan would otherwise report under .tmp produces no finding.
func TestTmpDirectoryIsSkipped(t *testing.T) {
	f := newFixture(t)
	f.write(".tmp/tmp.123/TestSomething/001/root_test.go", goFixture("\t_ = exec.Command(\"sudo\", \"true\")"))
	out, _ := f.report()
	if hasRule(out, "sudo") {
		t.Fatalf("a command under .tmp was reported:\n%s", out)
	}
}

// TestCallForms checks the command call forms and the root guard's sudo branch.
func TestCallForms(t *testing.T) {
	t.Run("exec-forms", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/forms_test.go", goFixture(`	Exec(t, []string{"sudo", "-n", "true"}, nil)
	ExecTimeout(t, []string{"iptables", "-L"}, nil, time.Second)
	exec.CommandContext(ctx, "sudo", "true")
	c.RootOK(t, "hostA", "sudo", "true")
	NewSession("root")`))
		out, _ := f.report()
		if len(ruleLines(out, "sudo")) != 3 {
			t.Fatalf("sudo = %q, want 3", ruleLines(out, "sudo"))
		}
		if !hasRule(out, "network-command") {
			t.Fatalf("network-command missing:\n%s", out)
		}
		if !hasRule(out, "run-as-root") {
			t.Fatalf("run-as-root missing:\n%s", out)
		}
	})

	t.Run("credential-assignment", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/cred_test.go", goFixture("\tcmd.SysProcAttr.Credential = &syscall.Credential{}"))
		out, _ := f.report()
		if !hasRule(out, "credential") {
			t.Fatalf("credential assignment missing:\n%s", out)
		}
	})

	t.Run("guard-sudo-branch", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/guard_test.go", goFixture("\tif os.Geteuid() != 0 {\n\t\t_ = exec.Command(\"sudo\", os.Args[0])\n\t}"))
		out, _ := f.report()
		if !hasRule(out, "root-guard") {
			t.Fatalf("root-guard missing for a sudo re-run:\n%s", out)
		}
	})
}

// TestNestedCommandTable checks a [][]string command table, whose inner
// literals may omit the []string type. Each row is one command.
func TestNestedCommandTable(t *testing.T) {
	t.Run("compose-rows", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/harness/x_test.go", `package harness

import "testing"

func f(t *testing.T, c *Cluster) {
	for _, command := range [][]string{
		{"ip", "addr"},
		{"ip", "route"},
		{"iptables-save"},
	} {
		_, _ = c.RootOK(t, "node", command...)
	}
}
`)
		out, _ := f.report()
		lines := ruleLines(out, "network-command")
		if len(lines) != 1 || !strings.Contains(lines[0], "iptables-save") {
			t.Fatalf("network-command = %q, want only iptables-save:\n%s", lines, out)
		}
	})
	t.Run("two-rows", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/x_test.go", `package e2e

func f() {
	rows := [][]string{{"iptables", "-L"}, {"tcpdump", "-i", "any"}}
	_ = rows
}
`)
		out, _ := f.report()
		if len(ruleLines(out, "network-command")) != 2 {
			t.Fatalf("network-command = %q, want two rows:\n%s", ruleLines(out, "network-command"), out)
		}
	})
}

// TestDoubleQuoteSubstitution checks a command substitution inside double
// quotes, with nested quotes, in a shell and in a Go sh -c argument.
func TestDoubleQuoteSubstitution(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/subst.sh", `have="$(sudo dscl . -read "/Users/$name" UniqueID 2>/dev/null | awk '{print $2}')" || true
x="$(iptables -S)"
v="`+"`"+`tcpdump -c 1`+"`"+`"
`)
	out, _ := f.report()
	lines := ruleLines(out, "sudo")
	if len(lines) != 1 || !strings.Contains(lines[0], "case/subst.sh:1:") {
		t.Fatalf("sudo = %q, want the substitution on line 1:\n%s", lines, out)
	}
	if len(ruleLines(out, "network-command")) != 2 {
		t.Fatalf("network-command = %q, want iptables and tcpdump:\n%s", ruleLines(out, "network-command"), out)
	}

	t.Run("go-sh-c", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/subst_test.go", goFixture(`	_ = exec.Command("sh", "-c", "have=\"$(sudo dscl . -read /Users/x UniqueID)\"")
	_ = exec.Command("sh", "-c", "x=\"$(iptables -S)\"")`))
		out, _ := f.report()
		lines := ruleLines(out, "sudo")
		if len(lines) != 1 || strings.Contains(lines[0], ":0:") {
			t.Fatalf("sudo = %q, want one finding on a real line:\n%s", lines, out)
		}
		if !hasRule(out, "network-command") {
			t.Fatalf("iptables substitution missing:\n%s", out)
		}
	})
}

// TestCommandProgramForms checks a program name followed by a variadic
// argument, a program alone and an arbitrary runner with a variadic sudo.
func TestCommandProgramForms(t *testing.T) {
	cases := []struct {
		name string
		body string
		rule string
	}{
		{"variadic-network", `_ = exec.Command("iptables", args...)`, "network-command"},
		{"alone-network", `_ = exec.Command("tcpdump")`, "network-command"},
		{"path-sudo", `_ = exec.Command("/usr/bin/sudo", "true")`, "sudo"},
		{"path-iptables", `_ = exec.Command("/usr/sbin/iptables", "-L")`, "network-command"},
		{"variadic-sudo", `_ = exec.Command("sudo", args...)`, "sudo"},
		{"run-variadic-sudo", `dsutil.Run(t, "sudo", args...)`, "sudo"},
		{"runner-variadic-sudo", `runWithEnv(t, account, nil, "sudo", argv...)`, "sudo"},
		{"install-variadic-sudo", `runInstallScriptAs(t, account, env(), archive, "sudo", args...)`, "sudo"},
		{"network-split", `_ = exec.Command("docker", "run", "--network", "host", "img")`, "network-mode-host"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/forms_test.go", goFixture("\t"+tc.body))
			out, _ := f.report()
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing:\n%s", tc.rule, out)
			}
		})
	}
}

// TestProgramPath checks that a program's directory path is dropped before it
// is compared.
func TestProgramPath(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/path.sh", `/usr/sbin/iptables -L
/usr/bin/sudo true
/sbin/tc qdisc add dev eth0 root
`)
	out, _ := f.report()
	if len(ruleLines(out, "network-command")) != 2 {
		t.Fatalf("network-command = %q, want iptables and tc:\n%s", ruleLines(out, "network-command"), out)
	}
	if !hasRule(out, "sudo") {
		t.Fatalf("sudo missing for /usr/bin/sudo:\n%s", out)
	}
}

// TestTextLongNamesAnyPosition checks a long network program at any word
// position, with variables, a retry prefix and xargs.
func TestTextLongNamesAnyPosition(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/long.sh", `$SUDO iptables -F
${SUDO} tcpdump -i any
retry 3 iptables -A INPUT -j DROP
xargs tc qdisc add dev eth0 root
`)
	out, _ := f.report()
	if len(ruleLines(out, "network-command")) != 4 {
		t.Fatalf("network-command = %q, want four:\n%s", ruleLines(out, "network-command"), out)
	}
}

// TestIPObjects checks the mutating subcommands of every ip object, full and
// abbreviated, and keeps the read-only ones clean.
func TestIPObjects(t *testing.T) {
	mutating := [][]string{
		{"ip", "ro", "add", "default"},
		{"ip", "route", "add", "default"},
		{"ip", "address", "add", "10.0.0.1/24"},
		{"ip", "link", "set", "eth0", "down"},
		{"ip", "rule", "add", "priority", "100"},
		{"ip", "neighbour", "add", "10.0.0.1", "lladdr", "00:11:22:33:44:55"},
		{"ip", "neighbor", "add", "10.0.0.1", "lladdr", "00:11:22:33:44:55"},
		{"ip", "nei", "add", "10.0.0.1", "lladdr", "00:11:22:33:44:55"},
		{"ip", "netns", "add", "ns1"},
		{"ip", "tuntap", "add", "tun0", "mode", "tap"},
		{"ip", "tunnel", "add", "tun0", "mode", "gre"},
		{"ip", "maddress", "add", "33:33:00:00:00:01", "dev", "eth0"},
		{"ip", "mroute", "add", "10.0.0.0/8", "dev", "eth0"},
		{"ip", "nexthop", "add", "id", "1", "via", "10.0.0.1"},
		{"ip", "xfrm", "state", "add", "src", "10.0.0.1"},
		{"ip", "vrf", "add", "vrf1"},
	}
	for _, args := range mutating {
		t.Run(strings.Join(args, "-"), func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/ip_test.go", goFixture("\t_ = exec.Command("+quoteArgs(args)+")"))
			out, _ := f.report()
			if !hasRule(out, "ip-network-change") {
				t.Fatalf("ip-network-change missing for %v:\n%s", args, out)
			}
		})
	}

	t.Run("read-only", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/ip_test.go", goFixture(`	_ = exec.Command("ip", "route", "show")
	_ = exec.Command("ip", "address", "show")
	_ = exec.Command("ip", "neigh", "show")
	_ = exec.Command("ip", "netns", "list")
	_ = exec.Command("ip", "netns", "exec", "ns1", "true")
	_ = exec.Command("ip", "r", "s")
	_ = exec.Command("ip", "route", "sh")
	_ = exec.Command("ip", "ro", "lst")
	_ = exec.Command("ip", "monitor", "route")`))
		out, _ := f.report()
		if hasRule(out, "ip-network-change") {
			t.Fatalf("a read-only ip command was reported:\n%s", out)
		}
	})
}

// quoteArgs renders a string list as Go string literals.
func quoteArgs(args []string) string {
	var parts []string
	for _, a := range args {
		parts = append(parts, `"`+a+`"`)
	}
	return strings.Join(parts, ", ")
}

// TestDockerfileForms checks an environment assignment before the package
// manager, a versioned package, USER with a group and a *.Dockerfile.
func TestDockerfileForms(t *testing.T) {
	t.Run("env-assignment", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/Dockerfile", "FROM debian\nRUN DEBIAN_FRONTEND=noninteractive apt-get install -y tcpdump\n")
		out, _ := f.report()
		if !hasRule(out, "dockerfile-network-package") {
			t.Fatalf("dockerfile-network-package missing:\n%s", out)
		}
		if hasRule(out, "network-command") {
			t.Fatalf("an install line also produced a network-command:\n%s", out)
		}
	})
	t.Run("versioned-package", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/Dockerfile", "FROM debian\nRUN apt-get install -y iptables=1.8.9-2\n")
		out, _ := f.report()
		if !hasRule(out, "dockerfile-network-package") {
			t.Fatalf("dockerfile-network-package missing:\n%s", out)
		}
	})
	for _, user := range []string{"root:root", "0:0"} {
		t.Run("user-"+user, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/Dockerfile", "FROM debian\nUSER "+user+"\n")
			out, _ := f.report()
			if len(ruleLines(out, "dockerfile-user-root")) != 1 {
				t.Fatalf("dockerfile-user-root = %q, want 1:\n%s", ruleLines(out, "dockerfile-user-root"), out)
			}
		})
	}
	t.Run("dockerfile-suffix", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/realsession/hosta.Dockerfile", "FROM debian\nRUN apt-get install -y tcpdump\n")
		out, _ := f.report()
		if !hasRule(out, "dockerfile-network-package") {
			t.Fatalf("a *.Dockerfile was not scanned:\n%s", out)
		}
	})
}

// TestComposeScopeAndCommands checks that a test YAML with services is compose
// even outside compose/, and that command, entrypoint and healthcheck.test are
// commands.
func TestComposeScopeAndCommands(t *testing.T) {
	t.Run("services-outside-compose-dir", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/other.yaml", "services:\n  a:\n    cap_add: [NET_ADMIN]\n")
		out, _ := f.report()
		if !hasRule(out, "compose-cap-add-network") {
			t.Fatalf("a test YAML with services was not treated as compose:\n%s", out)
		}
	})
	t.Run("command", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/compose/x.yaml", "services:\n  a:\n    image: x\n    command: [\"sh\", \"-c\", \"iptables -L\"]\n")
		out, _ := f.report()
		if !hasRule(out, "network-command") {
			t.Fatalf("compose command not scanned:\n%s", out)
		}
	})
	t.Run("entrypoint", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/compose/x.yaml", "services:\n  a:\n    image: x\n    entrypoint: tcpdump -i any\n")
		out, _ := f.report()
		if !hasRule(out, "network-command") {
			t.Fatalf("compose entrypoint not scanned:\n%s", out)
		}
	})
	t.Run("healthcheck", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/compose/x.yaml", "services:\n  a:\n    image: x\n    healthcheck:\n      test: [\"CMD-SHELL\", \"iptables -L\"]\n")
		out, _ := f.report()
		if !hasRule(out, "network-command") {
			t.Fatalf("compose healthcheck.test not scanned:\n%s", out)
		}
	})
	t.Run("non-compose-yaml-run", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/data/steps.yaml", "run: sudo true\n")
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("a test YAML was not scanned at all:\n%s", out)
		}
	})
	t.Run("test-makefile-all-targets", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/Makefile", "check:\n\tsudo true\n")
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("a Makefile under test/ did not scan its targets:\n%s", out)
		}
	})
}

// TestWorkflowOptionsAndShell checks container and service options and the
// shell values.
func TestWorkflowOptionsAndShell(t *testing.T) {
	cases := []struct {
		name string
		body string
		rule string
	}{
		{"container-cap-add", "container:\n      image: x\n      options: --cap-add NET_ADMIN --privileged\n", "cap-add-network"},
		{"container-privileged", "container:\n      image: x\n      options: --privileged\n", "privileged-flag"},
		{"service-sysctl", "services:\n      redis:\n        image: r\n        options: --sysctl net.ipv4.ip_forward=1\n", "sysctl-flag"},
		{"step-shell", "steps:\n      - run: echo hi\n        shell: sudo bash {0}\n", "sudo"},
		{"defaults-shell", "defaults:\n  run:\n    shell: sudo -E bash -e {0}\n", "sudo"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			body := "name: t\non: push\n"
			if tc.name == "defaults-shell" {
				body += tc.body + "jobs:\n  a:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: echo hi\n"
			} else {
				body += "jobs:\n  a:\n    runs-on: ubuntu-24.04\n    " + tc.body
			}
			f.write(".github/workflows/ci.yml", body)
			out, _ := f.report()
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing:\n%s", tc.rule, out)
			}
		})
	}
}

// TestCredentialForms checks a Credential literal anywhere and through a local
// variable.
func TestCredentialForms(t *testing.T) {
	t.Run("local-variable", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/cred_test.go", goFixture(`	cred := &syscall.Credential{Uid: 0}
	attr.Credential = cred`))
		out, _ := f.report()
		if !hasRule(out, "credential") {
			t.Fatalf("credential missing:\n%s", out)
		}
	})
	t.Run("literal", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/cred_test.go", goFixture("\t_ = &syscall.Credential{Uid: 0}"))
		out, _ := f.report()
		if !hasRule(out, "credential") {
			t.Fatalf("credential literal missing:\n%s", out)
		}
	})
	t.Run("field-assignment", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/cred_test.go", goFixture("\tattr.Credential = &unix.Credential{}"))
		out, _ := f.report()
		if !hasRule(out, "credential") {
			t.Fatalf("Credential field assignment missing:\n%s", out)
		}
	})
}

// TestNetworkFalsePositives checks a Sprintf message, a data argument named
// route, a package list without a program at its first word, a string function
// argument and sudo as data.
func TestNetworkFalsePositives(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/harness/fp_test.go", `package harness

import (
	"fmt"
	"os/exec"
)

func f(t *testing.T, dir string, pid int, node string) {
	_ = fmt.Sprintf("tcpdump %d on %s to stop", pid, node)
	writeNetDirFile(t, dir, "route", "eth0 00000000\n")
	for _, args := range [][]string{{"route", "show"}, {"-6", "route", "show"}} {
		_, _ = exec.Command("ip", args...).CombinedOutput()
	}
	_ = strings.Contains(err.Error(), "ifconfig")
	_ = strings.Contains(joined, "iptables-save")
	_ = filepath.Join(dir, "iptables")
	_ = requireContains(t, out, "sudo")
	_ = append(steps, "sudo")
}

var packages = []string{"ca-certificates", "tcpdump"}
var tools = []string{"iptables", "ip6tables", "nftables", "tcpdump"}
`)
	out, _ := f.report()
	lines := ruleLines(out, "network-command")
	if len(lines) != 1 || !strings.Contains(lines[0], "iptables") {
		t.Fatalf("network-command = %q, want only the iptables table header:\n%s", lines, out)
	}
}

// TestNetworkTrueHitsKeep checks the real forms: a RootOK with an appended
// table, a Root program and a Sprintf script that reaches sh -c.
func TestNetworkTrueHitsKeep(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/harness/tp_test.go", `package harness

import "fmt"

func f(t *testing.T, c *Cluster, node string, spec []string) {
	c.RootOK(t, node, append([]string{"iptables", "-D", "chain"}, spec...)...)
	c.Root(t, node, "iptables", "-nvx", "-L", "chain")
	script := fmt.Sprintf("rm -f %s; nohup tcpdump -i any -w %s &", "/tmp/a", "/tmp/b")
	c.Root(t, node, "sh", "-c", script)
}

func g(t *testing.T, bin string) {
	run(t, "sudo", "-n", bin, "service", "install")
}
`)
	out, _ := f.report()
	if len(ruleLines(out, "network-command")) < 3 {
		t.Fatalf("network-command = %q, want the real forms:\n%s", ruleLines(out, "network-command"), out)
	}
	if !hasRule(out, "sudo") {
		t.Fatalf("sudo missing for run(t, \"sudo\", ...):\n%s", out)
	}
}

// TestClassNMarkerForms checks that no marker form exempts a class N rule
// added after the first rule set.
func TestClassNMarkerForms(t *testing.T) {
	cases := []struct {
		name   string
		rel    string
		goFile bool
		body   string
		rule   string
	}{
		{"sysctl-flag", "test/e2e/case/n_test.go", true, "@@MARKER@@\n\t_ = exec.Command(\"docker\", \"run\", \"--sysctl\", \"net.ipv4.ip_forward=1\", \"img\")", "sysctl-flag"},
		{"proc-sys-net", "test/e2e/case/n.sh", false, "@@MARKER@@\necho 1 > /proc/sys/net/ipv4/ip_forward\n", "proc-sys-net"},
		{"cap-add-network", "test/e2e/case/n_test.go", true, "@@MARKER@@\n\t_ = exec.Command(\"docker\", \"run\", \"--cap-add\", \"NET_ADMIN\", \"img\")", "cap-add-network"},
		{"network-mode-host", "test/e2e/case/n_test.go", true, "@@MARKER@@\n\t_ = exec.Command(\"docker\", \"run\", \"--network\", \"host\", \"img\")", "network-mode-host"},
	}
	for _, tc := range cases {
		for _, form := range markerForms {
			t.Run(tc.name+"/"+form, func(t *testing.T) {
				f := newFixture(t)
				content := tc.body
				if tc.goFile {
					content = goFixture(content)
				}
				content, dirMarker := withMarker(content, form, !tc.goFile)
				f.write(tc.rel, content)
				if dirMarker {
					writeDirMarker(f, tc.rel)
				}
				out, _ := f.report()
				if !hasRule(out, tc.rule) {
					t.Fatalf("%s missing with %s marker:\n%s", tc.rule, form, out)
				}
			})
		}
	}
}

// TestReportExitCode checks the status a run with findings has, with and
// without -report.
func TestReportExitCode(t *testing.T) {
	if got := exitCode(1, true); got != 0 {
		t.Fatalf("exitCode(1, report) = %d, want 0", got)
	}
	if got := exitCode(1, false); got != 1 {
		t.Fatalf("exitCode(1) = %d, want 1", got)
	}
	if got := exitCode(0, false); got != 0 {
		t.Fatalf("exitCode(0) = %d, want 0", got)
	}
}

// TestDirMarkerSubdirectory checks that a directory marker covers a nested
// subdirectory.
func TestDirMarkerSubdirectory(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/system/.rootreq", testReq+" "+testReason+"\n")
	f.write("test/e2e/system/sub/x_test.go", goFixture("\t_ = \"REQ-test-001\"\n\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"n\", \"true\")"))
	out, _ := f.report()
	if hasRule(out, "root-user-flag") {
		t.Fatalf("a directory marker did not cover its subdirectory:\n%s", out)
	}
}

// TestProcSysNetWrites checks the writes without a space and through tee -a,
// and keeps a read clean.
func TestProcSysNetWrites(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/proc.sh", `echo 1 >/proc/sys/net/ipv4/ip_forward
echo 1 | tee -a /proc/sys/net/ipv4/ip_forward
cat /proc/sys/net/ipv4/ip_forward
`)
	out, _ := f.report()
	if len(ruleLines(out, "proc-sys-net")) != 2 {
		t.Fatalf("proc-sys-net = %q, want the two writes:\n%s", ruleLines(out, "proc-sys-net"), out)
	}
}

// TestRootUserFlagAdjacency checks that -u pairs with 0 only next to it in the
// same call or composite literal.
func TestRootUserFlagAdjacency(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/u_test.go", goFixture(`	var a = []string{"-u"}
	_ = a
	var b = "0"
	_ = b`))
	out, _ := f.report()
	if hasRule(out, "root-user-flag") {
		t.Fatalf("unrelated -u and 0 were paired:\n%s", out)
	}

	f = newFixture(t)
	f.write("test/e2e/case/u_test.go", goFixture("\tvar a = []string{\"-u\", \"0\"}\n\t_ = a"))
	out, _ = f.report()
	if !hasRule(out, "root-user-flag") {
		t.Fatalf("an adjacent -u 0 was not paired:\n%s", out)
	}
}

// TestFileMarkerFirstBlock checks that a file marker counts only in the first
// comment block.
func TestFileMarkerFirstBlock(t *testing.T) {
	t.Run("first-block", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/first.sh", "# rootreq:file "+testReq+" "+testReason+"\ndocker exec -u root n true\n")
		out, _ := f.report()
		if hasRule(out, "root-user-flag") {
			t.Fatalf("a first-block file marker did not exempt:\n%s", out)
		}
	})
	t.Run("second-block-ignored", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/second.sh", "# a header\n\n# rootreq:file "+testReq+" "+testReason+"\ndocker exec -u root n true\n")
		out, _ := f.report()
		if !hasRule(out, "root-user-flag") {
			t.Fatalf("a second-block file marker exempted:\n%s", out)
		}
	})
	t.Run("go-second-group-ignored", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/second_test.go", "// a header\n\n//rootreq:file "+testReq+" "+testReason+"\n\npackage e2e\n\nimport \"os/exec\"\n\nfunc f() { _ = exec.Command(\"sudo\", \"true\") }\n")
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("a second Go comment group exempted:\n%s", out)
		}
	})
}

// TestIllegalDirMarkers checks that a .rootreq at test or test/e2e is refused.
func TestIllegalDirMarkers(t *testing.T) {
	for _, dir := range []string{"test", "test/e2e"} {
		t.Run(dir, func(t *testing.T) {
			f := newFixture(t)
			f.write(dir+"/.rootreq", testReq+" "+testReason+"\n")
			if _, err := run(f.root, f.prd, true, &bytes.Buffer{}); err == nil {
				t.Fatalf("a .rootreq at %s was accepted", dir)
			}
		})
	}
}

// TestRequirementHeadingStop checks that a requirement statement ends at any
// heading, so a root word under a later heading does not count.
func TestRequirementHeadingStop(t *testing.T) {
	f := newFixture(t)
	f.writeAbsolute(filepath.Join(f.prd, "prd-more.md"), `### REQ-test-003

Nothing privileged here.

## Details

the root
`)
	f.write("test/e2e/case/root_test.go", goFixture("//rootreq:allow REQ-test-003 because\n\t_ = exec.Command(\"sudo\", \"true\")"))
	out, _ := f.report()
	if !hasRule(out, "marker-req-not-root") || !hasRule(out, "sudo") {
		t.Fatalf("the statement did not stop at the heading:\n%s", out)
	}
}

// TestGeteuidForms checks the syscall and unix geteuid guards.
func TestGeteuidForms(t *testing.T) {
	for _, body := range []string{`	if syscall.Geteuid() != 0 {
		t.Skip("requires root")
	}`, `	if unix.Geteuid() != 0 {
		t.Skip("requires root")
	}`} {
		f := newFixture(t)
		f.write("test/e2e/case/guard_test.go", goFixture(body))
		out, _ := f.report()
		if !hasRule(out, "root-guard") {
			t.Fatalf("geteuid guard missing:\n%s\n%s", body, out)
		}
	}
}

// TestSudoFamily checks that su, runuser and doas count as sudo.
func TestSudoFamily(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/family.sh", "su -c true\nrunuser -u root -- true\ndoas true\n")
	out, _ := f.report()
	if len(ruleLines(out, "sudo")) != 3 {
		t.Fatalf("sudo = %q, want su, runuser and doas:\n%s", ruleLines(out, "sudo"), out)
	}
}

// TestShebangWithoutExtension checks an extensionless script under test/.
func TestShebangWithoutExtension(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/runme", "#!/bin/sh\nsudo true\n")
	out, _ := f.report()
	if !hasRule(out, "sudo") {
		t.Fatalf("an extensionless shebang script was not scanned:\n%s", out)
	}
}

// TestRunLineMarkerChecksBlock checks that a marker on a run: | line covers the
// whole block, including a command on its second line.
func TestRunLineMarkerChecksBlock(t *testing.T) {
	const marked = `name: t
on: push
jobs:
  a:
    runs-on: ubuntu-24.04
    steps:
      - name: system tests
        run: | # rootreq:allow REQ-test-001 reason
          echo hi
          docker exec -u root n true
`
	f := newFixture(t)
	f.write(".github/workflows/ci.yml", marked)
	out, _ := f.report()
	if hasRule(out, "root-user-flag") {
		t.Fatalf("the run-line marker did not cover the second block line:\n%s", out)
	}

	f = newFixture(t)
	f.write(".github/workflows/ci.yml", strings.Replace(marked, " # rootreq:allow REQ-test-001 reason", "", 1))
	out, _ = f.report()
	if !hasRule(out, "root-user-flag") {
		t.Fatalf("root-user-flag missing without the run-line marker:\n%s", out)
	}
}

// TestArbitraryCalleeNetworkPrograms checks a long network program in any
// callee, whatever its name and whether or not a variadic follows.
func TestArbitraryCalleeNetworkPrograms(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/callee_test.go", goFixture(`	runWithin(t, d, "tcpdump", "-i", "any")
	helper(t, "nft", "flush", "ruleset")
	helper(t, "conntrack", "-F")
	helper(t, "sysctl", "-w", "net.ipv4.ip_forward=1")
	run(t, "iptables", "-L")
	runOut(t, "/usr/sbin/iptables", "-L")`))
	out, _ := f.report()
	if len(ruleLines(out, "network-command")) != 6 {
		t.Fatalf("network-command = %q, want six arbitrary callees:\n%s", ruleLines(out, "network-command"), out)
	}
}

// TestIPPrefixResolution checks an ip object prefix resolved in iproute2
// table order, so l is link, m is maddress, n is neighbor, net is netns and t
// is tunnel.
func TestIPPrefixResolution(t *testing.T) {
	args := [][]string{
		{"ip", "n", "add", "10.0.0.1", "lladdr", "00:11:22:33:44:55"},
		{"ip", "n", "flush", "dev", "eth0"},
		{"ip", "ne", "add", "10.0.0.1", "lladdr", "00:11:22:33:44:55"},
		{"ip", "tun", "add", "tun0", "mode", "gre"},
		{"ip", "m", "add", "33:33:00:00:00:01", "dev", "eth0"},
		{"ip", "mr", "add", "10.0.0.0/8", "dev", "eth0"},
		{"ip", "nex", "add", "id", "1", "via", "10.0.0.1"},
		{"ip", "x", "state", "add", "src", "10.0.0.1"},
		{"ip", "mptcp", "endpoint", "add", "10.0.0.1"},
		{"ip", "ioam", "namespace", "add", "ioam0"},
		{"ip", "ntbl", "add", "table1"},
		{"ip", "tunl", "add", "tun0"},
		{"ip", "stats", "flush"},
		{"ip", "tcp_metrics", "flush"},
		{"ip", "l", "set", "eth0", "down"},
		{"ip", "net", "add", "ns1"},
	}
	for _, a := range args {
		t.Run(strings.Join(a, "-"), func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/ip_test.go", goFixture("\t_ = exec.Command("+quoteArgs(a)+")"))
			out, _ := f.report()
			if !hasRule(out, "ip-network-change") {
				t.Fatalf("ip-network-change missing for %v:\n%s", a, out)
			}
		})
	}
}

// TestCallbackCallsIgnored checks that a call passing a function literal, such
// as t.Run("route", func(...)), names a callback and not a command.
// TestCallbackCallsIgnored checks that a subtest registration, exactly a name
// and a function literal, names a callback and not a command.
func TestCallbackCallsIgnored(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/callback_test.go", goFixture(`	t.Run("route", func(t *testing.T) {})
	t.Run("sysctl", func(t *testing.T) {})
	b.Run("iptables", func(b *testing.B) {})`))
	out, _ := f.report()
	if hasRule(out, "network-command") {
		t.Fatalf("a callback name was treated as a command:\n%s", out)
	}
}

// TestFuncLitDoesNotHideCommand checks that a function literal among other
// arguments does not stop the command words from being checked.
func TestFuncLitDoesNotHideCommand(t *testing.T) {
	cases := []struct {
		name string
		body string
		rule string
	}{
		{"sh-script-after-funclit", `helper(t, func() {}, "sh", "-c", "iptables -F")`, "network-command"},
		{"sudo-after-funclit", `helper(t, func() {}, "sudo", "true")`, "sudo"},
		{"ip-before-funclit", `helper(t, "ip", "link", "set", "eth0", "down", func() {})`, "ip-network-change"},
		{"iptables-before-funclit", `helper(t, "iptables", "-F", func() {})`, "network-command"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/funclit_test.go", goFixture("\t"+tc.body))
			out, _ := f.report()
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing beside a function literal:\n%s", tc.rule, out)
			}
		})
	}
}

// TestTCAndRoutePosition checks tc as a long name in any call and route only
// in execution position with a mutating verb.
func TestTCAndRoutePosition(t *testing.T) {
	tc := []struct {
		name string
		body string
	}{
		{"helper", `helper(t, "tc", "qdisc", "add", "dev", "eth0", "root", "netem")`},
		{"docker-exec", `_ = exec.Command("docker", "exec", ctr, "tc", "qdisc", "add")`},
		{"netns-exec", `_ = exec.Command("ip", "netns", "exec", ns, "tc", "qdisc", "add")`},
		{"timeout", `_ = exec.Command("timeout", dur, "tc", "qdisc", "add")`},
		{"run", `Run(t, "node-a", "tc", "qdisc", "add")`},
		{"run-command-as", `runCommandAs(t, "root", "tc", "qdisc", "add")`},
	}
	for _, c := range tc {
		t.Run("tc/"+c.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/tc_test.go", goFixture("\t"+c.body))
			out, _ := f.report()
			if !hasRule(out, "network-command") {
				t.Fatalf("tc missing in %s:\n%s", c.name, out)
			}
		})
	}

	t.Run("tc-variable-arg", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/tc_test.go", goFixture(`	helper(t, "tc", cmd)`))
		out, _ := f.report()
		if !hasRule(out, "network-command") {
			t.Fatalf("tc with a variable argument missing:\n%s", out)
		}
	})

	t.Run("tc-table", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/tc_test.go", goFixture(`	_ = []string{"tc", "qdisc", "add"}
	_ = [][]string{{"tc", "qdisc", "add"}}`))
		out, _ := f.report()
		if len(ruleLines(out, "network-command")) != 2 {
			t.Fatalf("tc table = %q, want both literals:\n%s", ruleLines(out, "network-command"), out)
		}
	})

	t.Run("route-shell-mutates", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/route.sh", "docker exec ctr route add default gw 10.0.0.1\n")
		out, _ := f.report()
		if !hasRule(out, "network-command") {
			t.Fatalf("route add after docker exec missing:\n%s", out)
		}
	})

	t.Run("route-go-mutates", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/route_test.go", goFixture(`	_ = exec.Command("route", "add", "default")`))
		out, _ := f.report()
		if !hasRule(out, "network-command") {
			t.Fatalf("route add missing:\n%s", out)
		}
	})

	t.Run("route-table-mutates", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/route_test.go", goFixture(`	_ = []string{"route", "add", "default"}`))
		out, _ := f.report()
		if !hasRule(out, "network-command") {
			t.Fatalf("route add table missing:\n%s", out)
		}
	})

	t.Run("route-after-variable-container", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/route_test.go", goFixture(`	_ = exec.Command("docker", "exec", node, "route", "del", "default")`))
		out, _ := f.report()
		if !hasRule(out, "network-command") {
			t.Fatalf("route after a docker exec container variable missing:\n%s", out)
		}
	})

	t.Run("route-after-variable-netns", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/route_test.go", goFixture(`	_ = exec.Command("ip", "netns", "exec", node, "route", "add", "default")`))
		out, _ := f.report()
		if !hasRule(out, "network-command") {
			t.Fatalf("route after an ip netns exec name variable missing:\n%s", out)
		}
	})

	clean := []struct {
		name    string
		rel     string
		content string
	}{
		{"route-show", "test/e2e/case/route_test.go", goFixture(`	_ = exec.Command("route", "show")`)},
		{"route-flag", "test/e2e/case/route.sh", "route -n\n"},
		{"route-bare", "test/e2e/case/route.sh", "route\n"},
		{"route-table", "test/e2e/case/route_test.go", goFixture(`	_ = []string{"route", "show"}
	_ = [][]string{{"route", "show"}}`)},
		{"echo-tc", "test/e2e/case/echo.sh", "echo tc qdisc add\n"},
		{"foo-ip-route", "test/e2e/case/foo.sh", "foo ip route add default\n"},
	}
	for _, c := range clean {
		t.Run("clean/"+c.name, func(t *testing.T) {
			f := newFixture(t)
			f.write(c.rel, c.content)
			out, _ := f.report()
			if hasRule(out, "network-command") {
				t.Fatalf("read-only or data form reported in %s:\n%s", c.name, out)
			}
		})
	}
}

// TestJoinedProgramPath checks an exec program built with path.Join or
// filepath.Join: the last literal is the program word.
func TestJoinedProgramPath(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/join_test.go", goFixture(`	_ = exec.Command(filepath.Join(sbin, "iptables"), "-F")
	_ = exec.Command(filepath.Join("/usr/sbin", "tcpdump"), "-i", "any")
	_ = exec.Command(filepath.Join("/usr/bin", "sudo"), "true")`))
	out, _ := f.report()
	if len(ruleLines(out, "network-command")) != 2 {
		t.Fatalf("network-command = %q, want the joined iptables and tcpdump:\n%s", ruleLines(out, "network-command"), out)
	}
	if !hasRule(out, "sudo") {
		t.Fatalf("joined sudo missing:\n%s", out)
	}

	t.Run("joined-data", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/join_test.go", goFixture(`	_ = filepath.Join(dir, "iptables")
	_ = helper(t, filepath.Join(dir, "iptables"))
	_ = append(steps, filepath.Join(dir, "sudo"))`))
		out, _ := f.report()
		if hasRule(out, "network-command") || hasRule(out, "sudo") {
			t.Fatalf("a joined path as data was reported:\n%s", out)
		}
	})
}

// TestMatchModuleNotProgram checks that an iptables -m module name, such as
// conntrack, is not counted as a second program.
func TestMatchModuleNotProgram(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/match_test.go", goFixture(`	c.Root(t, "router", "iptables", "-A", "FORWARD", "-m", "conntrack", "--ctstate", "ESTABLISHED", "-j", "ACCEPT")`))
	out, _ := f.report()
	lines := ruleLines(out, "network-command")
	if len(lines) != 1 || !strings.Contains(lines[0], "iptables") {
		t.Fatalf("network-command = %q, want only iptables:\n%s", lines, out)
	}
}

// TestSoleProgramArgument checks a program name that is the last argument of a
// call. Only an exec call counts it; an arbitrary callee needs a following
// argument.
func TestSoleProgramArgument(t *testing.T) {
	hit := []struct {
		name string
		body string
		rule string
	}{
		{"command-tcpdump", `_ = exec.Command("tcpdump")`, "network-command"},
		{"command-context-tcpdump", `_ = exec.CommandContext(ctx, "tcpdump")`, "network-command"},
		{"command-sudo", `_ = exec.Command("sudo")`, "sudo"},
		{"command-path-iptables", `_ = exec.Command("/usr/sbin/iptables")`, "network-command"},
	}
	for _, tc := range hit {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/sole_test.go", goFixture("\t"+tc.body))
			out, _ := f.report()
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing for an exec last argument:\n%s", tc.rule, out)
			}
		})
	}

	clean := []struct {
		name string
		body string
		rule string
	}{
		{"helper-tcpdump", `helper(t, "tcpdump")`, "network-command"},
		{"helper-sysctl", `helper(t, "sysctl")`, "network-command"},
		{"require-contains-iptables", `requireContains(t, out, "iptables")`, "network-command"},
		{"filepath-join-iptables", `_ = filepath.Join(dir, "iptables")`, "network-command"},
		{"append-sudo", `_ = append(steps, "sudo")`, "sudo"},
	}
	for _, tc := range clean {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/sole_test.go", goFixture("\t"+tc.body))
			out, _ := f.report()
			if hasRule(out, tc.rule) {
				t.Fatalf("%s reported for a last argument outside an exec call:\n%s", tc.rule, out)
			}
		})
	}
}

// TestSudoFamilyBanned checks that every sudo-family program is a finding in a
// shell script and a Go exec call, and that no marker form exempts it.
func TestSudoFamilyBanned(t *testing.T) {
	cases := []struct{ name, sh, goBody string }{
		{"sudo", "sudo true", `exec.Command("sudo", "true")`},
		{"su", "su -c true", `exec.Command("su", "-c", "true")`},
		{"doas", "doas true", `exec.Command("doas", "true")`},
		{"runuser", "runuser peer -c true", `exec.Command("runuser", "peer", "-c", "true")`},
		{"pkexec", "pkexec true", `exec.Command("pkexec", "true")`},
		{"setpriv", "setpriv --reuid 0 true", `exec.Command("setpriv", "--reuid", "0", "true")`},
		{"gosu", "gosu root true", `exec.Command("gosu", "root", "true")`},
		{"su-exec", "su-exec root true", `exec.Command("su-exec", "root", "true")`},
		{"nsenter", "nsenter -t 1 true", `exec.Command("nsenter", "-t", "1", "true")`},
	}
	for _, tc := range cases {
		for _, form := range markerForms {
			t.Run(tc.name+"/go/"+form, func(t *testing.T) {
				f := newFixture(t)
				rel := "test/e2e/case/family_test.go"
				content, dirMarker := withMarker(goFixture("@@MARKER@@\n\t_ = "+tc.goBody), form, false)
				f.write(rel, content)
				if dirMarker {
					writeDirMarker(f, rel)
				}
				out, _ := f.report()
				if !hasRule(out, "sudo") {
					t.Fatalf("sudo missing for %s with %s marker:\n%s", tc.name, form, out)
				}
				if form != "none" && !hasRule(out, "marker-unused") {
					t.Fatalf("a %s marker covering only %s was not reported unused:\n%s", form, tc.name, out)
				}
			})
			t.Run(tc.name+"/sh/"+form, func(t *testing.T) {
				f := newFixture(t)
				rel := "test/e2e/case/family.sh"
				content, dirMarker := withMarker("@@MARKER@@\n"+tc.sh+"\n", form, true)
				f.write(rel, content)
				if dirMarker {
					writeDirMarker(f, rel)
				}
				out, _ := f.report()
				if !hasRule(out, "sudo") {
					t.Fatalf("sudo missing for %s with %s marker:\n%s", tc.name, form, out)
				}
				if form != "none" && !hasRule(out, "marker-unused") {
					t.Fatalf("a %s marker covering only %s was not reported unused:\n%s", form, tc.name, out)
				}
			})
		}
	}
}

// TestSudoFamilySkipsToNextProgram checks that the program after each newly
// recognised sudo-family program is still classified. Each shell row uses a
// program that counts only in execution position, so it fails unless the prefix
// is skipped.
func TestSudoFamilySkipsToNextProgram(t *testing.T) {
	cases := []struct{ name, sh, goBody, rule string }{
		{"pkexec", "pkexec --user root tc qdisc add dev eth0 root netem", `exec.Command("pkexec", "--user", "root", "route", "add", "default", "gw", "1.2.3.4")`, "network-command"},
		{"nsenter", "nsenter -t 1 tc qdisc add dev eth0 root netem", `exec.Command("nsenter", "-t", "1", "route", "add", "default", "gw", "1.2.3.4")`, "network-command"},
		{"gosu", "gosu root tc qdisc add dev eth0 root netem", `exec.Command("gosu", "root", "route", "add", "default", "gw", "1.2.3.4")`, "network-command"},
		{"su-exec", "su-exec root route add default gw 1.2.3.4", `exec.Command("su-exec", "root", "route", "add", "default", "gw", "1.2.3.4")`, "network-command"},
		{"setpriv", "setpriv --reuid 0 --regid 0 tc qdisc add dev eth0 root netem", `exec.Command("setpriv", "--reuid", "0", "--regid", "0", "route", "add", "default", "gw", "1.2.3.4")`, "network-command"},
	}
	for _, tc := range cases {
		t.Run(tc.name+"/sh", func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/next.sh", tc.sh+"\n")
			out, _ := f.report()
			if !hasRule(out, "sudo") || !hasRule(out, tc.rule) {
				t.Fatalf("sudo=%v %s=%v for %q:\n%s", hasRule(out, "sudo"), tc.rule, hasRule(out, tc.rule), tc.sh, out)
			}
		})
		t.Run(tc.name+"/go", func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/next_test.go", goFixture("\t_ = "+tc.goBody))
			out, _ := f.report()
			if !hasRule(out, "sudo") || !hasRule(out, tc.rule) {
				t.Fatalf("sudo=%v %s=%v for %q:\n%s", hasRule(out, "sudo"), tc.rule, hasRule(out, tc.rule), tc.goBody, out)
			}
		})
	}
}

// TestSudoFamilyStepMarkerForm checks that a workflow step marker does not
// exempt a sudo-family call.
func TestSudoFamilyStepMarkerForm(t *testing.T) {
	wf := "name: t\non: push\njobs:\n  b:\n    runs-on: ubuntu-24.04\n    steps:\n      - name: tests # rootreq:allow " + testReq + " " + testReason + "\n        run: |\n          su -c true\n"
	f := newFixture(t)
	f.write(".github/workflows/ci.yml", wf)
	out, _ := f.report()
	if !hasRule(out, "sudo") {
		t.Fatalf("a step marker exempted a sudo-family call:\n%s", out)
	}
	if !hasRule(out, "marker-unused") {
		t.Fatalf("the step marker was not reported unused:\n%s", out)
	}
}

// TestSudoAsDataAccepted checks the forms that name sudo as data rather than
// running it.
func TestSudoAsDataAccepted(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/data.sh", `#!/bin/sh
cat > "$bin/sudo" <<'EOF'
#!/bin/sh
exec "$@"
EOF
echo "sudo apt-get install -y acl"
printf '%s\n' "sudo"
`)
	f.write("test/e2e/case/data_test.go", goFixture(`	_ = filepath.Join(dir, "sudo")
	_ = strings.Contains(msg, "sudo")
	_ = fmt.Sprintf("sudo %s", name)
	_ = `+"`"+`sudo true`+"`"+`
	if got == "sudo" {
		t.Log(got)
	}`))
	out, _ := f.report()
	if hasRule(out, "sudo") {
		t.Fatalf("sudo as data was reported:\n%s", out)
	}
}

// TestFinalLineStatesSudoBan checks the whole last line of a failing run.
func TestFinalLineStatesSudoBan(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/case/root_test.go", goFixture("\t_ = exec.Command(\"sudo\", \"true\")"))
	out, _ := f.check()
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	want := "check-test-privilege: 1 finding(s); a network change, a packet capture or a call of sudo, su, doas, runuser, pkexec, setpriv, gosu, su-exec or nsenter has no exemption: a suite that needs root is started as root from outside and skips when it is not (CLAUDE.md, \"Tests\"). Any other root use needs //rootreq:allow REQ-<id> <reason> (or rootreq:file / .rootreq) citing a requirement whose statement says the behaviour runs as root. A file under a .rootreq must name the requirement it exercises. Run with -report to list findings without failing."
	if got := lines[len(lines)-1]; got != want {
		t.Fatalf("final line = %q\nwant %q", got, want)
	}
}

// TestSudoFamilyInEveryFileKind checks every sudo-family program in each file
// kind the checker scans.
func TestSudoFamilyInEveryFileKind(t *testing.T) {
	programs := []struct{ name, word string }{
		{"sudo", "sudo true"},
		{"su", "su true"},
		{"doas", "doas true"},
		{"runuser", "runuser true"},
		{"pkexec", "pkexec true"},
		{"setpriv", "setpriv true"},
		{"gosu", "gosu root true"},
		{"su-exec", "su-exec root true"},
		{"nsenter", "nsenter true"},
	}
	kinds := []struct{ name, rel, content string }{
		{"shell", "test/e2e/case/kind.sh", "@@WORD@@\n"},
		{"makefile", "Makefile", "e2e:\n\t@@WORD@@\n"},
		{"go-sh-c", "test/e2e/case/kind_test.go", goFixture("\t_ = exec.Command(\"sh\", \"-c\", \"@@WORD@@\")")},
		{"workflow-run", ".github/workflows/ci.yml", "name: t\non: push\njobs:\n  b:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: |\n          @@WORD@@\n"},
		{"workflow-shell", ".github/workflows/ci.yml", "name: t\non: push\njobs:\n  b:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: echo hi\n        shell: @@WORD@@ {0}\n"},
		{"workflow-options", ".github/workflows/ci.yml", "name: t\non: push\njobs:\n  b:\n    runs-on: ubuntu-24.04\n    container:\n      image: x\n      options: @@WORD@@\n    steps:\n      - run: echo hi\n"},
		{"compose-command", "test/e2e/compose/x.yaml", "services:\n  a:\n    image: x\n    command: @@WORD@@\n"},
		{"compose-entrypoint", "test/e2e/compose/x.yaml", "services:\n  a:\n    image: x\n    entrypoint: @@WORD@@\n"},
		{"dockerfile", "test/e2e/case/Dockerfile", "FROM scratch\nRUN @@WORD@@\n"},
	}
	for _, program := range programs {
		for _, kind := range kinds {
			t.Run(program.name+"/"+kind.name, func(t *testing.T) {
				f := newFixture(t)
				content := strings.ReplaceAll(kind.content, "@@WORD@@", program.word)
				f.write(kind.rel, content)
				out, _ := f.report()
				if !hasRule(out, "sudo") {
					t.Fatalf("%s is not a sudo finding in %s:\n%s", program.word, kind.name, out)
				}
			})
		}
	}
}

// TestSubshellAndProcessSubstitution checks that a command inside a subshell or
// a process substitution is read as a command, and that the parenthesised forms
// that run no command stay quiet.
func TestSubshellAndProcessSubstitution(t *testing.T) {
	reject := []struct{ name, rel, src string }{
		{"subshell", "test/e2e/case/s.sh", "(sudo true)\n"},
		{"subshell-spaced", "test/e2e/case/s.sh", "( sudo true )\n"},
		{"subshell-after-and", "test/e2e/case/s.sh", "cd d && (sudo true)\n"},
		{"process-substitution-in", "test/e2e/case/s.sh", "diff <(sudo cat a) b\n"},
		{"process-substitution-out", "test/e2e/case/s.sh", "tee >(sudo tee f)\n"},
		{"substitution-inside-subshell", "test/e2e/case/s.sh", "x=$( (sudo true) )\n"},
		{"make-recipe", "build/rules.mk", "all:\n\t(sudo true)\n"},
		{"make-prefix-at", "build/rules.mk", "all:\n\t@(sudo true)\n"},
		{"make-prefix-dash", "build/rules.mk", "all:\n\t-(sudo true)\n"},
		{"make-prefix-plus", "build/rules.mk", "all:\n\t+(sudo true)\n"},
		{"workflow-run", ".github/workflows/x.yml", "name: x\non: push\njobs:\n  b:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: |\n          (sudo true)\n"},
		{"go-sh-c", "test/e2e/case/s_test.go", goFixture("\t_ = exec.Command(\"sh\", \"-c\", \"(sudo true)\")")},
		// The arm of a case statement is a command of its own, before and after
		// a parenthesized pattern.
		{"case-arm-body", "test/e2e/case/s.sh", "case \"$p\" in (a) sudo x ;; esac\n"},
		{"case-later-arm-body", "test/e2e/case/s.sh", "case \"$p\" in (a) echo a ;; (b) sudo x ;; esac\n"},
		{"case-then-arm-body", "test/e2e/case/s.sh", "if true; then case \"$p\" in (a) sudo x ;; esac; fi\n"},
		{"case-command-substitution", "test/e2e/case/s.sh", "x=$(case \"$p\" in a) sudo y ;; esac)\n"},
		{"heredoc-script", "test/e2e/case/s.sh", "bash <<'EOF'\nsudo true\nEOF\n"},
		{"workflow-heredoc", ".github/workflows/x.yml", "name: x\non: push\njobs:\n  b:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: |\n          cat > f <<EOF\n          x\n          EOF\n          sudo true\n"},
		{"arithmetic-shift", "test/e2e/case/s.sh", "x=$(( 1 << 2 ))\nsudo true\n"},
		{"heredoc-grep", "test/e2e/case/s.sh", "grep -q '<<' f\nsudo true\n"},
		{"heredoc-echo", "test/e2e/case/s.sh", "echo '<<EOF'\nsudo true\n"},
		{"heredoc-glued-redirect", "test/e2e/case/s.sh", "cat <<EOF>f\nx\nEOF\nsudo true\n"},
		{"heredoc-shell-pipe", "test/e2e/case/s.sh", "cat <<'EOF' | sh\nsudo true\nEOF\n"},
	}
	for _, tc := range reject {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write(tc.rel, tc.src)
			out, _ := f.report()
			if !hasRule(out, "sudo") {
				t.Fatalf("a command inside a subshell or process substitution was not reported:\n%s", out)
			}
		})
	}

	accept := []struct{ name, src string }{
		{"array-literal", "pkgs=(sudo curl)\n"},
		{"array-append", "missing+=(\"$tool\")\n"},
		{"function-definition", "f() { true; }\n"},
		{"arithmetic", "((n > 0))\n"},
		{"case-pattern", "case \"$p\" in (sudo) echo x ;; esac\n"},
		{"case-later-arm-pattern", "case \"$p\" in (a) echo a ;; (sudo) echo x ;; esac\n"},
		{"case-newline-pattern", "case \"$p\" in\n(sudo) echo x ;;\nesac\n"},
		{"case-in-then", "if true; then case \"$p\" in (sudo) echo x ;; esac; fi\n"},
		{"process-substitution-input", "mapfile -t a < <(ldd \"$bin\")\n"},
		{"quoted-parentheses", "echo \"(sudo)\"\n"},
		// A case statement inside a substitution or a subshell ends without a
		// panic, and the substitution's ) is not a case pattern.
		{"case-in-substitution", "x=$(case \"$p\" in a) echo y ;; esac)\n"},
		{"case-in-subshell", "(case \"$p\" in a) echo y ;; esac)\n"},
	}
	for _, tc := range accept {
		t.Run("accept/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/s.sh", tc.src)
			out, _ := f.report()
			if hasRule(out, "sudo") {
				t.Fatalf("a parenthesised form that runs no command was reported:\n%s", out)
			}
		})
	}

	t.Run("accept/make-case-pattern", func(t *testing.T) {
		f := newFixture(t)
		f.write("build/rules.mk", "all:\n\t@case \"$p\" in (sudo) echo x ;; esac\n")
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("a make case pattern was read as a subshell:\n%s", out)
		}
	})
}

// TestDockerfileCommandForms checks every Dockerfile instruction that runs a
// command, in shell form and in the exec (JSON) form.
func TestDockerfileCommandForms(t *testing.T) {
	reject := []struct{ name, line, rule string }{
		{"cmd-exec", `CMD ["sudo", "x"]`, "sudo"},
		{"cmd-shell", "CMD sudo x", "sudo"},
		{"entrypoint-exec", `ENTRYPOINT ["gosu", "root", "x"]`, "sudo"},
		{"run-exec", `RUN ["sudo", "x"]`, "sudo"},
		{"run-mount-option", "RUN --mount=type=cache,target=/c sudo x", "sudo"},
		{"healthcheck-option", "HEALTHCHECK --interval=5s CMD sudo x", "sudo"},
		{"shell-exec", `SHELL ["sudo", "sh", "-c"]`, "sudo"},
		{"onbuild-run", "ONBUILD RUN sudo x", "sudo"},
		{"cmd-exec-sh-c", `CMD ["sh", "-c", "sudo x"]`, "sudo"},
		{"run-exec-package", `RUN ["apt-get", "install", "-y", "tcpdump"]`, "dockerfile-network-package"},
	}
	for _, tc := range reject {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/Dockerfile", "FROM debian\n"+tc.line+"\n")
			out, _ := f.report()
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing for %s:\n%s", tc.rule, tc.line, out)
			}
		})
	}

	accept := []struct{ name, line string }{
		{"entrypoint-service", `ENTRYPOINT ["e2e-node", "serve", "--ctl", "/ctl/ctl.sock", "--home", "/home/peer"]`},
		{"entrypoint-empty", `ENTRYPOINT []`},
		{"cmd-init", `CMD ["/sbin/init"]`},
		{"run-exec-sudo-package", `RUN ["apt-get", "install", "-y", "sudo"]`},
		{"cmd-echo-data", `CMD ["echo", "sudo"]`},
		{"healthcheck-none", "HEALTHCHECK NONE"},
	}
	for _, tc := range accept {
		t.Run("accept/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/Dockerfile", "FROM debian\n"+tc.line+"\n")
			out, _ := f.report()
			if hasRule(out, "sudo") || hasRule(out, "dockerfile-network-package") {
				t.Fatalf("%s was reported for an instruction that runs no privilege or network command:\n%s", tc.line, out)
			}
		})
	}

	full := []struct{ name, src, rule string }{
		{"option-continuation", "FROM debian\nRUN \\\n    --mount=type=cache,target=/c \\\n    sudo x\n", "sudo"},
		{"healthcheck-option-continuation", "FROM debian\nHEALTHCHECK \\\n    --interval=5s \\\n    CMD sudo x\n", "sudo"},
		// The line where the command starts keeps its continuation, so the
		// arguments on the next line stay part of the command.
		{"run-command-continuation", "FROM debian\nRUN --mount=type=cache,target=/var/cache/apt apt-get install -y \\\n    curl tcpdump\n", "dockerfile-network-package"},
	}
	for _, tc := range full {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/Dockerfile", tc.src)
			out, _ := f.report()
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing for a continued instruction or an inherited value:\n%s", tc.rule, out)
			}
		})
	}

	// ONBUILD applies to a child image, so it changes neither the current
	// image's final USER nor its ENV.
	onbuild := []struct{ name, src string }{
		{"onbuild-user", "FROM debian\nUSER peer\nONBUILD USER root\n"},
		{"onbuild-env", "FROM debian\nONBUILD ENV PRIV=sudo\nRUN $PRIV true\n"},
	}
	for _, tc := range onbuild {
		t.Run("accept/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/Dockerfile", tc.src)
			out, _ := f.report()
			if hasRule(out, "sudo") || hasRule(out, "dockerfile-user-root") {
				t.Fatalf("an ONBUILD instruction changed the current image:\n%s", out)
			}
		})
	}
}

// TestShellScriptOperands checks that a shell's -c operand is found after the
// options that take a value, and that the operand is read from constants and
// literal locals as well as from a literal.
func TestShellScriptOperands(t *testing.T) {
	shell := []struct{ name, rel, src string }{
		{"bash-o-pipefail-make", "Makefile", "e2e:\n\tbash -o pipefail -c 'sudo true'\n"},
		{"bash-norc", "test/e2e/case/s.sh", "bash --norc -c 'sudo true'\n"},
		{"bash-O-extglob", "test/e2e/case/s.sh", "bash -O extglob -c 'sudo true'\n"},
		{"bash-eo-pipefail", "test/e2e/case/s.sh", "bash -eo pipefail -c 'sudo true'\n"},
		{"script-echo", "test/e2e/case/s.sh", "script --echo never -c 'sudo true' /dev/null\n"},
	}
	for _, tc := range shell {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write(tc.rel, tc.src)
			out, _ := f.report()
			if !hasRule(out, "sudo") {
				t.Fatalf("the -c operand was not read:\n%s", out)
			}
		})
	}

	const otherFile = "package e2e\n\nconst sharedScript = \"sudo true\"\n"
	goCases := []struct {
		name  string
		files map[string]string
	}{
		{"exec-option", map[string]string{"test/e2e/case/g_test.go": goFixture("\t_ = exec.Command(\"bash\", \"-o\", \"pipefail\", \"-c\", \"sudo true\")")}},
		{"local-const", map[string]string{"test/e2e/case/g_test.go": goFixture("\tconst script = \"set -e\\nsudo true\"\n\t_ = exec.Command(\"sh\", \"-c\", script)")}},
		{"package-const-other-file", map[string]string{
			"test/e2e/case/a_test.go": otherFile,
			"test/e2e/case/g_test.go": goFixture("\t_ = exec.Command(\"sh\", \"-c\", sharedScript)"),
		}},
		{"literal-local", map[string]string{"test/e2e/case/g_test.go": goFixture("\tscript := \"set -e; sudo true\"\n\t_ = []string{\"sh\", \"-c\", script}")}},
		// A function literal's parameter named like the local does not hide the
		// value assigned to the local before it.
		{"later-param-shadow", map[string]string{"test/e2e/case/g_test.go": goFixture("\tscript := fmt.Sprintf(\"sudo %s\", bin)\n\t_ = exec.Command(\"sh\", \"-c\", script)\n\trun := func(script string) {}\n\trun(\"x\")")}},
		{"zsh-const", map[string]string{"test/e2e/case/g_test.go": "package e2e\n\nimport \"os/exec\"\n\nconst zscript = \"sudo true\"\n\nfunc f() { _ = exec.Command(\"zsh\", \"-c\", zscript) }\n"}},
		{"go-O-option", map[string]string{"test/e2e/case/g_test.go": goFixture("\t_ = exec.Command(\"bash\", \"-O\", \"extglob\", \"-c\", \"sudo true\")")}},
		{"go-eo-cluster", map[string]string{"test/e2e/case/g_test.go": goFixture("\t_ = exec.Command(\"bash\", \"-eo\", \"pipefail\", \"-c\", \"sudo true\")")}},
		// A closure captured from the enclosing function still holds its value,
		// even when the enclosing function rewrites the script in a branch.
		{"closure-script", map[string]string{"test/e2e/case/g_test.go": goFixture("\tscript := fmt.Sprintf(\"sudo %s\", bin)\n\tt.Run(\"x\", func(t *testing.T) {\n\t\t_ = exec.Command(\"sh\", \"-c\", script)\n\t})")}},
		{"closure-script-branch", map[string]string{"test/e2e/case/g_test.go": goFixture("\tscript := \"sudo true\"\n\tt.Run(\"x\", func(t *testing.T) {\n\t\tif len(bin) > 0 {\n\t\t\tscript = \"true\"\n\t\t}\n\t\t_ = exec.Command(\"sh\", \"-c\", script)\n\t})")}},
		// The second value's first word is not a privilege program, so only a
		// reader that reads every value assigned to the local finds the command.
		{"second-value", map[string]string{"test/e2e/case/g_test.go": goFixture("\tscript := \"true\"\n\tif len(\"x\") > 0 {\n\t\tscript = \"echo x; sudo true\"\n\t}\n\t_ = exec.Command(\"sh\", \"-c\", script)")}},
	}
	for _, tc := range goCases {
		t.Run("reject/go-"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			for rel, src := range tc.files {
				f.write(rel, src)
			}
			out, _ := f.report()
			if !hasRule(out, "sudo") {
				t.Fatalf("the -c operand held by a constant or local was not read:\n%s", out)
			}
		})
	}

	// A local assigned a privilege program in a branch is already reported
	// through the variable rule, so this form passes on the parent too.
	t.Run("kept/branch-local", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/g_test.go", goFixture("\tscript := \"true\"\n\tif len(\"x\") > 0 {\n\t\tscript = \"sudo true\"\n\t}\n\t_ = exec.Command(\"sh\", \"-c\", script)"))
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("a branch-assigned local operand was not reported:\n%s", out)
		}
	})

	t.Run("accept/make-pipeline", func(t *testing.T) {
		f := newFixture(t)
		f.write("Makefile", "e2e:\n\tbash -o pipefail -c 'go test ./... | tee out'\n")
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("a Makefile pipeline was reported:\n%s", out)
		}
	})
	t.Run("accept/bash-norc", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/s.sh", "bash --norc -c 'true'\n")
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("a shell running true was reported:\n%s", out)
		}
	})
	t.Run("accept/message-constant", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/m_test.go", `package e2e

import (
	"strings"
	"testing"
)

const hint = "sudo peers uninstall"

func f(out string, t *testing.T) {
	if strings.Contains(out, hint) {
		t.Log("x")
	}
	t.Errorf("%s", hint)
}
`)
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("a message constant was read as a command:\n%s", out)
		}
	})
}

// TestDockerGlobalOptionsAndWrappers checks that the walk past docker's and
// compose's global options reaches the container command, and that a wrapper
// before docker does not hide an exec without -u.
func TestDockerGlobalOptionsAndWrappers(t *testing.T) {
	reject := []struct{ name, rel, src, rule string }{
		{"compose-file", "test/e2e/case/d.sh", "docker compose -f f.yaml exec -u peer svc sudo true\n", "sudo"},
		{"compose-file-workflow", ".github/workflows/x.yml", "name: x\non: push\njobs:\n  b:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: |\n          docker compose -f f.yaml exec -u peer svc sudo true\n", "sudo"},
		{"compose-progress", "test/e2e/case/d.sh", "docker compose --progress plain exec -u peer svc sudo true\n", "sudo"},
		{"exec-env-file", "test/e2e/case/d.sh", "docker exec --env-file f -u peer c sudo x\n", "sudo"},
		{"docker-context", "test/e2e/case/d.sh", "docker --context x exec -u peer c sudo x\n", "sudo"},
	}
	for _, tc := range reject {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write(tc.rel, tc.src)
			out, _ := f.report()
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing after a docker or compose global option:\n%s", tc.rule, out)
			}
		})
	}

	t.Run("reject/go-string-slice", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/d_test.go", goFixture("\t_ = []string{\"docker\", \"compose\", \"-f\", \"f.yaml\", \"exec\", \"-u\", \"peer\", \"svc\", \"sudo\", \"true\"}"))
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("a []string command after a compose global option was not read:\n%s", out)
		}
	})
	t.Run("reject/exec-default-user-timeout-wrapper", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/d_test.go", goFixture("\t_ = exec.Command(\"timeout\", \"30\", \"docker\", \"exec\", \"c\", \"id\")"))
		out, _ := f.report()
		if !hasRule(out, "exec-default-user") {
			t.Fatalf("an exec without -u behind a wrapper was not reported:\n%s", out)
		}
	})
	// A []string literal already reaches the exec through classify's
	// shell-exec walk, so this form passes on the parent too.
	t.Run("kept/exec-default-user-env-wrapper", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/d_test.go", goFixture("\t_ = []string{\"env\", \"A=1\", \"docker\", \"exec\", \"c\", \"id\"}"))
		out, _ := f.report()
		if !hasRule(out, "exec-default-user") {
			t.Fatalf("an exec without -u behind a wrapper was not reported:\n%s", out)
		}
	})

	t.Run("accept/probe-exec", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/compose/svc.yaml", "services:\n  hosta:\n    image: x\n    user: \"1000:1000\"\n")
		f.write("test/e2e/case/d.sh", "docker compose -f \"$RS_COMPOSE\" exec -T hosta test -S x\n")
		out, _ := f.report()
		if hasRule(out, "sudo") || hasRule(out, "exec-default-user") {
			t.Fatalf("an exec into a non-root service was reported:\n%s", out)
		}
	})
	t.Run("accept/compose-up", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/d.sh", "docker compose -f f.yaml up -d\n")
		out, _ := f.report()
		if hasRule(out, "sudo") || hasRule(out, "exec-default-user") {
			t.Fatalf("a compose up was reported:\n%s", out)
		}
	})
	t.Run("accept/exec-with-u-behind-timeout", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/d_test.go", goFixture("\t_ = exec.Command(\"timeout\", \"30\", \"docker\", \"exec\", \"-u\", \"peer\", \"c\", \"id\")"))
		out, _ := f.report()
		if hasRule(out, "exec-default-user") {
			t.Fatalf("an exec with -u behind a wrapper was reported:\n%s", out)
		}
	})
	t.Run("accept/echo-data", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/d_test.go", goFixture("\t_ = []string{\"timeout\", \"5\", \"echo\", \"docker\", \"exec\"}"))
		out, _ := f.report()
		if hasRule(out, "exec-default-user") {
			t.Fatalf("docker exec printed as data was reported:\n%s", out)
		}
	})
}

// TestSudoVariableForms checks that a Go variable holding a privilege program
// is reported wherever its literal would be: a multiple assignment, a
// constant, a package-level declaration, a []string command and any call's
// argument followed by another.
func TestSudoVariableForms(t *testing.T) {
	reject := []struct {
		name  string
		files map[string]string
	}{
		{"multiple-assignment", map[string]string{"test/e2e/case/v_test.go": goFixture("\tname, arg := \"sudo\", \"true\"\n\t_ = exec.Command(name, arg)")}},
		{"package-var", map[string]string{"test/e2e/case/v_test.go": "package e2e\n\nimport \"os/exec\"\n\nvar sudoBin = \"sudo\"\n\nfunc f() { _ = exec.Command(sudoBin, \"true\") }\n"}},
		{"package-const-other-file", map[string]string{
			"test/e2e/case/a_test.go": "package e2e\n\nconst sudoBin = \"sudo\"\n",
			"test/e2e/case/v_test.go": goFixture("\t_ = exec.Command(sudoBin, \"true\")"),
		}},
		{"local-const", map[string]string{"test/e2e/case/v_test.go": goFixture("\tconst bin = \"sudo\"\n\t_ = exec.Command(bin, \"true\")")}},
		{"string-slice-command", map[string]string{"test/e2e/case/v_test.go": goFixture("\tname := \"sudo\"\n\t_ = []string{name, \"-n\", \"x\"}")}},
		{"call-any-position", map[string]string{"test/e2e/case/v_test.go": goFixture("\tname := \"sudo\"\n\trunInstallScriptAs(t, \"peer\", nil, \"/\", name, \"-n\", \"x\")")}},
		// A later function literal's parameter name, and a later declaration of
		// the name, keep the privilege value assigned before them.
		{"later-literal-param", map[string]string{"test/e2e/case/v_test.go": goFixture("\tname := \"sudo\"\n\t_ = exec.Command(name, \"true\")\n\teach := func(name string) {}\n\teach(\"x\")")}},
		{"later-branch-decl", map[string]string{"test/e2e/case/v_test.go": goFixture("\tname := \"sudo\"\n\t_ = exec.Command(name, \"true\")\n\tif ok {\n\t\tname := \"env\"\n\t\t_ = name\n\t}")}},
		// A closure captured from the enclosing function still holds its value,
		// even when the enclosing function rewrites the name in a branch.
		{"closure-capture", map[string]string{"test/e2e/case/v_test.go": goFixture("\tname := \"sudo\"\n\tt.Run(\"x\", func(t *testing.T) {\n\t\t_ = exec.Command(name, \"true\")\n\t})")}},
		{"closure-capture-branch", map[string]string{"test/e2e/case/v_test.go": goFixture("\tname := \"sudo\"\n\tt.Run(\"x\", func(t *testing.T) {\n\t\tif len(bin) > 0 {\n\t\t\tname = \"env\"\n\t\t}\n\t\t_ = exec.Command(name, \"true\")\n\t})")}},
		// A Run call with another argument is a command runner, not a subtest
		// registration.
		{"three-argument-run", map[string]string{"test/e2e/case/v_test.go": goFixture("\tname := \"sudo\"\n\tc.Run(name, \"true\", func() {})")}},
	}
	for _, tc := range reject {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			for rel, src := range tc.files {
				f.write(rel, src)
			}
			out, _ := f.report()
			if !hasRule(out, "sudo") {
				t.Fatalf("a privilege-program variable was not reported:\n%s", out)
			}
		})
	}

	accept := []struct{ name, src string }{
		{"sprintf-message", `package e2e

import (
	"fmt"
	"testing"
)

func f(t *testing.T, install string) {
	install = "sudo " + install
	t.Log(fmt.Sprintf("install with %s", install))
}
`},
		{"errorf-message", `package e2e

import "testing"

func f(t *testing.T, out string) {
	want := "sudo peers uninstall"
	t.Errorf("%q not in %q", want, out)
}
`},
		{"logf-last-argument", goFixture("\tname := \"sudo\"\n\tt.Logf(\"running %s\", name)")},
		// A concatenation is not a value that is exactly one privilege word,
		// and neither is a literal with surrounding whitespace.
		{"concatenated-sudo-value", `package e2e

import "testing"

func note(t *testing.T, a, b string) {}

func f(t *testing.T, install string) {
	install = "sudo " + install
	note(t, install, "x")
}
`},
		{"trailing-space-value", `package e2e

import "testing"

func note(t *testing.T, a, b string) {}

func f(t *testing.T) {
	sudoWord := "sudo "
	note(t, sudoWord, "x")
}
`},
		// A subtest's name is data, and a data call's arguments are data.
		{"subtest-name", `package e2e

import "testing"

func f(t *testing.T) {
	name := "sudo"
	t.Run(name, func(t *testing.T) {})
}
`},
		{"strings-data-call", `package e2e

import (
	"strings"
	"testing"
)

func f(t *testing.T) {
	name := "sudo"
	if strings.HasPrefix(name, "sudo") {
		t.Log("x")
	}
}
`},
		{"path-join", `package e2e

import (
	"path/filepath"
	"testing"
)

func f(t *testing.T) {
	name := "sudo"
	_ = filepath.Join("dir", name)
}
`},
	}
	for _, tc := range accept {
		t.Run("accept/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/v_test.go", tc.src)
			out, _ := f.report()
			if hasRule(out, "sudo") {
				t.Fatalf("a privilege-program variable used as data was reported:\n%s", out)
			}
		})
	}

	// A function declaration without a body has no scope to read.
	t.Run("accept/bodyless-function", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/v_test.go", "package e2e\n\nfunc f()\n")
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("a function declaration without a body was reported:\n%s", out)
		}
	})
}

// TestPrivilegeVariablesFromEnv checks that a workflow's env: and $GITHUB_ENV
// writes and a Dockerfile's ENV and ARG set a privilege variable for the run
// blocks and stage instructions they reach.
func TestPrivilegeVariablesFromEnv(t *testing.T) {
	workflow := []struct{ name, src string }{
		{"step-env-expansion", `name: x
on: push
jobs:
  b:
    runs-on: ubuntu-24.04
    steps:
      - env:
          PRIV: sudo
        run: |
          $PRIV true
`},
		{"job-env-expression", `name: x
on: push
jobs:
  b:
    runs-on: ubuntu-24.04
    env:
      PRIV: sudo
    steps:
      - run: |
          ${{ env.PRIV }} true
`},
		{"workflow-env", `name: x
on: push
env:
  PRIV: sudo
jobs:
  b:
    runs-on: ubuntu-24.04
    steps:
      - run: |
          $PRIV true
`},
		{"github-env-write", `name: x
on: push
jobs:
  b:
    runs-on: ubuntu-24.04
    steps:
      - run: |
          echo "PRIV=sudo" >> "$GITHUB_ENV"
      - run: |
          $PRIV true
`},
		{"env-sudo", `name: x
on: push
jobs:
  b:
    runs-on: ubuntu-24.04
    steps:
      - run: |
          ${{ env.SUDO }} true
`},
	}
	for _, tc := range workflow {
		t.Run("reject/workflow-"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write(".github/workflows/x.yml", tc.src)
			out, _ := f.report()
			if !hasRule(out, "sudo") {
				t.Fatalf("a privilege variable from env was not tracked:\n%s", out)
			}
		})
	}

	t.Run("reject/composite-action-step-env", func(t *testing.T) {
		f := newFixture(t)
		f.write(".github/actions/x/action.yml", `name: x
runs:
  using: composite
  steps:
    - env:
        PRIV: sudo
      run: |
        $PRIV true
`)
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("a composite action step's env was not tracked:\n%s", out)
		}
	})

	dockerfile := []struct{ name, src string }{
		{"env-run", "FROM debian\nENV PRIV=sudo\nRUN $PRIV true\n"},
		{"env-cmd", "FROM debian\nENV PRIV=sudo\nCMD $PRIV true\n"},
		{"arg", "FROM debian\nARG PRIV=sudo\nRUN $PRIV true\n"},
		{"arg-inheritance", "ARG PRIV=sudo\nFROM debian\nARG PRIV\nRUN $PRIV true\n"},
		{"env-from-other", "FROM debian\nENV OTHER=sudo\nENV PRIV=$OTHER\nRUN $PRIV true\n"},
	}
	for _, tc := range dockerfile {
		t.Run("reject/dockerfile-"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/Dockerfile", tc.src)
			out, _ := f.report()
			if !hasRule(out, "sudo") {
				t.Fatalf("a privilege variable from ENV or ARG was not tracked:\n%s", out)
			}
		})
	}

	t.Run("accept/other-job-env", func(t *testing.T) {
		f := newFixture(t)
		f.write(".github/workflows/x.yml", `name: x
on: push
jobs:
  a:
    runs-on: ubuntu-24.04
    env:
      PRIV: sudo
    steps:
      - run: echo hi
  b:
    runs-on: ubuntu-24.04
    steps:
      - run: |
          $PRIV true
`)
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("another job's env was applied to a run block:\n%s", out)
		}
	})
	t.Run("accept/step-env-overrides", func(t *testing.T) {
		f := newFixture(t)
		f.write(".github/workflows/x.yml", `name: x
on: push
env:
  PRIV: sudo
jobs:
  b:
    runs-on: ubuntu-24.04
    steps:
      - env:
          PRIV: echo
        run: |
          $PRIV true
`)
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("a step env did not override the workflow's privilege variable:\n%s", out)
		}
	})
	t.Run("accept/env-in-name", func(t *testing.T) {
		f := newFixture(t)
		f.write(".github/workflows/x.yml", `name: x
on: push
jobs:
  b:
    runs-on: ubuntu-24.04
    steps:
      - name: probe ${{ env.PROBE }}
        run: echo hi
`)
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("a name expression was read as a command:\n%s", out)
		}
	})
	t.Run("accept/github-env-unprivileged", func(t *testing.T) {
		f := newFixture(t)
		f.write(".github/workflows/x.yml", `name: x
on: push
jobs:
  b:
    runs-on: ubuntu-24.04
    steps:
      - run: |
          echo "E2E_RUN=$run" >> "$GITHUB_ENV"
      - run: |
          $E2E_RUN
`)
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("an unprivileged GITHUB_ENV variable was reported:\n%s", out)
		}
	})
	t.Run("accept/env-next-stage", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/Dockerfile", "FROM debian\nENV PRIV=sudo\nFROM debian\nRUN $PRIV true\n")
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("an ENV from an earlier stage was applied:\n%s", out)
		}
	})
}

// TestHelpPrintsUsageBeforeFlags runs the -h path and checks the usage
// paragraph precedes the flag list.
func TestHelpPrintsUsageBeforeFlags(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "check-test-privilege")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	var stderr bytes.Buffer
	cmd := exec.Command(bin, "-h")
	cmd.Stderr = &stderr
	_ = cmd.Run()
	out := stderr.String()
	usage := strings.Index(out, "check-test-privilege scans")
	flags := strings.Index(out, "-prd")
	if usage < 0 || flags < 0 || usage > flags {
		t.Fatalf("usage does not precede the flag list:\n%s", out)
	}
}

// TestUsageParagraph checks the paragraph -h prints before the flags.
func TestUsageParagraph(t *testing.T) {
	var buf bytes.Buffer
	printUsage(&buf)
	for _, want := range []string{"captures no packets", "assumes neither sudo nor the", "account that runs it", "no network configuration", "host root suite", "os.Geteuid()", "rootreq:suite"} {
		if !strings.Contains(buf.String(), want) {
			t.Fatalf("usage paragraph does not mention %q:\n%s", want, buf.String())
		}
	}
}

// suiteGuardImports is the import block a host root suite's test file starts
// with.
const suiteGuardImports = "package system\n\nimport (\n\t\"fmt\"\n\t\"os\"\n\t\"testing\"\n)\n\n"

// guardLiteral is the skip line a suite in dir prints.
func guardLiteral(dir string, ids ...string) string {
	return "skip: github.com/wangzw/peers/" + dir + " needs root to exercise " +
		strings.Join(ids, ", ") +
		"; start it as root, for example: env PEERS_TEST_ACCOUNT=<account> ./system.test -test.v"
}

// guardMain is a TestMain whose guard prints the constant expression expr.
func guardMain(expr string) string {
	return "func TestMain(m *testing.M) {\n" +
		"\tif os.Geteuid() != 0 {\n" +
		"\t\tfmt.Println(" + expr + ")\n" +
		"\t\tos.Exit(0)\n" +
		"\t}\n" +
		"\tos.Exit(m.Run())\n" +
		"}\n"
}

// guardMainFprintln is a TestMain that prints the constant expression to
// os.Stdout.
func guardMainFprintln(expr string) string {
	return "func TestMain(m *testing.M) {\n" +
		"\tif os.Geteuid() != 0 {\n" +
		"\t\tfmt.Fprintln(os.Stdout, " + expr + ")\n" +
		"\t\tos.Exit(0)\n" +
		"\t}\n" +
		"\tos.Exit(m.Run())\n" +
		"}\n"
}

// suiteDir writes the go.mod and .rootreq a host root suite needs. Each
// .rootreq line carries a reason, as a valid marker requires.
func (f *fixture) suiteDir(dir string, ids ...string) {
	f.write("go.mod", "module github.com/wangzw/peers\n\ngo 1.24\n")
	lines := make([]string, len(ids))
	for i, id := range ids {
		lines[i] = id + " " + testReason
	}
	f.write(path.Join(dir, ".rootreq"), strings.Join(lines, "\n")+"\n")
}

// credentialUse is a class R finding a .rootreq exempts, so the directory
// marker in a fixture is used rather than reported unused.
const credentialUse = "package system\n\nimport \"syscall\"\n\nfunc dropPrivilege() {\n\t_ = syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 501, Gid: 20}}\n}\n"

// hostRootSuite writes a valid host root suite in dir, with one credential use
// the directory marker exempts.
func (f *fixture) hostRootSuite(dir string, ids ...string) {
	f.suiteDir(dir, ids...)
	f.write(path.Join(dir, "credential_test.go"), credentialUse)
	f.write(path.Join(dir, "main_test.go"), suiteGuardImports+guardMain(strconv.Quote(guardLiteral(dir, ids...))))
}

// TestRootSuiteGuardAccepted checks the valid guard spellings.
func TestRootSuiteGuardAccepted(t *testing.T) {
	const dir = "test/e2e/darwinservice/system"
	msg := guardLiteral(dir, testReq)
	cases := []struct {
		name    string
		imports string
		file    string
		extra   map[string]string
	}{
		{"println-literal", suiteGuardImports, guardMain(strconv.Quote(msg)), nil},
		{"println-concat", suiteGuardImports, guardMain(strconv.Quote(msg[:20]) + " + " + strconv.Quote(msg[20:])), nil},
		{"fprintln", suiteGuardImports, guardMainFprintln(strconv.Quote(msg)), nil},
		{"const-other-file", suiteGuardImports, guardMain("skipLine"), map[string]string{"const_test.go": "package system\n\nconst skipLine = " + strconv.Quote(msg) + "\n"}},
		{"external-test-package", "package system_test\n\nimport (\n\t\"fmt\"\n\t\"os\"\n\t\"testing\"\n)\n\n", guardMain(strconv.Quote(msg)), nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.suiteDir(dir, testReq)
			f.write(path.Join(dir, "main_test.go"), tc.imports+tc.file)
			for name, body := range tc.extra {
				f.write(path.Join(dir, name), body)
			}
			out, _ := f.report()
			if hasRule(out, "root-suite-guard") || hasRule(out, "root-suite-unmarked") {
				t.Fatalf("a valid guard was reported:\n%s", out)
			}
		})
	}

	// Three ids in another order, joined by commas and an and, are accepted.
	t.Run("three-ids-any-order", func(t *testing.T) {
		f := newFixture(t)
		f.writeAbsolute(filepath.Join(f.prd, "prd-more.md"),
			"### REQ-test-003\n\nThe helper runs as root.\n\n- **Acceptance**: root.\n\n"+
				"### REQ-test-004\n\nThe helper runs as root.\n\n- **Acceptance**: root.\n")
		f.suiteDir(dir, testReq, "REQ-test-003", "REQ-test-004")
		three := "skip: github.com/wangzw/peers/" + dir + " needs root to exercise REQ-test-003, " + testReq + " and REQ-test-004; start it as root, for example: ./system.test -test.v"
		f.write(path.Join(dir, "main_test.go"), suiteGuardImports+guardMain(strconv.Quote(three)))
		out, _ := f.report()
		if hasRule(out, "root-suite-guard") || hasRule(out, "root-suite-unmarked") {
			t.Fatalf("three ids in another order were reported:\n%s", out)
		}
	})
}

// TestRootSuiteGuardDeviations checks each deviation from the guard contract.
func TestRootSuiteGuardDeviations(t *testing.T) {
	const dir = "test/e2e/darwinservice/system"
	msg := strconv.Quote(guardLiteral(dir, testReq))
	otherMsg := strconv.Quote(guardLiteral("test/e2e/other", testReq))
	dev := func(cond, body string) string {
		return "func TestMain(m *testing.M) {\n\tif " + cond + " {\n" + body + "\n\t}\n\tos.Exit(m.Run())\n}\n"
	}
	two := "\t\tfmt.Println(" + msg + ")\n\t\tos.Exit(0)"
	cases := []struct {
		name    string
		imports string
		file    string
	}{
		{"no-testmain", suiteGuardImports, "func TestX(t *testing.T) {}\n"},
		{"guard-not-first", suiteGuardImports, "func TestMain(m *testing.M) {\n\t_ = m\n\tif os.Geteuid() != 0 {\n" + two + "\n\t}\n\tos.Exit(m.Run())\n}\n"},
		{"os-getuid", suiteGuardImports, dev("os.Getuid() != 0", two)},
		{"syscall-geteuid", "package system\n\nimport (\n\t\"fmt\"\n\t\"os\"\n\t\"syscall\"\n\t\"testing\"\n)\n\n", dev("syscall.Geteuid() != 0", two)},
		{"greater-than", suiteGuardImports, dev("os.Geteuid() > 0", two)},
		{"variable-condition", suiteGuardImports, dev("notRoot", two)},
		{"init-statement", suiteGuardImports, "func TestMain(m *testing.M) {\n\tif x := 1; os.Geteuid() != 0 {\n\t\t_ = x\n" + two + "\n\t}\n\tos.Exit(m.Run())\n}\n"},
		{"else-branch", suiteGuardImports, "func TestMain(m *testing.M) {\n\tif os.Geteuid() != 0 {\n" + two + "\n\t} else {\n\t\t_ = m\n\t}\n}\n"},
		{"third-statement", suiteGuardImports, dev("os.Geteuid() != 0", two+"\n\t\t_ = 0")},
		{"missing-exit", suiteGuardImports, dev("os.Geteuid() != 0", "\t\tfmt.Println("+msg+")\n\t\t_ = 0")},
		{"exit-one", suiteGuardImports, dev("os.Geteuid() != 0", "\t\tfmt.Println("+msg+")\n\t\tos.Exit(1)")},
		{"stderr", suiteGuardImports, dev("os.Geteuid() != 0", "\t\tfmt.Fprintln(os.Stderr, "+msg+")\n\t\tos.Exit(0)")},
		{"printf", suiteGuardImports, dev("os.Geteuid() != 0", "\t\tfmt.Printf("+msg+")\n\t\tos.Exit(0)")},
		{"non-constant", suiteGuardImports, dev("os.Geteuid() != 0", "\t\tfmt.Println(message)\n\t\tos.Exit(0)")},
		{"wrong-import-path", suiteGuardImports, dev("os.Geteuid() != 0", "\t\tfmt.Println("+otherMsg+")\n\t\tos.Exit(0)")},
		{"missing-id", suiteGuardImports, dev("os.Geteuid() != 0", "\t\tfmt.Println("+strconv.Quote(guardLiteral(dir))+")\n\t\tos.Exit(0)")},
		{"extra-id", suiteGuardImports, dev("os.Geteuid() != 0", "\t\tfmt.Println("+strconv.Quote(guardLiteral(dir, testReq, testReq))+")\n\t\tos.Exit(0)")},
		{"distinct-extra-id", suiteGuardImports, dev("os.Geteuid() != 0", "\t\tfmt.Println("+strconv.Quote(guardLiteral(dir, testReq, "REQ-test-004"))+")\n\t\tos.Exit(0)")},
		{"fmt-aliased-to-log", "package system\n\nimport (\n\tfmt \"log\"\n\t\"os\"\n\t\"testing\"\n)\n\n", guardMain(msg)},
		{"newline-in-message", suiteGuardImports, dev("os.Geteuid() != 0", "\t\tfmt.Println("+strconv.Quote(guardLiteral(dir, testReq)+"\n")+")\n\t\tos.Exit(0)")},
		{"build-ignore-testmain", "//go:build ignore\n\n" + suiteGuardImports, guardMain(msg)},
		{"empty-command", suiteGuardImports, dev("os.Geteuid() != 0", "\t\tfmt.Println("+strconv.Quote("skip: github.com/wangzw/peers/"+dir+" needs root to exercise "+testReq+"; start it as root, for example: ")+")\n\t\tos.Exit(0)")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.suiteDir(dir, testReq)
			f.write(path.Join(dir, "main_test.go"), tc.imports+tc.file)
			out, _ := f.report()
			lines := ruleLines(out, "root-suite-guard")
			if len(lines) != 1 {
				t.Fatalf("root-suite-guard = %q, want exactly one finding:\n%s", lines, out)
			}
		})
	}

	t.Run("init-function", func(t *testing.T) {
		f := newFixture(t)
		f.suiteDir(dir, testReq)
		f.write(path.Join(dir, "main_test.go"), suiteGuardImports+guardMain(msg)+"\nfunc init() {}\n")
		out, _ := f.report()
		lines := ruleLines(out, "root-suite-guard")
		if len(lines) != 1 || !strings.Contains(lines[0], "func init()") {
			t.Fatalf("init function = %q, want one finding:\n%s", lines, out)
		}
	})

	// A //go:build ignore after the package clause is an ordinary comment to
	// Go, so the checker must still read the file and report its func init().
	t.Run("build-ignore-after-package", func(t *testing.T) {
		f := newFixture(t)
		f.suiteDir(dir, testReq)
		f.write(path.Join(dir, "main_test.go"), suiteGuardImports+"//go:build ignore\n\n"+guardMain(msg)+"\nfunc init() {}\n")
		out, _ := f.report()
		lines := ruleLines(out, "root-suite-guard")
		if len(lines) != 1 || !strings.Contains(lines[0], "func init()") {
			t.Fatalf("build-ignore after the package clause hid func init(): %q\n%s", lines, out)
		}
	})

	// A constant of the package under test is not visible to a guard in the
	// external test package; resolving it across packages hides a broken guard.
	t.Run("constant-in-other-package", func(t *testing.T) {
		f := newFixture(t)
		f.suiteDir(dir, testReq)
		f.write(path.Join(dir, "consts_test.go"), "package system\n\nconst skipLine = "+strconv.Quote(guardLiteral(dir, testReq))+"\n")
		f.write(path.Join(dir, "main_test.go"), "package system_test\n\nimport (\n\t\"fmt\"\n\t\"os\"\n\t\"testing\"\n)\n\n"+guardMain("skipLine"))
		out, _ := f.report()
		lines := ruleLines(out, "root-suite-guard")
		if len(lines) != 1 {
			t.Fatalf("root-suite-guard = %q, want exactly one finding:\n%s", lines, out)
		}
	})
}

// TestContainerRootDirectoriesNeedNoGuard checks the directories that are not
// host root suites.
func TestContainerRootDirectoriesNeedNoGuard(t *testing.T) {
	t.Run("syscontainer-package", func(t *testing.T) {
		f := newFixture(t)
		f.suiteDir("test/e2e/syscontainer", testReq)
		f.write("test/e2e/syscontainer/x_test.go", "package syscontainer\n\nimport \"testing\"\n\nfunc TestX(t *testing.T) {}\n")
		out, _ := f.report()
		if hasRule(out, "root-suite-guard") {
			t.Fatalf("the syscontainer package needed a guard:\n%s", out)
		}
	})
	t.Run("imports-syscontainer", func(t *testing.T) {
		f := newFixture(t)
		f.suiteDir("test/e2e/consumers", testReq)
		f.write("test/e2e/consumers/x_test.go", "package consumers\n\nimport (\n\t\"testing\"\n\t_ \""+syscontainerImport+"\"\n)\n\nfunc TestX(t *testing.T) {}\n")
		out, _ := f.report()
		if hasRule(out, "root-suite-guard") {
			t.Fatalf("a syscontainer consumer needed a guard:\n%s", out)
		}
	})
	t.Run("no-go-files", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/compose/system/.rootreq", testReq+" "+testReason+"\n")
		out, _ := f.report()
		if hasRule(out, "root-suite-guard") {
			t.Fatalf("a directory without Go files needed a guard:\n%s", out)
		}
	})
	t.Run("subdirectory-package", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/parent/.rootreq", testReq+" "+testReason+"\n")
		f.write("test/e2e/parent/sub/x_test.go", "package sub\n\nimport \"testing\"\n\nfunc TestX(t *testing.T) {}\n")
		out, _ := f.report()
		if hasRule(out, "root-suite-guard") {
			t.Fatalf("a subdirectory package inherited the suite guard:\n%s", out)
		}
	})
}

// TestRootSuiteUnmarked checks a guarded TestMain in a directory with no
// .rootreq, including when another marker is present, and that the guard itself
// is not a root-guard finding.
func TestRootSuiteUnmarked(t *testing.T) {
	const dir = "test/e2e/darwinservice"
	msg := strconv.Quote(guardLiteral(dir, testReq))
	main := suiteGuardImports + guardMain(msg)
	cases := []struct {
		name string
		file string
	}{
		{"plain", main},
		{"file-marker", "//rootreq:file " + testReq + " " + testReason + "\n" + main},
		{"line-marker", strings.Replace(main, "func TestMain(m *testing.M) {\n", "func TestMain(m *testing.M) {\n\t//rootreq:allow "+testReq+" "+testReason+"\n", 1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write(path.Join(dir, "main_test.go"), tc.file)
			out, _ := f.report()
			if !hasRule(out, "root-suite-unmarked") {
				t.Fatalf("root-suite-unmarked missing:\n%s", out)
			}
		})
	}
}

// TestMissingGoModIsError checks that a .rootreq directory holding Go files
// needs a go.mod, and that a tree without one is otherwise unchanged.
func TestMissingGoModIsError(t *testing.T) {
	f := newFixture(t)
	f.write("test/e2e/needsroot/.rootreq", testReq+" "+testReason+"\n")
	f.write("test/e2e/needsroot/x_test.go", "package needsroot\n\nfunc TestX(t *testing.T) {}\n")
	if _, err := run(f.root, f.prd, true, &bytes.Buffer{}); err == nil {
		t.Fatal("a .rootreq Go directory without go.mod was accepted")
	} else if !strings.Contains(err.Error(), "go.mod") {
		t.Fatalf("the error does not name go.mod: %v", err)
	}

	f = newFixture(t)
	f.write("test/e2e/plain/x_test.go", "package plain\n\nfunc TestX(t *testing.T) {}\n")
	if _, err := run(f.root, f.prd, true, &bytes.Buffer{}); err != nil {
		t.Fatalf("a tree without a .rootreq failed: %v", err)
	}
}

// validSuiteMarker is a valid rootreq:suite marker for the darwin system
// suite.
const validSuiteMarker = "# rootreq:suite test/e2e/darwinservice/system " + testReq + " the step starts the suite as root"

// suiteLaunch is an accepted launch of the darwin system suite's binary.
const suiteLaunch = `sudo -n env PEERS_TEST_ACCOUNT="$USER" "$BIN/system.test" -test.v -test.count=1`

// workflowWithStep renders a workflow whose single step has the given name-line
// text and run line.
func workflowWithStep(name, run string) string {
	return "name: t\non: push\njobs:\n  b:\n    runs-on: macos-14\n    steps:\n      - name: tests" + name + "\n        run: |\n          " + run + "\n"
}

// TestSuiteMarkerAccepted checks the accepted launch under a valid marker on
// each position.
func TestSuiteMarkerAccepted(t *testing.T) {
	const dir = "test/e2e/darwinservice/system"
	cases := []struct{ name, file string }{
		{"name-line", workflowWithStep(" "+validSuiteMarker, suiteLaunch)},
		{"run-line", "name: t\non: push\njobs:\n  b:\n    runs-on: macos-14\n    steps:\n      - name: tests\n        run: | " + validSuiteMarker + "\n          " + suiteLaunch + "\n"},
		{"above-name", "name: t\non: push\njobs:\n  b:\n    runs-on: macos-14\n    steps:\n      " + validSuiteMarker + "\n      - name: tests\n        run: |\n          " + suiteLaunch + "\n"},
		{"above-run", "name: t\non: push\njobs:\n  b:\n    runs-on: macos-14\n    steps:\n      - name: tests\n        " + validSuiteMarker + "\n        run: |\n          " + suiteLaunch + "\n"},
		{"option-E", workflowWithStep(" "+validSuiteMarker, `sudo -E "$BIN/system.test"`)},
		{"option-H", workflowWithStep(" "+validSuiteMarker, `sudo -H "$BIN/system.test"`)},
		{"option-preserve-env", workflowWithStep(" "+validSuiteMarker, `sudo --preserve-env "$BIN/system.test"`)},
		{"option-preserve-env-list", workflowWithStep(" "+validSuiteMarker, `sudo --preserve-env=CI,PATH "$BIN/system.test"`)},
		{"assignment-without-env", workflowWithStep(" "+validSuiteMarker, `sudo -n NAME=VALUE "$BIN/system.test"`)},
		{"after-then", workflowWithStep(" "+validSuiteMarker, `if [ -f "$BIN/system.test" ]; then sudo -n "$BIN/system.test"; fi`)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.hostRootSuite(dir, testReq)
			f.write(".github/workflows/ci.yml", tc.file)
			out, _ := f.report()
			for _, rule := range []string{"sudo", "root-suite-launch", "suite-marker-misplaced", "suite-marker-not-root-suite", "marker-unused"} {
				if hasRule(out, rule) {
					t.Fatalf("%s reported for a valid launch:\n%s", rule, out)
				}
			}
		})
	}

	t.Run("composite-action", func(t *testing.T) {
		f := newFixture(t)
		f.hostRootSuite(dir, testReq)
		f.write(".github/actions/run-suite/action.yml", "name: a\nruns:\n  using: composite\n  steps:\n    - name: tests "+validSuiteMarker+"\n      run: |\n        "+suiteLaunch+"\n")
		out, _ := f.report()
		if hasRule(out, "sudo") || hasRule(out, "root-suite-launch") || hasRule(out, "marker-unused") {
			t.Fatalf("a valid composite-action launch was reported:\n%s", out)
		}
	})
}

// TestSuiteMarkerRejected checks each launch or marker defect that leaves a
// finding.
func TestSuiteMarkerRejected(t *testing.T) {
	const dir = "test/e2e/darwinservice/system"
	setup := func(t *testing.T, workflow string) *fixture {
		f := newFixture(t)
		f.hostRootSuite(dir, testReq)
		f.write(".github/workflows/ci.yml", workflow)
		return f
	}
	tests := []struct {
		name     string
		workflow string
		rule     string
	}{
		{"other-binary", workflowWithStep(" "+validSuiteMarker, `sudo -n "$BIN/user.test"`), "root-suite-launch"},
		{"option-u", workflowWithStep(" "+validSuiteMarker, `sudo -u nobody "$BIN/system.test"`), "sudo"},
		{"option-s", workflowWithStep(" "+validSuiteMarker, `sudo -s "$BIN/system.test"`), "sudo"},
		{"option-i", workflowWithStep(" "+validSuiteMarker, `sudo -i "$BIN/system.test"`), "sudo"},
		{"doas", workflowWithStep(" "+validSuiteMarker, `doas "$BIN/system.test"`), "sudo"},
		{"su", workflowWithStep(" "+validSuiteMarker, `su -c "$BIN/system.test"`), "sudo"},
		{"runuser", workflowWithStep(" "+validSuiteMarker, `runuser -u root "$BIN/system.test"`), "sudo"},
		{"pkexec", workflowWithStep(" "+validSuiteMarker, `pkexec "$BIN/system.test"`), "sudo"},
		{"go-test", workflowWithStep(" "+validSuiteMarker, `sudo go test ./...`), "sudo"},
		{"second-sudo", workflowWithStep(" "+validSuiteMarker, suiteLaunch+"\n          sudo rm -f /x"), "sudo"},
		{"not-a-suite", workflowWithStep(" # rootreq:suite test/e2e/elsewhere "+testReq+" reason", `sudo -n "$BIN/system.test"`), "suite-marker-not-root-suite"},
		{"not-listed-id", workflowWithStep(" # rootreq:suite test/e2e/darwinservice/system REQ-test-004 reason", suiteLaunch), "suite-marker-req-not-listed"},
		{"allow-instead-of-suite", workflowWithStep(" # rootreq:allow "+testReq+" reason", suiteLaunch), "root-suite-launch"},
		{"file-marker-bin", "# rootreq:file " + testReq + " " + testReason + "\n" + workflowWithStep("", `sudo -n "$BIN/system.test"`), "root-suite-launch"},
		{"file-marker-literal", "# rootreq:file " + testReq + " " + testReason + "\n" + workflowWithStep("", `sudo -n ./test/e2e/darwinservice/system/system.test`), "root-suite-launch"},
		{"no-launch", workflowWithStep(" "+validSuiteMarker, "echo hi"), "marker-unused"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := setup(t, tc.workflow)
			if tc.name == "not-listed-id" {
				f.writeAbsolute(filepath.Join(f.prd, "prd-more.md"), "### REQ-test-004\n\nThe helper runs as root.\n\n- **Acceptance**: root.\n")
			}
			out, _ := f.report()
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing:\n%s", tc.rule, out)
			}
		})
	}

	t.Run("marker-does-not-reach-next-step", func(t *testing.T) {
		wf := "name: t\non: push\njobs:\n  b:\n    runs-on: macos-14\n    steps:\n      - name: first " + validSuiteMarker + "\n        run: echo hi\n      - name: second\n        run: |\n          " + suiteLaunch + "\n"
		f := setup(t, wf)
		out, _ := f.report()
		if !hasRule(out, "root-suite-launch") {
			t.Fatalf("a marker reached the next step:\n%s", out)
		}
	})

	t.Run("container-root-marker", func(t *testing.T) {
		f := newFixture(t)
		f.hostRootSuite(dir, testReq)
		f.suiteDir("test/e2e/syscontainer", testReq)
		f.write("test/e2e/syscontainer/x_test.go", "package syscontainer\n\nimport \"testing\"\n\nfunc TestX(t *testing.T) {}\n")
		f.write(".github/workflows/ci.yml", workflowWithStep(" # rootreq:suite test/e2e/syscontainer "+testReq+" reason", `sudo -n "$BIN/syscontainer.test"`))
		out, _ := f.report()
		if !hasRule(out, "suite-marker-not-root-suite") {
			t.Fatalf("a container-root marker was accepted:\n%s", out)
		}
	})
}

// TestSuiteMarkerMisplaced checks a rootreq:suite marker in a file that is no
// workflow step.
func TestSuiteMarkerMisplaced(t *testing.T) {
	marker := "# rootreq:suite test/e2e/darwinservice/system " + testReq + " reason"
	markerGo := "//rootreq:suite test/e2e/darwinservice/system " + testReq + " reason"
	tests := []struct{ name, rel, content string }{
		{"shell", "test/e2e/case/x.sh", marker + "\n"},
		{"makefile", "Makefile", "e2e:\n\t" + marker + "\n"},
		{"compose", "test/e2e/compose/x.yaml", "services:\n  a:\n    image: x\n    " + marker + "\n"},
		{"dockerfile", "test/e2e/case/Dockerfile", "FROM scratch\n" + marker + "\n"},
		{"go", "test/e2e/case/x_test.go", "package e2e\n\n" + markerGo + "\n\nfunc TestX(t *testing.T) {}\n"},
		{"workflow-nonstep", ".github/workflows/ci.yml", "name: t\n" + marker + "\non: push\njobs:\n  b:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: echo hi\n"},
		{"step-first-line-if", ".github/workflows/ci.yml", "name: t\non: push\njobs:\n  b:\n    runs-on: macos-14\n    steps:\n      - if: always() " + marker + "\n        name: tests\n        run: sudo -n \"$BIN/system.test\"\n"},
		{"step-non-marker-line", ".github/workflows/ci.yml", "name: t\non: push\njobs:\n  b:\n    runs-on: macos-14\n    steps:\n      - name: tests\n        working-directory: /x " + marker + "\n        run: sudo -n \"$BIN/system.test\"\n"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write(tc.rel, tc.content)
			out, _ := f.report()
			if !hasRule(out, "suite-marker-misplaced") {
				t.Fatalf("suite-marker-misplaced missing:\n%s", out)
			}
		})
	}

	t.Run("accepted-words-outside-workflow", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/launch.sh", suiteLaunch+"\n")
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("a launch in a shell script was accepted:\n%s", out)
		}
	})
}

// TestSuiteLaunchKeepsOtherFindings checks that an accepted launch replaces
// only its sudo finding: a network change or a container flag on the same line
// stays a finding.
func TestSuiteLaunchKeepsOtherFindings(t *testing.T) {
	const dir = "test/e2e/darwinservice/system"
	cases := []struct{ name, run, rule string }{
		{"network", `sudo -n "$BIN/system.test" iptables-save`, "network-command"},
		{"proc-sys-net", `sudo -n "$BIN/system.test" >/proc/sys/net/ipv4/ip_forward`, "proc-sys-net"},
		{"privileged", `sudo -n "$BIN/system.test" --privileged`, "privileged-flag"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.hostRootSuite(dir, testReq)
			f.write(".github/workflows/ci.yml", workflowWithStep(" "+validSuiteMarker, tc.run))
			out, _ := f.report()
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing on an accepted launch line:\n%s", tc.rule, out)
			}
			if hasRule(out, "sudo") {
				t.Fatalf("the launch's sudo hit was not replaced:\n%s", out)
			}
		})
	}
}

// TestRootRequirementPhrase checks that a requirement counts as root only when
// its statement says the behaviour runs as root, not when it names root only to
// exclude it.
func TestRootRequirementPhrase(t *testing.T) {
	cases := []struct {
		name      string
		statement string
		want      bool
	}{
		{"run-as-root", "The helper MUST run as root.", true},
		{"runs-as-root", "The system Broker runs as root.", true},
		{"running-as-root", "A helper running as root checks the group.", true},
		{"mixed-case", "The helper RUNS AS ROOT.", true},
		{"non-root", "The helper runs as a non-root account.", false},
		{"without-root-or-sudo", "The suite runs without root or sudo.", false},
		{"other-than-root", "Tests run as an account other than root.", false},
		{"owned-by-root", "The file is owned by root.", false},
		{"must-not", "The helper MUST NOT run as root.", false},
		{"never", "The helper never runs as root.", false},
		{"cannot", "An ordinary user cannot run as root.", false},
		{"no", "No helper runs as root.", false},
		{"acceptance-only", "Nothing privileged here.\n\n- **Acceptance**: the helper runs as root.", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reqs := map[string]bool{}
			parseRequirements("### REQ-phrase-001\n\n"+tc.statement+"\n", reqs)
			got, ok := reqs["REQ-phrase-001"]
			if !ok {
				t.Fatalf("requirement not parsed")
			}
			if got != tc.want {
				t.Fatalf("root = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestNonRootRequirementReported checks that a marker and an AsRoot citing a
// requirement that does not say the behaviour runs as root are reported.
func TestNonRootRequirementReported(t *testing.T) {
	f := newFixture(t)
	f.writeAbsolute(filepath.Join(f.prd, "prd-phrase.md"), "### REQ-phrase-002\n\nThe suite runs without root or sudo.\n")
	f.write("test/e2e/case/root_test.go", goFixture("//rootreq:allow REQ-phrase-002 because\n\t_ = exec.Command(\"sudo\", \"true\")\n\tAsRoot(\"REQ-phrase-002\")"))
	out, _ := f.report()
	if !hasRule(out, "marker-req-not-root") {
		t.Fatalf("marker-req-not-root missing:\n%s", out)
	}
	if !hasRule(out, "asroot-req-not-root") {
		t.Fatalf("asroot-req-not-root missing:\n%s", out)
	}
}

// writeRootReqs writes requirement documents whose statements say the helper
// runs as root.
func writeRootReqs(f *fixture, ids ...string) {
	f.write("go.mod", "module github.com/wangzw/peers\n")
	var b strings.Builder
	for _, id := range ids {
		b.WriteString("### " + id + "\n\nThis helper runs as root.\n\n- **Acceptance**: runs as root.\n\n")
	}
	f.writeAbsolute(filepath.Join(f.prd, "prd-roots.md"), b.String())
}

// TestDirMarkerPerLine checks that a .rootreq line is used only through a file
// that names its requirement id.
func TestDirMarkerPerLine(t *testing.T) {
	t.Run("second-line-unused", func(t *testing.T) {
		f := newFixture(t)
		writeRootReqs(f, "REQ-root-101", "REQ-root-102")
		f.write("test/e2e/system/.rootreq", "REQ-root-101 first reason\nREQ-root-102 second reason\n")
		f.write("test/e2e/system/x_test.go", goFixture("\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"n\", \"true\")\n\t_ = \"REQ-root-101\""))
		out, _ := f.report()
		if hasRule(out, "root-user-flag") {
			t.Fatalf("a named .rootreq line did not exempt:\n%s", out)
		}
		unused := ruleLines(out, "marker-unused")
		if len(unused) != 1 || !strings.Contains(unused[0], "second reason") {
			t.Fatalf("marker-unused = %q, want the unnamed second line:\n%s", unused, out)
		}
	})

	t.Run("both-lines-used", func(t *testing.T) {
		f := newFixture(t)
		writeRootReqs(f, "REQ-root-101", "REQ-root-102")
		f.write("test/e2e/system/.rootreq", "REQ-root-101 first reason\nREQ-root-102 second reason\n")
		f.write("test/e2e/system/x_test.go", goFixture("\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"n\", \"true\")\n\t_ = \"REQ-root-101\""))
		f.write("test/e2e/system/y_test.go", goFixture("\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"n\", \"true\")\n\t_ = \"REQ-root-102\""))
		out, _ := f.report()
		if hasRule(out, "root-user-flag") || hasRule(out, "marker-unused") {
			t.Fatalf("a file naming each line did not use them:\n%s", out)
		}
	})

	t.Run("one-file-names-both", func(t *testing.T) {
		f := newFixture(t)
		writeRootReqs(f, "REQ-root-101", "REQ-root-102")
		f.write("test/e2e/system/.rootreq", "REQ-root-101 first reason\nREQ-root-102 second reason\n")
		f.write("test/e2e/system/x_test.go", goFixture("\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"n\", \"true\")\n\t_ = \"REQ-root-101 REQ-root-102\""))
		out, _ := f.report()
		if hasRule(out, "root-user-flag") || hasRule(out, "marker-unused") {
			t.Fatalf("a file naming both ids did not use both lines:\n%s", out)
		}
	})

	t.Run("unnamed-file-reported", func(t *testing.T) {
		f := newFixture(t)
		writeRootReqs(f, "REQ-root-101", "REQ-root-102")
		f.write("test/e2e/system/.rootreq", "REQ-root-101 first reason\nREQ-root-102 second reason\n")
		f.write("test/e2e/system/x_test.go", goFixture("\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"n\", \"true\")"))
		out, _ := f.report()
		if !hasRule(out, "root-user-flag") {
			t.Fatalf("a file naming no id under a .rootreq was exempted:\n%s", out)
		}
	})

	t.Run("marker-comment-does-not-name", func(t *testing.T) {
		f := newFixture(t)
		writeRootReqs(f, "REQ-root-101")
		f.write("test/e2e/system/.rootreq", "REQ-root-101 first reason\n")
		f.write("test/e2e/system/x_test.go", goFixture("\tx := 1 //rootreq:allow REQ-root-101 because\n\t_ = x\n\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"n\", \"true\")"))
		out, _ := f.report()
		if !hasRule(out, "root-user-flag") {
			t.Fatalf("an id in the file's own marker comment named it:\n%s", out)
		}
	})

	t.Run("test-function-name-does-not-name", func(t *testing.T) {
		f := newFixture(t)
		writeRootReqs(f, "REQ-broker-config-118")
		f.write("test/e2e/system/.rootreq", "REQ-broker-config-118 runs as root\n")
		f.write("test/e2e/system/x_test.go", `package e2e

import (
	"os/exec"
	"testing"
)

func TestREQBrokerConfig118(t *testing.T) {}

func use() {
	_ = exec.Command("docker", "exec", "-u", "root", "n", "true")
}
`)
		out, _ := f.report()
		if !hasRule(out, "root-user-flag") {
			t.Fatalf("a test function name named the requirement id:\n%s", out)
		}
	})
}

// TestMarkerAttribution checks that only the most specific valid marker exempts
// a finding, so the less specific ones are reported unused.
func TestMarkerAttribution(t *testing.T) {
	t.Run("file-marker-unused-under-line", func(t *testing.T) {
		f := newFixture(t)
		writeRootReqs(f, "REQ-root-101")
		f.write("test/e2e/system/x_test.go", `//rootreq:file REQ-root-101 file reason

package e2e

import "os/exec"

func use() {
	//rootreq:allow REQ-root-101 line reason
	_ = exec.Command("docker", "exec", "-u", "root", "n", "true")
}
`)
		out, _ := f.report()
		if hasRule(out, "root-user-flag") {
			t.Fatalf("the line marker did not exempt:\n%s", out)
		}
		unused := ruleLines(out, "marker-unused")
		if len(unused) != 1 || !strings.Contains(unused[0], "file reason") {
			t.Fatalf("marker-unused = %q, want the file marker:\n%s", unused, out)
		}
	})

	t.Run("line-beats-file-and-dir", func(t *testing.T) {
		f := newFixture(t)
		writeRootReqs(f, "REQ-root-101", "REQ-root-102")
		f.write("test/e2e/system/.rootreq", "REQ-root-102 dir reason\n")
		f.write("test/e2e/system/x_test.go", `//rootreq:file REQ-root-101 file reason

package e2e

import "os/exec"

func use() {
	_ = "REQ-root-102"
	//rootreq:allow REQ-root-101 line reason
	_ = exec.Command("docker", "exec", "-u", "root", "n", "true")
}
`)
		out, _ := f.report()
		if hasRule(out, "root-user-flag") {
			t.Fatalf("the line marker did not exempt:\n%s", out)
		}
		unused := ruleLines(out, "marker-unused")
		if len(unused) != 2 {
			t.Fatalf("marker-unused = %q, want the file marker and the .rootreq line:\n%s", unused, out)
		}
	})

	t.Run("nested-dir-markers", func(t *testing.T) {
		f := newFixture(t)
		writeRootReqs(f, "REQ-root-101", "REQ-root-102")
		f.write("test/e2e/system/.rootreq", "REQ-root-101 outer reason\n")
		f.write("test/e2e/system/sub/.rootreq", "REQ-root-102 inner reason\n")
		f.write("test/e2e/system/sub/x_test.go", goFixture("\t_ = exec.Command(\"docker\", \"exec\", \"-u\", \"root\", \"n\", \"true\")\n\t_ = \"REQ-root-101 REQ-root-102\""))
		out, _ := f.report()
		if hasRule(out, "root-user-flag") || hasRule(out, "marker-unused") {
			t.Fatalf("the nested .rootreq lines were not both used:\n%s", out)
		}
	})
}

// TestTestMainGuard checks that the D3 TestMain guard with os.Exit is a
// root-guard finding, and that a .rootreq exempts it through the skip line's
// ids.
func TestTestMainGuard(t *testing.T) {
	const guarded = `package e2e

import (
	"fmt"
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	if os.Geteuid() != 0 {
		fmt.Println("skip: test/e2e/system needs root to exercise REQ-root-101; start it as root")
		os.Exit(0)
	}
	os.Exit(m.Run())
}
`
	t.Run("exempted-by-rootreq", func(t *testing.T) {
		f := newFixture(t)
		writeRootReqs(f, "REQ-root-101")
		f.write("test/e2e/system/.rootreq", "REQ-root-101 system needs root\n")
		f.write("test/e2e/system/main_test.go", guarded)
		out, _ := f.report()
		if hasRule(out, "root-guard") {
			t.Fatalf("the D3 guard was not exempted by its .rootreq:\n%s", out)
		}
		if hasRule(out, "marker-unused") {
			t.Fatalf("the .rootreq line was reported unused:\n%s", out)
		}
	})

	t.Run("message-constant-other-file", func(t *testing.T) {
		f := newFixture(t)
		writeRootReqs(f, "REQ-root-101")
		f.write("test/e2e/system/.rootreq", "REQ-root-101 system needs root\n")
		f.write("test/e2e/system/main_test.go", `package e2e

import (
	"fmt"
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	if os.Geteuid() != 0 {
		fmt.Println(skipMessage)
		os.Exit(0)
	}
	os.Exit(m.Run())
}
`)
		f.write("test/e2e/system/skip_test.go", `package e2e

const skipMessage = "skip: test/e2e/system needs root to exercise REQ-root-101; start it as root"
`)
		out, _ := f.report()
		if hasRule(out, "root-guard") {
			t.Fatalf("the D3 guard with a constant message from another file was not exempted:\n%s", out)
		}
		if hasRule(out, "marker-unused") {
			t.Fatalf("the .rootreq line was reported unused:\n%s", out)
		}
	})

	t.Run("message-ids-credit-only-the-guard", func(t *testing.T) {
		f := newFixture(t)
		writeRootReqs(f, "REQ-root-101")
		f.write("test/e2e/system/.rootreq", "REQ-root-101 system needs root\n")
		f.write("test/e2e/system/main_test.go", `package e2e

import (
	"fmt"
	"os"
	"testing"

	"github.com/wangzw/peers/test/e2e/syscontainer"
)

func TestMain(m *testing.M) {
	if os.Geteuid() != 0 {
		fmt.Println("skip: test/e2e/system needs root to exercise REQ-root-101; start it as root")
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func helper(t *testing.T) {
	syscontainer.RunAs(t, "root", nil, "service", "install")
}
`)
		out, _ := f.report()
		if hasRule(out, "root-guard") {
			t.Fatalf("the D3 guard was not exempted by its message ids:\n%s", out)
		}
		// The guard message's id may not exempt another root use in the file.
		if !hasRule(out, "run-as-root") {
			t.Fatalf("a second root use was credited the guard message's ids:\n%s", out)
		}
	})

	t.Run("unmarked", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/system/main_test.go", guarded)
		out, _ := f.report()
		if !hasRule(out, "root-guard") {
			t.Fatalf("the D3 guard without a .rootreq was not reported:\n%s", out)
		}
	})

	t.Run("outside-testmain", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/system/helper_test.go", `package e2e

import (
	"fmt"
	"os"
)

func helper() {
	if os.Geteuid() != 0 {
		fmt.Println("x")
		os.Exit(0)
	}
}
`)
		out, _ := f.report()
		if hasRule(out, "root-guard") {
			t.Fatalf("an os.Exit guard outside TestMain was reported:\n%s", out)
		}
	})

	t.Run("no-exit-or-skip", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/system/main_test.go", `package e2e

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	if os.Geteuid() != 0 {
		ready := true
		_ = ready
	}
	os.Exit(m.Run())
}
`)
		out, _ := f.report()
		if hasRule(out, "root-guard") {
			t.Fatalf("a TestMain if without os.Exit or Skip was reported:\n%s", out)
		}
	})
}

// TestRootUserForms checks that every root user value is judged with
// composeUserRoot, in shell text, Go adjacent literals and Go single literals.
func TestRootUserForms(t *testing.T) {
	shell := []struct {
		name string
		line string
		want bool
	}{
		{"u-colon", "docker exec -u 0:0 c id", true},
		{"user-colon", "docker exec --user 0:0 c id", true},
		{"user-eq-root", "docker exec --user=root:root c id", true},
		{"u-root-colon", "docker exec -u root:root c id", true},
		{"u-glued-zero", "docker exec -u0 c id", true},
		{"u-glued-root", "docker exec -uroot c id", true},
		{"u-peer", "docker exec -u peer c id", false},
		{"u-1000", "docker exec -u 1000:1000 c id", false},
		{"sort-u", "sort -u file", false},
	}
	for _, tc := range shell {
		t.Run("sh/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/u.sh", tc.line+"\n")
			out, _ := f.report()
			if hasRule(out, "root-user-flag") != tc.want {
				t.Fatalf("root-user-flag = %v, want %v:\n%s", hasRule(out, "root-user-flag"), tc.want, out)
			}
		})
	}
	goCases := []struct {
		name string
		body string
		want bool
	}{
		{"adjacent-colon", `_ = exec.Command("docker", "exec", "-u", "0:0", "c", "id")`, true},
		{"adjacent-user", `_ = exec.Command("docker", "exec", "--user", "0:0", "c", "id")`, true},
		{"single-eq", `_ = exec.Command("docker", "exec", "--user=root:root", "c", "id")`, true},
		{"single-glued", `_ = exec.Command("docker", "exec", "-u0", "c", "id")`, true},
		{"single-glued-root", `_ = exec.Command("docker", "exec", "-uroot", "c", "id")`, true},
		{"adjacent-peer", `_ = exec.Command("docker", "exec", "-u", "peer", "c", "id")`, false},
		{"adjacent-1000", `_ = exec.Command("docker", "exec", "--user", "1000:1000", "c", "id")`, false},
	}
	for _, tc := range goCases {
		t.Run("go/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/u_test.go", goFixture("\t"+tc.body))
			out, _ := f.report()
			if hasRule(out, "root-user-flag") != tc.want {
				t.Fatalf("root-user-flag = %v, want %v:\n%s", hasRule(out, "root-user-flag"), tc.want, out)
			}
		})
	}
}

// TestSudoAfterProgram checks that a sudo-family program reached after another
// program that runs its operand is reported, while a word that only names data
// is not.
func TestSudoAfterProgram(t *testing.T) {
	shell := []struct {
		name string
		line string
		want bool
	}{
		{"setsid", "setsid sudo true", true},
		{"stdbuf", "stdbuf -oL sudo true", true},
		{"find-exec", "find . -exec sudo true {} ';'", true},
		{"grep", "grep sudo f", false},
		{"echo", "echo sudo", false},
	}
	for _, tc := range shell {
		t.Run("sh/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/s.sh", tc.line+"\n")
			out, _ := f.report()
			if hasRule(out, "sudo") != tc.want {
				t.Fatalf("sudo = %v, want %v:\n%s", hasRule(out, "sudo"), tc.want, out)
			}
		})
	}
	goCases := []struct {
		name string
		body string
		want bool
	}{
		{"env", `_ = exec.Command("env", "sudo", "true")`, true},
		{"timeout-table", `_ = []string{"timeout", "5", "sudo", "true"}`, true},
		{"setsid-table", `_ = []string{"setsid", "sudo", "true"}`, true},
		{"find-table", `_ = []string{"find", ".", "-exec", "sudo", "true", "{}", ";"}`, true},
		// A sudo-family word at any position of a Go call's argument list with
		// another word after it is a finding, as origin/main reports it.
		{"run-install-script", `_ = runInstallScriptAs(t, "peer", nil, "/", "sudo", "-n", "x")`, true},
		{"runas-after-account", `_ = syscontainer.RunAs(t, "peer", nil, "sudo", "true")`, true},
		{"ssh-sudo", `_ = exec.Command("ssh", "h", "sudo", "x")`, true},
		{"docker-compose-exec-sudo", `_ = exec.Command("docker", "compose", "-f", "f.yaml", "exec", "svc", "sudo", "x")`, true},
		{"grep", `_ = exec.Command("grep", "sudo", "f")`, true},
		{"apt-get", `_ = exec.Command("apt-get", "install", "sudo")`, true},
		// A word that only names data stays accepted in a []string table.
		{"grep-table", `_ = []string{"grep", "sudo", "f"}`, false},
		{"apt-get-table", `_ = []string{"apt-get", "install", "sudo"}`, false},
		// A sudo-prefixed message in a struct table is data, not a command.
		{"sudo-u-message-table", `_ = []struct{ want string }{{want: "sudo -u bob failed"}}`, false},
	}
	for _, tc := range goCases {
		t.Run("go/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/s_test.go", goFixture("\t"+tc.body))
			out, _ := f.report()
			if hasRule(out, "sudo") != tc.want {
				t.Fatalf("sudo = %v, want %v:\n%s", hasRule(out, "sudo"), tc.want, out)
			}
		})
	}
	t.Run("dockerfile-package", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/Dockerfile", "FROM debian\nRUN apt-get install -y sudo\n")
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("a package named sudo was reported:\n%s", out)
		}
	})
}

// TestSudoInVariable checks that a local variable holding a privilege program
// is reported only where it runs a command, and that a sudo-prefixed message is
// data.
func TestSudoInVariable(t *testing.T) {
	goCases := []struct {
		name string
		body string
		want bool
	}{
		{"command-arg", "\tname := \"sudo\"\n\t_ = exec.Command(name, \"true\")", true},
		{"var-decl", "\tvar name = \"sudo\"\n\t_ = exec.Command(name, \"true\")", true},
		{"script-c", "\tinner := \"sudo \" + \"true\"\n\t_ = exec.Command(\"script\", \"-c\", inner)", true},
		{"sh-c", "\tinner := \"sudo \" + \"true\"\n\t_ = exec.Command(\"sh\", \"-c\", inner)", true},
		{"table-sh-c", "\tinner := \"sudo \" + \"true\"\n\t_ = []string{\"sh\", \"-c\", inner}", true},
		// A variable assigned a privilege program inside a sh -c operand is a
		// command, as it is in a script file.
		{"go-sh-c-variable", "\t_ = exec.Command(\"sh\", \"-c\", \"PRIV=sudo; $PRIV true\")", true},
		// script -qec runs its operand as a shell too, so a Sprintf that builds
		// the operand is classified like a sh -c script.
		{"script-qec-sprintf", "\tinner := fmt.Sprintf(\"sudo %s\", \"true\")\n\t_ = exec.Command(\"script\", \"-qec\", inner, \"/dev/null\")", true},
	}
	for _, tc := range goCases {
		t.Run("go/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/v_test.go", goFixture(tc.body))
			out, _ := f.report()
			if hasRule(out, "sudo") != tc.want {
				t.Fatalf("sudo = %v, want %v:\n%s", hasRule(out, "sudo"), tc.want, out)
			}
		})
	}

	t.Run("go/message-data", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/msg_test.go", `package e2e

import (
	"strings"
	"testing"
)

func f(t *testing.T) {
	msg := "sudo " + "true"
	if strings.HasSuffix("x", msg) {
		t.Log("x")
	}
	t.Errorf("%s", "sudo -u bob true")
}
`)
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("a sudo-prefixed message was reported:\n%s", out)
		}
	})

	shell := []struct {
		name string
		src  string
		want bool
	}{
		{"assigned-upper", "SUDO=sudo\n$SUDO true\n", true},
		{"expansion-upper", "${SUDO} true\n", true},
		{"assigned-var", "PRIV=sudo\n$PRIV true\n", true},
		{"message-arg", "msg=\"sudo true\"\necho \"$msg\"\n", false},
	}
	for _, tc := range shell {
		t.Run("sh/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/v.sh", tc.src)
			out, _ := f.report()
			if hasRule(out, "sudo") != tc.want {
				t.Fatalf("sudo = %v, want %v:\n%s", hasRule(out, "sudo"), tc.want, out)
			}
		})
	}

	t.Run("workflow-variable", func(t *testing.T) {
		f := newFixture(t)
		f.write(".github/workflows/x.yml", `name: x
on: [push]
jobs:
  b:
    runs-on: ubuntu-latest
    steps:
      - run: |
          PRIV=sudo
          $PRIV true
`)
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("a workflow run block that expands PRIV=sudo was not reported:\n%s", out)
		}
	})

	t.Run("dockerfile-variable", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/Dockerfile", "FROM debian\nRUN PRIV=sudo; $PRIV true\n")
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("a Dockerfile RUN that expands PRIV=sudo was not reported:\n%s", out)
		}
	})

	t.Run("compose-variable", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/compose.yaml", "services:\n  s:\n    image: x\n    command: \"PRIV=sudo; $PRIV true\"\n")
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("a compose command that expands PRIV=sudo was not reported:\n%s", out)
		}
	})

	// Compose interpolates a single $ itself and gives the shell a $$ as one
	// literal $, so a privilege program spelled either way still runs.
	composeEscapes := []struct {
		name string
		src  string
	}{
		{"double-dollar-program", "services:\n  s:\n    image: x\n    command: \"$$SUDO true\"\n"},
		{"double-dollar-variable", "services:\n  s:\n    image: x\n    command: \"PRIV=sudo; $$PRIV true\"\n"},
		{"double-dollar-shell-sequence", "services:\n  s:\n    image: x\n    command: [\"sh\", \"-c\", \"PRIV=sudo; $$PRIV true\"]\n"},
	}
	for _, tc := range composeEscapes {
		t.Run("compose/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/compose.yaml", tc.src)
			out, _ := f.report()
			if !hasRule(out, "sudo") {
				t.Fatalf("a compose command that escapes the dollar of a privilege program was not reported:\n%s", out)
			}
		})
	}

	makeCases := []struct {
		name string
		src  string
	}{
		// make collapses $$ to one $ before the shell runs the recipe.
		{"double-dollar", "all:\n\t$$SUDO true\n"},
		{"assigned-double", "all:\n\tSUDO=sudo; $$SUDO true\n"},
		// A make variable assigned a privilege program is the program it runs.
		{"make-var", "SUDO ?= sudo\nall:\n\t$(SUDO) true\n"},
		{"assigned-other", "all:\n\tPRIV=sudo\n\t$$PRIV true\n"},
	}
	for _, tc := range makeCases {
		t.Run("make/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("build/rules.mk", tc.src)
			out, _ := f.report()
			if !hasRule(out, "sudo") {
				t.Fatalf("a make recipe that runs sudo through a variable was not reported:\n%s", out)
			}
		})
	}
}

// TestExecDefaultUser checks that an exec naming no account is a finding,
// unless the account is given or the target is a compose service that runs as
// an ordinary account.
func TestExecDefaultUser(t *testing.T) {
	shell := []struct {
		name string
		line string
		want bool
	}{
		{"docker-exec", "docker exec c id", true},
		{"docker-container-exec", "docker container exec c id", true},
		{"compose-exec", "docker compose -f f.yaml exec -T svc id", true},
		{"with-u", "docker exec -u peer c id", false},
		{"with-user-eq", "docker exec --user=peer c id", false},
	}
	for _, tc := range shell {
		t.Run("sh/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/e.sh", tc.line+"\n")
			out, _ := f.report()
			if hasRule(out, "exec-default-user") != tc.want {
				t.Fatalf("exec-default-user = %v, want %v:\n%s", hasRule(out, "exec-default-user"), tc.want, out)
			}
		})
	}
	goCases := []struct {
		name string
		body string
		want bool
	}{
		{"composeArgs", `_ = composeArgs("exec", "-T", service, "id")`, true},
		{"run", `_ = run("exec", id, "systemctl")`, true},
		{"append", `_ = append(args, "exec", "-T")`, false},
		{"with-u", `_ = composeArgs("exec", "-T", "-u", "peer", service, "id")`, false},
		// A docker exec the Go call runs reaches the same default-user judgment
		// as a shell exec, whether the word list starts with docker or the call
		// forwards its arguments after a non-string one.
		{"command-docker-exec", `_ = exec.Command("docker", "exec", "c", "id")`, true},
		{"commandcontext-compose-exec", `_ = exec.CommandContext(ctx, "docker", "compose", "-f", "f.yaml", "exec", "-T", "svc", "id")`, true},
		{"compose-helper", `_ = h.compose(t, "exec", "svc", "id")`, true},
		{"command-docker-exec-with-u", `_ = exec.Command("docker", "exec", "-u", "peer", "c", "id")`, false},
	}
	for _, tc := range goCases {
		t.Run("go/"+tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.write("test/e2e/case/e_test.go", goFixture("\t"+tc.body))
			out, _ := f.report()
			if hasRule(out, "exec-default-user") != tc.want {
				t.Fatalf("exec-default-user = %v, want %v:\n%s", hasRule(out, "exec-default-user"), tc.want, out)
			}
		})
	}

	t.Run("compose-service-nonroot", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/compose/svc.yaml", "services:\n  hosta:\n    image: x\n    user: \"1000:1000\"\n")
		f.write("test/e2e/case/e_test.go", goFixture("\t_ = composeArgs(\"exec\", \"-T\", \"hosta\", \"id\")"))
		out, _ := f.report()
		if hasRule(out, "exec-default-user") {
			t.Fatalf("an exec into a non-root service was reported:\n%s", out)
		}
	})
	t.Run("image-only-service", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/compose/svc.yaml", "services:\n  imageonly:\n    image: y\n")
		f.write("test/e2e/case/e_test.go", goFixture("\t_ = composeArgs(\"exec\", \"-T\", \"imageonly\", \"id\")"))
		out, _ := f.report()
		if !hasRule(out, "exec-default-user") {
			t.Fatalf("an exec into an image-only service was not reported:\n%s", out)
		}
	})
	t.Run("compose-interpolated-user", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/compose/svc.yaml", "services:\n  interp:\n    image: x\n    user: \"${RUN_AS}\"\n")
		f.write("test/e2e/case/e_test.go", goFixture("\t_ = composeArgs(\"exec\", \"-T\", \"interp\", \"id\")"))
		out, _ := f.report()
		if !hasRule(out, "exec-default-user") {
			t.Fatalf("an exec into a service whose user identity is unreadable was not reported:\n%s", out)
		}
	})
	t.Run("compose-service-merge", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/compose/a.yaml", "services:\n  svc:\n    image: x\n    user: \"1000:1000\"\n")
		f.write("test/e2e/compose/b.yaml", "services:\n  svc:\n    image: y\n")
		f.write("test/e2e/case/e_test.go", goFixture("\t_ = composeArgs(\"exec\", \"-T\", \"svc\", \"id\")"))
		out, _ := f.report()
		if !hasRule(out, "exec-default-user") {
			t.Fatalf("a service whose other definition is root was counted non-root:\n%s", out)
		}
	})
	t.Run("compose-build-nonroot-user", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/compose/c.yaml", "services:\n  built:\n    build:\n      context: .\n      dockerfile: Dockerfile.built\n")
		f.write("test/e2e/compose/Dockerfile.built", "FROM debian\nUSER peer\n")
		f.write("test/e2e/case/e_test.go", goFixture("\t_ = composeArgs(\"exec\", \"-T\", \"built\", \"id\")"))
		out, _ := f.report()
		if hasRule(out, "exec-default-user") {
			t.Fatalf("an exec into a build service whose image ends as an ordinary account was reported:\n%s", out)
		}
	})
}

// TestScanScope covers the files the scan reaches beyond test code.
func TestScanScope(t *testing.T) {
	t.Run("testenv-build-tag", func(t *testing.T) {
		cases := []struct {
			name string
			tag  string
			want bool
		}{
			{"plain", "//go:build peers_testenv", true},
			{"and-linux", "//go:build peers_testenv && linux", true},
			{"negated", "//go:build !peers_testenv", false},
			{"other-tag", "//go:build linux", false},
			{"or-linux", "//go:build peers_testenv || linux", false},
			{"negated-other", "//go:build !linux", false},
			{"negated-darwin", "//go:build !darwin", false},
			{"and-not-windows", "//go:build peers_testenv && !windows", true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				f := newFixture(t)
				f.write("internal/x/hooks.go", tc.tag+"\n\npackage x\n\nimport \"os/exec\"\n\nfunc f() { _ = exec.Command(\"sudo\", \"true\") }\n")
				out, _ := f.report()
				if hasRule(out, "sudo") != tc.want {
					t.Fatalf("sudo = %v, want %v:\n%s", hasRule(out, "sudo"), tc.want, out)
				}
			})
		}
	})

	t.Run("make-include", func(t *testing.T) {
		f := newFixture(t)
		f.write("build/flags.mk", "all:\n\tsudo true\n")
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("a .mk recipe was not scanned:\n%s", out)
		}
	})

	t.Run("make-only-form", func(t *testing.T) {
		// $$SUDO is make text a shell scanner cannot read; only a make recipe
		// scan collapses it to $SUDO.
		f := newFixture(t)
		f.write("build/flags.mk", "all:\n\t$$SUDO true\n")
		out, _ := f.report()
		if !hasRule(out, "sudo") {
			t.Fatalf("a .mk recipe was not scanned as a make recipe:\n%s", out)
		}
	})

	t.Run("bash-and-containerfile", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/case/x.bash", "sudo true\n")
		f.write("test/e2e/case/Containerfile", "FROM scratch\nUSER root\n")
		out, _ := f.report()
		if !hasRule(out, "sudo") || !hasRule(out, "dockerfile-user-root") {
			t.Fatalf("a .bash or Containerfile under test was not scanned:\n%s", out)
		}
	})

	t.Run("makefile-scripts", func(t *testing.T) {
		f := newFixture(t)
		f.write("Makefile", "lint:\n\t./scripts/qux\n\ncustom:\n\t./scripts/qux2\n\ntest:\n\tgo run ./scripts/foo\n\tbash scripts/bar.sh\n\t# go run ./scripts/baz\n")
		f.write("scripts/foo/main.go", "package main\n\nimport \"os/exec\"\n\nfunc main() { _ = exec.Command(\"sudo\", \"true\") }\n")
		f.write("scripts/bar.sh", "sudo true\n")
		f.write("scripts/baz/main.go", "package main\n\nimport \"os/exec\"\n\nfunc main() { _ = exec.Command(\"sudo\", \"true\") }\n")
		f.write("scripts/qux2/main.go", "package main\n\nimport \"os/exec\"\n\nfunc main() { _ = exec.Command(\"sudo\", \"true\") }\n")
		out, _ := f.report()
		lines := ruleLines(out, "sudo")
		if len(lines) != 2 {
			t.Fatalf("sudo = %q, want only scripts/foo and scripts/bar:\n%s", lines, out)
		}
	})

	t.Run("stays-out", func(t *testing.T) {
		f := newFixture(t)
		f.write("test/e2e/data/fixture.py", "sudo true\n")
		f.write("test/e2e/data/notes.txtar", "sudo true\n")
		f.write("test/e2e/testdata/x.sh", "sudo true\n")
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("a .py, .txtar or testdata file was scanned:\n%s", out)
		}
	})

	t.Run("testdata-testenv-stays-out", func(t *testing.T) {
		// A testenv-only Go file under testdata/ is still a testdata file.
		f := newFixture(t)
		f.write("internal/x/testdata/hooks.go", "//go:build peers_testenv\n\npackage x\n\nimport \"os/exec\"\n\nfunc f() { _ = exec.Command(\"sudo\", \"true\") }\n")
		out, _ := f.report()
		if hasRule(out, "sudo") {
			t.Fatalf("a testenv file under testdata was scanned:\n%s", out)
		}
	})
}

// repositoryRoot walks up from the test's working directory, which go test sets
// to the package directory, to the directory holding go.mod.
func repositoryRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("get current directory: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("no go.mod above %s", dir)
		}
		dir = parent
	}
}

// TestMakefileTestScriptRefs checks that the root Makefile's test and e2e
// targets still name the scripts/ paths they named before their recipes moved
// to the gate-NAME bodies. The set is the one 700b9e028's Makefile named.
func TestMakefileTestScriptRefs(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(repositoryRoot(t), "Makefile"))
	if err != nil {
		t.Fatalf("reading the Makefile: %v", err)
	}
	got := makefileTestScriptRefs(string(data))
	slices.Sort(got)
	got = slices.Compact(got)
	want := []string{
		"./scripts/e2e-shards",
		"./scripts/tempdir-run",
		"./scripts/test-scope",
		"./scripts/testreport",
		"scripts/e2e-shards/e2e-full-tier.txt",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the root Makefile's test and e2e targets name %q, want %q", got, want)
	}
}

// TestNonTestBodyIsNotScanned checks that only the body of a public test or e2e
// target is scanned, not every _NAME body.
func TestNonTestBodyIsNotScanned(t *testing.T) {
	f := newFixture(t)
	f.write("Makefile", "lint:\n\t+$(MAKE) --no-print-directory gate-lint\n\n_lint:\n\tsudo -n true\n")
	out, _ := f.report()
	if hasRule(out, "sudo") {
		t.Fatalf("a non-test body was scanned:\n%s", out)
	}
}

// reportPython writes one Python file and returns the report.
func reportPython(t *testing.T, body string) string {
	t.Helper()
	f := newFixture(t)
	f.write("sdk/python/tests/test_case.py", body)
	out, _ := f.report()
	return out
}

// reportTypeScript writes one TypeScript file and returns the report.
func reportTypeScript(t *testing.T, body string) string {
	t.Helper()
	f := newFixture(t)
	f.write("sdk/typescript/test/case.test.ts", body)
	out, _ := f.report()
	return out
}

func TestLanguageInScope(t *testing.T) {
	covered := []string{
		"sdk/python/tests/test_x.py",
		"sdk/python/tests/sub/test_x.py",
		"sdk/typescript/test/x.test.ts",
		"test/conformance/drivers/python/driver.py",
		"test/conformance/drivers/typescript/driver.ts",
		"sdk/python/src/peers/testing.py",
		"sdk/typescript/src/testing.ts",
	}
	for _, rel := range covered {
		if !inScope(rel) {
			t.Errorf("inScope(%q) = false, want true", rel)
		}
	}
	uncovered := []string{
		"sdk/python/src/peers/x.py",
		"sdk/typescript/src/x.ts",
		"test/conformance/scenario.py",
		"test/e2e/x.py",
	}
	for _, rel := range uncovered {
		if inScope(rel) {
			t.Errorf("inScope(%q) = true, want false", rel)
		}
	}
}

func TestLanguageSkipSet(t *testing.T) {
	skipped := []string{
		"sdk/typescript/node_modules/x",
		"sdk/python/.venv/lib/x",
		"sdk/python/tests/__pycache__/x",
		"sdk/python/dist/x",
		"sdk/python/htmlcov/x",
		"sdk/typescript/dist/x",
		"sdk/typescript/build/x",
		"sdk/typescript/prebuilds/x",
		"sdk/typescript/coverage/x",
	}
	for _, rel := range skipped {
		if !skipPath(rel) {
			t.Errorf("skipPath(%q) = false, want true", rel)
		}
	}
	for _, rel := range []string{"sdk/python/tests/test_x.py", "sdk/typescript/src/x.ts"} {
		if skipPath(rel) {
			t.Errorf("skipPath(%q) = true, want false", rel)
		}
	}
}

func TestPythonPrivilegeRules(t *testing.T) {
	tests := []struct {
		name string
		body string
		rule string
	}{
		{"network", "import subprocess\nsubprocess.run([\"iptables\", \"-L\"])\n", "network-command"},
		{"ip", "import subprocess\nsubprocess.run([\"ip\", \"route\", \"add\", \"default\"])\n", "ip-network-change"},
		{"ss", "import subprocess\nsubprocess.run([\"ss\", \"-K\", \"dst\", \"1.2.3.4\"])\n", "ss-kill"},
		{"sudo-argv", "import subprocess\nsubprocess.run([\"sudo\", \"true\"])\n", "sudo"},
		{"sudo-shell", "import os\nos.system(\"sudo true\")\n", "sudo"},
		{"shell-true", "import subprocess\nsubprocess.run(\"iptables -L\", shell=True)\n", "network-command"},
		{"privileged", "import subprocess\nsubprocess.run([\"docker\", \"run\", \"--privileged\", \"x\"])\n", "privileged-flag"},
		{"network-host", "import subprocess\nsubprocess.run([\"docker\", \"run\", \"--network\", \"host\", \"x\"])\n", "network-mode-host"},
		{"cap-add", "import subprocess\nsubprocess.run([\"docker\", \"run\", \"--cap-add\", \"NET_ADMIN\", \"x\"])\n", "cap-add-network"},
		{"sysctl", "import subprocess\nsubprocess.run([\"docker\", \"run\", \"--sysctl\", \"net.ipv4.ip_forward=1\", \"x\"])\n", "sysctl-flag"},
		{"root-user", "import subprocess\nsubprocess.run([\"docker\", \"run\", \"-u\", \"0\", \"x\"])\n", "root-user-flag"},
		{"capture-import", "import scapy\n", "packet-capture"},
		{"capture-socket", "import socket\nsocket.socket(socket.AF_PACKET, socket.SOCK_RAW)\n", "packet-capture"},
		{"root-syscall", "import os\nos.setuid(0)\n", "root-syscall"},
		{"root-guard", "import os\n\ndef test_x():\n    if os.geteuid() != 0:\n        pytest.skip(\"needs root\")\n", "root-guard"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			out := reportPython(t, tc.body)
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing:\n%s", tc.rule, out)
			}
		})
	}
}

func TestPythonGuardSkippingRootIsNotAFinding(t *testing.T) {
	out := reportPython(t, "import os\n\ndef test_x():\n    if os.geteuid() == 0:\n        pytest.skip(\"root\")\n")
	if hasRule(out, "root-guard") {
		t.Fatalf("a guard that skips when root was reported:\n%s", out)
	}
}

func TestTypeScriptPrivilegeRules(t *testing.T) {
	const imports = "import { spawn, exec, execSync } from \"node:child_process\";\n\n"
	tests := []struct {
		name string
		body string
		rule string
	}{
		{"network", "spawn(\"iptables\", [\"-L\"]);\n", "network-command"},
		{"ip", "spawn(\"ip\", [\"route\", \"add\", \"default\"]);\n", "ip-network-change"},
		{"ss", "spawn(\"ss\", [\"-K\", \"dst\", \"1.2.3.4\"]);\n", "ss-kill"},
		{"sudo-argv", "spawn(\"sudo\", [\"true\"]);\n", "sudo"},
		{"sudo-shell", "exec(\"sudo true\");\n", "sudo"},
		{"shell", "execSync(\"iptables -L\");\n", "network-command"},
		{"privileged", "spawn(\"docker\", [\"run\", \"--privileged\", \"x\"]);\n", "privileged-flag"},
		{"network-host", "spawn(\"docker\", [\"run\", \"--network\", \"host\", \"x\"]);\n", "network-mode-host"},
		{"capture-import", "", "packet-capture"},
		{"root-syscall", "process.setuid(0);\n", "root-syscall"},
		{"root-guard", "if (process.geteuid() !== 0) {\n  process.exit(1);\n}\n", "root-guard"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			body := imports + tc.body
			if tc.name == "capture-import" {
				body = "import * as pcap from \"pcap\";\n"
			}
			out := reportTypeScript(t, body)
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing:\n%s", tc.rule, out)
			}
		})
	}
}

func TestTypeScriptGuardSkippingRootIsNotAFinding(t *testing.T) {
	out := reportTypeScript(t, "if (process.geteuid() === 0) {\n  return;\n}\n")
	if hasRule(out, "root-guard") {
		t.Fatalf("a guard that skips when root was reported:\n%s", out)
	}
}

func TestPythonLanguageFalsePositives(t *testing.T) {
	const body = `import subprocess
subprocess.run(["iptables-lite", "-L"])
subprocess.run(["ip", "addr", "show"])
subprocess.run(["ss", "-t"])
subprocess.run(["docker", "run", "x"])
`
	out := reportPython(t, body)
	for _, rule := range []string{"network-command", "ip-network-change", "ss-kill", "sudo"} {
		if hasRule(out, rule) {
			t.Errorf("%s reported for a clean call:\n%s", rule, out)
		}
	}
}

func TestLanguageMarkersExemptRootUses(t *testing.T) {
	t.Run("python-line", func(t *testing.T) {
		out := reportPython(t, "import os\n\n# rootreq:allow "+testReq+" "+testReason+"\nos.setuid(0)\n")
		if hasRule(out, "root-syscall") {
			t.Fatalf("the line marker left the root syscall:\n%s", out)
		}
	})
	t.Run("python-file", func(t *testing.T) {
		out := reportPython(t, "# rootreq:file "+testReq+" "+testReason+"\nimport os\nos.setuid(0)\n")
		if hasRule(out, "root-syscall") {
			t.Fatalf("the file marker left the root syscall:\n%s", out)
		}
	})
	t.Run("typescript-line", func(t *testing.T) {
		out := reportTypeScript(t, "//rootreq:allow "+testReq+" "+testReason+"\nprocess.setuid(0);\n")
		if hasRule(out, "root-syscall") {
			t.Fatalf("the line marker left the root syscall:\n%s", out)
		}
	})
	t.Run("typescript-file", func(t *testing.T) {
		out := reportTypeScript(t, "//rootreq:file "+testReq+" "+testReason+"\nprocess.setuid(0);\n")
		if hasRule(out, "root-syscall") {
			t.Fatalf("the file marker left the root syscall:\n%s", out)
		}
	})
}

func TestLanguageMarkersDoNotExemptNetworkOrSudo(t *testing.T) {
	t.Run("python", func(t *testing.T) {
		out := reportPython(t, "import subprocess\n\n# rootreq:allow "+testReq+" "+testReason+"\nsubprocess.run([\"iptables\", \"-L\"])\n")
		if !hasRule(out, "network-command") {
			t.Fatalf("the marker exempted a network command:\n%s", out)
		}
		out = reportPython(t, "import subprocess\n\n# rootreq:allow "+testReq+" "+testReason+"\nsubprocess.run([\"sudo\", \"true\"])\n")
		if !hasRule(out, "sudo") {
			t.Fatalf("the marker exempted a sudo call:\n%s", out)
		}
	})
	t.Run("typescript", func(t *testing.T) {
		out := reportTypeScript(t, "import { spawn } from \"node:child_process\";\n\n//rootreq:allow "+testReq+" "+testReason+"\nspawn(\"sudo\", [\"true\"]);\n")
		if !hasRule(out, "sudo") {
			t.Fatalf("the marker exempted a sudo call:\n%s", out)
		}
	})
}

func TestLanguageMarkerProblems(t *testing.T) {
	t.Run("bare", func(t *testing.T) {
		out := reportPython(t, "# rootreq:allow\nimport os\nos.setuid(0)\n")
		if !hasRule(out, "marker-no-reason") {
			t.Fatalf("a bare marker was not reported:\n%s", out)
		}
	})
	t.Run("unused", func(t *testing.T) {
		out := reportPython(t, "# rootreq:allow "+testReq+" "+testReason+"\nprint(\"ok\")\n")
		if !hasRule(out, "marker-unused") {
			t.Fatalf("an unused marker was not reported:\n%s", out)
		}
	})
	t.Run("unknown-requirement", func(t *testing.T) {
		out := reportTypeScript(t, "//rootreq:allow REQ-test-999 "+testReason+"\nprocess.setuid(0);\n")
		if !hasRule(out, "marker-unknown-req") {
			t.Fatalf("an unknown requirement was not reported:\n%s", out)
		}
	})
	t.Run("non-root-requirement", func(t *testing.T) {
		out := reportTypeScript(t, "//rootreq:allow REQ-test-002 "+testReason+"\nprocess.setuid(0);\n")
		if !hasRule(out, "marker-req-not-root") {
			t.Fatalf("a requirement that does not say root was not reported:\n%s", out)
		}
	})
	t.Run("empty-reason", func(t *testing.T) {
		out := reportPython(t, "# rootreq:allow "+testReq+"\nprocess_setuid()\n")
		if !hasRule(out, "marker-no-reason") {
			t.Fatalf("a marker with no reason was not reported:\n%s", out)
		}
	})
}

func TestLanguageListLiterals(t *testing.T) {
	if out := reportPython(t, "commands = [\"sudo\", \"true\"]\n"); !hasRule(out, "sudo") {
		t.Fatalf("a Python command list was not classified:\n%s", out)
	}
	if out := reportTypeScript(t, "const commands = [\"sudo\", \"true\"];\n"); !hasRule(out, "sudo") {
		t.Fatalf("a TypeScript command array was not classified:\n%s", out)
	}
}

func TestDirMarkerCoversAPythonDriver(t *testing.T) {
	f := newFixture(t)
	rel := "test/conformance/drivers/python/driver.py"
	f.write(rel, "# exercises "+testReq+"\nimport os\nos.setuid(0)\n")
	f.write("test/conformance/drivers/python/.rootreq", testReq+" "+testReason+"\n")
	out, _ := f.report()
	if hasRule(out, "root-syscall") {
		t.Fatalf("the directory marker did not cover the Python file:\n%s", out)
	}
}

func TestTypeScriptStrictRootForms(t *testing.T) {
	cases := []struct {
		name string
		body string
		rule string
	}{
		{"optional-guard", "if (process.geteuid?.() !== 0) {\n  return;\n}\n", "root-guard"},
		{"nonnull-guard", "if (process.geteuid!() !== 0) {\n  return;\n}\n", "root-guard"},
		{"getuid-guard", "if (process.getuid?.() !== 0) {\n  return;\n}\n", "root-guard"},
		{"optional-syscall", "process.setuid?.(0);\n", "root-syscall"},
		{"nonnull-syscall", "process.setuid!(0);\n", "root-syscall"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := reportTypeScript(t, tc.body)
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing:\n%s", tc.rule, out)
			}
		})
	}
	if out := reportTypeScript(t, "if (process.geteuid?.() === 0) {\n  return;\n}\n"); hasRule(out, "root-guard") {
		t.Fatalf("a guard that skips when root was reported:\n%s", out)
	}
}

func TestPythonGuardsBeyondIf(t *testing.T) {
	cases := []struct {
		name string
		body string
		rule string
	}{
		{"skipif-euid", "import os\nimport pytest\n\n@pytest.mark.skipif(os.geteuid() != 0, reason=\"needs root\")\ndef test_x():\n    pass\n", "root-guard"},
		{"skipif-uid", "import os\nimport pytest\n\n@pytest.mark.skipif(os.getuid() != 0, reason=\"needs root\")\ndef test_x():\n    pass\n", "root-guard"},
		{"pytestmark", "import os\nimport pytest\n\npytestmark = pytest.mark.skipif(os.geteuid() != 0, reason=\"needs root\")\n", "root-guard"},
		{"if-uid", "import os\n\ndef test_x():\n    if os.getuid() != 0:\n        pytest.skip(\"needs root\")\n", "root-guard"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := reportPython(t, tc.body)
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing:\n%s", tc.rule, out)
			}
		})
	}
	out := reportPython(t, "import os\nimport pytest\n\n@pytest.mark.skipif(os.geteuid() == 0, reason=\"root\")\ndef test_x():\n    pass\n")
	if hasRule(out, "root-guard") {
		t.Fatalf("a skipif that skips when root was reported:\n%s", out)
	}
}

func TestFileMarkerNeedsFirstCommentBlock(t *testing.T) {
	if out := reportPython(t, "import os\n# rootreq:file "+testReq+" "+testReason+"\nos.setuid(0)\n"); !hasRule(out, "root-syscall") {
		t.Fatalf("a Python file marker after an import exempted:\n%s", out)
	}
	if out := reportTypeScript(t, "import \"node:fs\";\n//rootreq:file "+testReq+" "+testReason+"\nprocess.setuid(0);\n"); !hasRule(out, "root-syscall") {
		t.Fatalf("a TypeScript file marker after an import exempted:\n%s", out)
	}
	if out := reportTypeScript(t, "// a header\n\n//rootreq:file "+testReq+" "+testReason+"\nprocess.setuid(0);\n"); !hasRule(out, "root-syscall") {
		t.Fatalf("a second-block file marker exempted:\n%s", out)
	}
}

func TestSubprocessImportForms(t *testing.T) {
	cases := []struct {
		name string
		body string
		rule string
	}{
		{"from-import", "from subprocess import run\nrun(\"sudo true\", shell=True)\n", "sudo"},
		{"module-alias", "import subprocess as sp\nsp.run(\"iptables -L\", shell=True)\n", "network-command"},
		{"function-alias", "from subprocess import run as r\nr([\"sudo\", name])\n", "sudo"},
		{"parenthesized", "from subprocess import (\n    run,\n)\nrun(\"sudo true\", shell=True)\n", "sudo"},
		{"os-system", "from os import system\nsystem(\"iptables -L\")\n", "network-command"},
		{"asyncio-shell", "from asyncio import create_subprocess_shell\ncreate_subprocess_shell(\"iptables -L\")\n", "network-command"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := reportPython(t, tc.body)
			if !hasRule(out, tc.rule) {
				t.Fatalf("%s missing:\n%s", tc.rule, out)
			}
		})
	}
}

// TestTypeScriptImportSpansStatements checks that an earlier side-effect
// import, comment word or const does not swallow the real import.
func TestTypeScriptImportSpansStatements(t *testing.T) {
	cases := map[string]string{
		"side-effect": "import \"./setup\";\nimport { execSync } from \"node:child_process\";\n\nexecSync(\"sudo true\");\n",
		"comment":     "// Tests import the SDK here.\nimport { execSync } from \"node:child_process\";\n\nexecSync(\"sudo true\");\n",
		"require":     "const TIMEOUT = 5000;\nconst { execSync } = require(\"node:child_process\");\n\nexecSync(\"sudo true\");\n",
	}
	for name, src := range cases {
		t.Run(name, func(t *testing.T) {
			out := reportTypeScript(t, src)
			if !hasRule(out, "sudo") {
				t.Fatalf("sudo missing:\n%s", out)
			}
		})
	}
}

// TestPythonGuardComparisons checks the comparison adjacent to the geteuid
// call, the skip forms and multi-line decorators.
func TestPythonGuardComparisons(t *testing.T) {
	notReported := map[string]string{
		"platform-inequality": "import os\nimport pytest\n\n@pytest.mark.skipif(sys.platform != \"linux\" or os.geteuid() == 0, reason=\"r\")\ndef test_x():\n    pass\n",
		"reason-inequality":   "import os\nimport pytest\n\n@pytest.mark.skipif(os.geteuid() == 0, reason=\"uid > 0\")\ndef test_x():\n    pass\n",
	}
	for name, src := range notReported {
		t.Run("not-"+name, func(t *testing.T) {
			if out := reportPython(t, src); hasRule(out, "root-guard") {
				t.Fatalf("root-guard reported for a skip when root:\n%s", out)
			}
		})
	}
	reported := map[string]string{
		"multiline-skipif":     "import os\nimport pytest\n\n@pytest.mark.skipif(\n    os.geteuid() != 0,\n    reason=\"needs root\",\n)\ndef test_x():\n    pass\n",
		"multiline-pytestmark": "import os\nimport pytest\n\npytestmark = pytest.mark.skipif(\n    os.geteuid() != 0,\n    reason=\"needs root\",\n)\n",
		"skipunless":           "import os\nimport unittest\n\n@unittest.skipUnless(os.geteuid() == 0, \"needs root\")\ndef test_x():\n    pass\n",
	}
	for name, src := range reported {
		t.Run(name, func(t *testing.T) {
			out := reportPython(t, src)
			if !hasRule(out, "root-guard") {
				t.Fatalf("root-guard missing:\n%s", out)
			}
		})
	}
}

func TestPythonGuardReversedComparisons(t *testing.T) {
	reported := map[string]string{
		"if":        "import os\nimport pytest\n\ndef test_x():\n    if 0 != os.geteuid():\n        pytest.skip(\"needs root\")\n",
		"skipif":    "import os\nimport pytest\n\n@pytest.mark.skipif(0 != os.geteuid(), reason=\"r\")\ndef test_x():\n    pass\n",
		"less-than": "import os\nimport pytest\n\n@pytest.mark.skipif(0 < os.geteuid(), reason=\"r\")\ndef test_x():\n    pass\n",
	}
	for name, src := range reported {
		t.Run(name, func(t *testing.T) {
			if out := reportPython(t, src); !hasRule(out, "root-guard") {
				t.Fatalf("root-guard missing:\n%s", out)
			}
		})
	}
	const equal = "import os\nimport pytest\n\n@pytest.mark.skipif(0 == os.geteuid(), reason=\"r\")\ndef test_x():\n    pass\n"
	if out := reportPython(t, equal); hasRule(out, "root-guard") {
		t.Fatalf("a reversed equality was reported:\n%s", out)
	}
}

func TestPythonPytestmarkList(t *testing.T) {
	const src = `import os
import pytest

pytestmark = [
    pytest.mark.skipif(os.geteuid() != 0, reason="needs root"),
]
`
	if out := reportPython(t, src); !hasRule(out, "root-guard") {
		t.Fatalf("root-guard missing:\n%s", out)
	}
}

func TestTypeScriptGuardComparisons(t *testing.T) {
	const platform = `if (process.platform !== "linux" || process.getuid() === 0) {
  return;
}
`
	if out := reportTypeScript(t, platform); hasRule(out, "root-guard") {
		t.Fatalf("a guard that skips when root was reported:\n%s", out)
	}
	const uid = `if (process.getuid() !== 0) {
  return;
}
`
	if out := reportTypeScript(t, uid); !hasRule(out, "root-guard") {
		t.Fatalf("root-guard missing:\n%s", out)
	}
}

// TestTypeScriptWrappedRootGuards checks a uid call wrapped in parentheses or
// given a nullish fallback before its comparison with 0.
func TestTypeScriptWrappedRootGuards(t *testing.T) {
	cases := map[string]string{
		"fallback":      "if ((process.getuid?.() ?? -1) !== 0) return;\n",
		"parenthesized": "if ((process.getuid()) !== 0) { return; }\n",
	}
	for name, src := range cases {
		t.Run(name, func(t *testing.T) {
			if out := reportTypeScript(t, src); !hasRule(out, "root-guard") {
				t.Fatalf("root-guard missing:\n%s", out)
			}
		})
	}
}

// TestPythonVariableBeforeGeteuid checks that an identifier ending in 0 before
// the comparison is not read as a literal 0 operand.
func TestPythonVariableBeforeGeteuid(t *testing.T) {
	const src = "import os\nimport pytest\n\ndef test_x():\n    if uid0 != os.geteuid():\n        pytest.skip(\"r\")\n"
	if out := reportPython(t, src); hasRule(out, "root-guard") {
		t.Fatalf("root-guard reported for a variable operand:\n%s", out)
	}
}

// TestTypeScriptImportEqualsRequire checks the TypeScript
// `import name = require(...)` child_process binding.
func TestTypeScriptImportEqualsRequire(t *testing.T) {
	const src = "import cp = require(\"node:child_process\");\ncp.execSync(\"sudo true\");\n"
	if out := reportTypeScript(t, src); !hasRule(out, "sudo") {
		t.Fatalf("sudo missing:\n%s", out)
	}
}

func TestTypeScriptDefaultNamedImport(t *testing.T) {
	const src = `import cp, { execSync } from "node:child_process";

execSync("sudo true");
`
	if out := reportTypeScript(t, src); !hasRule(out, "sudo") {
		t.Fatalf("a default plus named import did not bind execSync:\n%s", out)
	}
}

func TestSubprocessImportComments(t *testing.T) {
	const src = `from subprocess import (  # noqa
    run,  # x
    Popen,
)
run("sudo true", shell=True)
Popen("iptables -L", shell=True)
`
	out := reportPython(t, src)
	if !hasRule(out, "sudo") || !hasRule(out, "network-command") {
		t.Fatalf("commented parenthesized import lost a name:\n%s", out)
	}
}

func TestTypeScriptMultiLineChildImport(t *testing.T) {
	const src = `import {
  spawn,
  execSync,
} from "node:child_process";

spawn("sudo", ["true"]);
`
	out := reportTypeScript(t, src)
	if !hasRule(out, "sudo") {
		t.Fatalf("a multi-line import did not bind spawn:\n%s", out)
	}
}

func TestLanguageScanSkipSet(t *testing.T) {
	f := newFixture(t)
	for _, rel := range []string{
		"sdk/python/tests/.venv/test_x.py",
		"sdk/typescript/test/node_modules/x.ts",
		"test/conformance/drivers/__pycache__/x.py",
	} {
		body := "import { spawn } from \"node:child_process\";\n\nspawn(\"sudo\", [\"true\"]);\n"
		if strings.HasSuffix(rel, ".py") {
			body = "import subprocess\nsubprocess.run([\"sudo\", \"true\"])\n"
		}
		f.write(rel, body)
	}
	out, _ := f.report()
	if hasRule(out, "sudo") {
		t.Fatalf("a skipped SDK directory was scanned:\n%s", out)
	}
}
