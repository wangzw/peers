package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func project(rel string) string {
	return modulePath + "/" + rel
}

func TestNodeOf(t *testing.T) {
	tests := []struct {
		name       string
		importPath string
		want       string
		wantOK     bool
	}{
		{"localpb is its own node at its pkg path", project("pkg/peers/localpb"), "localpb", true},
		{"the old localpb path now belongs to broker", project("internal/broker/localpb"), "broker", true},
		{"deliverpb is its own node", project("internal/broker/deliverpb"), "deliverpb", true},
		{"broker itself is broker", project("internal/broker"), "broker", true},
		{"another package under broker is broker", project("internal/broker/internalstate"), "broker", true},
		{"mcpserver", project("internal/mcpserver"), "mcpserver", true},
		{"service is its own node", project("internal/service"), "service", true},
		{"update is its own node", project("internal/update"), "update", true},
		{"runlog is its own node", project("internal/runlog"), "runlog", true},
		{"a proto subdirectory belongs to its module", project("internal/topic/topicpb"), "topic", true},
		{"link proto belongs to link", project("internal/link/linkpb"), "link", true},
		{"another package under relay is relay", project("internal/relay/relayusers"), "relay", true},
		{"relay itself is relay", project("internal/relay"), "relay", true},
		{"the relay engine is relayserver", project("pkg/relay"), "relayserver", true},
		{"relayaddr is a subpackage", project("pkg/relay/relayaddr"), "relayaddr", true},
		{"relayproto is a subpackage", project("pkg/relay/relayproto"), "relayproto", true},
		{"relayws is a subpackage", project("pkg/relay/relayws"), "relayws", true},
		{"a deeper directory belongs to its subpackage", project("pkg/relay/relayproto/sub"), "relayproto", true},
		{"envelope is its own node at its pkg path", project("pkg/peers/envelope"), "envelope", true},
		{"peerstest is its own node at its pkg path", project("pkg/peers/peerstest"), "peerstest", true},
		{"the transfer engine belongs to sdk", project("pkg/peers/internal/transfer"), "sdk", true},
		{"localclient is its own node at its pkg path", project("pkg/peers/localclient"), "localclient", true},
		{"macacl is its own node at its pkg path", project("pkg/macacl"), "macacl", true},
		{"a pkg package matching no node is outside the graph", project("pkg/other"), "", false},
		{"a top-level package is outside the graph", modulePath + "/relayaddr", "", false},
		{"another top-level package is outside the graph", modulePath + "/config", "", false},
		{"relayclient", project("internal/relayclient"), "relayclient", true},
		{"relaytest belongs to testkit", project("internal/testkit/relaytest"), "testkit", true},
		{"testkit", project("internal/testkit"), "testkit", true},
		{"cmd", project("cmd/peers"), "cmd", true},
		{"third_party is outside the graph", project("third_party/foo"), "", false},
		{"scripts are outside the graph", project("scripts/check-deps"), "", false},
		{"test packages are outside the graph", project("test/e2e/node"), "", false},
		{"standard library is outside the graph", "fmt", "", false},
		{"another module is outside the graph", "example.com/other/internal/broker", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := nodeOf(tt.importPath)
			if ok != tt.wantOK || got != tt.want {
				t.Fatalf("nodeOf(%q) = (%q, %v), want (%q, %v)",
					tt.importPath, got, ok, tt.want, tt.wantOK)
			}
		})
	}
}

// TestCheckEdge covers the cases reviewed in G1 of the contract review.
func TestCheckEdge(t *testing.T) {
	tests := []struct {
		name    string
		from    string
		to      string
		isTest  bool
		wantErr bool
	}{
		{
			name: "mcpserver may import localpb",
			from: project("internal/mcpserver"), to: project("pkg/peers/localpb"),
		},
		{
			name: "mcpserver may import netdial",
			from: project("internal/mcpserver"), to: project("internal/netdial"),
		},
		{
			name:    "mcpserver may not import broker itself",
			from:    project("internal/mcpserver"),
			to:      project("internal/broker"),
			wantErr: true,
		},
		{
			name:    "mcpserver may not import deliverpb",
			from:    project("internal/mcpserver"),
			to:      project("internal/broker/deliverpb"),
			wantErr: true,
		},
		{
			name: "broker may import localpb",
			from: project("internal/broker"), to: project("pkg/peers/localpb"),
		},
		{
			name: "broker may import deliverpb",
			from: project("internal/broker"), to: project("internal/broker/deliverpb"),
		},
		{
			name:    "broker may not import inbox",
			from:    project("internal/broker"),
			to:      project("internal/inbox"),
			wantErr: true,
		},
		{
			name: "cmd may import service",
			from: project("cmd/peers"), to: project("internal/service"),
		},
		{
			name: "cmd may import update",
			from: project("cmd/peers"), to: project("internal/update"),
		},
		{
			name:    "cmd may not import localpb",
			from:    project("cmd/peers"),
			to:      project("pkg/peers/localpb"),
			wantErr: true,
		},
		{
			name:    "broker may not import service",
			from:    project("internal/broker"),
			to:      project("internal/service"),
			wantErr: true,
		},
		{
			name: "broker may import update",
			from: project("internal/broker"), to: project("internal/update"),
		},
		{
			name: "broker may import runlog",
			from: project("internal/broker"), to: project("internal/runlog"),
		},
		{
			name: "service may import config",
			from: project("internal/service"), to: project("internal/config"),
		},
		{
			name: "service may import accountdb",
			from: project("internal/service"), to: project("internal/accountdb"),
		},
		{
			name: "service may import procsig",
			from: project("internal/service"), to: project("internal/procsig"),
		},
		{
			name:    "service may not import localpb",
			from:    project("internal/service"),
			to:      project("pkg/peers/localpb"),
			wantErr: true,
		},
		{
			name: "update may import service",
			from: project("internal/update"), to: project("internal/service"),
		},
		{
			name: "update may import config",
			from: project("internal/update"), to: project("internal/config"),
		},
		{
			name: "update may import procsig",
			from: project("internal/update"), to: project("internal/procsig"),
		},
		{
			name:    "update may not import broker",
			from:    project("internal/update"),
			to:      project("internal/broker"),
			wantErr: true,
		},
		{
			name:    "runlog may not import config",
			from:    project("internal/runlog"),
			to:      project("internal/config"),
			wantErr: true,
		},
		{
			name: "deliverpb may import localpb",
			from: project("internal/broker/deliverpb"), to: project("pkg/peers/localpb"),
		},
		{
			name:    "config may not import inbox",
			from:    project("internal/config"),
			to:      project("internal/inbox"),
			wantErr: true,
		},
		{
			name:    "a normal import of testkit is forbidden",
			from:    project("internal/mcpserver"),
			to:      project("internal/testkit"),
			wantErr: true,
		},
		{
			name: "a test import of testkit is allowed",
			from: project("internal/mcpserver"), to: project("internal/testkit"), isTest: true,
		},
		{
			name: "a package may import its own package",
			from: project("internal/broker"), to: project("internal/broker"),
		},
		{
			name: "cmd may import relay",
			from: project("cmd/peers"), to: project("internal/relay"),
		},
		{
			name: "broker may import relayclient",
			from: project("internal/broker"), to: project("internal/relayclient"),
		},
		{
			name: "link may import relayclient",
			from: project("internal/link"), to: project("internal/relayclient"),
		},
		{
			name: "link may import relayaddr",
			from: project("internal/link"), to: project("pkg/relay/relayaddr"),
		},
		{
			name: "link may import netdial",
			from: project("internal/link"), to: project("internal/netdial"),
		},
		{
			name: "pairing may import relayaddr",
			from: project("internal/pairing"), to: project("pkg/relay/relayaddr"),
		},
		{
			name: "directory may import relayaddr",
			from: project("internal/directory"), to: project("pkg/relay/relayaddr"),
		},
		{
			name: "config may import relayaddr",
			from: project("internal/config"), to: project("pkg/relay/relayaddr"),
		},
		{
			name: "config may import relayproto",
			from: project("internal/config"), to: project("pkg/relay/relayproto"),
		},
		{
			name: "relay may import relayserver",
			from: project("internal/relay"), to: project("pkg/relay"),
		},
		{
			name: "relay may import relayproto",
			from: project("internal/relay"), to: project("pkg/relay/relayproto"),
		},
		{
			name: "relay may import relayaddr",
			from: project("internal/relay"), to: project("pkg/relay/relayaddr"),
		},
		{
			name: "relay may import update",
			from: project("internal/relay"), to: project("internal/update"),
		},
		{
			name: "relay may import runlog",
			from: project("internal/relay"), to: project("internal/runlog"),
		},
		{
			name: "relay may import procsig",
			from: project("internal/relay"), to: project("internal/procsig"),
		},
		{
			name: "relay may import accountdb",
			from: project("internal/relay"), to: project("internal/accountdb"),
		},
		{
			name: "relayclient may import relayproto",
			from: project("internal/relayclient"), to: project("pkg/relay/relayproto"),
		},
		{
			name: "relayclient may import relayws",
			from: project("internal/relayclient"), to: project("pkg/relay/relayws"),
		},
		{
			name: "relayclient may import config",
			from: project("internal/relayclient"), to: project("internal/config"),
		},
		{
			name: "relayclient may import relayaddr",
			from: project("internal/relayclient"), to: project("pkg/relay/relayaddr"),
		},
		{
			name: "relayclient may import netdial",
			from: project("internal/relayclient"), to: project("internal/netdial"),
		},
		{
			name:    "netdial is a leaf and may not import link",
			from:    project("internal/netdial"),
			to:      project("internal/link"),
			wantErr: true,
		},
		{
			name:    "relayclient may not import relay",
			from:    project("internal/relayclient"),
			to:      project("internal/relay"),
			wantErr: true,
		},
		{
			name:    "relayclient may not import link",
			from:    project("internal/relayclient"),
			to:      project("internal/link"),
			wantErr: true,
		},
		{
			name:    "relayclient may not import pairing",
			from:    project("internal/relayclient"),
			to:      project("internal/pairing"),
			wantErr: true,
		},
		{
			name:    "relay may not import config",
			from:    project("internal/relay"),
			to:      project("internal/config"),
			wantErr: true,
		},
		{
			name:    "relay may not import broker",
			from:    project("internal/relay"),
			to:      project("internal/broker"),
			wantErr: true,
		},
		{
			name:    "relay may not import link",
			from:    project("internal/relay"),
			to:      project("internal/link"),
			wantErr: true,
		},
		{
			name:    "relay may not import pairing",
			from:    project("internal/relay"),
			to:      project("internal/pairing"),
			wantErr: true,
		},
		{
			name:    "relay may not import relayclient",
			from:    project("internal/relay"),
			to:      project("internal/relayclient"),
			wantErr: true,
		},
		{
			name:    "relayaddr may not import config",
			from:    project("pkg/relay/relayaddr"),
			to:      project("internal/config"),
			wantErr: true,
		},
		{
			name: "relayproto may import relayaddr",
			from: project("pkg/relay/relayproto"), to: project("pkg/relay/relayaddr"),
		},
		{
			name: "relayserver may import relayproto",
			from: project("pkg/relay"), to: project("pkg/relay/relayproto"),
		},
		{
			name: "relayserver may import relayaddr",
			from: project("pkg/relay"), to: project("pkg/relay/relayaddr"),
		},
		{
			name: "relayserver may import relayws",
			from: project("pkg/relay"), to: project("pkg/relay/relayws"),
		},
		{
			name:    "macacl is a leaf",
			from:    project("pkg/macacl"),
			to:      project("pkg/peers/localpb"),
			wantErr: true,
		},
		{
			name: "config may import macacl",
			from: project("internal/config"), to: project("pkg/macacl"),
		},
		{
			name: "relay may import macacl",
			from: project("internal/relay"), to: project("pkg/macacl"),
		},
		{
			name:    "relayproto may not import relayws",
			from:    project("pkg/relay/relayproto"),
			to:      project("pkg/relay/relayws"),
			wantErr: true,
		},
		{
			name:    "relayaddr may not import relayproto",
			from:    project("pkg/relay/relayaddr"),
			to:      project("pkg/relay/relayproto"),
			wantErr: true,
		},
		{
			name:    "relayaddr may not import the engine",
			from:    project("pkg/relay/relayaddr"),
			to:      project("pkg/relay"),
			wantErr: true,
		},
		{
			name: "inbox may import envelope",
			from: project("internal/inbox"), to: project("pkg/peers/envelope"),
		},
		{
			name:    "envelope is a leaf and may not import inbox",
			from:    project("pkg/peers/envelope"),
			to:      project("internal/inbox"),
			wantErr: true,
		},
		{
			name: "a test import of peerstest is allowed",
			from: project("internal/broker"), to: project("pkg/peers/peerstest"), isTest: true,
		},
		{
			name: "the testkit may import peerstest",
			from: project("internal/testkit"), to: project("pkg/peers/peerstest"),
		},
		{
			name:    "a normal import of peerstest is forbidden",
			from:    project("internal/broker"),
			to:      project("pkg/peers/peerstest"),
			wantErr: true,
		},
		{
			name: "peerstest may import localpb",
			from: project("pkg/peers/peerstest"), to: project("pkg/peers/localpb"),
		},
		{
			name:    "peerstest may not import broker",
			from:    project("pkg/peers/peerstest"),
			to:      project("internal/broker"),
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			from, ok := nodeOf(tt.from)
			if !ok {
				t.Fatalf("nodeOf(%q) did not recognize a project package", tt.from)
			}
			to, ok := nodeOf(tt.to)
			if !ok {
				t.Fatalf("nodeOf(%q) did not recognize a project package", tt.to)
			}
			err := checkEdge(from, to, tt.isTest)
			if tt.wantErr && err == nil {
				t.Fatalf("checkEdge(%q, %q, isTest=%v) = nil, want an error",
					from, to, tt.isTest)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("checkEdge(%q, %q, isTest=%v) = %v, want nil",
					from, to, tt.isTest, err)
			}
		})
	}
}

func TestCheckPackage(t *testing.T) {
	t.Run("test imports may use testkit and project edges", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath:   project("internal/mcpserver"),
			Imports:      []string{project("pkg/peers/localpb")},
			TestImports:  []string{project("internal/testkit"), project("pkg/peers/localpb")},
			XTestImports: []string{project("internal/testkit")},
		}
		if violations := checkPackage(pkg); len(violations) != 0 {
			t.Fatalf("checkPackage() reported violations: %v", violations)
		}
	})

	t.Run("a normal import of testkit is reported", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath: project("internal/mcpserver"),
			Imports:    []string{project("internal/testkit")},
		}
		violations := checkPackage(pkg)
		if len(violations) != 1 {
			t.Fatalf("checkPackage() = %v, want one violation", violations)
		}
		if !strings.Contains(violations[0], "testkit") {
			t.Fatalf("violation %q does not mention testkit", violations[0])
		}
	})

	t.Run("the same edge rules apply to test imports", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath:  project("internal/config"),
			TestImports: []string{project("internal/inbox")},
		}
		if violations := checkPackage(pkg); len(violations) != 1 {
			t.Fatalf("checkPackage() = %v, want one violation", violations)
		}
	})

	t.Run("a pkg package may import another along an allowed edge", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath: project("pkg/relay/relayproto"),
			Imports:    []string{project("pkg/relay/relayaddr")},
		}
		if violations := checkPackage(pkg); len(violations) != 0 {
			t.Fatalf("checkPackage() reported violations: %v", violations)
		}
	})

	t.Run("a pkg package may import nothing under internal", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath: project("pkg/relay/relayproto"),
			Imports:    []string{project("internal/config")},
		}
		violations := checkPackage(pkg)
		if len(violations) != 1 {
			t.Fatalf("checkPackage() = %v, want one violation", violations)
		}
		if !strings.Contains(violations[0], "package under pkg/") || !strings.Contains(violations[0], "internal/") {
			t.Fatalf("violation %q does not carry the pkg-package rule", violations[0])
		}
	})

	t.Run("a pkg package's test may import no testkit", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath:  project("pkg/relay/relayproto"),
			TestImports: []string{project("internal/testkit")},
			XTestImports: []string{
				project("internal/testkit/linktest"),
			},
		}
		violations := checkPackage(pkg)
		if len(violations) != 2 {
			t.Fatalf("checkPackage() = %v, want two violations", violations)
		}
		for _, v := range violations {
			if !strings.Contains(v, "package under pkg/") {
				t.Fatalf("violation %q does not carry the pkg-package rule", v)
			}
		}
	})

	t.Run("a pkg package may import no pkg package along no edge", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath: project("pkg/relay/relayproto"),
			Imports:    []string{project("pkg/relay/relayws")},
		}
		if violations := checkPackage(pkg); len(violations) != 1 {
			t.Fatalf("checkPackage() = %v, want one violation", violations)
		}
	})

	t.Run("a package's test file may import peerstest", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath:  project("internal/broker"),
			TestImports: []string{project("pkg/peers/peerstest")},
		}
		if violations := checkPackage(pkg); len(violations) != 0 {
			t.Fatalf("checkPackage() reported violations: %v", violations)
		}
	})

	t.Run("a non-test import of peerstest is reported", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath: project("internal/broker"),
			Imports:    []string{project("pkg/peers/peerstest")},
		}
		violations := checkPackage(pkg)
		if len(violations) != 1 {
			t.Fatalf("checkPackage() = %v, want one violation", violations)
		}
		if !strings.Contains(violations[0], "peerstest") {
			t.Fatalf("violation %q does not mention peerstest", violations[0])
		}
	})

	t.Run("peerstest may import localpb but nothing under internal", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath: project("pkg/peers/peerstest"),
			Imports:    []string{project("pkg/peers/localpb")},
		}
		if violations := checkPackage(pkg); len(violations) != 0 {
			t.Fatalf("checkPackage() reported violations: %v", violations)
		}
		pkg.Imports = []string{project("internal/config")}
		violations := checkPackage(pkg)
		if len(violations) != 1 {
			t.Fatalf("checkPackage() = %v, want one violation", violations)
		}
		if !strings.Contains(violations[0], "package under pkg/") {
			t.Fatalf("violation %q does not carry the pkg-package rule", violations[0])
		}
	})

	t.Run("localclient may import localpb but not config", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath: project("pkg/peers/localclient"),
			Imports:    []string{project("pkg/peers/localpb")},
		}
		if violations := checkPackage(pkg); len(violations) != 0 {
			t.Fatalf("checkPackage() reported violations: %v", violations)
		}
		pkg.Imports = []string{project("internal/config")}
		violations := checkPackage(pkg)
		if len(violations) != 1 {
			t.Fatalf("checkPackage() = %v, want one violation", violations)
		}
		if !strings.Contains(violations[0], "package under pkg/") {
			t.Fatalf("violation %q does not carry the pkg-package rule", violations[0])
		}
	})
}

// TestCheckPackagesReportsTopLevel checks that a package under pkg/ matching
// no node, and a Go package in a disallowed top-level directory, are reported
// and are not counted as part of the module graph.
func TestCheckPackagesReportsTopLevel(t *testing.T) {
	packages := []packageInfo{
		{ImportPath: project("pkg/other")},
		{ImportPath: modulePath + "/relayaddr"},
		{ImportPath: modulePath + "/config"},
	}
	violations, checked := checkPackages(packages)
	if checked != 0 {
		t.Fatalf("checkPackages() checked = %d, want 0", checked)
	}
	if len(violations) != 3 {
		t.Fatalf("checkPackages() = %v, want three violations", violations)
	}
	joined := strings.Join(violations, "\n")
	for _, want := range []string{
		project("pkg/other") + " is a package under pkg/ that matches no module node",
		modulePath + "/relayaddr sits in a top-level directory",
		modulePath + "/config sits in a top-level directory",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("violations lack %q:\n%s", want, joined)
		}
	}
	if got := strings.Count(joined, "move a reusable package under pkg/"); got != 2 {
		t.Errorf("violations carry the move-under-pkg/ hint %d times, want 2:\n%s", got, joined)
	}
}

// TestRunChecksPkgNodeCollision checks that a pkg/ node shared with a package
// under internal is a violation, whichever of the two the list puts first. The
// go command is replaced by a script that prints a fixed list.
func TestRunChecksPkgNodeCollision(t *testing.T) {
	for _, tc := range []struct{ name, list string }{
		{"pkg package first", `'github.com/wangzw/peers/pkg/relay/relayaddr|||' 'github.com/wangzw/peers/internal/relayaddr|||'`},
		{"internal package first", `'github.com/wangzw/peers/internal/relayaddr|||' 'github.com/wangzw/peers/pkg/relay/relayaddr|||'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			argsFile := filepath.Join(dir, "args")
			script := "#!/bin/sh\n" +
				"printf '%s\\n' \"$@\" > \"$CHECK_DEPS_ARGS\"\n" +
				"printf '%s\\n' " + tc.list + "\n"
			fake := filepath.Join(dir, "go")
			if err := os.WriteFile(fake, []byte(script), 0o755); err != nil {
				t.Fatalf("writing fake go: %v", err)
			}
			t.Setenv("CHECK_DEPS_ARGS", argsFile)
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

			err := run("", "")
			if err == nil {
				t.Fatal("run() = nil, want a violation for the shared pkg/ node")
			}
			if !strings.Contains(err.Error(), "violation") {
				t.Fatalf("run() error = %v, want a dependency-direction violation", err)
			}
			args, readErr := os.ReadFile(argsFile)
			if readErr != nil {
				t.Fatalf("reading the go arguments: %v", readErr)
			}
			if !strings.Contains(string(args), "./...") {
				t.Fatalf("go list arguments = %q, want ./...", args)
			}
		})
	}
}

func TestEnvWith(t *testing.T) {
	t.Setenv("GOOS", "linux")

	env := envWith("GOOS", "darwin")

	var values []string
	for _, entry := range env {
		if value, ok := strings.CutPrefix(entry, "GOOS="); ok {
			values = append(values, value)
		}
	}
	if len(values) != 1 || values[0] != "darwin" {
		t.Fatalf("envWith(GOOS, darwin) produced GOOS entries %v, want exactly [darwin]", values)
	}
}

func TestParsePackages(t *testing.T) {
	t.Run("an unmatched pattern yields no packages", func(t *testing.T) {
		out := []byte("./internal/...|||\n./cmd/...|||\n")
		packages, err := parsePackages(out)
		if err != nil {
			t.Fatalf("parsePackages() error = %v", err)
		}
		if len(packages) != 0 {
			t.Fatalf("parsePackages() = %v, want none", packages)
		}
	})

	t.Run("empty output yields no packages", func(t *testing.T) {
		packages, err := parsePackages(nil)
		if err != nil {
			t.Fatalf("parsePackages() error = %v", err)
		}
		if len(packages) != 0 {
			t.Fatalf("parsePackages() = %v, want none", packages)
		}
	})

	t.Run("imports are split per list", func(t *testing.T) {
		line := strings.Join([]string{
			project("internal/broker"),
			project("pkg/peers/localpb") + " fmt",
			project("internal/testkit"),
			project("internal/broker/deliverpb"),
		}, "|")
		packages, err := parsePackages([]byte(line + "\n"))
		if err != nil {
			t.Fatalf("parsePackages() error = %v", err)
		}
		if len(packages) != 1 {
			t.Fatalf("parsePackages() returned %d packages, want 1", len(packages))
		}
		got := packages[0]
		if got.ImportPath != project("internal/broker") {
			t.Fatalf("ImportPath = %q", got.ImportPath)
		}
		if len(got.Imports) != 2 || got.Imports[0] != project("pkg/peers/localpb") || got.Imports[1] != "fmt" {
			t.Fatalf("Imports = %v", got.Imports)
		}
		if len(got.TestImports) != 1 || got.TestImports[0] != project("internal/testkit") {
			t.Fatalf("TestImports = %v", got.TestImports)
		}
		if len(got.XTestImports) != 1 || got.XTestImports[0] != project("internal/broker/deliverpb") {
			t.Fatalf("XTestImports = %v", got.XTestImports)
		}
	})
}

// TestCheckTransferEngineImports checks the transfer-engine rules: only
// pkg/peers may import the engine, and the engine imports only itself and
// localpb (and peerstest from its test files).
func TestCheckTransferEngineImports(t *testing.T) {
	transfer := project("pkg/peers/internal/transfer")
	cases := []struct {
		name    string
		pkg     packageInfo
		wantErr bool
	}{
		{
			name: "pkg/peers may import the engine",
			pkg:  packageInfo{ImportPath: project("pkg/peers"), Imports: []string{transfer}},
		},
		{
			name: "pkg/peers test files may import the engine",
			pkg:  packageInfo{ImportPath: project("pkg/peers"), TestImports: []string{transfer}},
		},
		{
			name:    "peerstest may not import the engine",
			pkg:     packageInfo{ImportPath: project("pkg/peers/peerstest"), Imports: []string{transfer}},
			wantErr: true,
		},
		{
			name:    "localclient may not import the engine",
			pkg:     packageInfo{ImportPath: project("pkg/peers/localclient"), Imports: []string{transfer}},
			wantErr: true,
		},
		{
			name:    "envelope may not import the engine",
			pkg:     packageInfo{ImportPath: project("pkg/peers/envelope"), Imports: []string{transfer}},
			wantErr: true,
		},
		{
			name: "the engine may import localpb",
			pkg:  packageInfo{ImportPath: transfer, Imports: []string{project("pkg/peers/localpb")}},
		},
		{
			name: "the engine may import envelope",
			pkg:  packageInfo{ImportPath: transfer, Imports: []string{project("pkg/peers/envelope")}},
		},
		{
			name: "the engine may import macacl",
			pkg:  packageInfo{ImportPath: transfer, Imports: []string{project("pkg/macacl")}},
		},
		{
			name:    "the engine may not import localclient",
			pkg:     packageInfo{ImportPath: transfer, Imports: []string{project("pkg/peers/localclient")}},
			wantErr: true,
		},
		{
			name:    "the engine may not import peerstest outside tests",
			pkg:     packageInfo{ImportPath: transfer, Imports: []string{project("pkg/peers/peerstest")}},
			wantErr: true,
		},
		{
			name: "the engine's tests may import peerstest",
			pkg:  packageInfo{ImportPath: transfer, TestImports: []string{project("pkg/peers/peerstest")}},
		},
		{
			name: "the engine's external tests may import the engine",
			pkg:  packageInfo{ImportPath: transfer, XTestImports: []string{transfer}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			violations := checkPackage(tc.pkg)
			if tc.wantErr && len(violations) == 0 {
				t.Fatal("checkPackage() reported no violation, want one")
			}
			if !tc.wantErr && len(violations) != 0 {
				t.Fatalf("checkPackage() reported %v, want none", violations)
			}
		})
	}
}
