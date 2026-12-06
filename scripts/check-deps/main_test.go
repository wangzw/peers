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
		{"localpb is its own node", project("internal/broker/localpb"), "localpb", true},
		{"deliverpb is its own node", project("internal/broker/deliverpb"), "deliverpb", true},
		{"broker itself is broker", project("internal/broker"), "broker", true},
		{"another package under broker is broker", project("internal/broker/internalstate"), "broker", true},
		{"mcpserver", project("internal/mcpserver"), "mcpserver", true},
		{"service is its own node", project("internal/service"), "service", true},
		{"update is its own node", project("internal/update"), "update", true},
		{"runlog is its own node", project("internal/runlog"), "runlog", true},
		{"a proto subdirectory belongs to its module", project("internal/topic/topicpb"), "topic", true},
		{"link proto belongs to link", project("internal/link/linkpb"), "link", true},
		{"relaypb is its own node", project("internal/relay/relaypb"), "relaypb", true},
		{"another package under relay is relay", project("internal/relay/relayusers"), "relay", true},
		{"relay itself is relay", project("internal/relay"), "relay", true},
		{"relayaddr is a root package", project("relayaddr"), "relayaddr", true},
		{"relayproto is a root package", project("relayproto"), "relayproto", true},
		{"a subdirectory belongs to its root package", project("relayproto/sub"), "relayproto", true},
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
			from: project("internal/mcpserver"), to: project("internal/broker/localpb"),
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
			from: project("internal/broker"), to: project("internal/broker/localpb"),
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
			to:      project("internal/broker/localpb"),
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
			to:      project("internal/broker/localpb"),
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
			from: project("internal/broker/deliverpb"), to: project("internal/broker/localpb"),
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
			from: project("internal/link"), to: project("relayaddr"),
		},
		{
			name: "link may import netdial",
			from: project("internal/link"), to: project("internal/netdial"),
		},
		{
			name: "pairing may import relayaddr",
			from: project("internal/pairing"), to: project("relayaddr"),
		},
		{
			name: "directory may import relayaddr",
			from: project("internal/directory"), to: project("relayaddr"),
		},
		{
			name: "config may import relayaddr",
			from: project("internal/config"), to: project("relayaddr"),
		},
		{
			name: "config may import relayproto",
			from: project("internal/config"), to: project("relayproto"),
		},
		{
			name:    "relay may not import relaypb",
			from:    project("internal/relay"),
			to:      project("internal/relay/relaypb"),
			wantErr: true,
		},
		{
			name: "relay may import relayserver",
			from: project("internal/relay"), to: project("relayserver"),
		},
		{
			name: "relay may import relayproto",
			from: project("internal/relay"), to: project("relayproto"),
		},
		{
			name: "relay may import relayaddr",
			from: project("internal/relay"), to: project("relayaddr"),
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
			from: project("internal/relayclient"), to: project("relayproto"),
		},
		{
			name: "relayclient may import relayws",
			from: project("internal/relayclient"), to: project("relayws"),
		},
		{
			name: "relayclient may import config",
			from: project("internal/relayclient"), to: project("internal/config"),
		},
		{
			name: "relayclient may import relayaddr",
			from: project("internal/relayclient"), to: project("relayaddr"),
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
			name:    "relayclient may not import relaypb",
			from:    project("internal/relayclient"),
			to:      project("internal/relay/relaypb"),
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
			from:    project("relayaddr"),
			to:      project("internal/config"),
			wantErr: true,
		},
		{
			name: "relayproto may import relayaddr",
			from: project("relayproto"), to: project("relayaddr"),
		},
		{
			name: "relayserver may import relayproto",
			from: project("relayserver"), to: project("relayproto"),
		},
		{
			name: "relayserver may import relayaddr",
			from: project("relayserver"), to: project("relayaddr"),
		},
		{
			name: "relayserver may import relayws",
			from: project("relayserver"), to: project("relayws"),
		},
		{
			name:    "relayproto may not import relayws",
			from:    project("relayproto"),
			to:      project("relayws"),
			wantErr: true,
		},
		{
			name:    "relayaddr may not import relayproto",
			from:    project("relayaddr"),
			to:      project("relayproto"),
			wantErr: true,
		},
		{
			name:    "relaypb may not import relay",
			from:    project("internal/relay/relaypb"),
			to:      project("internal/relay"),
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
			Imports:      []string{project("internal/broker/localpb")},
			TestImports:  []string{project("internal/testkit"), project("internal/broker/localpb")},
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

	t.Run("a root package may import another root package along an allowed edge", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath: project("relayproto"),
			Imports:    []string{project("relayaddr")},
		}
		if violations := checkPackage(pkg); len(violations) != 0 {
			t.Fatalf("checkPackage() reported violations: %v", violations)
		}
	})

	t.Run("a root package may import nothing under internal", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath: project("relayproto"),
			Imports:    []string{project("internal/config")},
		}
		violations := checkPackage(pkg)
		if len(violations) != 1 {
			t.Fatalf("checkPackage() = %v, want one violation", violations)
		}
		if !strings.Contains(violations[0], "root package") || !strings.Contains(violations[0], "internal/") {
			t.Fatalf("violation %q does not carry the root-package rule", violations[0])
		}
	})

	t.Run("a root package's test may import no testkit", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath:  project("relayproto"),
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
			if !strings.Contains(v, "root package") {
				t.Fatalf("violation %q does not carry the root-package rule", v)
			}
		}
	})

	t.Run("a root package may import no root package along no edge", func(t *testing.T) {
		pkg := packageInfo{
			ImportPath: project("relayproto"),
			Imports:    []string{project("relayws")},
		}
		if violations := checkPackage(pkg); len(violations) != 1 {
			t.Fatalf("checkPackage() = %v, want one violation", violations)
		}
	})
}

// TestRunChecksRootPackages checks that the package list includes the root
// packages and that a root node shared with a package under internal is a
// violation, whichever of the two the list puts first. The go command is
// replaced by a script that prints a fixed list.
func TestRunChecksRootPackages(t *testing.T) {
	for _, tc := range []struct{ name, list string }{
		{"root package first", `'github.com/wangzw/peers/config|||' 'github.com/wangzw/peers/internal/config|||'`},
		{"internal package first", `'github.com/wangzw/peers/internal/config|||' 'github.com/wangzw/peers/config|||'`},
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
				t.Fatal("run() = nil, want a violation for the shared root node")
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
			project("internal/broker/localpb") + " fmt",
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
		if len(got.Imports) != 2 || got.Imports[0] != project("internal/broker/localpb") || got.Imports[1] != "fmt" {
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
