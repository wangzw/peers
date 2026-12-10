package main

import (
	"testing"
)

// indexFixtureTree returns a fixture tree with tagged and untagged test files
// and a harness topology package.
func indexFixtureTree() map[string]string {
	return map[string]string{
		"test/e2e/harness/topology.go": `package harness

type Topology struct{ file string }

var TopoDirect = Topology{file: "direct.yaml"}

func relayTopo() Topology { return Topology{file: "relay.yaml"} }

func TopoRelay() Topology { return relayTopo() }
`,
		"test/e2e/scenario_test.go": `//go:build e2e

package e2e

import (
	"testing"

	"example.com/m/test/e2e/harness"
)

func TestMain(m *testing.M) {}

func TestScenario(t *testing.T) {
	_ = harness.TopoRelay()
	_ = harness.CleanResidue
}
`,
		"test/e2e/linux_test.go": `//go:build e2e && linux

package e2e

import "testing"

func TestLinux(t *testing.T) {}
`,
		"test/e2e/plain_test.go": `package e2e

import "testing"

func TestPlain(t *testing.T) {}
`,
		"test/e2e/darwin_test.go": `//go:build e2e_darwin

package e2e

import "testing"

func TestDarwin(t *testing.T) {}
`,
	}
}

// TestIndexClassifiesRounds checks that a file's build constraint decides its
// round.
func TestIndexClassifiesRounds(t *testing.T) {
	tree := writeTree(t, indexFixtureTree())
	idx, err := buildE2EIndex(tree)
	if err != nil {
		t.Fatalf("buildE2EIndex: %v", err)
	}
	cases := map[string]testRound{
		"test/e2e/scenario_test.go": roundE2E,
		"test/e2e/linux_test.go":    roundE2E,
		"test/e2e/plain_test.go":    roundUnit,
		"test/e2e/darwin_test.go":   roundDarwin,
	}
	for file, want := range cases {
		f := idx.byFile[file]
		if f == nil {
			t.Errorf("%s not indexed", file)
			continue
		}
		if f.Round != want {
			t.Errorf("%s round = %v, want %v", file, f.Round, want)
		}
	}
}

// TestIndexFindsTestMainImportsAndTopos checks that TestMain, imports and
// harness references are recorded.
func TestIndexFindsTestMainImportsAndTopos(t *testing.T) {
	tree := writeTree(t, indexFixtureTree())
	idx, err := buildE2EIndex(tree)
	if err != nil {
		t.Fatalf("buildE2EIndex: %v", err)
	}
	f := idx.byFile["test/e2e/scenario_test.go"]
	if f == nil {
		t.Fatal("scenario file not indexed")
	}
	if !f.HasTestMain {
		t.Error("TestMain not found")
	}
	if !containsString(f.Imports, "example.com/m/test/e2e/harness") {
		t.Errorf("imports = %v", f.Imports)
	}
	if !containsString(f.TopoRefs, "TopoRelay") || !containsString(f.TopoRefs, "CleanResidue") {
		t.Errorf("TopoRefs = %v", f.TopoRefs)
	}
	if pkgs := idx.e2eTests["TestScenario"]; len(pkgs) != 1 || pkgs[0] != "./test/e2e" {
		t.Errorf("e2eTests[TestScenario] = %v", pkgs)
	}
}

// TestIndexTopologyInheritsCompose checks that a topology function calling
// another inherits its compose file.
func TestIndexTopologyInheritsCompose(t *testing.T) {
	tree := writeTree(t, indexFixtureTree())
	idx, err := buildE2EIndex(tree)
	if err != nil {
		t.Fatalf("buildE2EIndex: %v", err)
	}
	if names := idx.topoByFile["direct.yaml"]; !containsString(names, "TopoDirect") {
		t.Errorf("direct.yaml -> %v", names)
	}
	if names := idx.topoByFile["relay.yaml"]; !containsString(names, "TopoRelay") {
		t.Errorf("relay.yaml -> %v", names)
	}
}
