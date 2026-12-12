package main

import (
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/peers/scripts/internal/reqcite"
)

// requirementsTree is a fixture tree for the requirement chain.
func requirementsTree() map[string]string {
	return map[string]string{
		"docs/design/README.md": `| Module | Document |
|---|---|
| ` + "`broker`" + ` | [broker](modules/design-broker.md) |
| ` + "`sdk`" + ` | [sdk](modules/sdk/README.md) |
| ` + "`relayserver`" + ` | [relayserver](modules/design-relayserver.md) |
| ` + "`chat`" + ` | [chat](modules/design-chat.md) |
| ` + "`update`" + ` | [update](modules/design-update.md) |
| ` + "`inbox`" + ` | [inbox](modules/design-inbox.md) |
`,
		"docs/design/modules/design-broker.md":                "Ids `REQ-broker-config-039` and `REQ-broker-095`.\n",
		"docs/design/modules/sdk/README.md":                   "# sdk\n",
		"docs/design/modules/sdk/design-sdk.md":               "`REQ-sdk-001`\n",
		"docs/design/modules/sdk/design-sdk-python.md":        "`REQ-sdk-015`\n",
		"docs/design/modules/sdk/nested/design-sdk-nested.md": "`REQ-sdk-099`\n",
		"docs/design/modules/design-relayserver.md":           "`REQ-relay-001`\n",
		"docs/design/modules/design-chat.md":                  "No requirement is cited here.\n",
		"docs/design/modules/design-update.md":                "`REQ-update-009`\n",
		"docs/design/modules/design-inbox.md":                 "`REQ-inbox-001`\n",
		"docs/prd/features/prd-broker.md": `### REQ-broker-config-039

- **E2E test**: ` + "`test/e2e/broker_test.go` `TestREQBrokerConfig039_X`" + `

### REQ-broker-095

- **E2E test**: ` + "`test/e2e/relay_test.go` `TestREQRelay095_PerConnectionMemory`" + `; unit ` + "`internal/broker/broker_test.go` `TestUnitBroker`" + `
`,
		"docs/prd/features/prd-update.md": `### REQ-update-009

- **E2E test**: ` + "`TestREQUpdate009_Darwin`" + `

### REQ-inbox-001

- **E2E test**: Not implemented
`,
		"internal/broker/broker.go":             "package broker\n",
		"internal/broker/helper/helper.go":      "package helper\n",
		"internal/chat/chat.go":                 "package chat\n",
		"internal/netdial/dial.go":              "package netdial\n",
		"internal/update/update.go":             "package update\n",
		"internal/inbox/inbox.go":               "package inbox\n",
		"cmd/peers/main.go":                     "package main\n",
		"pkg/relay/relay.go":                    "package relay\n",
		"pkg/peers/peers.go":                    "package peers\n",
		"test/e2e/broker_test.go":               "//go:build e2e\n\npackage e2e\n\nimport \"testing\"\n\nfunc TestREQBrokerConfig039_X(t *testing.T) {}\n",
		"test/e2e/relay_test.go":                "//go:build e2e\n\npackage e2e\n\nimport \"testing\"\n\nfunc TestREQRelay095_PerConnectionMemory(t *testing.T) {}\n",
		"test/e2e/name_test.go":                 "//go:build e2e\n\npackage e2e\n\nimport \"testing\"\n\nfunc TestREQBroker095_ByName(t *testing.T) {}\n",
		"test/e2e/plain_test.go":                "package e2e\n\nimport \"testing\"\n\nfunc TestPlain(t *testing.T) {}\n",
		"test/e2e/darwinservice/update_test.go": "//go:build e2e_darwin\n\npackage e2e\n\nimport \"testing\"\n\nfunc TestREQUpdate009_Darwin(t *testing.T) {}\n",
	}
}

// requirementsInputs builds inputs with the module packages of the fixture.
func requirementsInputs(t *testing.T, tree string) *inputs {
	t.Helper()
	idx, err := buildE2EIndex(tree)
	if err != nil {
		t.Fatalf("buildE2EIndex: %v", err)
	}
	reqs, err := reqcite.Requirements(tree)
	if err != nil {
		t.Fatalf("Requirements: %v", err)
	}
	reqByID := map[string]reqcite.Requirement{}
	for _, r := range reqs {
		reqByID[r.ID] = r
	}
	return &inputs{
		tree:   tree,
		module: "example.com/m",
		changes: &changeSet{paths: []string{
			"internal/broker/broker.go",
			"internal/broker/helper/helper.go",
			"internal/chat/chat.go",
			"internal/netdial/dial.go",
			"cmd/peers/main.go",
		}},
		byDir: map[string]*pkgInfo{
			"internal/broker":        {ImportPath: "example.com/m/internal/broker", Dir: "internal/broker", Name: "broker"},
			"internal/broker/helper": {ImportPath: "example.com/m/internal/broker/helper", Dir: "internal/broker/helper", Name: "helper"},
			"internal/chat":          {ImportPath: "example.com/m/internal/chat", Dir: "internal/chat", Name: "chat"},
			"internal/netdial":       {ImportPath: "example.com/m/internal/netdial", Dir: "internal/netdial", Name: "netdial"},
			"internal/update":        {ImportPath: "example.com/m/internal/update", Dir: "internal/update", Name: "update"},
			"internal/inbox":         {ImportPath: "example.com/m/internal/inbox", Dir: "internal/inbox", Name: "inbox"},
			"cmd/peers":              {ImportPath: "example.com/m/cmd/peers", Dir: "cmd/peers", Name: "main"},
			"pkg/relay":              {ImportPath: "example.com/m/pkg/relay", Dir: "pkg/relay", Name: "relay"},
			"pkg/peers":              {ImportPath: "example.com/m/pkg/peers", Dir: "pkg/peers", Name: "peers"},
		},
		byImport: map[string]string{},
		e2e:      idx,
		reqs:     reqs,
		reqByID:  reqByID,
	}
}

// TestRequirementChainSelectsCitedTests checks that a changed package reaches
// the tests its module's requirements cite, in the right round.
func TestRequirementChainSelectsCitedTests(t *testing.T) {
	in := requirementsInputs(t, writeTree(t, requirementsTree()))
	s := newSuggestion("a", "b")
	if err := addRequirements(in, s, map[string]bool{"internal/broker": true}); err != nil {
		t.Fatalf("addRequirements: %v", err)
	}
	got := s.Format()
	for _, want := range []string{
		"e2e ./test/e2e TestREQBrokerConfig039_X",
		"e2e ./test/e2e TestREQRelay095_PerConnectionMemory",
		"unit ./internal/broker TestUnitBroker",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("output lacks %q:\n%s", want, got)
		}
	}
}

// TestModuleSpecialRowsResolve checks that relayserver and sdk resolve to their
// packages.
func TestModuleSpecialRowsResolve(t *testing.T) {
	tree := writeTree(t, requirementsTree())
	rows, err := readModuleTable(tree)
	if err != nil {
		t.Fatalf("readModuleTable: %v", err)
	}
	in := requirementsInputs(t, tree)
	dirs := moduleDirs(rows, in.byDir)
	if dirs["relayserver"] != "pkg/relay" {
		t.Errorf("relayserver -> %q", dirs["relayserver"])
	}
	if dirs["sdk"] != "pkg/peers" {
		t.Errorf("sdk -> %q", dirs["sdk"])
	}
}

// TestModuleRowWithoutPackageSkipped checks that a module row whose package does
// not exist is skipped without error, as sdk is before pkg/peers exists.
func TestModuleRowWithoutPackageSkipped(t *testing.T) {
	rows := []moduleRow{
		{name: "sdk", doc: "docs/design/modules/sdk/README.md"},
		{name: "broker", doc: "docs/design/modules/design-broker.md"},
	}
	byDir := map[string]*pkgInfo{
		"internal/broker": {ImportPath: "example.com/m/internal/broker", Dir: "internal/broker", Name: "broker"},
	}
	dirs := moduleDirs(rows, byDir)
	if _, ok := dirs["sdk"]; ok {
		t.Errorf("sdk resolved to %q although pkg/peers does not exist", dirs["sdk"])
	}
	if dirs["broker"] != "internal/broker" {
		t.Errorf("broker -> %q", dirs["broker"])
	}
}

// TestModuleRequirementIDsUnionsSubdirectoryDocuments checks that a module row
// pointing at a subdirectory README takes the union of the ids cited by the
// design documents directly beside it, and no id from a nested directory.
func TestModuleRequirementIDsUnionsSubdirectoryDocuments(t *testing.T) {
	tree := writeTree(t, requirementsTree())
	rows, err := readModuleTable(tree)
	if err != nil {
		t.Fatalf("readModuleTable: %v", err)
	}
	ids, err := moduleRequirementIDs(tree, rows)
	if err != nil {
		t.Fatalf("moduleRequirementIDs: %v", err)
	}
	if got, want := ids["sdk"], []string{"REQ-sdk-001", "REQ-sdk-015"}; !reflect.DeepEqual(got, want) {
		t.Errorf("sdk ids = %v, want %v", got, want)
	}
	if got, want := ids["broker"], []string{"REQ-broker-095", "REQ-broker-config-039"}; !reflect.DeepEqual(got, want) {
		t.Errorf("flat row ids = %v, want %v", got, want)
	}
}

// TestModuleRequirementIDsSubdirectoryReadError checks that a subdirectory row
// whose directory cannot be read is an error.
func TestModuleRequirementIDsSubdirectoryReadError(t *testing.T) {
	tree := writeTree(t, map[string]string{
		"docs/design/README.md":                 "| Module | Document |\n|---|---|\n| `sdk` | [sdk](modules/sdk/README.md) |\n",
		"docs/design/modules/sdk/design-sdk.md": "# Design: sdk\n",
	})
	rows, err := readModuleTable(tree)
	if err != nil {
		t.Fatalf("readModuleTable: %v", err)
	}
	_, err = moduleRequirementIDs(tree, rows)
	if err == nil {
		t.Fatal("moduleRequirementIDs returned nil error for a missing subdirectory README")
	}
	if !strings.Contains(err.Error(), "modules/sdk/README.md") {
		t.Fatalf("moduleRequirementIDs error = %v, want it to name modules/sdk/README.md", err)
	}
}

// TestModuleSubpackageMaps checks that a subpackage maps to its nearest module.
func TestModuleSubpackageMaps(t *testing.T) {
	in := requirementsInputs(t, writeTree(t, requirementsTree()))
	rows, _ := readModuleTable(in.tree)
	moduleDir := moduleDirs(rows, in.byDir)
	moduleByDir := map[string]string{}
	for name, dir := range moduleDir {
		moduleByDir[dir] = name
	}
	if got := moduleOfDir("internal/broker/helper", moduleByDir); got != "broker" {
		t.Fatalf("moduleOfDir = %q, want broker", got)
	}
}

// TestRequirementChainUnmappedComment checks that a package with no module, and
// a module whose document cites nothing, get a comment.
func TestRequirementChainUnmappedComment(t *testing.T) {
	in := requirementsInputs(t, writeTree(t, requirementsTree()))
	s := newSuggestion("a", "b")
	if err := addRequirements(in, s, map[string]bool{
		"cmd/peers":        true,
		"internal/netdial": true,
		"internal/chat":    true,
	}); err != nil {
		t.Fatalf("addRequirements: %v", err)
	}
	got := s.Format()
	for _, want := range []string{
		"# no module maps cmd/peers",
		"# no module maps internal/netdial",
		"# module chat cites no requirement: internal/chat",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("output lacks %q:\n%s", want, got)
		}
	}
}

// TestCitedIDsExpandsRanges checks that an "X through Y" or "X to Y" range
// expands into every id between, sharing its prefix.
func TestCitedIDsExpandsRanges(t *testing.T) {
	cases := []struct {
		name string
		text string
		want []string
	}{
		{"same width", "`REQ-relay-001` through `REQ-relay-003`", []string{"REQ-relay-001", "REQ-relay-002", "REQ-relay-003"}},
		{"growing width", "REQ-relay-09 through REQ-relay-11", []string{"REQ-relay-09", "REQ-relay-10", "REQ-relay-11"}},
		{"different prefixes are not a range", "REQ-relay-001 through REQ-broker-003", []string{"REQ-broker-003", "REQ-relay-001"}},
		{"a descending range is not expanded", "REQ-relay-005 through REQ-relay-003", []string{"REQ-relay-003", "REQ-relay-005"}},
		{"prose containing through is not a range", "The rule about `REQ-relay-001` is described through the design and also cites `REQ-relay-003`.", []string{"REQ-relay-001", "REQ-relay-003"}},
		{"to range", "`REQ-relay-030` to `REQ-relay-033`", []string{"REQ-relay-030", "REQ-relay-031", "REQ-relay-032", "REQ-relay-033"}},
		{"prose containing to is not a range", "Compare `REQ-relay-030` to the rule at `REQ-relay-033`.", []string{"REQ-relay-030", "REQ-relay-033"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := citedIDs(tc.text); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("citedIDs(%q) = %v, want %v", tc.text, got, tc.want)
			}
		})
	}
}

// TestREQNameMatches pins the TestREQ<Feature><nnn> matching rule.
func TestREQNameMatches(t *testing.T) {
	cases := []struct {
		name string
		id   string
		want bool
	}{
		{"TestREQRelay095_X", "REQ-relay-095", true},
		{"TestREQRelay0951", "REQ-relay-095", false},
		{"TestREQRelay09", "REQ-relay-095", false},
		{"TestREQBrokerConfig039_X", "REQ-broker-config-039", true},
		{"TestREQBrokerConfig039", "REQ-broker-config-039", true},
	}
	for _, tc := range cases {
		if got := testMatchesReq(tc.name, tc.id); got != tc.want {
			t.Errorf("testMatchesReq(%q, %q) = %v, want %v", tc.name, tc.id, got, tc.want)
		}
	}
}

// TestRequirementChainNameMatchesTest checks that a scenario test cited by no
// E2E line is selected through its name matching a requirement id.
func TestRequirementChainNameMatchesTest(t *testing.T) {
	in := requirementsInputs(t, writeTree(t, requirementsTree()))
	s := newSuggestion("a", "b")
	if err := addRequirements(in, s, map[string]bool{"internal/broker": true}); err != nil {
		t.Fatalf("addRequirements: %v", err)
	}
	got := s.Format()
	if !strings.Contains(got, "e2e ./test/e2e TestREQBroker095_ByName") {
		t.Errorf("output lacks the name-matched test:\n%s", got)
	}
	if !strings.Contains(got, "test name matches requirement REQ-broker-095") {
		t.Errorf("output lacks the name-match reason:\n%s", got)
	}
}

// TestRequirementChainCitesNoTest checks that a module whose requirements cite
// no test gets one comment.
func TestRequirementChainCitesNoTest(t *testing.T) {
	in := requirementsInputs(t, writeTree(t, requirementsTree()))
	s := newSuggestion("a", "b")
	if err := addRequirements(in, s, map[string]bool{"internal/inbox": true}); err != nil {
		t.Fatalf("addRequirements: %v", err)
	}
	if got := s.Format(); !strings.Contains(got, "# module inbox requirements cite no test: internal/inbox") {
		t.Errorf("output lacks the no-test comment:\n%s", got)
	}
}

// TestAddCitationRepoDarwinComment checks that a repository-level citation of a
// darwin test gives the macOS comment and no entry.
func TestAddCitationRepoDarwinComment(t *testing.T) {
	in := requirementsInputs(t, writeTree(t, requirementsTree()))
	s := newSuggestion("a", "b")
	added := addCitation(in, s, "update", "internal/update", "REQ-update-009",
		reqcite.Citation{Name: "TestREQUpdate009_Darwin", Repo: true}, nil)
	got := s.Format()
	if !added {
		t.Errorf("darwin citation not handled")
	}
	if strings.Contains(got, "\ne2e ") || strings.Contains(got, "\nunit ") {
		t.Errorf("darwin citation became an entry:\n%s", got)
	}
	if !strings.Contains(got, "# macOS draft-PR CI: requirement REQ-update-009 cites TestREQUpdate009_Darwin in test/e2e/darwinservice/update_test.go") {
		t.Errorf("darwin comment missing:\n%s", got)
	}
}

// TestAddE2ECitedRespectsRound checks that a directory-form citation adds an
// entry in the file's round and never an e2e entry for a unit or darwin test.
func TestAddE2ECitedRespectsRound(t *testing.T) {
	in := requirementsInputs(t, writeTree(t, requirementsTree()))

	unit := newSuggestion("a", "b")
	if !addE2ECited(in, unit, "test/e2e", "REQ-x-001", reqcite.Citation{Name: "TestPlain", Path: "test/e2e", Dir: true}, "reason") {
		t.Errorf("unit citation not handled")
	}
	unitOut := unit.Format()
	if strings.Contains(unitOut, "\ne2e ") {
		t.Errorf("unit test cited as e2e:\n%s", unitOut)
	}
	if !strings.Contains(unitOut, "unit ./test/e2e TestPlain") {
		t.Errorf("unit entry missing:\n%s", unitOut)
	}

	darwin := newSuggestion("a", "b")
	if !addE2ECited(in, darwin, "test/e2e/darwinservice", "REQ-y-002", reqcite.Citation{Name: "TestREQUpdate009_Darwin", Path: "test/e2e/darwinservice", Dir: true}, "reason") {
		t.Errorf("darwin citation not handled")
	}
	darwinOut := darwin.Format()
	if strings.Contains(darwinOut, "\ne2e ") {
		t.Errorf("darwin test cited as e2e:\n%s", darwinOut)
	}
	if !strings.Contains(darwinOut, "macOS draft-PR CI") {
		t.Errorf("darwin comment missing:\n%s", darwinOut)
	}
}

// TestSDKModuleCitesRequirements checks that the sdk module resolves the
// requirements its design documents cite, including REQ-sdk-001 once they sit
// in modules/sdk/, where the conformance document first cites it.
func TestSDKModuleCitesRequirements(t *testing.T) {
	root := repoRoot(t)
	rows, err := readModuleTable(root)
	if err != nil {
		t.Fatalf("readModuleTable: %v", err)
	}
	subdirectory := false
	for _, row := range rows {
		if row.name == "sdk" {
			subdirectory = strings.HasSuffix(row.doc, "/README.md")
		}
	}
	ids, err := moduleRequirementIDs(root, rows)
	if err != nil {
		t.Fatalf("moduleRequirementIDs: %v", err)
	}
	if len(ids["sdk"]) == 0 {
		t.Fatalf("module sdk cites no requirement")
	}
	if !subdirectory {
		t.Skip("the sdk row still points at a flat document; REQ-sdk-001 joins its ids once the design documents move into modules/sdk/")
	}
	if !containsString(ids["sdk"], "REQ-sdk-001") {
		t.Errorf("sdk ids = %v, want REQ-sdk-001 among them", ids["sdk"])
	}
}

// TestModuleRowsResolveInProject checks that every module row that has a package
// resolves to it.
func TestModuleRowsResolveInProject(t *testing.T) {
	root := repoRoot(t)
	list, err := listPackages(root)
	if err != nil {
		t.Fatalf("listPackages: %v", err)
	}
	byDir, _ := buildPackageMap(list, "github.com/wangzw/peers")
	rows, err := readModuleTable(root)
	if err != nil {
		t.Fatalf("readModuleTable: %v", err)
	}
	if len(rows) < 10 {
		t.Fatalf("read %d module rows, want at least 10", len(rows))
	}
	dirs := moduleDirs(rows, byDir)
	for _, row := range rows {
		candidates := []string{"internal/" + row.name, "pkg/" + row.name, "pkg/relay/" + row.name, "pkg/peers/" + row.name}
		if row.name == "relayserver" {
			candidates = []string{"pkg/relay"}
		}
		if row.name == "sdk" {
			candidates = []string{"pkg/peers"}
		}
		hasPackage := false
		for _, dir := range candidates {
			if info := byDir[dir]; info != nil && (row.name == info.Name || row.name == "relayserver" || row.name == "sdk") {
				hasPackage = true
			}
		}
		if hasPackage && dirs[row.name] == "" {
			t.Errorf("module %q has a package but did not resolve", row.name)
		}
		if _, ok := byDir[dirs[row.name]]; !ok && dirs[row.name] != "" {
			t.Errorf("module %q resolved to %q, not a package", row.name, dirs[row.name])
		}
	}
}

// TestModuleAliasMapsBrokerLocalpb checks that pkg/peers/localpb, the Broker's
// local interface contract at its reusable pkg/ path, maps to broker though
// broker's main package directory is internal/broker.
func TestModuleAliasMapsBrokerLocalpb(t *testing.T) {
	rows := []moduleRow{{name: "broker", doc: "docs/design/modules/design-broker.md"}}
	byDir := map[string]*pkgInfo{
		"internal/broker":   {ImportPath: "example.com/m/internal/broker", Dir: "internal/broker", Name: "broker"},
		"pkg/peers":         {ImportPath: "example.com/m/pkg/peers", Dir: "pkg/peers", Name: "peers"},
		"pkg/peers/localpb": {ImportPath: "example.com/m/pkg/peers/localpb", Dir: "pkg/peers/localpb", Name: "localpb"},
	}
	byPkg := moduleDirsByPackage(rows, byDir)
	if got := byPkg["pkg/peers/localpb"]; got != "broker" {
		t.Fatalf("pkg/peers/localpb maps to %q, want broker", got)
	}
	if got := moduleOfDir("pkg/peers/localpb", byPkg); got != "broker" {
		t.Fatalf("moduleOfDir(pkg/peers/localpb) = %q, want broker", got)
	}
}

// TestRequirementChainMapsLocalpbToBroker checks that addRequirements resolves
// a changed pkg/peers/localpb through the alias, so the change reaches broker's
// requirements instead of the sdk module that owns its pkg/peers parent.
func TestRequirementChainMapsLocalpbToBroker(t *testing.T) {
	in := requirementsInputs(t, writeTree(t, requirementsTree()))
	in.byDir["pkg/peers/localpb"] = &pkgInfo{ImportPath: "example.com/m/pkg/peers/localpb", Dir: "pkg/peers/localpb", Name: "localpb"}
	s := newSuggestion("a", "b")
	if err := addRequirements(in, s, map[string]bool{"pkg/peers/localpb": true}); err != nil {
		t.Fatalf("addRequirements: %v", err)
	}
	got := s.Format()
	for _, want := range []string{
		"e2e ./test/e2e TestREQBrokerConfig039_X",
		"unit ./internal/broker TestUnitBroker",
		"module broker, changed package pkg/peers/localpb",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("output lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "no module maps pkg/peers/localpb") {
		t.Errorf("localpb mapped to no module:\n%s", got)
	}
}

// TestModuleDirsResolveReusablePackages checks that envelope and localclient
// resolve to their packages under pkg/peers.
func TestModuleDirsResolveReusablePackages(t *testing.T) {
	rows := []moduleRow{
		{name: "envelope", doc: "docs/design/modules/design-envelope.md"},
		{name: "localclient", doc: "docs/design/modules/design-localclient.md"},
	}
	byDir := map[string]*pkgInfo{
		"pkg/peers/envelope":    {ImportPath: "example.com/m/pkg/peers/envelope", Dir: "pkg/peers/envelope", Name: "envelope"},
		"pkg/peers/localclient": {ImportPath: "example.com/m/pkg/peers/localclient", Dir: "pkg/peers/localclient", Name: "localclient"},
	}
	dirs := moduleDirs(rows, byDir)
	for name, want := range map[string]string{
		"envelope":    "pkg/peers/envelope",
		"localclient": "pkg/peers/localclient",
	} {
		if got := dirs[name]; got != want {
			t.Errorf("%s -> %q, want %q", name, got, want)
		}
	}
}
