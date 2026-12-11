// Package sysfixture describes and builds the binaries the macOS system-level
// service tests install and run. The suite installs root-owned files and runs
// as root, so its fixtures are built before it starts, as the invoking
// account, and the suite only reads them from the directory BinDirEnv names.
package sysfixture

import (
	"fmt"
	"os"
	"path/filepath"
)

const (
	// BinDirEnv names the absolute directory holding the prebuilt fixtures.
	BinDirEnv = "PEERS_E2E_DARWIN_BIN_DIR"
	// TestAccountEnv names the ordinary account the suite drops privileges to.
	TestAccountEnv = "PEERS_TEST_ACCOUNT"
	// TestBinary is the suite's own test binary, which go test -c writes.
	TestBinary = "system.test"
)

// Fixture file names under BinDirEnv.
const (
	// Product is the product the suite installs as /usr/local/libexec/peers-test.
	Product = "peers-test"
	// TestenvProduct is the product built with the peers_testenv tag, whose
	// run-log cap the rotation test scales down with PEERS_TEST_LOG_SIZE_KIB.
	TestenvProduct = "peers-testenv"
	// RoleHelper is the helper-role program the suite installs as
	// /usr/local/libexec/peers-e2e.
	RoleHelper = "sysrole"
	// OldRelease is OldVersion built with the peers_testenv tag.
	OldRelease = "peers-old"
	// NextRelease is NewVersion with the next release's Broker plist marker.
	NextRelease = "peers-next"
	// FailingNextRelease is NewVersion with the Broker plist marker and a
	// post-update step that rewrites the definition and then fails.
	FailingNextRelease = "peers-failing-next"
	// RelayNextRelease is NewVersion with the Broker and relay plist markers.
	RelayNextRelease = "peers-relay-next"
	// RelayFailingNextRelease is RelayNextRelease with a failing post-update
	// command.
	RelayFailingNextRelease = "peers-relay-failing-next"
	// RelaySlowNextRelease is RelayNextRelease with a relay that delays its
	// status record past a shortened update wait.
	RelaySlowNextRelease = "peers-relay-slow-next"
)

// Values the tests assert and the release builds embed.
const (
	OldVersion = "0.1.0"
	NewVersion = "0.1.2"

	// NextEnvName is an environment entry only the next release's plist
	// templates carry, so launchd reporting it proves the rewritten definition
	// is the one loaded.
	NextEnvName  = "PEERS_E2E_POST_UPDATE"
	NextEnvValue = "next-format"

	// RelayNextEnvName is the relay counterpart of NextEnvName.
	RelayNextEnvName  = "PEERS_E2E_RELAY_NEXT"
	RelayNextEnvValue = "next-format"

	// FailRewriteError is the error the failing next release's post-update
	// step returns after rewriting the service definition.
	FailRewriteError = "the next release rewrote the service definition and then failed: e2e"
)

// sourceEdit rewrites one occurrence of original with replacement in path,
// relative to the module root. A build requires every edit to match exactly
// once, so a tree change fails the build rather than producing an unmodified
// release.
type sourceEdit struct {
	path        string
	original    string
	replacement string
}

// fixtureSpec is one binary Build produces. An empty version builds the
// package exactly as the suite built it inline before: the product with a
// plain go build, the helper and the test repository's packages likewise.
type fixtureSpec struct {
	name    string
	pkg     string
	version string
	tags    []string
	edits   []sourceEdit
}

// plistEnvironmentEntry is the plist snippet a next release's template adds
// inside its EnvironmentVariables dictionary.
func plistEnvironmentEntry(name, value string) string {
	return "\t\t<key>" + name + "</key>\n\t\t<string>" + value + "</string>\n"
}

var (
	// brokerDaemonMarkerEdit adds the marker entry to the daemon template's
	// EnvironmentVariables dictionary, which holds only PEERS_RUN_LOG.
	brokerDaemonMarkerEdit = sourceEdit{
		path:        "internal/service/units.go",
		original:    "\t\t<key>PEERS_RUN_LOG</key>\n\t\t<string>/var/log/peers/broker.log</string>\n",
		replacement: "\t\t<key>PEERS_RUN_LOG</key>\n\t\t<string>/var/log/peers/broker.log</string>\n" + plistEnvironmentEntry(NextEnvName, NextEnvValue),
	}
	// brokerAgentMarkerEdit is the same marker in the user-level plist
	// template, whose value is a format argument; the Umask line keeps the
	// match unique to that template.
	brokerAgentMarkerEdit = sourceEdit{
		path: "internal/service/units.go",
		original: "\t<key>Umask</key>\n\t<integer>63</integer>\n" +
			"\t<key>StandardOutPath</key>\n\t<string>%s</string>\n" +
			"\t<key>StandardErrorPath</key>\n\t<string>%s</string>\n" +
			"\t<key>EnvironmentVariables</key>\n\t<dict>\n",
		replacement: "\t<key>Umask</key>\n\t<integer>63</integer>\n" +
			"\t<key>StandardOutPath</key>\n\t<string>%s</string>\n" +
			"\t<key>StandardErrorPath</key>\n\t<string>%s</string>\n" +
			"\t<key>EnvironmentVariables</key>\n\t<dict>\n" + plistEnvironmentEntry(NextEnvName, NextEnvValue),
	}
	// postUpdateFailureEdit makes the next release's hidden post-update command
	// do its rewrite and then fail, so the update has to roll back.
	postUpdateFailureEdit = sourceEdit{
		path: "cmd/peers/internal_cmd.go",
		original: "\t\t\tRunE: func(cmd *cobra.Command, args []string) error {\n" +
			"\t\t\t\treturn commandResult(a.postUpdateCmd(cmd.Context(), args))\n" +
			"\t\t\t},\n",
		replacement: "\t\t\tRunE: func(cmd *cobra.Command, args []string) error {\n" +
			"\t\t\t\t_ = a.postUpdateCmd(cmd.Context(), args)\n" +
			"\t\t\t\treturn fmt.Errorf(\"the next release's post-update step failed: e2e\")\n" +
			"\t\t\t},\n",
	}
	// relayMarkerEdit adds an environment entry only the next release's relay
	// daemon plist carries; the relay daemon's log path is unique to that
	// template.
	relayMarkerEdit = sourceEdit{
		path:        "internal/service/units.go",
		original:    "\t\t<key>PEERS_RUN_LOG</key>\n\t\t<string>/var/log/peers-relay/relay.log</string>\n",
		replacement: "\t\t<key>PEERS_RUN_LOG</key>\n\t\t<string>/var/log/peers-relay/relay.log</string>\n" + plistEnvironmentEntry(RelayNextEnvName, RelayNextEnvValue),
	}
	// relaySlowStatusEdit delays the next release's relay before it writes its
	// status record, so a shortened update wait runs out.
	relaySlowStatusEdit = sourceEdit{
		path:     "internal/relay/run.go",
		original: "func Run(ctx context.Context, opts Options) error {\n",
		replacement: "func Run(ctx context.Context, opts Options) error {\n" +
			"\tselect {\n" +
			"\tcase <-ctx.Done():\n" +
			"\t\treturn ctx.Err()\n" +
			"\tcase <-time.After(40 * time.Second):\n" +
			"\t}\n",
	}
)

// fixtures are the binaries Build produces, in build order.
var fixtures = []fixtureSpec{
	{name: Product, pkg: "./cmd/peers"},
	{name: TestenvProduct, pkg: "./cmd/peers", tags: []string{"peers_testenv"}},
	{name: RoleHelper, pkg: "./test/e2e/darwinservice/sysrole"},
	{name: OldRelease, pkg: "./cmd/peers", version: OldVersion, tags: []string{"peers_testenv"}},
	{name: NextRelease, pkg: "./cmd/peers", version: NewVersion, edits: []sourceEdit{brokerDaemonMarkerEdit, brokerAgentMarkerEdit}},
	{name: FailingNextRelease, pkg: "./cmd/peers", version: NewVersion, edits: []sourceEdit{
		brokerDaemonMarkerEdit,
		{
			path:        "internal/service/postupdate.go",
			original:    "\t}\n\treturn nil\n}\n\n// rewriteRelayStartCommand",
			replacement: "\t}\n\treturn fmt.Errorf(\"" + FailRewriteError + "\")\n}\n\n// rewriteRelayStartCommand",
		},
	}},
	{name: RelayNextRelease, pkg: "./cmd/peers", version: NewVersion, edits: []sourceEdit{brokerDaemonMarkerEdit, relayMarkerEdit}},
	{name: RelayFailingNextRelease, pkg: "./cmd/peers", version: NewVersion, edits: []sourceEdit{brokerDaemonMarkerEdit, relayMarkerEdit, postUpdateFailureEdit}},
	{name: RelaySlowNextRelease, pkg: "./cmd/peers", version: NewVersion, edits: []sourceEdit{brokerDaemonMarkerEdit, relayMarkerEdit, relaySlowStatusEdit}},
}

// Path returns the fixture name's path under BinDirEnv. It errors when the
// variable is unset or not absolute, or when the file is missing.
func Path(name string) (string, error) {
	dir := os.Getenv(BinDirEnv)
	if dir == "" {
		return "", fmt.Errorf("%s is not set; point it at the directory make e2e-darwin-system built", BinDirEnv)
	}
	if !filepath.IsAbs(dir) {
		return "", fmt.Errorf("%s %q is not an absolute path", BinDirEnv, dir)
	}
	path := filepath.Join(dir, name)
	if _, err := os.Stat(path); err != nil {
		return "", fmt.Errorf("%s: %w; run make e2e-darwin-system to build it", path, err)
	}
	return path, nil
}
