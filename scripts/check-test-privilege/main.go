// Command check-test-privilege enforces the test isolation policy: a test
// changes no network configuration, captures no packets, and uses root or sudo
// only to exercise behaviour a requirement says runs as root.
//
// The policy is recorded in docs/adr/adr-tests-change-no-host-state.md. A
// network change or a packet capture has no exemption: iptables, nft, tc,
// sysctl, tcpdump, a mutating ip subcommand, ss -K, a compose sysctls, cap_add
// or routed gateway, and a Dockerfile that installs a capture tool are always
// findings. A root use is exempt only by a marker naming the requirement that
// describes the behaviour, and that requirement's statement must say root.
//
// The marker forms are:
//
//	//rootreq:allow REQ-<id> <reason>   one line, and the line after it
//	# rootreq:allow REQ-<id> <reason>    the same in a non-Go file
//	//rootreq:file REQ-<id> <reason>     the file's first comment block
//	# rootreq:file REQ-<id> <reason>     the same in a non-Go file
//	<dir>/.rootreq                       the directory and its subdirectories
//
// A marker may name several requirement ids. An id must be a ### REQ- heading
// under -prd, the statement before its - **Acceptance** line must say the
// behaviour runs as root, in the words "run as root", "runs as root" or
// "running as root", not negated, and the reason must not be empty. A
// statement that names root only to exclude it, such as "non-root" or "without
// root", does not count. A marker that exempts nothing fails, so an exemption
// left behind after the use is removed is reported.
//
// A finding is exempted by the most specific valid marker that covers it: the
// line markers covering its line, else its file's file markers, else the
// .rootreq lines above its file whose requirement id the file names. A file
// names an id when the id is a whole token in its text outside a rootreq:
// marker comment. Every marker a finding is attributed to counts as used, so a
// .rootreq line whose id no file under it names is reported unused, as is a
// file marker whose findings all sit under line markers.
//
// In a workflow a marker on a step's - name: or run: line covers the whole
// step; elsewhere a line marker covers its own line and the next one. The step
// range comes from the yaml.v3 node line numbers, not from indentation.
//
// The checker reads only the tree. -report lists every finding with per-rule
// counts and exits 0, so it can calibrate the rules before a tree passes.
package main

import (
	"flag"
	"fmt"
	"go/ast"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

const (
	allowMarker = "rootreq:allow"
	fileMarker  = "rootreq:file"
	dirMarker   = ".rootreq"
)

// skipPaths are root-relative directories that are not project source.
// .workflow keeps scratch copies of the tree out of the scan.
var skipPaths = []string{
	".git", ".claude", ".workflow", ".site-build", "third_party", "vendor",
	"node_modules", "docs", "scripts/check-test-privilege",
}

// execServices records, for every compose service the check scans, whether it
// runs as an ordinary account. run sets it before scanning so an exec into a
// known service can be judged.
var execServices map[string]bool

// networkPrograms are commands that change network configuration or capture
// packets. They are class N: no marker exempts them.
var networkPrograms = map[string]bool{
	"iptables":         true,
	"ip6tables":        true,
	"iptables-save":    true,
	"iptables-restore": true,
	"nft":              true,
	"tc":               true,
	"sysctl":           true,
	"tcpdump":          true,
	"tshark":           true,
	"dumpcap":          true,
	"conntrack":        true,
	"ipset":            true,
	"ifconfig":         true,
	"route":            true,
	"brctl":            true,
	"pfctl":            true,
	"dnctl":            true,
	"networksetup":     true,
}

// networkPackages are installed by a Dockerfile. Installing one is class N.
var networkPackages = map[string]bool{
	"iptables":  true,
	"ip6tables": true,
	"nftables":  true,
	"tcpdump":   true,
	"tshark":    true,
	"dumpcap":   true,
}

// networkRules names the findings a marker cannot exempt.
var networkRules = map[string]bool{
	"network-command":            true,
	"ip-network-change":          true,
	"ss-kill":                    true,
	"packet-capture":             true,
	"proc-sys-net":               true,
	"cap-add-network":            true,
	"sysctl-flag":                true,
	"network-mode-host":          true,
	"compose-sysctls":            true,
	"compose-cap-add-network":    true,
	"compose-routed":             true,
	"compose-network-mode-host":  true,
	"dockerfile-network-package": true,
}

// validationRules are findings about a marker or an AsRoot requirement. They
// are never exempted by a marker.
var validationRules = map[string]bool{
	"marker-no-reason":    true,
	"marker-unknown-req":  true,
	"marker-req-not-root": true,
	"marker-unused":       true,
	"marker-bad-dir":      true,
	"asroot-unknown-req":  true,
	"asroot-req-not-root": true,
	"asroot-nonliteral":   true,
}

// rootSyscalls are the syscall/unix selectors that change identity or enter
// another namespace.
var rootSyscalls = map[string]bool{
	"Setuid":    true,
	"Seteuid":   true,
	"Setgid":    true,
	"Setegid":   true,
	"Setgroups": true,
	"Setresuid": true,
	"Setresgid": true,
	"Setns":     true,
	"Chroot":    true,
	"Mount":     true,
	"Unshare":   true,
}

// shellKeywords are skipped so the program after them is found in execution
// position.
var shellKeywords = map[string]bool{
	"if": true, "then": true, "elif": true, "else": true, "fi": true,
	"while": true, "until": true, "do": true, "done": true, "case": true,
	"esac": true, "in": true, "for": true, "function": true, "select": true,
	"return": true, "!": true, "{": true, "}": true,
}

// shellWrappers run the program that follows them, sometimes with flags.
var shellWrappers = map[string]bool{
	"env": true, "command": true, "exec": true, "nohup": true, "nice": true, "time": true,
	"xargs": true,
}

// shellCommandPrograms run their -c operand as a shell command.
var shellCommandPrograms = map[string]bool{
	"sh": true, "bash": true, "dash": true, "zsh": true, "ksh": true,
	"su": true, "runuser": true, "script": true,
}

// sudoPrograms raise privilege like sudo. A call position or a command word
// that names one is a root use.
var sudoPrograms = map[string]bool{
	"sudo": true, "su": true, "runuser": true, "doas": true,
}

// shortNetworkPrograms count only in execution position in a shell. In a Go
// call tc and the other long names count at any position; route has its own
// execution-position rule.
var shortNetworkPrograms = map[string]bool{
	"ip": true, "tc": true, "ss": true,
}

// execCallNames run the command word among their arguments. A bare root
// program passed to one of them is a root use.
var execCallNames = map[string]bool{
	"Command": true, "CommandContext": true, "Root": true, "RootOK": true,
	"Run": true, "RunContext": true, "Exec": true, "ExecTimeout": true, "RunAs": true,
}

// ipObjects are the ip object names in iproute2's ip/ip.c cmds[] order,
// including the aliases and objects iproute2 6.1 registers. A prefix resolves
// to the first name in this order that it starts, so l is link, m is maddress,
// n is neighbor, net is netns, t is tunnel and tc is tcp_metrics.
var ipObjects = []string{
	"address", "addrlabel", "maddress", "mroute", "mrule", "macsec",
	"monitor", "mptcp", "neighbor", "neighbour", "link", "l2tp", "fou",
	"ila", "ioam", "netns", "netconf", "nexthop", "ntable", "ntbl",
	"route", "rule", "tunnel", "tunl", "tuntap", "tap", "token",
	"tcp_metrics", "tcpmetrics", "stats", "xfrm", "vrf", "sr",
}

// resolveIPObject returns the ip object a word names, full or a prefix in
// iproute2 table order.
func resolveIPObject(sub string) (string, bool) {
	for _, object := range ipObjects {
		if strings.HasPrefix(object, sub) {
			return object, true
		}
	}
	return "", false
}

var (
	reqHeading = regexp.MustCompile(`^###\s+(REQ-[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*-[0-9]{3,})\s*$`)
	reqID      = regexp.MustCompile(`^REQ-[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*-[0-9]{3,}$`)
	rootPhrase = regexp.MustCompile(`(?i)\b(?:run|runs|running)\s+as\s+root\b`)
	reqToken   = regexp.MustCompile(`\bREQ-[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*-[0-9]{3,}\b`)
	kFlag      = regexp.MustCompile(`^-[A-Za-z]*K[A-Za-z]*$`)
	targetLine = regexp.MustCompile(`^([A-Za-z0-9_.-]+):`)
	scriptRef  = regexp.MustCompile(`(?:\./)?scripts/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*`)
)

// finding is one violation. Class N findings have no exemption; class R
// findings are exempted by a valid marker.
type finding struct {
	File  string
	Line  int
	Class byte
	Rule  string
	Text  string
}

// marker is one exemption. Kind is 'L' (line and the next), 'F' (whole file)
// or 'D' (a directory subtree, named by Dir).
type marker struct {
	File   string
	Line   int
	Kind   byte
	Dir    string
	Start  int
	End    int
	ReqIDs []string
	Reason string
}

// word is a command word with the source line it came from.
type word struct {
	text string
	line int
}

// physicalLine carries a source line number with its text.
type physicalLine struct {
	line int
	text string
}

// hit is a rule match before its class is attached.
type hit struct {
	rule string
	text string
	line int
}

// position says where in a word list a program can count. cmdAny matches a
// network program anywhere, for the arguments of a call that runs a command.
// cmdExec matches a program only in execution position, for an argv table. cmdText
// additionally matches a long program name at any word position, for a shell.
type position int

const (
	cmdExec position = iota
	cmdAny
	cmdText
)

func main() {
	root := flag.String("root", ".", "directory to scan from")
	prd := flag.String("prd", filepath.Join("docs", "prd", "features"), "directory holding the requirement documents")
	report := flag.Bool("report", false, "list every finding with per-rule counts and exit 0")
	flag.Parse()
	n, err := run(*root, *prd, *report, os.Stderr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "check-test-privilege: %v\n", err)
		os.Exit(1)
	}
	os.Exit(exitCode(n, *report))
}

// exitCode is the process status a run with n findings and the -report flag
// has: a report run always succeeds, and a normal run fails on a finding.
func exitCode(n int, report bool) int {
	if n > 0 && !report {
		return 1
	}
	return 0
}

// run scans root, prints every remaining finding to out and returns how many
// there are. A report run always succeeds; a normal run with findings prints
// the last line that says how to fix them.
func run(root, prd string, report bool, out io.Writer) (int, error) {
	if !filepath.IsAbs(prd) {
		prd = filepath.Join(root, prd)
	}
	reqs, err := loadRequirements(prd)
	if err != nil {
		return 0, err
	}
	execServices = collectExecServices(root)
	extra := makefileScriptPaths(root)
	var findings []finding
	var markers []marker
	named := map[string]map[string]bool{}
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, relErr := filepath.Rel(root, p)
		if relErr != nil {
			return relErr
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if rel == "." {
				return nil
			}
			if skipPath(rel) {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Name() == dirMarker {
			ds, derr := readDirMarker(rel, p)
			if derr != nil {
				return derr
			}
			markers = append(markers, ds...)
			return nil
		}
		if !inScope(rel) && !extensionless(rel) && !extra[rel] && !isGoOutsideTestAndTestkit(rel) {
			return nil
		}
		data, rerr := os.ReadFile(p)
		if rerr != nil {
			return fmt.Errorf("read %s: %w", rel, rerr)
		}
		if !inScope(rel) && !extra[rel] && !isShebang(data) && !testenvOnlyGoFile(rel, data) {
			return nil
		}
		named[rel] = namedRequirements(data)
		fsFindings, fsMarkers, serr := scanFile(rel, data, reqs)
		if serr != nil {
			return serr
		}
		findings = append(findings, fsFindings...)
		markers = append(markers, fsMarkers...)
		return nil
	})
	if err != nil {
		return 0, err
	}

	kept, markerFindings := applyMarkers(findings, markers, reqs, named)
	all := dedupe(append(kept, markerFindings...))
	sortFindings(all)

	for _, f := range all {
		printf(out, "%s:%d: %s: %s\n", f.File, f.Line, f.Rule, f.Text)
	}
	if report {
		counts := make(map[string]int)
		for _, f := range all {
			counts[f.Rule]++
		}
		rules := make([]string, 0, len(counts))
		for rule := range counts {
			rules = append(rules, rule)
		}
		sort.Strings(rules)
		for _, rule := range rules {
			printf(out, "%s: %d finding(s)\n", rule, counts[rule])
		}
		printf(out, "%d finding(s) (report only; not failing)\n", len(all))
		return len(all), nil
	}
	if len(all) == 0 {
		return 0, nil
	}
	printf(out, "check-test-privilege: %d finding(s); a network change or packet capture has no exemption, and a root use needs //rootreq:allow REQ-<id> <reason> (or rootreq:file / .rootreq) citing a requirement whose statement says the behaviour runs as root. A file under a .rootreq must name the requirement it exercises. Run with -report to list findings without failing.\n", len(all))
	return len(all), nil
}

// printf writes one line and ignores the error, as checksignals does: a closed
// stderr is not a finding.
func printf(out io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(out, format, args...)
}

// inScope reports whether rel is a file the policy covers: a Go test file
// anywhere, a Go file compiled only under peers_testenv, any Go file under
// test/ or internal/testkit/, and the test-side shell, compose, Dockerfile,
// Makefile and CI files. A .mk file is scanned like a Makefile, a .bash file
// and a Containerfile under test/ like a shell and a Dockerfile, and a
// testdata/ directory, a .py file and a .txtar file are left alone.
func inScope(rel string) bool {
	if hasPathSegment(rel, "testdata") {
		return false
	}
	base := path.Base(rel)
	switch {
	case rel == "Makefile" || strings.HasSuffix(rel, ".mk"):
		return true
	case strings.HasPrefix(rel, ".github/workflows/"):
		return strings.HasSuffix(base, ".yml") || strings.HasSuffix(base, ".yaml")
	case strings.HasPrefix(rel, ".github/actions/"):
		return base == "action.yml" || base == "action.yaml"
	case strings.HasPrefix(rel, "test/"):
		return strings.HasSuffix(base, ".go") ||
			strings.HasSuffix(base, ".sh") ||
			strings.HasSuffix(base, ".bash") ||
			strings.HasSuffix(base, ".yaml") ||
			strings.HasSuffix(base, ".yml") ||
			isDockerfile(base) ||
			base == "Makefile"
	case strings.HasSuffix(rel, "_test.go") || strings.HasSuffix(rel, "_testenv.go"):
		return true
	case strings.HasPrefix(rel, "internal/testkit/") && strings.HasSuffix(base, ".go"):
		return true
	}
	return false
}

// hasPathSegment reports whether rel has seg as a path segment.
func hasPathSegment(rel, seg string) bool {
	for _, part := range strings.Split(rel, "/") {
		if part == seg {
			return true
		}
	}
	return false
}

// isGoOutsideTestAndTestkit reports whether rel is a Go file whose build
// constraint decides whether it is scanned: outside test/ and internal/testkit/,
// where a Go file is scanned only when it needs peers_testenv.
func isGoOutsideTestAndTestkit(rel string) bool {
	if !strings.HasSuffix(rel, ".go") {
		return false
	}
	return !strings.HasPrefix(rel, "test/") && !strings.HasPrefix(rel, "internal/testkit/")
}

// testenvOnlyGoFile reports a Go file outside test/ and internal/testkit/ whose
// //go:build expression is false when peers_testenv is false and every other
// tag is true, the files compiled only under the test hook. The !peers_testenv
// release files stay out.
func testenvOnlyGoFile(rel string, data []byte) bool {
	if !isGoOutsideTestAndTestkit(rel) {
		return false
	}
	expr := buildConstraintExpr(data)
	if expr == nil {
		return false
	}
	return !expr.Eval(func(tag string) bool { return tag != "peers_testenv" })
}

// buildConstraintExpr returns the file's //go:build or // +build expression.
func buildConstraintExpr(data []byte) constraint.Expr {
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "//go:build") && !strings.HasPrefix(trimmed, "// +build") {
			continue
		}
		if expr, err := constraint.Parse(trimmed); err == nil {
			return expr
		}
	}
	return nil
}

// extensionless reports a file under test/ with no extension, which may be a
// shell script named without one.
func extensionless(rel string) bool {
	if !strings.HasPrefix(rel, "test/") {
		return false
	}
	base := path.Base(rel)
	return path.Ext(base) == "" && base != "Makefile" && !strings.HasPrefix(base, "Dockerfile")
}

// isShebang reports a file that starts with #!.
func isShebang(data []byte) bool {
	return strings.HasPrefix(string(data), "#!")
}

// skipPath reports whether rel is under a root-relative directory the policy
// leaves alone.
func skipPath(rel string) bool {
	for _, skip := range skipPaths {
		if rel == skip || strings.HasPrefix(rel, skip+"/") {
			return true
		}
	}
	return false
}

// scanFile dispatches one file to the scanner for its kind.
func scanFile(rel string, data []byte, reqs map[string]bool) ([]finding, []marker, error) {
	switch {
	case strings.HasSuffix(rel, ".go"):
		return scanGo(rel, data, reqs)
	case isWorkflow(rel):
		return scanWorkflow(rel, data)
	case isDockerfile(path.Base(rel)):
		return scanDockerfile(rel, data)
	case path.Base(rel) == "Makefile":
		return scanMakefile(rel, data)
	case strings.HasSuffix(rel, ".yaml") || strings.HasSuffix(rel, ".yml"):
		if isCompose(rel) || yamlHasServices(data) {
			return scanCompose(rel, data)
		}
		return scanWorkflow(rel, data)
	default:
		return scanShell(rel, data)
	}
}

// isDockerfile reports a Dockerfile or Containerfile by its name or its
// .Dockerfile suffix.
func isDockerfile(base string) bool {
	return strings.HasPrefix(base, "Dockerfile") || strings.HasPrefix(base, "Containerfile") ||
		strings.HasSuffix(base, ".Dockerfile")
}

// yamlHasServices reports whether a YAML document has a top-level services key.
func yamlHasServices(data []byte) bool {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return false
	}
	if len(doc.Content) == 0 || doc.Content[0].Kind != yaml.MappingNode {
		return false
	}
	return hasKey(doc.Content[0], "services")
}

// isWorkflow reports whether rel is a workflow or a composite action, both of
// which carry steps with run: blocks.
func isWorkflow(rel string) bool {
	base := path.Base(rel)
	if strings.HasPrefix(rel, ".github/workflows/") {
		return strings.HasSuffix(base, ".yml") || strings.HasSuffix(base, ".yaml")
	}
	if strings.HasPrefix(rel, ".github/actions/") {
		return base == "action.yml" || base == "action.yaml"
	}
	return false
}

func isCompose(rel string) bool {
	base := path.Base(rel)
	if base == "compose.yaml" || base == "compose.yml" {
		return true
	}
	if !strings.HasSuffix(base, ".yaml") && !strings.HasSuffix(base, ".yml") {
		return false
	}
	return strings.Contains(rel, "compose/")
}

// composeArgFlags are the docker compose global options that take a value.
var composeArgFlags = map[string]bool{
	"-f": true, "--file": true, "-p": true, "--project-name": true,
	"--profile": true, "--env-file": true, "--project-directory": true,
	"--ansi": true, "--parallel": true,
}

// collectExecServices maps every compose service in the tree to whether it runs
// as an ordinary account: it has a non-root user:, or no user and a build whose
// Dockerfile ends with a non-root USER. An image service without a user is
// unknown and counts as root. A name in more than one file is non-root only when
// every definition is.
func collectExecServices(root string) map[string]bool {
	services := map[string]bool{}
	seen := map[string]bool{}
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, relErr := filepath.Rel(root, p)
		if relErr != nil {
			return relErr
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if rel == "." {
				return nil
			}
			if skipPath(rel) {
				return filepath.SkipDir
			}
			return nil
		}
		base := path.Base(rel)
		if !isCompose(rel) && !strings.HasSuffix(base, ".yaml") && !strings.HasSuffix(base, ".yml") {
			return nil
		}
		data, rerr := os.ReadFile(p)
		if rerr != nil {
			return nil
		}
		if !isCompose(rel) && !yamlHasServices(data) {
			return nil
		}
		collectComposeServices(services, seen, root, rel, data)
		return nil
	})
	return services
}

func collectComposeServices(out, seen map[string]bool, root, rel string, data []byte) {
	var doc yaml.Node
	if yaml.Unmarshal(data, &doc) != nil {
		return
	}
	services := composeServicesNode(&doc)
	if services == nil {
		return
	}
	for i := 0; i+1 < len(services.Content); i += 2 {
		name := services.Content[i].Value
		svc := services.Content[i+1]
		if svc.Kind != yaml.MappingNode {
			continue
		}
		nonRoot := serviceRunsNonRoot(root, rel, svc)
		if seen[name] {
			out[name] = out[name] && nonRoot
		} else {
			out[name] = nonRoot
			seen[name] = true
		}
	}
}

func composeServicesNode(doc *yaml.Node) *yaml.Node {
	if len(doc.Content) == 0 || doc.Content[0].Kind != yaml.MappingNode {
		return nil
	}
	top := doc.Content[0]
	for i := 0; i+1 < len(top.Content); i += 2 {
		if top.Content[i].Value == "services" && top.Content[i+1].Kind == yaml.MappingNode {
			return top.Content[i+1]
		}
	}
	return nil
}

func serviceRunsNonRoot(root, rel string, svc *yaml.Node) bool {
	var user string
	haveUser := false
	var build *yaml.Node
	for i := 0; i+1 < len(svc.Content); i += 2 {
		key, value := svc.Content[i], svc.Content[i+1]
		switch key.Value {
		case "user":
			user, haveUser = value.Value, true
		case "build":
			build = value
		}
	}
	if haveUser {
		return !composeUserRoot(user)
	}
	if build != nil {
		return buildDockerfileNonRoot(root, rel, build)
	}
	return false
}

func buildDockerfileNonRoot(root, rel string, build *yaml.Node) bool {
	context := "."
	dockerfile := "Dockerfile"
	switch build.Kind {
	case yaml.ScalarNode:
		context = build.Value
	case yaml.MappingNode:
		for i := 0; i+1 < len(build.Content); i += 2 {
			switch build.Content[i].Value {
			case "context":
				context = build.Content[i+1].Value
			case "dockerfile":
				dockerfile = build.Content[i+1].Value
			}
		}
	}
	dir := filepath.Dir(filepath.Join(root, filepath.FromSlash(rel)))
	data, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(context), filepath.FromSlash(dockerfile)))
	if err != nil {
		return false
	}
	return finalUserNonRoot(data)
}

func finalUserNonRoot(data []byte) bool {
	final := ""
	for _, ins := range dockerInstructions(splitLines(data)) {
		if ins.keyword != "USER" {
			continue
		}
		fields := strings.Fields(ins.parts[0].text)
		if len(fields) > 1 {
			final = fields[1]
		} else {
			final = ""
		}
	}
	return final != "" && !composeUserRoot(final)
}

// execServiceNonRoot reports whether name names a compose service every
// definition of which runs as an ordinary account.
func execServiceNonRoot(name string) bool {
	if name == "" {
		return false
	}
	nonRoot, ok := execServices[name]
	return ok && nonRoot
}

// shellExecDefaultUser finds a docker exec whose target runs as no named
// account. It scans from the command position so a docker word that is an
// argument is not read as a program.
func shellExecDefaultUser(words []word) (word, bool, bool) {
	i := dockerAtExecution(words)
	if i >= len(words) || baseName(words[i].text) != "docker" {
		return word{}, false, false
	}
	return dockerExecTarget(words, i)
}

// dockerAtExecution returns the first program word, skipping the wrappers,
// assignments and keywords before it, without consuming docker's own exec.
func dockerAtExecution(words []word) int {
	i := 0
	for i < len(words) {
		w := words[i].text
		name := baseName(w)
		switch {
		case w == "" || isAssignment(w) || shellKeywords[name]:
			i++
		case sudoPrograms[name]:
			i++
			i = skipOptions(words, i, sudoArgFlags)
		case name == "timeout":
			i++
			i = skipOptions(words, i, timeoutArgFlags)
			if i < len(words) && !strings.HasPrefix(words[i].text, "-") {
				i++
			}
		case name == "setsid":
			i++
			i = skipOptions(words, i, setsidArgFlags)
		case name == "stdbuf":
			i++
			i = skipOptions(words, i, stdbufArgFlags)
		case shellWrappers[name]:
			i++
			i = skipOptions(words, i, wrapperArgFlags)
		case name == "nsenter":
			i++
			i = skipOptions(words, i, nsenterArgFlags)
		case name == "ip" && i+2 < len(words) && words[i+1].text == "netns" && words[i+2].text == "exec":
			i += 3
			if i < len(words) {
				i++
			}
		default:
			return i
		}
	}
	return i
}

// dockerExecTarget parses docker [container] [compose [global options]] exec
// and returns the target word, whether an account was named, and whether a
// target was found.
func dockerExecTarget(words []word, start int) (word, bool, bool) {
	j := start + 1
	if j < len(words) && words[j].text == "container" {
		j++
	}
	if j < len(words) && words[j].text == "compose" {
		j++
		for j < len(words) && words[j].text != "exec" {
			if strings.HasPrefix(words[j].text, "-") {
				if composeArgFlags[words[j].text] && j+1 < len(words) {
					j += 2
				} else {
					j++
				}
				continue
			}
			return word{}, false, false
		}
	}
	if j >= len(words) || words[j].text != "exec" {
		return word{}, false, false
	}
	return execTargetAfter(words, j+1)
}

// goExecDefaultUser reads a Go exec word list whose first word is exec.
func goExecDefaultUser(words []word) (word, bool, bool) {
	if len(words) == 0 || words[0].text != "exec" {
		return word{}, false, false
	}
	return execTargetAfter(words, 1)
}

// execTargetAfter reads the options of an exec, returning the target word,
// whether a -u or --user account was named, and whether a target was found.
func execTargetAfter(words []word, k int) (word, bool, bool) {
	hasUser := false
	for k < len(words) {
		text := words[k].text
		switch {
		case text == "-u" || text == "--user":
			hasUser = true
			k += 2
			continue
		case strings.HasPrefix(text, "--user=") || isGluedUserFlag(text):
			hasUser = true
			k++
			continue
		case strings.HasPrefix(text, "-"):
			if (dockerArgFlags[text] || composeArgFlags[text]) && k+1 < len(words) {
				k += 2
			} else {
				k++
			}
			continue
		default:
			return words[k], hasUser, true
		}
	}
	return word{}, hasUser, false
}

// isGluedUserFlag reports a -uVALUE word.
func isGluedUserFlag(word string) bool {
	_, ok := gluedUserValue(word)
	return ok
}

// scanGo checks one Go file. The AST keeps data literals such as a fake sudo
// path or an expected output string from counting as an execution.
func scanGo(rel string, data []byte, reqs map[string]bool) ([]finding, []marker, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, rel, data, parser.ParseComments)
	if err != nil {
		return nil, nil, fmt.Errorf("parse %s: %w", rel, err)
	}
	s := &goScanner{fset: fset, file: rel, reqs: reqs}
	for _, spec := range file.Imports {
		importPath, uerr := strconv.Unquote(spec.Path.Value)
		if uerr != nil {
			continue
		}
		if strings.Contains(importPath, "gopacket") || strings.Contains(importPath, "pcap") {
			s.add(spec.Pos(), "packet-capture", importPath)
		}
	}
	s.pkgAliases(file)
	s.scanFlagLiterals(file)

	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.IfStmt:
			if isRootGuard(node.Cond) && skipsOrSudoes(node.Body) {
				s.add(node.If, "root-guard", "os.Geteuid() != 0")
			}
		case *ast.AssignStmt:
			for i, lhs := range node.Lhs {
				if isSysProcAttrCredential(lhs) {
					s.add(lhs.Pos(), "credential", "SysProcAttr.Credential")
				}
				if isCredentialField(lhs) && i < len(node.Rhs) && isCredentialLiteral(node.Rhs[i]) {
					s.add(lhs.Pos(), "credential", "Credential")
				}
			}
		case *ast.CompositeLit:
			if setsCredential(node) {
				s.add(node.Pos(), "credential", "SysProcAttr.Credential")
			}
			if isCredentialType(node.Type) {
				s.add(node.Pos(), "credential", "Credential")
			}
			if isStringSlice(node) {
				s.checkStringSlice(node)
			}
			if isStringSliceTable(node) {
				s.checkStringSliceTable(node)
			}
		case *ast.CallExpr:
			s.checkCall(node)
		case *ast.SelectorExpr:
			if node.Sel.Name == "AF_PACKET" {
				s.add(node.Pos(), "packet-capture", "AF_PACKET")
			}
		}
		return true
	})
	s.checkTestMainGuards(file)
	s.checkVariableSudos(file)
	s.checkSprintfScripts(file)
	s.markers = goMarkers(fset, rel, file, splitLines(data))
	return s.findings, s.markers, nil
}

// goMarkers returns the markers of one Go file. A file marker must sit before
// the package clause, in the first comment block that is not a build directive.
// A marker at the end of a line covers that line only; a marker on its own line
// also covers the next one.
func goMarkers(fset *token.FileSet, rel string, file *ast.File, lines []string) []marker {
	var out []marker
	firstBlock := firstCommentBlock(file)
	for _, group := range file.Comments {
		isFirst := group == firstBlock
		for _, comment := range group.List {
			kind, ids, reason, ok := parseCommentMarker(comment.Text)
			if !ok {
				continue
			}
			pos := fset.Position(comment.Pos())
			switch kind {
			case 'F':
				if isFirst && comment.Pos() < file.Package {
					out = append(out, marker{File: rel, Line: pos.Line, Kind: 'F', ReqIDs: ids, Reason: reason})
				}
			case 'L':
				end := pos.Line + 1
				if line := rawLine(lines, pos.Line); pos.Column > 1 && strings.TrimSpace(line[:min(pos.Column-1, len(line))]) != "" {
					end = pos.Line
				}
				out = append(out, marker{File: rel, Line: pos.Line, Kind: 'L', Start: pos.Line, End: end, ReqIDs: ids, Reason: reason})
			}
		}
	}
	return out
}

// firstCommentBlock returns the first comment group before the package clause
// that carries more than a build directive, or nil when there is none.
func firstCommentBlock(file *ast.File) *ast.CommentGroup {
	for _, group := range file.Comments {
		if group.Pos() >= file.Package {
			return nil
		}
		directiveOnly := true
		for _, comment := range group.List {
			text := strings.TrimSpace(stripComment(comment.Text))
			if !strings.HasPrefix(text, "go:") && !strings.HasPrefix(text, "+build") {
				directiveOnly = false
				break
			}
		}
		if !directiveOnly {
			return group
		}
	}
	return nil
}

// goScanner accumulates the findings and markers of one Go file.
type goScanner struct {
	fset     *token.FileSet
	file     string
	aliases  map[string]bool
	reqs     map[string]bool
	findings []finding
	markers  []marker
}

func (s *goScanner) pkgAliases(file *ast.File) {
	s.aliases = make(map[string]bool)
	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		if importPath != "syscall" && importPath != "golang.org/x/sys/unix" {
			continue
		}
		name := path.Base(importPath)
		if spec.Name != nil {
			name = spec.Name.Name
		}
		if name != "_" && name != "." {
			s.aliases[name] = true
		}
	}
}

func (s *goScanner) add(pos token.Pos, rule, text string) {
	s.addLine(s.fset.Position(pos).Line, rule, text)
}

func (s *goScanner) addLine(line int, rule, text string) {
	if rule == "credential" {
		for _, f := range s.findings {
			if f.Line == line && f.Rule == "credential" {
				return
			}
		}
	}
	s.findings = append(s.findings, finding{File: s.file, Line: line, Class: ruleClass(rule), Rule: rule, Text: text})
}

// scanFlagLiterals checks the flag literals that stand on their own wherever
// they appear, so a table of container arguments is checked without tracing
// which call consumes it. A flag whose value is the next literal is checked
// only next to that literal, by scanAdjacentFlags.
func (s *goScanner) scanFlagLiterals(file *ast.File) {
	ast.Inspect(file, func(n ast.Node) bool {
		lit, ok := n.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		value := unquote(lit)
		switch {
		case value == "--privileged":
			s.add(lit.Pos(), "privileged-flag", value)
		case value == "--network=host":
			s.add(lit.Pos(), "network-mode-host", value)
		case value == "--sysctl" || strings.HasPrefix(value, "--sysctl="):
			s.add(lit.Pos(), "sysctl-flag", "--sysctl")
		case strings.HasPrefix(value, "--cap-add="):
			s.addCapability(s.fset.Position(lit.Pos()).Line, strings.TrimPrefix(value, "--cap-add="))
		case strings.HasPrefix(value, "--user="):
			if composeUserRoot(strings.TrimPrefix(value, "--user=")) {
				s.add(lit.Pos(), "root-user-flag", value)
			}
		case isRootGluedUser(value):
			s.add(lit.Pos(), "root-user-flag", value)
		}
		return true
	})
	s.scanAdjacentFlags(file)
}

// scanAdjacentFlags reads a flag that takes its value in the next word only
// when the two literals are neighbours in the same call or composite literal.
func (s *goScanner) scanAdjacentFlags(file *ast.File) {
	ast.Inspect(file, func(n ast.Node) bool {
		var els []ast.Expr
		switch x := n.(type) {
		case *ast.CallExpr:
			els = x.Args
		case *ast.CompositeLit:
			els = x.Elts
		default:
			return true
		}
		for i := 0; i+1 < len(els); i++ {
			flag, ok := literalString(els[i])
			if !ok {
				continue
			}
			next, ok := literalString(els[i+1])
			if !ok {
				continue
			}
			line := s.fset.Position(els[i].Pos()).Line
			switch {
			case flag == "--cap-add":
				s.addCapability(line, next)
			case flag == "--network" && next == "host":
				s.addLine(line, "network-mode-host", "--network host")
			case (flag == "-u" || flag == "--user") && composeUserRoot(next):
				s.addLine(line, "root-user-flag", flag+" "+next)
			}
		}
		return true
	})
}

// literalString returns the value of a string literal or a key-value pair
// whose value is one.
func literalString(e ast.Expr) (string, bool) {
	if kv, ok := e.(*ast.KeyValueExpr); ok {
		e = kv.Value
	}
	if paren, ok := e.(*ast.ParenExpr); ok {
		e = paren.X
	}
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	return unquote(lit), true
}

// addCapability records a container capability. A network capability and ALL
// are class N; any other capability is class R.
func (s *goScanner) addCapability(line int, name string) {
	if isNetworkCapability(name) {
		s.addLine(line, "cap-add-network", name)
		return
	}
	s.addLine(line, "cap-add", name)
}

// checkStringSlice checks a []string literal that names a command, such as a
// table consumed through ..., so the table is checked without tracing the call.
// Only the first word is a program: a package list such as
// {"ca-certificates", "tcpdump"} is not a command, and a row such as
// {"route", "show"} is read-only.
func (s *goScanner) checkStringSlice(lit *ast.CompositeLit) {
	words := collectWords(s.fset, lit.Elts, false)
	if len(words) == 0 {
		return
	}
	s.checkGoExecDefaultUser(words)
	for _, h := range classify(words, cmdExec) {
		s.addLine(h.line, h.rule, h.text)
	}
}

// checkStringSliceTable checks a [][]string command table, whose inner
// literals may omit the []string type. Each row is one command word list.
func (s *goScanner) checkStringSliceTable(lit *ast.CompositeLit) {
	for _, el := range lit.Elts {
		inner, ok := el.(*ast.CompositeLit)
		if !ok {
			continue
		}
		words := collectWords(s.fset, inner.Elts, false)
		if len(words) == 0 {
			continue
		}
		s.checkGoExecDefaultUser(words)
		for _, h := range classify(words, cmdExec) {
			s.addLine(h.line, h.rule, h.text)
		}
	}
}

// addTextCommand classifies one shell command and records its findings.
func (s *goScanner) addTextCommand(cmd []word) {
	for _, h := range classify(cmd, cmdText) {
		s.addLine(h.line, h.rule, h.text)
	}
}

// checkCall checks one call for a root use, a command word, a flag and an
// AsRoot requirement.
func (s *goScanner) checkCall(call *ast.CallExpr) {
	name := callName(call.Fun)
	if name == "AsRoot" {
		s.checkAsRoot(call)
		return
	}
	words := collectWords(s.fset, call.Args, execCallNames[name])
	args := call.Args
	switch name {
	case "Root", "RootOK":
		s.add(call.Pos(), "root-call", "."+name)
		// Root and RootOK take the test and the node name before the command.
		if len(args) <= 2 {
			return
		}
		args = args[2:]
		words = collectWords(s.fset, args, true)
		s.checkWords(words, cmdAny)
	case "Command", "RunAs":
		if firstWord(words) == "root" {
			s.add(call.Pos(), "run-as-root", name)
		}
	case "NewSession":
		if firstWord(words) == "root" {
			s.add(call.Pos(), "run-as-root", "NewSession")
		}
	}
	if rootSyscalls[name] {
		s.checkSyscall(call, name)
	}
	if name == "WriteFile" && len(args) > 0 {
		for _, w := range exprWords(s.fset, args[0], false) {
			if strings.Contains(w.text, "/proc/sys/net") {
				s.addLine(w.line, "proc-sys-net", w.text)
			}
		}
	}
	// A subtest registration, exactly a name and a function literal, names a
	// callback, not a command. A string, formatting or path function treats its
	// arguments as data.
	if isSubtestRegistration(call) || isDataCall(call) {
		return
	}
	if name != "append" {
		s.checkGoExecDefaultUser(words)
	}
	s.checkCommandWords(words, execCallNames[name], call.Ellipsis.IsValid())
	s.checkScripts(words)
}

// checkGoExecDefaultUser reports a Go exec word list that names no account and
// targets no known non-root compose service.
func (s *goScanner) checkGoExecDefaultUser(words []word) {
	target, hasUser, found := goExecDefaultUser(words)
	if !found || hasUser || execServiceNonRoot(target.text) {
		return
	}
	s.addLine(target.line, "exec-default-user", "exec without -u")
}

// isSubtestRegistration reports a call with exactly two arguments, a string
// literal and a function literal, the shape of t.Run(name, func) and
// b.Run(name, func).
func isSubtestRegistration(call *ast.CallExpr) bool {
	if len(call.Args) != 2 {
		return false
	}
	a, b := call.Args[0], call.Args[1]
	_, aFunc := a.(*ast.FuncLit)
	_, bFunc := b.(*ast.FuncLit)
	if aFunc == bFunc {
		return false
	}
	other := a
	if aFunc {
		other = b
	}
	_, ok := stringValue(other)
	return ok
}

// isDataCall reports a call on a package whose string arguments are data, such
// as strings.Contains(name, "iptables") or filepath.Join(dir, "sudo"), not a
// command. A fmt.Sprintf that reaches a shell is checked separately.
func isDataCall(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok {
		return false
	}
	switch id.Name {
	case "strings", "bytes", "regexp", "fmt", "errors", "path", "filepath":
		return true
	}
	return false
}

// checkCommandWords reports a root program or a network command a call runs,
// whatever the callee's name. A network program counts at any word position
// when another argument follows, or as an exec call's last argument. A
// standalone route counts in execution position with a mutating verb after it.
func (s *goScanner) checkCommandWords(words []word, callIsExec, variadic bool) {
	// A sudo-family program counts only where it runs a command, so a word
	// that names data (grep sudo, apt-get install sudo) is not a finding.
	for _, w := range sudoAtExecution(words, callIsExec) {
		s.addLine(w.line, "sudo", baseName(w.text))
	}
	start := commandStart(words)
	for i, w := range words {
		name := baseName(w.text)
		follows := i+1 < len(words) || variadic
		switch {
		case name == "ip":
			if sub, ok := ipMutation(words[i+1:]); ok {
				s.addLine(w.line, "ip-network-change", sub)
			}
		case name == "ss":
			for _, arg := range words[i+1:] {
				if isKillFlag(arg.text) {
					s.addLine(w.line, "ss-kill", "ss "+arg.text)
					break
				}
			}
		case name == "route":
			if i == start && routeMutation(words, i) {
				s.addLine(w.line, "network-command", name)
			}
		case networkPrograms[name] && !precededByIP(words, i) && !isMatchArgument(words, i) && (follows || callIsExec):
			s.addLine(w.line, "network-command", name)
		}
	}
	classifyFlags(words, func(w word, rule, text string) {
		s.addLine(w.line, rule, text)
	})
}

// firstWord returns the first non-empty command word.
func firstWord(words []word) string {
	for _, w := range words {
		if w.text != "" {
			return w.text
		}
	}
	return ""
}

// isMatchArgument reports a word that names an iptables match module after -m
// or --match, not a program.
func isMatchArgument(words []word, i int) bool {
	if i == 0 {
		return false
	}
	switch words[i-1].text {
	case "-m", "--match":
		return true
	}
	return false
}

// checkSyscall reports a syscall or unix identity change.
func (s *goScanner) checkSyscall(call *ast.CallExpr, name string) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok || !s.aliases[id.Name] {
		return
	}
	s.add(call.Pos(), "root-syscall", id.Name+"."+name)
}

// checkAsRoot checks that AsRoot's requirement id exists and says root.
func (s *goScanner) checkAsRoot(call *ast.CallExpr) {
	if len(call.Args) == 0 {
		s.add(call.Pos(), "asroot-nonliteral", "AsRoot")
		return
	}
	lit, ok := call.Args[0].(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		s.add(call.Pos(), "asroot-nonliteral", "AsRoot")
		return
	}
	id := unquote(lit)
	if !reqID.MatchString(id) {
		// AsRoot refuses a malformed id when the options are resolved, so the
		// call never names a root run: it is a refusal fixture.
		return
	}
	hasRoot, exists := s.reqs[id]
	switch {
	case !exists:
		s.add(call.Pos(), "asroot-unknown-req", id)
	case !hasRoot:
		s.add(call.Pos(), "asroot-req-not-root", id+" (the statement does not say the behaviour runs as root)")
	}
}

// checkWords classifies a command word list.
func (s *goScanner) checkWords(words []word, mode position) {
	for _, h := range classify(words, mode) {
		s.addLine(h.line, h.rule, h.text)
	}
}

// checkScripts tokenizes the script of a shell invoked with a c option, so a
// forbidden command inside /bin/sh -c or sh -ec is found.
func (s *goScanner) checkScripts(words []word) {
	for i := range len(words) {
		if base := baseName(words[i].text); !shellCommandPrograms[base] {
			continue
		}
		for j := i + 1; j < len(words); j++ {
			w := words[j].text
			if strings.HasPrefix(w, "-") {
				if strings.Contains(w, "c") && j+1 < len(words) {
					for _, cmd := range tokenize(words[j+1].text, constantLine(words[j+1].line)) {
						for _, h := range classify(cmd, cmdText) {
							s.addLine(h.line, h.rule, h.text)
						}
					}
					return
				}
				continue
			}
			break
		}
	}
}

func constantLine(line int) []int {
	lines := make([]int, 1)
	lines[0] = line
	return lines
}

// classify finds the rules a command word list breaks. mode says where a
// program may count: cmdAny anywhere, cmdExec only in execution position, and
// cmdText in execution position plus a long network program name anywhere.
func classify(words []word, mode position) []hit {
	var hits []hit
	seen := make(map[string]bool)
	add := func(w word, rule, text string) {
		key := fmt.Sprintf("%d\x00%s\x00%s", w.line, rule, text)
		if seen[key] {
			return
		}
		seen[key] = true
		hits = append(hits, hit{rule: rule, text: text, line: w.line})
	}
	words = append([]word(nil), words...)
	if len(words) > 0 {
		words[0].text = stripMakePrefix(words[0].text)
	}
	if mode == cmdAny || mode == cmdText {
		for idx, w := range words {
			name := baseName(w.text)
			if !networkPrograms[name] || name == "route" || precededByIP(words, idx) || isMatchArgument(words, idx) {
				continue
			}
			// A shell counts only a long name at any word position; a short
			// one such as tc must sit in execution position. Route has its own
			// execution-position rule below.
			if mode == cmdAny || !shortNetworkPrograms[name] {
				add(w, "network-command", name)
			}
		}
	}
	if mode == cmdAny {
		for i, w := range words {
			switch baseName(w.text) {
			case "ip":
				if sub, ok := ipMutation(words[i+1:]); ok {
					add(w, "ip-network-change", sub)
				}
			case "ss":
				for _, arg := range words[i+1:] {
					if isKillFlag(arg.text) {
						add(w, "ss-kill", "ss "+arg.text)
						break
					}
				}
			}
		}
	}
	i := commandStart(words)
	for j := 0; j < i; j++ {
		if name := baseName(words[j].text); sudoPrograms[name] {
			add(words[j], "sudo", name)
		}
	}
	if target, hasUser, found := shellExecDefaultUser(words); found && !hasUser && !execServiceNonRoot(target.text) {
		add(target, "exec-default-user", "exec without -u")
	}
	if i < len(words) {
		prog := words[i]
		name := baseName(prog.text)
		if name == "route" {
			if routeMutation(words, i) {
				add(prog, "network-command", name)
			}
		} else if networkPrograms[name] {
			add(prog, "network-command", name)
		}
		switch name {
		case "ip":
			if sub, ok := ipMutation(words[i+1:]); ok {
				add(prog, "ip-network-change", sub)
			}
		case "ss":
			for _, arg := range words[i+1:] {
				if isKillFlag(arg.text) {
					add(prog, "ss-kill", "ss "+arg.text)
					break
				}
			}
		}
		if privilegeExpansion(prog.text) {
			add(prog, "sudo", prog.text)
		}
		if name == "find" {
			classifyFindOperands(words[i:], mode, add)
		}
		classifyShellScript(words[i:], add)
	}
	classifyFlags(words, add)
	return hits
}

// classifyShellScript parses a sh -c or bash -ec script that wraps a command.
func classifyShellScript(words []word, add func(word, string, string)) {
	if len(words) == 0 {
		return
	}
	base := baseName(words[0].text)
	if !shellCommandPrograms[base] {
		return
	}
	for j := 1; j < len(words); j++ {
		w := words[j].text
		if strings.HasPrefix(w, "-") {
			if strings.Contains(w, "c") && j+1 < len(words) {
				for _, cmd := range tokenize(words[j+1].text, constantLine(words[j+1].line)) {
					for _, h := range classify(cmd, cmdText) {
						add(word{text: h.text, line: h.line}, h.rule, h.text)
					}
				}
				return
			}
			continue
		}
		return
	}
}

// classifyFindOperands classifies the command after find's -exec, -execdir or
// -ok.
func classifyFindOperands(words []word, mode position, add func(word, string, string)) {
	for j := 1; j < len(words); j++ {
		switch words[j].text {
		case "-exec", "-execdir", "-ok":
			for _, h := range classify(words[j+1:], mode) {
				add(word{text: h.text, line: h.line}, h.rule, h.text)
			}
		}
	}
}

// privilegeExpansion reports a parameter expansion at command position whose
// variable is SUDO or DOAS, any case.
func privilegeExpansion(word string) bool {
	name, ok := parameterName(word)
	if !ok {
		return false
	}
	switch strings.ToUpper(name) {
	case "SUDO", "DOAS":
		return true
	}
	return false
}

// parameterName returns the variable a $NAME or ${NAME} word expands.
func parameterName(word string) (string, bool) {
	if !strings.HasPrefix(word, "$") {
		return "", false
	}
	rest := word[1:]
	if strings.HasPrefix(rest, "{") && strings.HasSuffix(rest, "}") {
		rest = rest[1 : len(rest)-1]
	}
	if rest == "" {
		return "", false
	}
	for i, r := range rest {
		switch {
		case r == '_' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z':
		case i > 0 && r >= '0' && r <= '9':
		default:
			return "", false
		}
	}
	return rest, true
}

// classifyFlags reports container flags wherever they appear in a command.
func classifyFlags(words []word, add func(word, string, string)) {
	for j, w := range words {
		switch {
		case w.text == "--privileged":
			add(w, "privileged-flag", w.text)
		case w.text == "--network=host":
			add(w, "network-mode-host", w.text)
		case w.text == "--network" && j+1 < len(words) && words[j+1].text == "host":
			add(w, "network-mode-host", "--network host")
		case w.text == "--sysctl" || strings.HasPrefix(w.text, "--sysctl="):
			add(w, "sysctl-flag", "--sysctl")
		case w.text == "--cap-add" && j+1 < len(words):
			add(w, capRule(words[j+1].text), words[j+1].text)
		case strings.HasPrefix(w.text, "--cap-add="):
			name := strings.TrimPrefix(w.text, "--cap-add=")
			add(w, capRule(name), name)
		case strings.HasPrefix(w.text, "--user="):
			if composeUserRoot(strings.TrimPrefix(w.text, "--user=")) {
				add(w, "root-user-flag", w.text)
			}
		case isRootGluedUser(w.text):
			add(w, "root-user-flag", w.text)
		case (w.text == "-u" || w.text == "--user") && j+1 < len(words) && composeUserRoot(words[j+1].text):
			add(w, "root-user-flag", w.text+" "+words[j+1].text)
		}
		if strings.Contains(w.text, "/proc/sys/net") && writtenAt(words, j) {
			add(w, "proc-sys-net", w.text)
		}
	}
}

// writtenAt reports whether a /proc/sys/net path is the target of a redirect
// or a tee, not merely read.
func writtenAt(words []word, j int) bool {
	if strings.HasPrefix(words[j].text, ">") {
		return true
	}
	if i := commandStart(words); i < len(words) && baseName(words[i].text) == "tee" {
		return true
	}
	for k := j - 1; k >= 0; k-- {
		if w := words[k].text; w == ">" || w == ">>" {
			return true
		}
	}
	return false
}

// baseName drops a directory path from a program word, so /usr/sbin/iptables
// counts as iptables.
func baseName(w string) string {
	return path.Base(w)
}

func capRule(name string) string {
	if isNetworkCapability(name) {
		return "cap-add-network"
	}
	return "cap-add"
}

// commandStart skips the wrappers, assignments and prefixes before the command
// word: sudo with its options, timeout with its duration, env, docker exec,
// nsenter, ip netns exec, shell keywords and Makefile prefixes.
func commandStart(words []word) int {
	i := 0
	for i < len(words) {
		w := words[i].text
		name := baseName(w)
		switch {
		case w == "":
			i++
		case isAssignment(w):
			i++
		case sudoPrograms[name]:
			i++
			i = skipOptions(words, i, sudoArgFlags)
		case name == "timeout":
			i++
			i = skipOptions(words, i, timeoutArgFlags)
			if i < len(words) && !strings.HasPrefix(words[i].text, "-") {
				i++
			}
		case name == "setsid":
			i++
			i = skipOptions(words, i, setsidArgFlags)
		case name == "stdbuf":
			i++
			i = skipOptions(words, i, stdbufArgFlags)
		case shellWrappers[name]:
			i++
			i = skipOptions(words, i, wrapperArgFlags)
		case name == "docker":
			i = skipDockerExec(words, i)
		case name == "nsenter":
			i++
			i = skipOptions(words, i, nsenterArgFlags)
		case name == "ip" && i+2 < len(words) && words[i+1].text == "netns" && words[i+2].text == "exec":
			i += 3
			if i < len(words) {
				i++
			}
		case shellKeywords[name]:
			i++
		default:
			return i
		}
	}
	return i
}

// sudoAtExecution returns the sudo-family program words that run a command,
// walking past the programs that run their operand. A sudo word needs a word
// after it, or an exec call, to be a command rather than a data argument.
func sudoAtExecution(words []word, callIsExec bool) []word {
	var out []word
	i := 0
	for i < len(words) {
		w := words[i]
		name := baseName(w.text)
		switch {
		case w.text == "" || isAssignment(w.text) || shellKeywords[name]:
			i++
		case sudoPrograms[name]:
			if i+1 < len(words) || callIsExec {
				out = append(out, w)
			}
			i++
			i = skipOptions(words, i, sudoArgFlags)
		case name == "timeout":
			i++
			i = skipOptions(words, i, timeoutArgFlags)
			if i < len(words) && !strings.HasPrefix(words[i].text, "-") {
				i++
			}
		case name == "setsid":
			i++
			i = skipOptions(words, i, setsidArgFlags)
		case name == "stdbuf":
			i++
			i = skipOptions(words, i, stdbufArgFlags)
		case shellWrappers[name]:
			i++
			i = skipOptions(words, i, wrapperArgFlags)
		case name == "nsenter":
			i++
			i = skipOptions(words, i, nsenterArgFlags)
		case name == "docker":
			i = skipDockerExec(words, i)
		case name == "ip" && i+2 < len(words) && words[i+1].text == "netns" && words[i+2].text == "exec":
			i += 3
			if i < len(words) {
				i++
			}
		case name == "find":
			return append(out, findSudos(words[i+1:], callIsExec)...)
		default:
			return out
		}
	}
	return out
}

// findSudos returns the sudo-family words after find's -exec, -execdir or -ok.
func findSudos(words []word, callIsExec bool) []word {
	var out []word
	for j := 0; j < len(words); j++ {
		switch words[j].text {
		case "-exec", "-execdir", "-ok":
			out = append(out, sudoAtExecution(words[j+1:], callIsExec)...)
		}
	}
	return out
}

// skipOptions skips a run of flags, consuming the next word for a flag that
// takes one.
func skipOptions(words []word, i int, takesArg map[string]bool) int {
	for i < len(words) && strings.HasPrefix(words[i].text, "-") {
		flag := words[i].text
		i++
		if takesArg[flag] && i < len(words) {
			i++
		}
	}
	return i
}

// skipDockerExec skips docker [compose] exec [options] <container>.
func skipDockerExec(words []word, i int) int {
	i++
	if i < len(words) && words[i].text == "container" {
		i++
	}
	if i < len(words) && words[i].text == "compose" && i+1 < len(words) && words[i+1].text == "exec" {
		i += 2
	} else if i < len(words) && words[i].text == "exec" {
		i++
	} else {
		return i
	}
	i = skipOptions(words, i, dockerArgFlags)
	if i < len(words) {
		i++
	}
	return i
}

var sudoArgFlags = map[string]bool{
	"-u": true, "--user": true, "-g": true, "--group": true, "-p": true,
	"--prompt": true, "-C": true, "--close-from": true, "-r": true, "--role": true,
	"-t": true, "--type": true, "-U": true, "--other-user": true, "-T": true,
	"--command-timeout": true,
}

var timeoutArgFlags = map[string]bool{
	"-s": true, "--signal": true, "-k": true, "--kill-after": true,
}

// setsid takes no option with a separate value.
var setsidArgFlags = map[string]bool{}

// stdbuf's -i, -o and -e take a size or mode.
var stdbufArgFlags = map[string]bool{
	"-i": true, "--input": true, "-o": true, "--output": true,
	"-e": true, "--error": true,
}

var wrapperArgFlags = map[string]bool{
	"-u": true, "-n": true, "-a": true,
	"-I": true, "-P": true, "-L": true, "-s": true, "-d": true, "-E": true, "-e": true,
	"--replace": true, "--max-args": true, "--max-procs": true, "--delimiter": true,
	"--arg-file": true, "--eof": true,
}

var nsenterArgFlags = map[string]bool{
	"-t": true, "--target": true, "-S": true, "-G": true, "-w": true,
	"--wd": true, "-r": true, "--root": true,
}

var dockerArgFlags = map[string]bool{
	"-u": true, "--user": true, "-e": true, "--env": true, "-w": true,
	"--workdir": true, "--cap-add": true, "--network": true, "--sysctl": true,
}

func isAssignment(w string) bool {
	if strings.HasPrefix(w, "-") {
		return false
	}
	eq := strings.IndexByte(w, '=')
	return eq > 0
}

// stripMakePrefix removes a Makefile recipe prefix from a command word.
func stripMakePrefix(w string) string {
	if len(w) > 1 && (w[0] == '@' || w[0] == '+' || (w[0] == '-' && w[1] != '-')) {
		return w[1:]
	}
	return w
}

func isKillFlag(s string) bool {
	return s == "--kill" || kFlag.MatchString(s)
}

// precededByIP reports whether the word before a subcommand, skipping flags,
// is ip. It keeps ip route from counting as the standalone route command.
func precededByIP(words []word, i int) bool {
	for j := i - 1; j >= 0; j-- {
		if strings.HasPrefix(words[j].text, "-") {
			continue
		}
		return baseName(words[j].text) == "ip"
	}
	return false
}

func isNetworkCapability(name string) bool {
	norm := strings.ToUpper(strings.TrimPrefix(strings.ToUpper(name), "CAP_"))
	return norm == "NET_ADMIN" || norm == "NET_RAW" || norm == "ALL"
}

func isStringSlice(lit *ast.CompositeLit) bool {
	array, ok := lit.Type.(*ast.ArrayType)
	if !ok {
		return false
	}
	ident, ok := array.Elt.(*ast.Ident)
	return ok && ident.Name == "string"
}

// isStringSliceTable reports a [][]string literal, the form a range reads a
// table of commands from. The inner literals may omit their []string type.
func isStringSliceTable(lit *ast.CompositeLit) bool {
	array, ok := lit.Type.(*ast.ArrayType)
	if !ok {
		return false
	}
	inner, ok := array.Elt.(*ast.ArrayType)
	if !ok {
		return false
	}
	ident, ok := inner.Elt.(*ast.Ident)
	return ok && ident.Name == "string"
}

// ipMutation returns the ip subcommand and verb when the command changes
// network state. A show, list or lst verb, full or a prefix, is read-only, and
// so are the monitor object and the exec wrapper.
func ipMutation(args []word) (string, bool) {
	i := 0
	for i < len(args) && strings.HasPrefix(args[i].text, "-") {
		switch args[i].text {
		case "-f", "-n":
			i += 2
		default:
			i++
		}
	}
	if i >= len(args) {
		return "", false
	}
	sub := args[i].text
	if sub == "" {
		return "", false
	}
	object, ok := resolveIPObject(sub)
	if !ok || object == "monitor" {
		return "", false
	}
	i++
	for i < len(args) && strings.HasPrefix(args[i].text, "-") {
		i++
	}
	if i >= len(args) {
		return "", false
	}
	if readOnlyVerb(args[i].text) {
		return "", false
	}
	return "ip " + sub + " " + args[i].text, true
}

// readOnlyVerb reports an ip verb that reads state, full or a prefix of show,
// list or lst, and the exec wrapper.
func readOnlyVerb(verb string) bool {
	if verb == "exec" {
		return true
	}
	for _, full := range []string{"show", "list", "lst", "ls", "get"} {
		if strings.HasPrefix(full, verb) {
			return true
		}
	}
	return false
}

// routeMutation reports a standalone route command that changes state. A flag,
// a bare route and a show are read-only.
func routeMutation(words []word, i int) bool {
	if i+1 >= len(words) || strings.HasPrefix(words[i+1].text, "-") {
		return false
	}
	switch words[i+1].text {
	case "add", "del", "delete", "change", "replace", "flush":
		return true
	}
	return false
}

// collectWords returns the string words in args, following []string composite
// literals, concatenations and parentheses. It resolves a path.Join or
// filepath.Join to its last literal only when the call runs a command.
func collectWords(fset *token.FileSet, args []ast.Expr, resolveJoin bool) []word {
	var out []word
	for _, arg := range args {
		out = append(out, exprWords(fset, arg, resolveJoin)...)
	}
	return out
}

func exprWords(fset *token.FileSet, e ast.Expr, resolveJoin bool) []word {
	if e == nil {
		return nil
	}
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind == token.STRING {
			if value, err := strconv.Unquote(x.Value); err == nil {
				return []word{{text: value, line: fset.Position(x.Pos()).Line}}
			}
		}
	case *ast.CompositeLit:
		var out []word
		for _, el := range x.Elts {
			if kv, ok := el.(*ast.KeyValueExpr); ok {
				el = kv.Value
			}
			out = append(out, exprWords(fset, el, resolveJoin)...)
		}
		return out
	case *ast.BinaryExpr:
		if x.Op == token.ADD {
			return append(exprWords(fset, x.X, resolveJoin), exprWords(fset, x.Y, resolveJoin)...)
		}
	case *ast.ParenExpr:
		return exprWords(fset, x.X, resolveJoin)
	case *ast.CallExpr:
		switch callName(x.Fun) {
		case "append", "Sprintf":
			var out []word
			for _, arg := range x.Args {
				out = append(out, exprWords(fset, arg, resolveJoin)...)
			}
			return out
		case "Join":
			if resolveJoin && isPathJoin(x.Fun) {
				if lit := lastStringLiteral(x.Args); lit != nil {
					return []word{{text: unquote(lit), line: fset.Position(lit.Pos()).Line}}
				}
			}
		}
	}
	// A non-string argument still occupies a position, so a wrapper that takes
	// one, such as docker exec's container or ip netns exec's name, keeps the
	// command word after it in the right place.
	return []word{{line: fset.Position(e.Pos()).Line}}
}

// isPathJoin reports a path.Join or filepath.Join selector.
func isPathJoin(fun ast.Expr) bool {
	sel, ok := fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Join" {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	return ok && (id.Name == "path" || id.Name == "filepath")
}

// lastStringLiteral returns the last string literal among expressions.
func lastStringLiteral(args []ast.Expr) *ast.BasicLit {
	var last *ast.BasicLit
	for _, arg := range args {
		if lit, ok := arg.(*ast.BasicLit); ok && lit.Kind == token.STRING {
			last = lit
		}
	}
	return last
}

func callName(fun ast.Expr) string {
	switch f := fun.(type) {
	case *ast.SelectorExpr:
		return f.Sel.Name
	case *ast.Ident:
		return f.Name
	case *ast.ParenExpr:
		return callName(f.X)
	}
	return ""
}

func isRootGuard(e ast.Expr) bool {
	bin, ok := e.(*ast.BinaryExpr)
	if !ok || bin.Op != token.NEQ {
		return false
	}
	return (isGeteuid(bin.X) && isZero(bin.Y)) || (isGeteuid(bin.Y) && isZero(bin.X))
}

func isGeteuid(e ast.Expr) bool {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok || (id.Name != "os" && id.Name != "syscall" && id.Name != "unix") {
		return false
	}
	return sel.Sel.Name == "Geteuid" || sel.Sel.Name == "Getuid"
}

func isZero(e ast.Expr) bool {
	lit, ok := e.(*ast.BasicLit)
	return ok && lit.Kind == token.INT && lit.Value == "0"
}

// skipsOrSudoes reports whether a root-guard branch skips the test or re-runs
// it under sudo. A branch that only computes an expected value is not a root
// use.
func skipsOrSudoes(body *ast.BlockStmt) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
			switch sel.Sel.Name {
			case "Skip", "Skipf", "SkipNow":
				found = true
			}
		}
		for _, w := range stringLiterals(call.Args) {
			if w == "sudo" {
				found = true
			}
		}
		return true
	})
	return found
}

// checkTestMainGuards reports the D3 host root-suite guard: an if whose
// condition is the root guard and whose body calls os.Exit, inside TestMain.
// The condition says the whole suite needs root, so it is a root use like the
// t.Skip form. #311 does not count it; this check does. A .rootreq exempts it
// through the skip line's requirement ids.
func (s *goScanner) checkTestMainGuards(file *ast.File) {
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || fn.Name.Name != "TestMain" || fn.Body == nil {
			continue
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			ifStmt, ok := n.(*ast.IfStmt)
			if !ok {
				return true
			}
			if isRootGuard(ifStmt.Cond) && callsOsExit(ifStmt.Body) {
				s.add(ifStmt.If, "root-guard", "os.Geteuid() != 0")
			}
			return true
		})
	}
}

// callsOsExit reports whether a branch calls os.Exit.
func callsOsExit(body *ast.BlockStmt) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
			if id, ok := sel.X.(*ast.Ident); ok && id.Name == "os" && sel.Sel.Name == "Exit" {
				found = true
			}
		}
		return true
	})
	return found
}

func stringLiterals(args []ast.Expr) []string {
	var out []string
	for _, arg := range args {
		out = append(out, literalTexts(arg)...)
	}
	return out
}

func literalTexts(e ast.Expr) []string {
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind == token.STRING {
			if value, err := strconv.Unquote(x.Value); err == nil {
				return []string{value}
			}
		}
	case *ast.CompositeLit:
		var out []string
		for _, el := range x.Elts {
			if kv, ok := el.(*ast.KeyValueExpr); ok {
				el = kv.Value
			}
			out = append(out, literalTexts(el)...)
		}
		return out
	case *ast.BinaryExpr:
		if x.Op == token.ADD {
			return append(literalTexts(x.X), literalTexts(x.Y)...)
		}
	case *ast.ParenExpr:
		return literalTexts(x.X)
	}
	return nil
}

func isSysProcAttrCredential(e ast.Expr) bool {
	sel, ok := e.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Credential" {
		return false
	}
	inner, ok := sel.X.(*ast.SelectorExpr)
	return ok && inner.Sel.Name == "SysProcAttr"
}

func setsCredential(lit *ast.CompositeLit) bool {
	if !isSysProcAttrType(lit.Type) {
		return false
	}
	for _, el := range lit.Elts {
		kv, ok := el.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "Credential" {
			return true
		}
	}
	return false
}

func isSysProcAttrType(e ast.Expr) bool {
	switch t := e.(type) {
	case *ast.SelectorExpr:
		return t.Sel.Name == "SysProcAttr"
	case *ast.Ident:
		return t.Name == "SysProcAttr"
	}
	return false
}

// isCredentialField reports an assignment target X.Credential.
func isCredentialField(e ast.Expr) bool {
	sel, ok := e.(*ast.SelectorExpr)
	return ok && sel.Sel.Name == "Credential"
}

// isCredentialType reports a syscall.Credential or unix.Credential type, the
// value that sets a process's identity.
func isCredentialType(e ast.Expr) bool {
	switch t := e.(type) {
	case *ast.SelectorExpr:
		return t.Sel.Name == "Credential"
	case *ast.Ident:
		return t.Name == "Credential"
	}
	return false
}

// isCredentialLiteral reports an expression that builds or points at a
// Credential, such as &syscall.Credential{Uid: 0}.
func isCredentialLiteral(e ast.Expr) bool {
	switch x := e.(type) {
	case *ast.UnaryExpr:
		if x.Op == token.AND {
			return isCredentialLiteral(x.X)
		}
	case *ast.ParenExpr:
		return isCredentialLiteral(x.X)
	case *ast.CompositeLit:
		return isCredentialType(x.Type)
	}
	return false
}

func unquote(lit *ast.BasicLit) string {
	value, err := strconv.Unquote(lit.Value)
	if err != nil {
		return ""
	}
	return value
}

// checkVariableSudos reports a local string variable that holds a privilege
// program where it runs a command: as an argument of an exec call, or as the
// script operand of a -c option. Anywhere else the value is data.
func (s *goScanner) checkVariableSudos(file *ast.File) {
	ast.Inspect(file, func(n ast.Node) bool {
		var body *ast.BlockStmt
		switch fn := n.(type) {
		case *ast.FuncDecl:
			body = fn.Body
		case *ast.FuncLit:
			body = fn.Body
		default:
			return true
		}
		if body != nil {
			s.checkFunctionVariableSudos(body)
		}
		return true
	})
}

func (s *goScanner) checkFunctionVariableSudos(body *ast.BlockStmt) {
	vars := map[string]string{}
	ast.Inspect(body, func(n ast.Node) bool {
		as, ok := n.(*ast.AssignStmt)
		if !ok || len(as.Lhs) != 1 || len(as.Rhs) != 1 {
			return true
		}
		id, ok := as.Lhs[0].(*ast.Ident)
		if !ok {
			return true
		}
		if word, ok := sudoFirstWord(as.Rhs[0]); ok {
			vars[id.Name] = word
		}
		return true
	})
	if len(vars) == 0 {
		return
	}
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.CallExpr:
			s.checkVariableCall(x, vars)
		case *ast.CompositeLit:
			s.checkVariableScriptExprs(x.Elts, vars)
		}
		return true
	})
}

// checkVariableCall reports a privilege-program variable passed to an exec call
// and, for any call, as a -c script operand.
func (s *goScanner) checkVariableCall(call *ast.CallExpr, vars map[string]string) {
	name := callName(call.Fun)
	if name == "append" {
		return
	}
	if execCallNames[name] {
		for _, arg := range call.Args {
			if id, ok := arg.(*ast.Ident); ok {
				if word, ok := vars[id.Name]; ok {
					s.addLine(s.fset.Position(id.Pos()).Line, "sudo", word)
				}
			}
		}
	}
	s.checkVariableScriptExprs(call.Args, vars)
}

// checkVariableScriptExprs reports a privilege-program variable used as the
// operand of a shell's -c option in an argument or []string literal.
func (s *goScanner) checkVariableScriptExprs(exprs []ast.Expr, vars map[string]string) {
	for i := 0; i+1 < len(exprs); i++ {
		prog, ok := stringValue(exprs[i])
		if !ok || !shellCommandPrograms[baseName(prog)] {
			continue
		}
		for j := i + 1; j+1 < len(exprs); j++ {
			flag, ok := stringValue(exprs[j])
			if !ok || !strings.HasPrefix(flag, "-") {
				break
			}
			if strings.Contains(flag, "c") {
				if id, ok := exprs[j+1].(*ast.Ident); ok {
					if word, ok := vars[id.Name]; ok {
						s.addLine(s.fset.Position(id.Pos()).Line, "sudo", word)
					}
				}
				break
			}
		}
	}
}

// sudoFirstWord returns the first word of a string literal, or of a
// concatenation that starts with one, when that word is a privilege program.
func sudoFirstWord(e ast.Expr) (string, bool) {
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind == token.STRING {
			fields := strings.Fields(unquote(x))
			if len(fields) > 0 && sudoPrograms[baseName(fields[0])] {
				return baseName(fields[0]), true
			}
		}
	case *ast.BinaryExpr:
		if x.Op == token.ADD {
			return sudoFirstWord(x.X)
		}
	case *ast.ParenExpr:
		return sudoFirstWord(x.X)
	}
	return "", false
}

// checkSprintfScripts classifies a Sprintf format string only when its result
// reaches a sh or bash -c argument, directly or through a local variable of the
// same function. A format string used as a message names no command.
func (s *goScanner) checkSprintfScripts(file *ast.File) {
	ast.Inspect(file, func(n ast.Node) bool {
		var body *ast.BlockStmt
		switch fn := n.(type) {
		case *ast.FuncDecl:
			body = fn.Body
		case *ast.FuncLit:
			body = fn.Body
		default:
			return true
		}
		if body != nil {
			s.checkFunctionScripts(body)
		}
		return true
	})
}

func (s *goScanner) checkFunctionScripts(body *ast.BlockStmt) {
	formats := make(map[string]ast.Expr)
	ast.Inspect(body, func(n ast.Node) bool {
		as, ok := n.(*ast.AssignStmt)
		if !ok || len(as.Lhs) != 1 || len(as.Rhs) != 1 {
			return true
		}
		id, ok := as.Lhs[0].(*ast.Ident)
		if !ok {
			return true
		}
		if call, ok := as.Rhs[0].(*ast.CallExpr); ok && callName(call.Fun) == "Sprintf" && len(call.Args) > 0 {
			formats[id.Name] = call.Args[0]
		}
		return true
	})
	if len(formats) == 0 {
		return
	}
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		args := call.Args
		for i := 0; i+1 < len(args); i++ {
			if !isShellLiteral(args[i]) {
				continue
			}
			for j := i + 1; j+1 < len(args); j++ {
				flag, ok := stringValue(args[j])
				if !ok {
					break
				}
				if strings.HasPrefix(flag, "-") && strings.Contains(flag, "c") {
					s.classifyScriptExpr(args[j+1], formats)
					break
				}
			}
		}
		return true
	})
}

// classifyScriptExpr classifies a shell script expression: a Sprintf call, a
// local variable that holds one, or a string literal.
func (s *goScanner) classifyScriptExpr(e ast.Expr, formats map[string]ast.Expr) {
	switch x := e.(type) {
	case *ast.ParenExpr:
		s.classifyScriptExpr(x.X, formats)
		return
	case *ast.CallExpr:
		if callName(x.Fun) == "Sprintf" && len(x.Args) > 0 {
			e = x.Args[0]
		}
	case *ast.Ident:
		if format, ok := formats[x.Name]; ok {
			e = format
		}
	}
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return
	}
	text, err := strconv.Unquote(lit.Value)
	if err != nil {
		return
	}
	for _, cmd := range tokenize(text, constantLine(s.fset.Position(lit.Pos()).Line)) {
		s.addTextCommand(cmd)
	}
}

// isShellLiteral reports whether an expression is a sh or bash program name.
func isShellLiteral(e ast.Expr) bool {
	v, ok := stringValue(e)
	if !ok {
		return false
	}
	base := baseName(v)
	return base == "sh" || base == "bash"
}

func stringValue(e ast.Expr) (string, bool) {
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	v, err := strconv.Unquote(lit.Value)
	return v, err == nil
}

// scanWorkflow checks the run blocks of a workflow, the container and service
// options and the step shells, and the step-wide reach of a marker on a step's
// name or run line.
func scanWorkflow(rel string, data []byte) ([]finding, []marker, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, nil, fmt.Errorf("parse %s: %w", rel, err)
	}
	lines := splitLines(data)
	var findings []finding
	for _, block := range runBlocks(&doc, lines) {
		for _, cmd := range tokenizeLines(block) {
			findings = append(findings, textFindings(rel, cmd)...)
		}
	}
	findings = append(findings, workflowOptions(rel, &doc)...)
	findings = append(findings, workflowShells(rel, &doc)...)
	markers := textMarkers(rel, lines)
	steps := workflowSteps(&doc)
	for i := range markers {
		for _, step := range steps {
			m := &markers[i]
			if m.Kind != 'L' || m.Line != step.start && m.Line != step.nameLine && m.Line != step.runLine {
				continue
			}
			m.Start = step.start
			m.End = step.end
		}
	}
	return findings, markers, nil
}

// workflowOptions classifies a container or service options string, where
// --privileged, --cap-add and --sysctl reach the runtime.
func workflowOptions(rel string, doc *yaml.Node) []finding {
	var out []finding
	var walk func(n *yaml.Node)
	walk = func(n *yaml.Node) {
		if n.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(n.Content); i += 2 {
				if n.Content[i].Value != "options" {
					continue
				}
				value := n.Content[i+1]
				if value.Kind != yaml.ScalarNode {
					continue
				}
				for _, cmd := range tokenize(value.Value, constantLine(value.Line)) {
					out = append(out, textFindings(rel, cmd)...)
				}
			}
		}
		for _, child := range n.Content {
			walk(child)
		}
	}
	walk(doc)
	return out
}

// workflowShells classifies a shell value, so shell: sudo bash {0} and
// defaults.run.shell: sudo -E bash -e {0} are found.
func workflowShells(rel string, doc *yaml.Node) []finding {
	var out []finding
	var walk func(n *yaml.Node)
	walk = func(n *yaml.Node) {
		if n.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(n.Content); i += 2 {
				if n.Content[i].Value != "shell" {
					continue
				}
				value := n.Content[i+1]
				if value.Kind != yaml.ScalarNode {
					continue
				}
				for _, cmd := range tokenize(value.Value, constantLine(value.Line)) {
					out = append(out, textFindings(rel, cmd)...)
				}
			}
		}
		for _, child := range n.Content {
			walk(child)
		}
	}
	walk(doc)
	return out
}

// stepRange is one workflow step's line span and the lines its marker may sit
// on.
type stepRange struct {
	start    int
	end      int
	nameLine int
	runLine  int
}

func workflowSteps(doc *yaml.Node) []stepRange {
	var out []stepRange
	var walk func(n *yaml.Node)
	walk = func(n *yaml.Node) {
		if n.Kind == yaml.SequenceNode {
			for _, item := range n.Content {
				if item.Kind != yaml.MappingNode {
					continue
				}
				step := stepRange{start: item.Line, end: nodeEnd(item)}
				for i := 0; i+1 < len(item.Content); i += 2 {
					switch item.Content[i].Value {
					case "name":
						step.nameLine = item.Content[i].Line
					case "run":
						step.runLine = item.Content[i].Line
					}
				}
				if step.runLine != 0 || hasKey(item, "uses") {
					out = append(out, step)
				}
			}
		}
		for _, child := range n.Content {
			walk(child)
		}
	}
	walk(doc)
	return out
}

func hasKey(node *yaml.Node, key string) bool {
	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value == key {
			return true
		}
	}
	return false
}

func nodeEnd(n *yaml.Node) int {
	end := n.Line
	if n.Kind == yaml.ScalarNode && (n.Style == yaml.LiteralStyle || n.Style == yaml.FoldedStyle) {
		count := strings.Count(strings.TrimRight(n.Value, "\n"), "\n")
		if e := n.Line + 1 + count; e > end {
			end = e
		}
		return end
	}
	for _, child := range n.Content {
		if e := nodeEnd(child); e > end {
			end = e
		}
	}
	return end
}

// runBlocks returns the physical lines of every run: value. A block scalar's
// content starts on the line after the run key; an inline scalar is checked on
// its own line.
func runBlocks(doc *yaml.Node, lines []string) [][]physicalLine {
	var out [][]physicalLine
	var walk func(n *yaml.Node)
	walk = func(n *yaml.Node) {
		if n.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(n.Content); i += 2 {
				if n.Content[i].Value != "run" {
					continue
				}
				value := n.Content[i+1]
				if value.Kind != yaml.ScalarNode {
					continue
				}
				if value.Style == yaml.LiteralStyle || value.Style == yaml.FoldedStyle {
					out = append(out, blockLines(lines, n.Content[i], value))
					continue
				}
				out = append(out, []physicalLine{{line: value.Line, text: value.Value}})
			}
		}
		for _, child := range n.Content {
			walk(child)
		}
	}
	walk(doc)
	return out
}

func rawLine(lines []string, n int) string {
	if n >= 1 && n <= len(lines) {
		return lines[n-1]
	}
	return ""
}

// blockLines returns the raw lines of a block scalar. A literal block's line
// count follows from Value; a folded block joins its lines, so it ends where
// the indentation returns to the run key's.
func blockLines(lines []string, key, value *yaml.Node) []physicalLine {
	start := value.Line + 1
	if value.Style == yaml.LiteralStyle {
		count := len(strings.Split(strings.TrimRight(value.Value, "\n"), "\n"))
		if strings.TrimSpace(value.Value) == "" {
			count = 0
		}
		var block []physicalLine
		for j := 0; j < count; j++ {
			line := start + j
			block = append(block, physicalLine{line: line, text: rawLine(lines, line)})
		}
		return block
	}
	keyIndent := key.Column - 1
	var block []physicalLine
	for n := start; n <= len(lines); n++ {
		text := lines[n-1]
		if strings.TrimSpace(text) != "" && indentOf(text) <= keyIndent {
			break
		}
		block = append(block, physicalLine{line: n, text: text})
	}
	return block
}

func indentOf(line string) int {
	n := 0
	for _, r := range line {
		switch r {
		case ' ':
			n++
		case '\t':
			n += 8
		default:
			return n
		}
	}
	return n
}

// scanCompose checks the capability and network settings of a compose file.
func scanCompose(rel string, data []byte) ([]finding, []marker, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, nil, fmt.Errorf("parse %s: %w", rel, err)
	}
	var findings []finding
	add := func(n *yaml.Node, rule, text string) {
		findings = append(findings, finding{File: rel, Line: n.Line, Class: ruleClass(rule), Rule: rule, Text: text})
	}
	var walk func(n *yaml.Node)
	walk = func(n *yaml.Node) {
		if n.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(n.Content); i += 2 {
				key, value := n.Content[i], n.Content[i+1]
				switch key.Value {
				case "privileged":
					if strings.EqualFold(value.Value, "true") {
						add(key, "compose-privileged", "privileged: true")
					}
				case "user":
					if composeUserRoot(value.Value) {
						add(key, "compose-user-root", "user: "+value.Value)
					}
				case "sysctls":
					add(key, "compose-sysctls", "sysctls")
				case "network_mode":
					if value.Value == "host" {
						add(key, "compose-network-mode-host", "network_mode: host")
					}
				case "cap_add":
					composeCapabilities(value, func(capName string, node *yaml.Node) {
						if isNetworkCapability(capName) {
							add(node, "compose-cap-add-network", capName)
							return
						}
						add(node, "compose-cap-add", capName)
					})
				case "driver_opts":
					if value.Kind == yaml.MappingNode {
						for j := 0; j+1 < len(value.Content); j += 2 {
							opt, optValue := value.Content[j], value.Content[j+1]
							if strings.Contains(opt.Value, "gateway_mode") && optValue.Value == "routed" {
								add(opt, "compose-routed", opt.Value+": routed")
							}
						}
					}
				case "command", "entrypoint":
					findings = append(findings, composeCommand(rel, value)...)
				case "healthcheck":
					if value.Kind == yaml.MappingNode {
						for j := 0; j+1 < len(value.Content); j += 2 {
							if value.Content[j].Value == "test" {
								findings = append(findings, composeCommand(rel, value.Content[j+1])...)
							}
						}
					}
				}
			}
		}
		for _, child := range n.Content {
			walk(child)
		}
	}
	walk(&doc)
	return findings, textMarkers(rel, splitLines(data)), nil
}

// composeCommand classifies a command, entrypoint or healthcheck test value.
// A scalar is tokenized as a shell line; a sequence is one argv, with a CMD or
// CMD-SHELL prefix that names the healthcheck form removed.
func composeCommand(rel string, value *yaml.Node) []finding {
	switch value.Kind {
	case yaml.ScalarNode:
		var out []finding
		for _, cmd := range tokenize(value.Value, constantLine(value.Line)) {
			out = append(out, textFindings(rel, cmd)...)
		}
		return out
	case yaml.SequenceNode:
		var words []word
		for _, item := range value.Content {
			if item.Kind == yaml.ScalarNode {
				words = append(words, word{text: item.Value, line: item.Line})
			}
		}
		if len(words) == 0 {
			return nil
		}
		switch words[0].text {
		case "CMD-SHELL":
			var out []finding
			for _, w := range words[1:] {
				for _, cmd := range tokenize(w.text, constantLine(w.line)) {
					out = append(out, textFindings(rel, cmd)...)
				}
			}
			return out
		case "CMD":
			words = words[1:]
		}
		var out []finding
		for _, h := range classify(words, cmdExec) {
			out = append(out, finding{File: rel, Line: h.line, Class: ruleClass(h.rule), Rule: h.rule, Text: h.text})
		}
		return out
	}
	return nil
}

// composeCapabilities calls fn for every capability in a cap_add value, which
// may be an inline or a block sequence.
func composeCapabilities(value *yaml.Node, fn func(string, *yaml.Node)) {
	switch value.Kind {
	case yaml.ScalarNode:
		if value.Value != "" {
			fn(value.Value, value)
		}
	case yaml.SequenceNode:
		for _, item := range value.Content {
			if item.Kind == yaml.ScalarNode {
				fn(item.Value, item)
			}
		}
	}
}

// composeUserRoot reports a user value that names root, such as root, 0,
// 0:0 or root:root.
func composeUserRoot(value string) bool {
	for part := range strings.SplitSeq(strings.Trim(value, `"'`), ":") {
		if part == "root" || part == "0" {
			return true
		}
	}
	return false
}

// isRootGluedUser reports a glued root user value such as -u0 or -uroot.
func isRootGluedUser(word string) bool {
	value, ok := gluedUserValue(word)
	return ok && composeUserRoot(value)
}

// gluedUserValue returns the value a -uVALUE or -u=VALUE word carries.
func gluedUserValue(word string) (string, bool) {
	if !strings.HasPrefix(word, "-u") || strings.HasPrefix(word, "--") || len(word) <= 2 {
		return "", false
	}
	return strings.TrimPrefix(word[2:], "="), true
}

// scanDockerfile checks the image's final USER and a package install of a
// capture or network tool. Only the last USER instruction decides the identity
// the image runs as; a build that switches to root and back leaves the image
// running as the ordinary account. Instructions are joined across backslash
// continuations so a package inside a multi-line apt-get line keeps its own
// line number.
func scanDockerfile(rel string, data []byte) ([]finding, []marker, error) {
	lines := splitLines(data)
	var findings []finding
	var finalUser *finding
	for _, ins := range dockerInstructions(lines) {
		switch ins.keyword {
		case "USER":
			finalUser = nil
			value := ""
			if fields := strings.Fields(ins.parts[0].text); len(fields) > 1 {
				value = fields[1]
			}
			if composeUserRoot(value) {
				finalUser = &finding{File: rel, Line: ins.parts[0].line, Class: 'R', Rule: "dockerfile-user-root", Text: "USER " + value}
			}
		case "RUN":
			parts := stripInstruction(ins.parts)
			commands := tokenizeLines(parts)
			for _, cmd := range commands {
				install := packageInstall(cmd)
				for _, f := range textFindings(rel, cmd) {
					// A package name on an install line is data; the package
					// rule reports it.
					if install && f.Rule == "network-command" && networkPackages[f.Text] {
						continue
					}
					findings = append(findings, f)
				}
				findings = append(findings, dockerPackages(rel, cmd)...)
			}
		}
	}
	if finalUser != nil {
		findings = append(findings, *finalUser)
	}
	return findings, textMarkers(rel, lines), nil
}

type dockerInstruction struct {
	keyword string
	parts   []physicalLine
}

// dockerInstructions joins continuation lines into logical instructions while
// keeping every physical line and its line number.
func dockerInstructions(lines []string) []dockerInstruction {
	var out []dockerInstruction
	var cur *dockerInstruction
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if cur == nil {
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				continue
			}
			fields := strings.Fields(trimmed)
			cur = &dockerInstruction{keyword: strings.ToUpper(fields[0])}
		}
		body := strings.TrimRight(line, " \t\r")
		cont := strings.HasSuffix(body, "\\")
		cur.parts = append(cur.parts, physicalLine{line: i + 1, text: body})
		if !cont {
			out = append(out, *cur)
			cur = nil
		}
	}
	if cur != nil {
		out = append(out, *cur)
	}
	return out
}

// stripInstruction removes the leading Dockerfile keyword from the first part
// so the shell tokenizer starts at the command.
func stripInstruction(parts []physicalLine) []physicalLine {
	if len(parts) == 0 {
		return parts
	}
	out := make([]physicalLine, len(parts))
	copy(out, parts)
	first := out[0].text
	if fields := strings.Fields(first); len(fields) > 1 {
		first = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(first), fields[0]))
	} else {
		first = ""
	}
	out[0].text = first
	return out
}

// dockerPackages reports a network or capture package installed by a package
// manager in one command. It skips the assignments and wrappers before the
// package manager and strips a version or architecture suffix from a package.
func dockerPackages(rel string, cmd []word) []finding {
	var out []finding
	for i, w := range cmd {
		install := false
		switch baseName(w.text) {
		case "apt-get", "apt", "dnf", "yum":
			install = containsWord(cmd[i+1:], "install")
		case "apk":
			install = containsWord(cmd[i+1:], "add")
		}
		if !install {
			continue
		}
		for _, pkg := range cmd[i+1:] {
			name := packageName(pkg.text)
			if networkPackages[name] {
				out = append(out, finding{File: rel, Line: pkg.line, Class: 'N', Rule: "dockerfile-network-package", Text: name})
			}
		}
	}
	return out
}

// packageName strips a version or architecture suffix from a package word:
// iptables=1.8.9-2 and tcpdump:amd64 both name their package.
func packageName(w string) string {
	if i := strings.IndexAny(w, "=:"); i > 0 {
		return w[:i]
	}
	return w
}

// packageInstall reports whether a command runs a package manager install.
func packageInstall(cmd []word) bool {
	for i, w := range cmd {
		switch baseName(w.text) {
		case "apt-get", "apt", "dnf", "yum":
			if containsWord(cmd[i+1:], "install") {
				return true
			}
		case "apk":
			if containsWord(cmd[i+1:], "add") {
				return true
			}
		}
	}
	return false
}

func containsWord(words []word, want string) bool {
	for _, w := range words {
		if w.text == want {
			return true
		}
	}
	return false
}

// scanMakefile checks the recipe lines of a Makefile. A Makefile under test/
// has every target scanned; the root Makefile has only its test and e2e
// targets. A message printed by echo is not a command the policy covers.
// makefileScriptPaths returns the files a root Makefile test or e2e target
// runs: the non-test Go files under each ./scripts/<dir> named on a recipe line
// and each scripts/<file>.sh named there. A reference in a comment or on a
// non-test target does not count.
func makefileScriptPaths(root string) map[string]bool {
	out := map[string]bool{}
	data, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		return out
	}
	for _, ref := range makefileTestScriptRefs(string(data)) {
		rel := strings.TrimPrefix(ref, "./")
		if skipPath(rel) || hasPathSegment(rel, "testdata") {
			continue
		}
		full := filepath.Join(root, filepath.FromSlash(rel))
		info, statErr := os.Stat(full)
		if statErr != nil {
			continue
		}
		if !info.IsDir() {
			out[rel] = true
			continue
		}
		_ = filepath.WalkDir(full, func(p string, d fs.DirEntry, werr error) error {
			if werr != nil || d.IsDir() {
				return nil
			}
			if !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
				return nil
			}
			sub, rerr := filepath.Rel(root, p)
			if rerr != nil {
				return nil
			}
			sub = filepath.ToSlash(sub)
			if !skipPath(sub) {
				out[sub] = true
			}
			return nil
		})
	}
	return out
}

// makefileTestScriptRefs returns the scripts/ paths named on the recipe lines of
// a test or e2e target, skipping a comment line.
func makefileTestScriptRefs(text string) []string {
	var refs []string
	scanning := false
	continued := false
	for _, line := range splitLines([]byte(text)) {
		if m := targetLine.FindStringSubmatch(line); m != nil {
			name := m[1]
			scanning = strings.HasPrefix(name, "test") || strings.HasPrefix(name, "e2e")
			continued = false
			continue
		}
		if !scanning {
			continue
		}
		if !strings.HasPrefix(line, "\t") && !continued {
			continue
		}
		body := strings.TrimPrefix(line, "\t")
		continued = strings.HasSuffix(strings.TrimRight(line, " \t"), "\\")
		if strings.HasPrefix(strings.TrimSpace(body), "#") {
			continue
		}
		refs = append(refs, scriptRef.FindAllString(body, -1)...)
	}
	return refs
}

func scanMakefile(rel string, data []byte) ([]finding, []marker, error) {
	lines := splitLines(data)
	allTargets := strings.HasPrefix(rel, "test/") || strings.HasSuffix(rel, ".mk")
	var findings []finding
	var parts []physicalLine
	scanning := false
	continued := false
	flush := func() {
		if len(parts) == 0 {
			return
		}
		for _, cmd := range tokenizeLines(parts) {
			findings = append(findings, textFindings(rel, cmd)...)
		}
		parts = nil
	}
	for i, line := range lines {
		if m := targetLine.FindStringSubmatch(line); m != nil {
			flush()
			name := m[1]
			scanning = allTargets || strings.HasPrefix(name, "test") || strings.HasPrefix(name, "e2e")
			continued = false
			continue
		}
		if !scanning {
			continue
		}
		if strings.HasPrefix(line, "\t") || continued {
			parts = append(parts, physicalLine{line: i + 1, text: line})
			continued = strings.HasSuffix(strings.TrimRight(line, " \t"), "\\")
		}
	}
	flush()
	return findings, textMarkers(rel, lines), nil
}

// scanShell checks a shell script.
func scanShell(rel string, data []byte) ([]finding, []marker, error) {
	lines := splitLines(data)
	parts := make([]physicalLine, len(lines))
	for i, line := range lines {
		parts[i] = physicalLine{line: i + 1, text: line}
	}
	var findings []finding
	priv := map[string]bool{}
	for _, cmd := range tokenizeLines(parts) {
		findings = append(findings, textFindings(rel, cmd)...)
		if w, ok := privExpansionAtCommand(cmd, priv); ok {
			findings = append(findings, finding{File: rel, Line: w.line, Class: 'R', Rule: "sudo", Text: w.text})
		}
		shellRecordPrivAssignments(cmd, priv)
	}
	return findings, textMarkers(rel, lines), nil
}

// privExpansionAtCommand returns the command word when it expands a variable
// that an earlier assignment in the same file set to a privilege program.
func privExpansionAtCommand(cmd []word, priv map[string]bool) (word, bool) {
	i := commandStart(cmd)
	if i >= len(cmd) {
		return word{}, false
	}
	name, ok := parameterName(cmd[i].text)
	if !ok || !priv[name] {
		return word{}, false
	}
	return cmd[i], true
}

// shellRecordPrivAssignments records a variable a command assigns a privilege
// program to, such as PRIV=sudo.
func shellRecordPrivAssignments(cmd []word, priv map[string]bool) {
	for _, w := range cmd {
		if !isAssignment(w.text) {
			continue
		}
		eq := strings.IndexByte(w.text, '=')
		if eq <= 0 {
			continue
		}
		fields := strings.Fields(w.text[eq+1:])
		if len(fields) > 0 && sudoPrograms[baseName(fields[0])] {
			priv[w.text[:eq]] = true
		}
	}
}

func textFindings(rel string, cmd []word) []finding {
	var out []finding
	for _, h := range classify(cmd, cmdText) {
		out = append(out, finding{File: rel, Line: h.line, Class: ruleClass(h.rule), Rule: h.rule, Text: h.text})
	}
	return out
}

// tokenizeLines tokenizes physical lines, joining a backslash continuation and
// splitting commands at newlines and the shell separators.
func tokenizeLines(parts []physicalLine) [][]word {
	var text strings.Builder
	var lineOf []int
	for _, part := range parts {
		body := strings.TrimRight(part.text, " \t\r")
		cont := strings.HasSuffix(body, "\\")
		if cont {
			body = strings.TrimSuffix(body, "\\")
		}
		text.WriteString(body)
		for range len(body) {
			lineOf = append(lineOf, part.line)
		}
		if !cont {
			text.WriteByte('\n')
			lineOf = append(lineOf, part.line)
		}
	}
	return tokenize(text.String(), lineOf)
}

// tokenize splits shell text into commands. It drops comments and quotes, so a
// quoted output string is one word rather than a command.
func tokenize(text string, lineOf []int) [][]word {
	var commands [][]word
	var current []word
	var b strings.Builder
	startLine := 0
	haveWord := false
	flush := func() {
		if haveWord {
			current = append(current, word{text: b.String(), line: startLine})
			b.Reset()
			haveWord = false
		}
	}
	end := func() {
		flush()
		if len(current) > 0 {
			commands = append(commands, current)
			current = nil
		}
	}
	lineAt := func(i int) int {
		if i < len(lineOf) {
			return lineOf[i]
		}
		if len(lineOf) > 0 {
			return lineOf[len(lineOf)-1]
		}
		return 0
	}
	i := 0
	for i < len(text) {
		c := text[i]
		switch c {
		case '\n':
			end()
			i++
		case ' ', '\t', '\r':
			flush()
			i++
		case '#':
			if !haveWord {
				for i < len(text) && text[i] != '\n' {
					i++
				}
			} else {
				b.WriteByte(c)
				i++
			}
		case ';':
			end()
			i++
		case '&':
			end()
			if i+1 < len(text) && text[i+1] == '&' {
				i += 2
			} else {
				i++
			}
		case '|':
			end()
			if i+1 < len(text) && text[i+1] == '|' {
				i += 2
			} else {
				i++
			}
		case '$':
			if i+1 < len(text) && text[i+1] == '(' {
				end()
				i += 2
				continue
			}
			if !haveWord {
				startLine = lineAt(i)
				haveWord = true
			}
			b.WriteByte(c)
			i++
		case ')', '`':
			end()
			i++
		case '\'':
			if !haveWord {
				startLine = lineAt(i)
				haveWord = true
			}
			j := i + 1
			for j < len(text) && text[j] != '\'' {
				j++
			}
			b.WriteString(text[i+1 : j])
			i = j + 1
		case '"':
			if !haveWord {
				startLine = lineAt(i)
				haveWord = true
			}
			j := i + 1
			for j < len(text) && text[j] != '"' {
				if text[j] == '\\' && j+1 < len(text) {
					b.WriteByte(text[j+1])
					j += 2
					continue
				}
				if text[j] == '$' && j+1 < len(text) && text[j+1] == '(' {
					if k := matchParen(text, j+1); k > 0 {
						commands = append(commands, tokenize(text[j+2:k], sliceLines(lineOf, j+2, k))...)
						j = k + 1
						continue
					}
				}
				if text[j] == '`' {
					if k := matchBacktick(text, j); k > 0 {
						commands = append(commands, tokenize(text[j+1:k], sliceLines(lineOf, j+1, k))...)
						j = k + 1
						continue
					}
				}
				b.WriteByte(text[j])
				j++
			}
			i = j + 1
		case '\\':
			if i+1 < len(text) && text[i+1] != '\n' {
				if !haveWord {
					startLine = lineAt(i)
					haveWord = true
				}
				b.WriteByte(text[i+1])
				i += 2
			} else {
				i++
			}
		default:
			if !haveWord {
				startLine = lineAt(i)
				haveWord = true
			}
			b.WriteByte(c)
			i++
		}
	}
	end()
	return commands
}

// matchParen returns the index of the parenthesis that closes the one at open,
// skipping quoted text and counting nested substitutions. It returns -1 when
// the parenthesis is not closed.
func matchParen(text string, open int) int {
	depth := 0
	for i := open; i < len(text); i++ {
		switch text[i] {
		case '\'':
			for i++; i < len(text) && text[i] != '\''; i++ {
			}
		case '"':
			for i++; i < len(text) && text[i] != '"'; i++ {
				if text[i] == '\\' {
					i++
				}
			}
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// matchBacktick returns the index of the backtick that closes the one at open.
func matchBacktick(text string, open int) int {
	for i := open + 1; i < len(text); i++ {
		if text[i] == '\\' {
			i++
			continue
		}
		if text[i] == '`' {
			return i
		}
	}
	return -1
}

// sliceLines returns the line map for text[start:end]. A range past the end of
// the map keeps the map's last line, so a nested substitution tokenized from a
// one-line map still carries that line.
func sliceLines(lineOf []int, start, end int) []int {
	n := end - start
	if n <= 0 {
		return nil
	}
	last := 0
	if len(lineOf) > 0 {
		last = lineOf[len(lineOf)-1]
	}
	out := make([]int, n)
	for i := range n {
		if src := start + i; src < len(lineOf) {
			out[i] = lineOf[src]
		} else {
			out[i] = last
		}
	}
	return out
}

// textMarkers returns the line and file markers of a non-Go file. A marker on
// its own line also covers the next one; a marker at the end of a line covers
// only that line. A file marker counts only in the first comment block.
func textMarkers(rel string, lines []string) []marker {
	var out []marker
	leading := true
	seenComment := false
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if leading {
			if trimmed == "" {
				if seenComment {
					leading = false
				}
				continue
			}
			if !strings.HasPrefix(trimmed, "#") && !strings.HasPrefix(trimmed, "//") {
				leading = false
			} else {
				seenComment = true
			}
		}
		text, index := commentText(line)
		kind, ids, reason, ok := parseCommentMarker(text)
		if !ok {
			continue
		}
		lineNo := i + 1
		if kind == 'F' {
			if leading {
				out = append(out, marker{File: rel, Line: lineNo, Kind: 'F', ReqIDs: ids, Reason: reason})
			}
			continue
		}
		end := lineNo + 1
		if strings.TrimSpace(line[:index]) != "" {
			end = lineNo
		}
		out = append(out, marker{File: rel, Line: lineNo, Kind: 'L', Start: lineNo, End: end, ReqIDs: ids, Reason: reason})
	}
	return out
}

// commentText returns the comment part of a line and where it starts, or an
// empty string and -1 when the line carries no comment.
func commentText(line string) (string, int) {
	trimmed := strings.TrimSpace(line)
	if strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, "//") {
		if strings.HasPrefix(trimmed, "//") {
			return trimmed, strings.Index(line, "//")
		}
		return trimmed, strings.Index(line, "#")
	}
	for i := 1; i < len(line); i++ {
		if line[i] == '#' && (line[i-1] == ' ' || line[i-1] == '\t') {
			return line[i:], i
		}
	}
	return "", -1
}

// readDirMarker parses a .rootreq file into directory markers. A marker at the
// repository root, at test or test/e2e itself, or outside test/ is refused: it
// would hide too much.
func readDirMarker(rel, fullPath string) ([]marker, error) {
	dir := path.Dir(rel)
	if dir == "." {
		return nil, fmt.Errorf("%s: a .rootreq at the repository root would exempt the whole tree", rel)
	}
	if !strings.HasPrefix(rel, "test/") {
		return nil, fmt.Errorf("%s: a .rootreq is only allowed under test/", rel)
	}
	if dir == "test" || dir == "test/e2e" {
		return nil, fmt.Errorf("%s: a .rootreq at %s would exempt too many suites", rel, dir)
	}
	data, err := os.ReadFile(fullPath)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", rel, err)
	}
	var out []marker
	for i, line := range splitLines(data) {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		ids, reason := splitIDsAndReason(strings.Fields(trimmed))
		out = append(out, marker{File: rel, Line: i + 1, Kind: 'D', Dir: dir, ReqIDs: ids, Reason: reason})
	}
	return out, nil
}

// parseCommentMarker parses a line or file marker. ok is false when the text
// carries no marker; a marker that is present but malformed is returned with
// empty ids or reason so applyMarkers can report it.
func parseCommentMarker(text string) (kind byte, ids []string, reason string, ok bool) {
	text = stripComment(text)
	if inner, found := strings.CutPrefix(text, allowMarker); found && isMarkerBoundary(inner) {
		ids, reason = splitIDsAndReason(strings.Fields(inner))
		return 'L', ids, reason, true
	}
	if inner, found := strings.CutPrefix(text, fileMarker); found && isMarkerBoundary(inner) {
		ids, reason = splitIDsAndReason(strings.Fields(inner))
		return 'F', ids, reason, true
	}
	return 0, nil, "", false
}

func stripComment(s string) string {
	s = strings.TrimSpace(s)
	switch {
	case strings.HasPrefix(s, "/*"):
		s = strings.TrimSpace(strings.TrimPrefix(s, "/*"))
		s = strings.TrimSpace(strings.TrimSuffix(s, "*/"))
	case strings.HasPrefix(s, "//"):
		s = strings.TrimSpace(strings.TrimPrefix(s, "//"))
	case strings.HasPrefix(s, "#"):
		s = strings.TrimSpace(strings.TrimPrefix(s, "#"))
	}
	return s
}

func isMarkerBoundary(rest string) bool {
	return rest == "" || rest[0] == ' ' || rest[0] == '\t'
}

// splitIDsAndReason takes the leading REQ ids off a marker and joins the rest
// as the reason.
func splitIDsAndReason(fields []string) ([]string, string) {
	var ids []string
	i := 0
	for i < len(fields) && reqID.MatchString(fields[i]) {
		ids = append(ids, fields[i])
		i++
	}
	return ids, strings.Join(fields[i:], " ")
}

// loadRequirements maps each requirement id to whether its statement says
// root.
func loadRequirements(dir string) (map[string]bool, error) {
	reqs := make(map[string]bool)
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".md") {
			return nil
		}
		data, rerr := os.ReadFile(p)
		if rerr != nil {
			return rerr
		}
		parseRequirements(string(data), reqs)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read requirements under %s: %w", dir, err)
	}
	return reqs, nil
}

func parseRequirements(text string, reqs map[string]bool) {
	lines := strings.Split(text, "\n")
	for i := range len(lines) {
		m := reqHeading.FindStringSubmatch(lines[i])
		if m == nil {
			continue
		}
		var statement strings.Builder
		for j := i + 1; j < len(lines); j++ {
			trimmed := strings.TrimSpace(lines[j])
			if strings.HasPrefix(trimmed, "#") || strings.Contains(trimmed, "**Acceptance**") {
				break
			}
			statement.WriteString(lines[j])
			statement.WriteByte('\n')
		}
		reqs[m[1]] = statementRunsAsRoot(statement.String())
	}
}

// statementRunsAsRoot reports whether a requirement statement says the
// behaviour runs as root. The phrase "run as root", "runs as root" or "running
// as root" must appear, and the two words before it must not negate it: "MUST
// NOT run as root", "never runs as root", "cannot run as root" and "no helper
// runs as root" do not count. A statement that names root only to exclude it,
// such as "non-root", "without root", "other than root" or "owned by root",
// carries no such phrase and does not count.
func statementRunsAsRoot(statement string) bool {
	for _, loc := range rootPhrase.FindAllStringIndex(statement, -1) {
		if !negatedBefore(statement[:loc[0]]) {
			return true
		}
	}
	return false
}

// negatedBefore reports whether one of the two words ending at the match is a
// negation.
func negatedBefore(before string) bool {
	fields := strings.Fields(before)
	negations := map[string]bool{"not": true, "never": true, "cannot": true, "no": true}
	for i := len(fields) - 1; i >= 0 && i >= len(fields)-2; i-- {
		word := strings.ToLower(strings.Trim(fields[i], `.,;:!?"'()[]`))
		if negations[word] {
			return true
		}
	}
	return false
}

func ruleClass(rule string) byte {
	switch {
	case networkRules[rule]:
		return 'N'
	case validationRules[rule]:
		return 'M'
	}
	return 'R'
}

// applyMarkers drops the class R findings the most specific valid marker
// exempts and returns the marker findings: a malformed marker, a marker whose
// requirement does not exist or does not say the behaviour runs as root, and a
// valid marker or .rootreq line that exempts nothing.
func applyMarkers(findings []finding, markers []marker, reqs map[string]bool, named map[string]map[string]bool) ([]finding, []finding) {
	valid := make([]bool, len(markers))
	var problems []finding
	for i, m := range markers {
		rules := markerProblems(m, reqs)
		valid[i] = len(rules) == 0
		for _, rule := range rules {
			problems = append(problems, finding{File: m.File, Line: m.Line, Class: 'R', Rule: rule, Text: markerProblemText(rule, m)})
		}
	}
	used := make([]bool, len(markers))
	var kept []finding
	for _, f := range findings {
		if f.Class != 'R' {
			kept = append(kept, f)
			continue
		}
		tier := attributingMarkers(markers, valid, f, named[f.File])
		if len(tier) == 0 {
			kept = append(kept, f)
			continue
		}
		for _, i := range tier {
			used[i] = true
		}
	}
	for i, m := range markers {
		if valid[i] && !used[i] {
			problems = append(problems, finding{File: m.File, Line: m.Line, Class: 'R', Rule: "marker-unused", Text: m.describe()})
		}
	}
	return kept, problems
}

// attributingMarkers returns the markers that exempt f, taking only the most
// specific tier that has a valid marker: the line markers (a workflow step
// marker is one) covering f's line, else its file's file markers, else the
// .rootreq lines above its file whose requirement id the file names outside a
// marker.
func attributingMarkers(markers []marker, valid []bool, f finding, names map[string]bool) []int {
	var line, file, dir []int
	for i, m := range markers {
		if !valid[i] {
			continue
		}
		switch m.Kind {
		case 'L':
			if m.covers(f) {
				line = append(line, i)
			}
		case 'F':
			if m.File == f.File {
				file = append(file, i)
			}
		case 'D':
			if m.covers(f) && namesAnyRequirement(m.ReqIDs, names) {
				dir = append(dir, i)
			}
		}
	}
	switch {
	case len(line) > 0:
		return line
	case len(file) > 0:
		return file
	default:
		return dir
	}
}

// namesAnyRequirement reports whether the file names any of the ids.
func namesAnyRequirement(ids []string, names map[string]bool) bool {
	for _, id := range ids {
		if names[id] {
			return true
		}
	}
	return false
}

// namedRequirements returns the requirement ids the file names as whole tokens
// outside its own rootreq: marker comments.
func namedRequirements(data []byte) map[string]bool {
	out := map[string]bool{}
	for _, line := range splitLines(data) {
		if idx := strings.Index(line, "rootreq:"); idx >= 0 {
			line = line[:idx]
		}
		for _, id := range reqToken.FindAllString(line, -1) {
			out[id] = true
		}
	}
	return out
}

// markerProblemText describes a marker problem. A requirement whose statement
// does not say the behaviour runs as root says so, since the marker text alone
// does not tell the reader what is wrong with it.
func markerProblemText(rule string, m marker) string {
	if rule == "marker-req-not-root" {
		return m.describe() + " (the requirement statement does not say the behaviour runs as root)"
	}
	return m.describe()
}

func markerProblems(m marker, reqs map[string]bool) []string {
	var rules []string
	if len(m.ReqIDs) == 0 || strings.TrimSpace(m.Reason) == "" {
		rules = append(rules, "marker-no-reason")
	}
	seen := make(map[string]bool)
	for _, id := range m.ReqIDs {
		hasRoot, ok := reqs[id]
		switch {
		case !ok:
			if !seen["marker-unknown-req"] {
				seen["marker-unknown-req"] = true
				rules = append(rules, "marker-unknown-req")
			}
		case !hasRoot:
			if !seen["marker-req-not-root"] {
				seen["marker-req-not-root"] = true
				rules = append(rules, "marker-req-not-root")
			}
		}
	}
	return rules
}

func (m marker) covers(f finding) bool {
	switch m.Kind {
	case 'F':
		return m.File == f.File
	case 'D':
		return m.Dir == "." || strings.HasPrefix(f.File, m.Dir+"/")
	case 'L':
		return m.File == f.File && f.Line >= m.Start && f.Line <= m.End
	}
	return false
}

func (m marker) describe() string {
	text := strings.Join(m.ReqIDs, " ")
	if m.Reason != "" {
		if text != "" {
			text += " "
		}
		text += m.Reason
	}
	return text
}

func dedupe(findings []finding) []finding {
	seen := make(map[string]bool)
	out := findings[:0]
	for _, f := range findings {
		key := fmt.Sprintf("%s\x00%d\x00%s\x00%s", f.File, f.Line, f.Rule, f.Text)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, f)
	}
	return out
}

func sortFindings(findings []finding) {
	sort.Slice(findings, func(i, j int) bool {
		a, b := findings[i], findings[j]
		if a.File != b.File {
			return a.File < b.File
		}
		if a.Line != b.Line {
			return a.Line < b.Line
		}
		if a.Rule != b.Rule {
			return a.Rule < b.Rule
		}
		return a.Text < b.Text
	})
}

func splitLines(data []byte) []string {
	return strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")
}
