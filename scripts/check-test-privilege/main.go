// Command check-test-privilege enforces the test isolation policy: a test
// changes no network configuration, captures no packets, assumes neither sudo
// nor the account that runs it, and uses root only to exercise behaviour a
// requirement says runs as root.
//
// The policy is recorded in docs/adr/adr-tests-change-no-host-state.md. A
// network change, a packet capture or a call of a sudo-family program (sudo,
// su, doas, runuser, pkexec, setpriv, gosu, su-exec or nsenter) has no
// exemption: iptables, nft, tc, sysctl, tcpdump, a mutating ip subcommand,
// ss -K, a compose sysctls, cap_add or routed gateway, and a Dockerfile that
// installs a capture tool are always findings, and so is every sudo-family
// call. A host root suite is a Go test package that needs root on the machine
// that runs it and neither is nor imports test/e2e/syscontainer: it is marked
// by a .rootreq in its directory, its TestMain begins with an os.Geteuid() != 0
// guard that prints one skip line and exits 0, and the package declares no init
// function. The one accepted sudo is a CI
// workflow step that starts such a suite's compiled test binary as root under a
// rootreq:suite marker naming the suite and requirements its .rootreq lists.
// Any other root use is exempt only by a marker naming the requirement that
// describes the behaviour, and that requirement's statement must say root.
//
// The marker forms are:
//
//	//rootreq:allow REQ-<id> <reason>   one line, and the line after it
//	# rootreq:allow REQ-<id> <reason>    the same in a non-Go file
//	//rootreq:file REQ-<id> <reason>     the file's first comment block
//	# rootreq:file REQ-<id> <reason>     the same in a non-Go file
//	<dir>/.rootreq                       the directory and its subdirectories
//	# rootreq:suite <dir> REQ-<id> <reason>   a workflow step's run binary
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
// In a workflow a rootreq:suite marker on a step's - name: or run: line, or on
// the line directly above either, covers the whole step; a rootreq:allow marker
// covers the whole step on its start, name or run line. Elsewhere a line marker
// covers its own line and the next one. The step range comes from the yaml.v3
// node line numbers, not from indentation.
//
// The checker reads only the tree. -report lists every finding with per-rule
// counts and exits 0, so it can calibrate the rules before a tree passes.
package main

import (
	"flag"
	"fmt"
	"go/ast"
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
	suiteMarker = "rootreq:suite"
	dirMarker   = ".rootreq"

	// syscontainerImport is the package whose container-root runs stay free of
	// the host root-suite guard.
	syscontainerImport = "github.com/wangzw/peers/test/e2e/syscontainer"
)

// skipPaths are root-relative directories that are not project source.
// .workflow keeps scratch copies of the tree out of the scan.
var skipPaths = []string{
	".git", ".claude", ".workflow", ".site-build", "third_party", "vendor",
	"node_modules", "docs", "scripts/check-test-privilege",
}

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

// noExemptRules are the non-network findings a marker never exempts: a
// sudo-family call and the host root-suite rules.
var noExemptRules = map[string]bool{
	"sudo":                        true,
	"root-suite-guard":            true,
	"root-suite-unmarked":         true,
	"suite-marker-misplaced":      true,
	"suite-marker-not-root-suite": true,
	"suite-marker-req-not-listed": true,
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

// sudoPrograms raise privilege like sudo. A call position or a command word
// that names one is a finding no marker exempts.
var sudoPrograms = map[string]bool{
	"sudo": true, "su": true, "doas": true, "runuser": true,
	"pkexec": true, "setpriv": true, "gosu": true, "su-exec": true,
	"nsenter": true,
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

// marker is one exemption. Kind is 'L' (line and the next), 'F' (whole file),
// 'D' (a directory subtree, named by Dir) or 'S' (a workflow step marker for a
// root suite launch, named by Dir). Placed is set when an 'S' marker sits on a
// workflow step's name or run line or directly above either.
type marker struct {
	File   string
	Line   int
	Kind   byte
	Dir    string
	Start  int
	End    int
	Placed bool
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

// usageText is the paragraph -h prints before the flags. It repeats the three
// rules the package comment states: no network change or packet capture, no
// sudo-family call, and root only where a requirement says so.
const usageText = `check-test-privilege scans test code, harness code, test compose files,
Dockerfiles, the root Makefile's test targets and CI workflows: a test changes
no network configuration, captures no packets, assumes neither sudo nor the
account that runs it, and never calls sudo, su, doas, runuser, pkexec, setpriv,
gosu, su-exec or nsenter. A host root suite, a Go test package with a .rootreq
that neither is nor imports test/e2e/syscontainer, must open TestMain with the
os.Geteuid() guard; a CI step may start its compiled binary as root under a
rootreq:suite marker. Any other root use needs rootreq:allow, rootreq:file or a
.rootreq naming a requirement whose statement says root.
`

// printUsage writes the usage paragraph.
func printUsage(w io.Writer) {
	_, _ = io.WriteString(w, usageText)
}

func main() {
	root := flag.String("root", ".", "directory to scan from")
	prd := flag.String("prd", filepath.Join("docs", "prd", "features"), "directory holding the requirement documents")
	report := flag.Bool("report", false, "list every finding with per-rule counts and exit 0")
	flag.Usage = func() {
		printUsage(os.Stderr)
		flag.PrintDefaults()
	}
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
	var findings []finding
	var markers []marker
	goFiles := make(map[string][]string)
	dirMarkerFiles := make(map[string]string)
	named := map[string]map[string]bool{}
	guardNamed := map[string]map[string]bool{}
	packageConsts := collectPackageStringConsts(root)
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
			dirMarkerFiles[path.Dir(rel)] = rel
			return nil
		}
		if strings.HasSuffix(rel, ".go") {
			goFiles[path.Dir(rel)] = append(goFiles[path.Dir(rel)], rel)
		}
		if !inScope(rel) && !extensionless(rel) {
			return nil
		}
		data, rerr := os.ReadFile(p)
		if rerr != nil {
			return fmt.Errorf("read %s: %w", rel, rerr)
		}
		if !inScope(rel) && !isShebang(data) {
			return nil
		}
		named[rel] = namedRequirements(data)
		if strings.HasSuffix(rel, ".go") {
			// The ids a TestMain guard's skip message names attribute that
			// file's root-guard finding only; every other root use in the file
			// still needs its own id named per file, so an id named only inside
			// the message is removed from the file's named set.
			consts := packageConsts[path.Dir(rel)]
			if ids := testMainGuardMessageIDs(rel, data, consts); len(ids) > 0 {
				guardNamed[rel] = ids
				messages := testMainGuardMessages(rel, data, consts)
				for id := range ids {
					if countNamedToken(data, id) <= countMessageToken(messages, id) {
						delete(named[rel], id)
					}
				}
			}
		}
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

	suiteFindings, suites, err := analyzeSuites(root, goFiles, dirMarkerFiles, markers)
	if err != nil {
		return 0, err
	}
	findings = append(findings, suiteFindings...)

	kept, markerFindings := applyMarkers(findings, markers, reqs, suites, named, guardNamed)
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
	printf(out, "check-test-privilege: %d finding(s); a network change, a packet capture or a call of sudo, su, doas, runuser, pkexec, setpriv, gosu, su-exec or nsenter has no exemption: a suite that needs root is started as root from outside and skips when it is not (CLAUDE.md, \"Tests\"). Any other root use needs //rootreq:allow REQ-<id> <reason> (or rootreq:file / .rootreq) citing a requirement whose statement says the behaviour runs as root. A file under a .rootreq must name the requirement it exercises. Run with -report to list findings without failing.\n", len(all))
	return len(all), nil
}

// printf writes one line and ignores the error, as checksignals does: a closed
// stderr is not a finding.
func printf(out io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(out, format, args...)
}

// inScope reports whether rel is a file the policy covers: a Go test file
// anywhere, any Go file under test/ or internal/testkit/, and the test-side
// shell, compose, Dockerfile, Makefile and CI files.
func inScope(rel string) bool {
	base := path.Base(rel)
	switch {
	case rel == "Makefile":
		return true
	case strings.HasPrefix(rel, ".github/workflows/"):
		return strings.HasSuffix(base, ".yml") || strings.HasSuffix(base, ".yaml")
	case strings.HasPrefix(rel, ".github/actions/"):
		return base == "action.yml" || base == "action.yaml"
	case strings.HasPrefix(rel, "test/"):
		return strings.HasSuffix(base, ".go") ||
			strings.HasSuffix(base, ".sh") ||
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

// isDockerfile reports a Dockerfile by its name or its .Dockerfile suffix.
func isDockerfile(base string) bool {
	return strings.HasPrefix(base, "Dockerfile") || strings.HasSuffix(base, ".Dockerfile")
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
			kind, dir, ids, reason, ok := parseCommentMarker(comment.Text)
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
			case 'S':
				out = append(out, marker{File: rel, Line: pos.Line, Kind: 'S', Dir: dir, Start: pos.Line, End: pos.Line, ReqIDs: ids, Reason: reason})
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
		case value == "--user=root" || value == "--user=0":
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
			case (flag == "-u" || flag == "--user") && (next == "root" || next == "0"):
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
	s.checkCommandWords(words, execCallNames[name], call.Ellipsis.IsValid())
	s.checkScripts(words)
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
	start := commandStart(words)
	for i, w := range words {
		name := baseName(w.text)
		follows := i+1 < len(words) || variadic
		switch {
		case sudoPrograms[name] && (follows || callIsExec):
			s.addLine(w.line, "sudo", name)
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
		if base := baseName(words[i].text); base != "sh" && base != "bash" {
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
	if base != "sh" && base != "bash" {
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
		case w.text == "--user=root" || w.text == "--user=0":
			add(w, "root-user-flag", w.text)
		case (w.text == "-u" || w.text == "--user") && j+1 < len(words) &&
			(words[j+1].text == "root" || words[j+1].text == "0"):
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
		case name == "nsenter":
			i++
			i = skipOptions(words, i, nsenterArgFlags)
		case name == "gosu" || name == "su-exec":
			i++
			i = skipOptions(words, i, wrapperArgFlags)
			if i < len(words) && !strings.HasPrefix(words[i].text, "-") {
				i++ // the account gosu or su-exec runs the command as
			}
		case name == "pkexec":
			i++
			i = skipOptions(words, i, pkexecArgFlags)
		case name == "setpriv":
			i++
			i = skipOptions(words, i, setprivArgFlags)
		case sudoPrograms[name]:
			i++
			i = skipOptions(words, i, sudoArgFlags)
		case name == "timeout":
			i++
			i = skipOptions(words, i, timeoutArgFlags)
			if i < len(words) && !strings.HasPrefix(words[i].text, "-") {
				i++
			}
		case shellWrappers[name]:
			i++
			i = skipOptions(words, i, wrapperArgFlags)
		case name == "docker":
			i = skipDockerExec(words, i)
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

var pkexecArgFlags = map[string]bool{
	"--user": true, "-u": true,
}

var setprivArgFlags = map[string]bool{
	"--reuid": true, "--regid": true, "--ruid": true, "--rgid": true,
	"--groups": true, "--inh-caps": true, "--ambient-caps": true,
	"--bounding-set": true, "--selinux-label": true, "--apparmor-profile": true,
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

// collectPackageStringConsts maps a directory to the package-level string
// constants its Go files declare, so a D3 guard's skip message can be a
// constant defined in another file of the package.
func collectPackageStringConsts(root string) map[string]map[string]string {
	out := map[string]map[string]string{}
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
		if !strings.HasSuffix(rel, ".go") {
			return nil
		}
		data, readErr := os.ReadFile(p)
		if readErr != nil {
			return nil
		}
		file, perr := parser.ParseFile(token.NewFileSet(), rel, data, 0)
		if perr != nil {
			return nil
		}
		dir := path.Dir(rel)
		consts := out[dir]
		if consts == nil {
			consts = map[string]string{}
			out[dir] = consts
		}
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}
			for _, spec := range gen.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok || len(vs.Names) != len(vs.Values) {
					continue
				}
				for i, name := range vs.Names {
					if value, ok := resolveStringValue(vs.Values[i], consts); ok {
						consts[name.Name] = value
					}
				}
			}
		}
		return nil
	})
	return out
}

// testMainGuardMessageIDs returns the requirement ids the D3 guard of a
// TestMain names in its skip message, resolving a constant the way the message
// is written: a literal, a concatenation or a package-level constant.
func testMainGuardMessageIDs(rel string, data []byte, consts map[string]string) map[string]bool {
	ids := map[string]bool{}
	for _, value := range testMainGuardMessages(rel, data, consts) {
		for _, id := range reqToken.FindAllString(value, -1) {
			ids[id] = true
		}
	}
	return ids
}

// testMainGuardMessages returns the resolved skip messages of a TestMain's D3
// guard, so a caller can tell an id named only in the message from one the file
// names elsewhere.
func testMainGuardMessages(rel string, data []byte, consts map[string]string) []string {
	file, err := parser.ParseFile(token.NewFileSet(), rel, data, 0)
	if err != nil {
		return nil
	}
	var out []string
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
			if !isRootGuard(ifStmt.Cond) || !callsOsExit(ifStmt.Body) {
				return true
			}
			msg, ok := guardMessageExpr(ifStmt.Body)
			if !ok {
				return true
			}
			if value, ok := resolveStringValue(msg, consts); ok {
				out = append(out, value)
			}
			return true
		})
	}
	return out
}

// countNamedToken counts how often an id occurs in a file's text outside a
// rootreq: marker comment, the way namedRequirements reads it.
func countNamedToken(data []byte, id string) int {
	n := 0
	for _, line := range splitLines(data) {
		if idx := strings.Index(line, "rootreq:"); idx >= 0 {
			line = line[:idx]
		}
		for _, tok := range reqToken.FindAllString(line, -1) {
			if tok == id {
				n++
			}
		}
	}
	return n
}

// countMessageToken counts how often an id occurs across the guard messages.
func countMessageToken(messages []string, id string) int {
	n := 0
	for _, message := range messages {
		for _, tok := range reqToken.FindAllString(message, -1) {
			if tok == id {
				n++
			}
		}
	}
	return n
}

// guardMessageExpr returns the message argument of the guard's first
// fmt.Println or fmt.Fprintln(os.Stdout, ...) statement.
func guardMessageExpr(body *ast.BlockStmt) (ast.Expr, bool) {
	for _, stmt := range body.List {
		exprStmt, ok := stmt.(*ast.ExprStmt)
		if !ok {
			continue
		}
		call, ok := exprStmt.X.(*ast.CallExpr)
		if !ok {
			continue
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			continue
		}
		pkg, ok := sel.X.(*ast.Ident)
		if !ok || pkg.Name != "fmt" {
			continue
		}
		switch sel.Sel.Name {
		case "Println":
			if len(call.Args) >= 1 {
				return call.Args[0], true
			}
		case "Fprintln":
			if len(call.Args) >= 2 {
				return call.Args[1], true
			}
		}
	}
	return nil, false
}

// resolveStringValue resolves a string expression to its value: a literal, a
// concatenation of them, or a package-level constant.
func resolveStringValue(e ast.Expr, consts map[string]string) (string, bool) {
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind == token.STRING {
			value, err := strconv.Unquote(x.Value)
			return value, err == nil
		}
	case *ast.ParenExpr:
		return resolveStringValue(x.X, consts)
	case *ast.BinaryExpr:
		if x.Op == token.ADD {
			left, ok := resolveStringValue(x.X, consts)
			if !ok {
				return "", false
			}
			right, ok := resolveStringValue(x.Y, consts)
			if !ok {
				return "", false
			}
			return left + right, true
		}
	case *ast.Ident:
		if value, ok := consts[x.Name]; ok {
			return value, true
		}
	}
	return "", false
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
// options and the step shells, and the step-wide reach of a suite marker on a
// step's name or run line or the line directly above either, and of an allow
// marker on the step's start, name or run line.
func scanWorkflow(rel string, data []byte) ([]finding, []marker, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, nil, fmt.Errorf("parse %s: %w", rel, err)
	}
	lines := splitLines(data)
	var findings []finding
	for _, block := range runBlocks(&doc, lines) {
		for _, cmd := range tokenizeLines(block) {
			cmdFindings := textFindings(rel, cmd)
			if base, ok := acceptedLaunch(cmd); ok {
				// The launch replaces only the sudo finding of the command; a
				// network change or a container flag on the same line stays a
				// finding of its own.
				findings = append(findings, finding{File: rel, Line: cmd[0].line, Class: ruleClass("root-suite-launch"), Rule: "root-suite-launch", Text: base})
				for _, f := range cmdFindings {
					if f.Rule != "sudo" {
						findings = append(findings, f)
					}
				}
				continue
			}
			findings = append(findings, cmdFindings...)
		}
	}
	findings = append(findings, workflowOptions(rel, &doc)...)
	findings = append(findings, workflowShells(rel, &doc)...)
	markers := textMarkers(rel, lines)
	steps := workflowSteps(&doc)
	for i := range markers {
		m := &markers[i]
		if m.Kind != 'L' && m.Kind != 'S' {
			continue
		}
		for _, step := range steps {
			if !markerOnStep(*m, step) {
				continue
			}
			m.Start = step.start
			m.End = step.end
			m.Placed = true
		}
	}
	return findings, markers, nil
}

// markerOnStep reports whether a marker reaches a step. A suite marker reaches
// its step only from the step's name or run line or from the line directly
// above either. An allow marker reaches the step from its start, name or run
// line, as it did before suite markers existed; from its own line it covers
// only the line below it, which is handled by textMarkers.
func markerOnStep(m marker, step stepRange) bool {
	if m.Kind == 'S' {
		if step.nameLine != 0 && m.Line == step.nameLine {
			return true
		}
		if step.runLine != 0 && m.Line == step.runLine {
			return true
		}
		if m.End > m.Line {
			if step.nameLine != 0 && m.End == step.nameLine {
				return true
			}
			if step.runLine != 0 && m.End == step.runLine {
				return true
			}
		}
		return false
	}
	return m.Line == step.start ||
		(step.nameLine != 0 && m.Line == step.nameLine) ||
		(step.runLine != 0 && m.Line == step.runLine)
}

// acceptedLaunch reports the program base name of the one accepted sudo call,
// which starts a host root suite's compiled test binary. Leading shell keywords
// are skipped as commandStart does, then the words are sudo, only the options
// -n, -E, -H and --preserve-env, optional NAME=VALUE words, an optional env
// with only NAME=VALUE words, and then <name>.test.
func acceptedLaunch(words []word) (string, bool) {
	i := 0
	for i < len(words) && shellKeywords[baseName(words[i].text)] {
		i++
	}
	if i >= len(words) || baseName(words[i].text) != "sudo" {
		return "", false
	}
	i++
	for i < len(words) && strings.HasPrefix(words[i].text, "-") {
		switch w := words[i].text; {
		case w == "-n" || w == "-E" || w == "-H" || w == "--preserve-env":
			i++
		case strings.HasPrefix(w, "--preserve-env="):
			i++
		default:
			return "", false
		}
	}
	for i < len(words) && isAssignment(words[i].text) {
		i++
	}
	if i < len(words) && baseName(words[i].text) == "env" {
		i++
		for i < len(words) && isAssignment(words[i].text) {
			i++
		}
	}
	if i >= len(words) {
		return "", false
	}
	base := baseName(words[i].text)
	if !strings.HasSuffix(base, ".test") || base == ".test" {
		return "", false
	}
	return base, true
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
func scanMakefile(rel string, data []byte) ([]finding, []marker, error) {
	lines := splitLines(data)
	allTargets := strings.HasPrefix(rel, "test/")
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
	for _, cmd := range tokenizeLines(parts) {
		findings = append(findings, textFindings(rel, cmd)...)
	}
	return findings, textMarkers(rel, lines), nil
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
		kind, dir, ids, reason, ok := parseCommentMarker(text)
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
		if kind == 'S' {
			out = append(out, marker{File: rel, Line: lineNo, Kind: 'S', Dir: dir, Start: lineNo, End: end, ReqIDs: ids, Reason: reason})
			continue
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

// parseCommentMarker parses a line, file or suite marker. ok is false when the
// text carries no marker; a marker that is present but malformed is returned
// with empty ids or reason so applyMarkers can report it. A suite marker's
// first argument is the suite directory.
func parseCommentMarker(text string) (kind byte, dir string, ids []string, reason string, ok bool) {
	text = stripComment(text)
	if inner, found := strings.CutPrefix(text, suiteMarker); found && isMarkerBoundary(inner) {
		fields := strings.Fields(inner)
		if len(fields) > 0 {
			dir = fields[0]
			ids, reason = splitIDsAndReason(fields[1:])
		}
		return 'S', dir, ids, reason, true
	}
	if inner, found := strings.CutPrefix(text, allowMarker); found && isMarkerBoundary(inner) {
		ids, reason = splitIDsAndReason(strings.Fields(inner))
		return 'L', "", ids, reason, true
	}
	if inner, found := strings.CutPrefix(text, fileMarker); found && isMarkerBoundary(inner) {
		ids, reason = splitIDsAndReason(strings.Fields(inner))
		return 'F', "", ids, reason, true
	}
	return 0, "", nil, "", false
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

// parsedFile is one Go file of a directory, parsed for the host root-suite
// analysis.
type parsedFile struct {
	rel     string
	fset    *token.FileSet
	file    *ast.File
	isTest  bool
	imports []string
}

// testMain is a package's TestMain declaration and the file that holds it.
type testMain struct {
	decl *ast.FuncDecl
	file *parsedFile
}

// analyzeSuites classifies the host root suites, checks each suite's TestMain
// guard, and reports a guarded TestMain in a directory without a .rootreq. It
// returns the findings and a map from suite directory to the requirement ids
// its .rootreq lists.
func analyzeSuites(root string, goFiles map[string][]string, dirMarkerFiles map[string]string, markers []marker) ([]finding, map[string][]string, error) {
	suites := make(map[string][]string)
	var findings []finding
	var modulePath string
	moduleRead := false
	readModule := func() (string, error) {
		if moduleRead {
			return modulePath, nil
		}
		moduleRead = true
		data, err := os.ReadFile(filepath.Join(root, "go.mod"))
		if err != nil {
			return "", fmt.Errorf("read go.mod: %w", err)
		}
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 2 && fields[0] == "module" {
				modulePath = fields[1]
				return modulePath, nil
			}
		}
		return "", fmt.Errorf("go.mod under %s has no module line", root)
	}

	dirIDs := dirMarkerIDs(markers)
	for dir, files := range goFiles {
		markerFile, marked := dirMarkerFiles[dir]
		if !marked {
			if !hasTestFile(files) {
				continue
			}
			parsed := parseDir(root, files)
			if tm := findTestMain(parsed); tm != nil && isEuidGuardIf(firstStatement(tm)) {
				findings = append(findings, finding{
					File:  tm.file.rel,
					Line:  tm.file.fset.Position(tm.decl.Body.List[0].Pos()).Line,
					Class: ruleClass("root-suite-unmarked"),
					Rule:  "root-suite-unmarked",
					Text:  "TestMain begins with the euid guard but the directory has no .rootreq",
				})
			}
			continue
		}
		mod, err := readModule()
		if err != nil {
			return nil, nil, err
		}
		if !hasTestFile(files) {
			continue
		}
		parsed := parseDir(root, files)
		importPath := path.Join(mod, dir)
		if isContainerRoot(dir, importPath, parsed) {
			continue
		}
		ids := dirIDs[dir]
		suites[dir] = ids
		findings = append(findings, checkSuiteGuard(importPath, parsed, ids, markerFile)...)
	}
	return findings, suites, nil
}

// hasTestFile reports whether the directory holds a _test.go file directly.
func hasTestFile(files []string) bool {
	for _, rel := range files {
		if strings.HasSuffix(rel, "_test.go") {
			return true
		}
	}
	return false
}

// parseDir parses the Go files of one directory. A file that does not parse is
// left out; the compile step reports it separately.
func parseDir(root string, files []string) []parsedFile {
	fset := token.NewFileSet()
	out := make([]parsedFile, 0, len(files))
	for _, rel := range files {
		data, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			continue
		}
		file, err := parser.ParseFile(fset, rel, data, parser.ParseComments)
		if err != nil {
			continue
		}
		if hasBuildIgnore(file) {
			continue
		}
		pf := parsedFile{rel: rel, fset: fset, file: file, isTest: strings.HasSuffix(rel, "_test.go")}
		for _, spec := range file.Imports {
			if p, uerr := strconv.Unquote(spec.Path.Value); uerr == nil {
				pf.imports = append(pf.imports, p)
			}
		}
		out = append(out, pf)
	}
	return out
}

// hasBuildIgnore reports whether a file carries the //go:build ignore or
// // +build ignore constraint before its package clause, which keeps it out of
// the build. Go ignores one written after the package clause, so the checker
// must not skip a file because of it.
func hasBuildIgnore(file *ast.File) bool {
	for _, group := range file.Comments {
		for _, c := range group.List {
			if c.Pos() >= file.Package {
				continue
			}
			text := strings.TrimSpace(c.Text)
			if text == "//go:build ignore" || text == "// +build ignore" {
				return true
			}
		}
	}
	return false
}

// isContainerRoot reports a .rootreq directory whose package is the syscontainer
// package or imports it: its root is a container's, not the host's.
func isContainerRoot(dir, importPath string, files []parsedFile) bool {
	if importPath == syscontainerImport || dir == "test/e2e/syscontainer" {
		return true
	}
	for _, pf := range files {
		for _, imp := range pf.imports {
			if imp == syscontainerImport {
				return true
			}
		}
	}
	return false
}

// findTestMain returns the package's TestMain declaration, from the package or
// its external test package.
func findTestMain(files []parsedFile) *testMain {
	for i := range files {
		pf := &files[i]
		if !pf.isTest {
			continue
		}
		for _, decl := range pf.file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if ok && fn.Recv == nil && fn.Name.Name == "TestMain" {
				return &testMain{decl: fn, file: pf}
			}
		}
	}
	return nil
}

func firstStatement(tm *testMain) ast.Stmt {
	if tm.decl.Body == nil || len(tm.decl.Body.List) == 0 {
		return nil
	}
	return tm.decl.Body.List[0]
}

// isEuidGuardIf reports an if whose condition is exactly os.Geteuid() != 0.
func isEuidGuardIf(stmt ast.Stmt) bool {
	ifs, ok := stmt.(*ast.IfStmt)
	return ok && isExactEuidCond(ifs.Cond)
}

func isExactEuidCond(e ast.Expr) bool {
	bin, ok := e.(*ast.BinaryExpr)
	if !ok || bin.Op != token.NEQ {
		return false
	}
	call, ok := bin.X.(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok || id.Name != "os" || sel.Sel.Name != "Geteuid" {
		return false
	}
	return isZero(bin.Y)
}

// checkSuiteGuard checks a host root suite's TestMain guard and its init
// functions.
func checkSuiteGuard(importPath string, files []parsedFile, ids []string, markerFile string) []finding {
	var out []finding
	tm := findTestMain(files)
	var consts map[string]string
	if tm != nil {
		consts = packageConsts(files, tm.file.file.Name.Name)
	}
	if tm == nil {
		out = append(out, finding{
			File: markerFile, Line: 1, Class: ruleClass("root-suite-guard"),
			Rule: "root-suite-guard", Text: "the package has no TestMain guard",
		})
	} else if line, msg, ok := guardProblem(tm, importPath, ids, consts); !ok {
		out = append(out, finding{
			File: tm.file.rel, Line: line, Class: ruleClass("root-suite-guard"),
			Rule: "root-suite-guard", Text: msg,
		})
	}
	for i := range files {
		pf := &files[i]
		if line, ok := initFuncLine(pf); ok {
			out = append(out, finding{
				File: pf.rel, Line: line, Class: ruleClass("root-suite-guard"),
				Rule: "root-suite-guard", Text: "the package declares func init()",
			})
		}
	}
	return out
}

// guardProblem checks the guard shape and its message, returning the first
// deviation. ok is true when the guard is exactly the one D3 requires.
func guardProblem(tm *testMain, importPath string, ids []string, consts map[string]string) (int, string, bool) {
	fn := tm.decl
	line := func(n ast.Node) int { return tm.file.fset.Position(n.Pos()).Line }
	if fn.Body == nil || len(fn.Body.List) == 0 {
		return line(fn), "TestMain's first statement is not the euid guard", false
	}
	guard, ok := fn.Body.List[0].(*ast.IfStmt)
	if !ok {
		return line(fn.Body.List[0]), "TestMain's first statement is not the euid guard", false
	}
	if guard.Init != nil {
		return line(guard), "the euid guard has an init statement", false
	}
	if guard.Else != nil {
		return line(guard), "the euid guard has an else branch", false
	}
	if !isExactEuidCond(guard.Cond) {
		return line(guard), "the euid guard condition is not os.Geteuid() != 0", false
	}
	if !importsPlainOS(tm.file) {
		return line(guard), "os is not imported under its own name", false
	}
	if !importsPlainFmt(tm.file) {
		return line(guard), "fmt is not imported under its own name", false
	}
	if len(guard.Body.List) != 2 {
		return line(guard), "the euid guard body must be exactly two statements", false
	}
	printLine, message, ok := printProblem(tm.file, guard.Body.List[0], consts)
	if !ok {
		return printLine, message, false
	}
	if strings.Contains(message, "\n") {
		return printLine, "the euid guard must print exactly one line", false
	}
	if !isExitZero(guard.Body.List[1]) {
		return line(guard.Body.List[1]), "the euid guard must end with os.Exit(0)", false
	}
	if msg, ok := messageProblem(message, importPath, ids); !ok {
		return printLine, msg, false
	}
	return 0, "", true
}

// printProblem checks the skip-line statement and returns the constant string it
// prints.
func printProblem(pf *parsedFile, stmt ast.Stmt, consts map[string]string) (int, string, bool) {
	line := pf.fset.Position(stmt.Pos()).Line
	es, ok := stmt.(*ast.ExprStmt)
	if !ok {
		return line, "the euid guard must print the skip line with fmt.Println or fmt.Fprintln(os.Stdout, ...)", false
	}
	call, ok := es.X.(*ast.CallExpr)
	if !ok {
		return line, "the euid guard must print the skip line with fmt.Println or fmt.Fprintln(os.Stdout, ...)", false
	}
	arg, ok := skipLineArg(call)
	if !ok {
		return line, "the euid guard must print the skip line with fmt.Println or fmt.Fprintln(os.Stdout, ...)", false
	}
	message, ok := constString(arg, consts)
	if !ok {
		return line, "the skip line is not a constant string", false
	}
	return line, message, true
}

// skipLineArg returns the string argument of fmt.Println or
// fmt.Fprintln(os.Stdout, ...).
func skipLineArg(call *ast.CallExpr) (ast.Expr, bool) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return nil, false
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok || id.Name != "fmt" {
		return nil, false
	}
	switch sel.Sel.Name {
	case "Println":
		if len(call.Args) == 1 {
			return call.Args[0], true
		}
	case "Fprintln":
		if len(call.Args) == 2 && isStdout(call.Args[0]) {
			return call.Args[1], true
		}
	}
	return nil, false
}

func isStdout(e ast.Expr) bool {
	sel, ok := e.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Stdout" {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	return ok && id.Name == "os"
}

// isExitZero reports os.Exit(0).
func isExitZero(stmt ast.Stmt) bool {
	es, ok := stmt.(*ast.ExprStmt)
	if !ok {
		return false
	}
	call, ok := es.X.(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok || id.Name != "os" || sel.Sel.Name != "Exit" {
		return false
	}
	return len(call.Args) == 1 && isZero(call.Args[0])
}

// importsPlainOS reports whether the file imports os under its own name.
func importsPlainOS(pf *parsedFile) bool {
	return importsPlain(pf, "os")
}

// importsPlainFmt reports whether the file imports fmt under its own name.
func importsPlainFmt(pf *parsedFile) bool {
	return importsPlain(pf, "fmt")
}

func importsPlain(pf *parsedFile, pkg string) bool {
	for _, spec := range pf.file.Imports {
		p, err := strconv.Unquote(spec.Path.Value)
		if err != nil || p != pkg {
			continue
		}
		return spec.Name == nil || spec.Name.Name == pkg
	}
	return false
}

// constString resolves a constant string expression: a literal, a +
// concatenation, a parenthesized expression, or a package constant defined that
// way in any file of the directory.
func constString(e ast.Expr, consts map[string]string) (string, bool) {
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind == token.STRING {
			v, err := strconv.Unquote(x.Value)
			return v, err == nil
		}
	case *ast.BinaryExpr:
		if x.Op == token.ADD {
			a, ok := constString(x.X, consts)
			if !ok {
				return "", false
			}
			b, ok := constString(x.Y, consts)
			return a + b, ok
		}
	case *ast.ParenExpr:
		return constString(x.X, consts)
	case *ast.Ident:
		v, ok := consts[x.Name]
		return v, ok
	}
	return "", false
}

// literalConstString resolves a constant declaration's value, which must be a
// literal or a concatenation of literals.
func literalConstString(e ast.Expr) (string, bool) {
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind == token.STRING {
			v, err := strconv.Unquote(x.Value)
			return v, err == nil
		}
	case *ast.BinaryExpr:
		if x.Op == token.ADD {
			a, ok := literalConstString(x.X)
			if !ok {
				return "", false
			}
			b, ok := literalConstString(x.Y)
			return a + b, ok
		}
	case *ast.ParenExpr:
		return literalConstString(x.X)
	}
	return "", false
}

// packageConsts collects the package-level string constants of one package in
// the directory. A constant of the external test package is not visible to a
// guard in the package under test, and the other way around.
func packageConsts(files []parsedFile, pkg string) map[string]string {
	consts := make(map[string]string)
	for _, pf := range files {
		if pf.file.Name.Name != pkg {
			continue
		}
		for _, decl := range pf.file.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok || gd.Tok != token.CONST {
				continue
			}
			for _, spec := range gd.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok || len(vs.Values) == 0 {
					continue
				}
				for i, name := range vs.Names {
					idx := i
					if idx >= len(vs.Values) {
						idx = len(vs.Values) - 1
					}
					if v, ok := literalConstString(vs.Values[idx]); ok {
						consts[name.Name] = v
					}
				}
			}
		}
	}
	return consts
}

// messageProblem checks the skip line's import path, ids and example command.
func messageProblem(message, importPath string, ids []string) (string, bool) {
	prefix := "skip: " + importPath + " needs root to exercise "
	const suffix = "; start it as root, for example: "
	if !strings.HasPrefix(message, prefix) {
		return "the skip line does not name the directory's import path", false
	}
	rest := strings.TrimPrefix(message, prefix)
	i := strings.Index(rest, suffix)
	if i < 0 {
		return "the skip line does not end with \"; start it as root, for example: <command>\"", false
	}
	if strings.TrimSpace(rest[i+len(suffix):]) == "" {
		return "the skip line's example command is empty", false
	}
	if !sameIDs(parseIDList(rest[:i]), ids) {
		return "the skip line does not list exactly the ids the .rootreq lists", false
	}
	return "", true
}

// parseIDList reads the ids of a skip line, separated by commas or spaces with
// an optional and before the last.
func parseIDList(s string) []string {
	var out []string
	for _, f := range strings.Fields(strings.ReplaceAll(s, ",", " ")) {
		if f == "and" {
			continue
		}
		out = append(out, f)
	}
	return out
}

// sameIDs reports whether got lists each id in want exactly once.
func sameIDs(got, want []string) bool {
	wantSet := make(map[string]bool)
	for _, id := range want {
		wantSet[id] = true
	}
	gotSet := make(map[string]bool)
	for _, id := range got {
		if !reqID.MatchString(id) || gotSet[id] {
			return false
		}
		gotSet[id] = true
	}
	if len(gotSet) != len(wantSet) {
		return false
	}
	for id := range wantSet {
		if !gotSet[id] {
			return false
		}
	}
	return true
}

// initFuncLine returns the line of a func init() declaration.
func initFuncLine(pf *parsedFile) (int, bool) {
	for _, decl := range pf.file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && fn.Recv == nil && fn.Name.Name == "init" {
			return pf.fset.Position(fn.Pos()).Line, true
		}
	}
	return 0, false
}

// dirMarkerIDs collects the requirement ids each .rootreq directory lists.
func dirMarkerIDs(markers []marker) map[string][]string {
	out := make(map[string][]string)
	for _, m := range markers {
		if m.Kind != 'D' {
			continue
		}
		seen := make(map[string]bool)
		for _, id := range out[m.Dir] {
			seen[id] = true
		}
		for _, id := range m.ReqIDs {
			if !seen[id] {
				out[m.Dir] = append(out[m.Dir], id)
				seen[id] = true
			}
		}
	}
	return out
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
	case networkRules[rule] || noExemptRules[rule]:
		return 'N'
	case validationRules[rule]:
		return 'M'
	}
	return 'R'
}

// applyMarkers drops the class R findings the most specific valid marker
// exempts and returns the marker findings: a malformed marker, a marker whose
// requirement does not exist or does not say the behaviour runs as root, a
// suite marker off a workflow step or naming a package that is not a host root
// suite, and a valid marker or .rootreq line that exempts nothing.
func applyMarkers(findings []finding, markers []marker, reqs map[string]bool, suites map[string][]string, named, guardNamed map[string]map[string]bool) ([]finding, []finding) {
	valid := make([]bool, len(markers))
	var problems []finding
	for i, m := range markers {
		rules := markerProblems(m, reqs, suites)
		valid[i] = len(rules) == 0
		for _, rule := range rules {
			problems = append(problems, finding{File: m.File, Line: m.Line, Class: ruleClass(rule), Rule: rule, Text: markerProblemText(rule, m)})
		}
	}
	used := make([]bool, len(markers))
	var kept []finding
	for _, f := range findings {
		if f.Class != 'R' {
			kept = append(kept, f)
			continue
		}
		names := named[f.File]
		// A TestMain guard's root-guard finding may use the ids its skip message
		// names; no other finding in that file may.
		if f.Rule == "root-guard" && guardNamed[f.File] != nil {
			names = unionNames(names, guardNamed[f.File])
		}
		tier := attributingMarkers(markers, valid, f, names)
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

// unionNames returns a set holding every id of both maps.
func unionNames(a, b map[string]bool) map[string]bool {
	out := make(map[string]bool, len(a)+len(b))
	for id := range a {
		out[id] = true
	}
	for id := range b {
		out[id] = true
	}
	return out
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
		case 'L', 'S':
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

func markerProblems(m marker, reqs map[string]bool, suites map[string][]string) []string {
	var rules []string
	if m.Kind == 'S' {
		switch ids, ok := suites[m.Dir]; {
		case !m.Placed:
			rules = append(rules, "suite-marker-misplaced")
		case !ok:
			rules = append(rules, "suite-marker-not-root-suite")
		case !idsSubset(m.ReqIDs, ids):
			rules = append(rules, "suite-marker-req-not-listed")
		}
	}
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

// idsSubset reports whether every id is one the suite's .rootreq lists.
func idsSubset(ids, allowed []string) bool {
	for _, id := range ids {
		found := false
		for _, a := range allowed {
			if a == id {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func (m marker) covers(f finding) bool {
	if f.Rule == "root-suite-launch" {
		// A suite launch is exempted only by a suite marker naming the suite,
		// whose compiled binary is <suite directory name>.test.
		return m.Kind == 'S' && f.Text == path.Base(m.Dir)+".test" &&
			m.File == f.File && f.Line >= m.Start && f.Line <= m.End
	}
	switch m.Kind {
	case 'F':
		return m.File == f.File
	case 'D':
		return m.Dir == "." || strings.HasPrefix(f.File, m.Dir+"/")
	case 'L':
		return m.File == f.File && f.Line >= m.Start && f.Line <= m.End
	case 'S':
		return false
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
