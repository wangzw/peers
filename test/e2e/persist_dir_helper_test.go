//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/test/e2e/harness"
)

// pdCardAddr is one advertised address in a card JSON document.
type pdCardAddr struct {
	Kind string `json:"kind"`
	Addr string `json:"addr"`
}

// pdCardOut is the document peers broker card --json writes.
type pdCardOut struct {
	Format      int          `json:"format"`
	Card        string       `json:"card"`
	Fingerprint string       `json:"fingerprint"`
	Alias       string       `json:"alias"`
	Addresses   []pdCardAddr `json:"addresses"`
}

// pdAddOut is the document peers broker add --json writes.
type pdAddOut struct {
	Format      int    `json:"format"`
	Fingerprint string `json:"fingerprint"`
	Alias       string `json:"alias"`
	Role        string `json:"role"`
	OtherRole   string `json:"other_role"`
	Replaced    bool   `json:"replaced"`
	Usable      bool   `json:"usable"`
}

// pdEntry is one recorded entry of a directory tree.
type pdEntry struct {
	Type   string
	Mode   string
	Owner  string
	Size   string
	Digest string
	Inode  string
	Mtime  string
}

// pdTree records every entry under a directory. Inode and modification time
// are compared by pdSameTree only when CheckInode or CheckMtime is set.
type pdTree struct {
	Entries    map[string]pdEntry
	CheckInode bool
	CheckMtime bool
}

// pdCommand runs one command of program on node as its account through
// ExecProgram and does not judge the exit code.
func pdCommand(t *testing.T, node *harness.Node, program string, env map[string]string, args ...string) harness.ExecResult {
	t.Helper()
	argv := append([]string{ebMCPBinary}, args...)
	return node.ExecProgram(t, argv, program, env)
}

// pdInit runs peers-broker init --json on dir, fails the test unless it exits
// 0, and returns the fingerprint it printed.
func pdInit(t *testing.T, node *harness.Node, dir, alias string) string {
	t.Helper()
	res := pdCommand(t, node, progname.Broker, nil, "init", "--dir", dir, "--alias", alias, "--json")
	if res.ExitCode != 0 {
		t.Fatalf("peers-broker init --dir %s --alias %s exited %d: %s", dir, alias, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	var out struct {
		Format      int    `json:"format"`
		Dir         string `json:"dir"`
		Fingerprint string `json:"fingerprint"`
		Alias       string `json:"alias"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &out); err != nil {
		t.Fatalf("decoding init output %q: %v", res.Stdout, err)
	}
	if out.Fingerprint == "" {
		t.Fatalf("peers-broker init printed no fingerprint: %s", res.Stdout)
	}
	return out.Fingerprint
}

// pdCard runs peers broker card --json, with --dir dir when dir is not empty,
// and fails the test unless it exits 0.
func pdCard(t *testing.T, node *harness.Node, dir string) pdCardOut {
	t.Helper()
	args := []string{"broker", "card", "--json"}
	if dir != "" {
		args = append(args, "--dir", dir)
	}
	res := pdCommand(t, node, progname.Client, nil, args...)
	if res.ExitCode != 0 {
		t.Fatalf("peers broker card %v exited %d: %s", args, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	var out pdCardOut
	if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &out); err != nil {
		t.Fatalf("decoding card output %q: %v", res.Stdout, err)
	}
	return out
}

// pdAdd runs peers broker add --json with --dir dir when dir is not empty,
// does not judge the exit code, and decodes the document only on exit 0.
func pdAdd(t *testing.T, node *harness.Node, dir, card, role string) (pdAddOut, harness.ExecResult) {
	t.Helper()
	args := []string{"broker", "add", card, "--role", role, "--json"}
	if dir != "" {
		args = append(args, "--dir", dir)
	}
	res := pdCommand(t, node, progname.Client, nil, args...)
	var out pdAddOut
	if res.ExitCode == 0 {
		if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &out); err != nil {
			t.Fatalf("decoding add output %q: %v", res.Stdout, err)
		}
	}
	return out, res
}

// pdSnapshot records every entry under dir except the relative paths in skip
// and their subtrees.
func pdSnapshot(t *testing.T, node *harness.Node, dir string, skip ...string) pdTree {
	t.Helper()
	meta := `set -eu
d=$1
find "$d" -mindepth 1 -printf '%P\t%y\t%m\t%u\t%s\t%i\t%T@\t%l\n'`
	metaRes := node.Exec(t, []string{"sh", "-c", meta, "sh", dir}, nil)
	if metaRes.ExitCode != 0 {
		t.Fatalf("snapshotting %s: exit %d: %s", dir, metaRes.ExitCode, strings.TrimSpace(metaRes.Stderr))
	}
	digests := map[string]string{}
	digestScript := `set -eu
d=$1
find "$d" -type f -printf '%P\n' | while IFS= read -r rel; do
  printf '%s\t' "$rel"
  sha256sum -- "$d/$rel" | cut -d' ' -f1
done`
	digestRes := node.Exec(t, []string{"sh", "-c", digestScript, "sh", dir}, nil)
	if digestRes.ExitCode != 0 {
		t.Fatalf("digesting %s: exit %d: %s", dir, digestRes.ExitCode, strings.TrimSpace(digestRes.Stderr))
	}
	for _, line := range strings.Split(strings.TrimRight(digestRes.Stdout, "\n"), "\n") {
		if line == "" {
			continue
		}
		rel, digest, ok := strings.Cut(line, "\t")
		if !ok {
			t.Fatalf("reading digest line %q of %s", line, dir)
		}
		digests[rel] = strings.TrimSpace(digest)
	}
	tree := pdTree{Entries: map[string]pdEntry{}}
	for _, line := range strings.Split(strings.TrimRight(metaRes.Stdout, "\n"), "\n") {
		if line == "" {
			continue
		}
		fields := strings.SplitN(line, "\t", 8)
		if len(fields) != 8 {
			t.Fatalf("reading snapshot line %q of %s", line, dir)
		}
		rel := fields[0]
		skipped := false
		for _, s := range skip {
			if s == "" {
				continue
			}
			if rel == s || strings.HasPrefix(rel, s+"/") {
				skipped = true
				break
			}
		}
		if skipped {
			continue
		}
		digest := ""
		switch fields[1] {
		case "f":
			digest = digests[rel]
		case "l":
			digest = fields[7]
		}
		tree.Entries[rel] = pdEntry{
			Type:   fields[1],
			Mode:   fields[2],
			Owner:  fields[3],
			Size:   fields[4],
			Digest: digest,
			Inode:  fields[5],
			Mtime:  fields[6],
		}
	}
	return tree
}

// pdSameTree fails naming each added, removed or changed entry between want
// and got and what changed.
func pdSameTree(t *testing.T, want, got pdTree) {
	t.Helper()
	names := map[string]bool{}
	for name := range want.Entries {
		names[name] = true
	}
	for name := range got.Entries {
		names[name] = true
	}
	sorted := make([]string, 0, len(names))
	for name := range names {
		sorted = append(sorted, name)
	}
	sort.Strings(sorted)
	var problems []string
	for _, name := range sorted {
		w, wok := want.Entries[name]
		g, gok := got.Entries[name]
		if !wok {
			problems = append(problems, fmt.Sprintf("%s was added (%+v)", name, g))
			continue
		}
		if !gok {
			problems = append(problems, fmt.Sprintf("%s was removed (%+v)", name, w))
			continue
		}
		var diffs []string
		if w.Type != g.Type {
			diffs = append(diffs, fmt.Sprintf("type %s -> %s", w.Type, g.Type))
		}
		if w.Mode != g.Mode {
			diffs = append(diffs, fmt.Sprintf("mode %s -> %s", w.Mode, g.Mode))
		}
		if w.Owner != g.Owner {
			diffs = append(diffs, fmt.Sprintf("owner %s -> %s", w.Owner, g.Owner))
		}
		if w.Size != g.Size {
			diffs = append(diffs, fmt.Sprintf("size %s -> %s", w.Size, g.Size))
		}
		if w.Digest != g.Digest {
			diffs = append(diffs, fmt.Sprintf("content %s -> %s", w.Digest, g.Digest))
		}
		if (want.CheckInode || got.CheckInode) && w.Inode != g.Inode {
			diffs = append(diffs, fmt.Sprintf("inode %s -> %s", w.Inode, g.Inode))
		}
		if (want.CheckMtime || got.CheckMtime) && w.Mtime != g.Mtime {
			diffs = append(diffs, fmt.Sprintf("mtime %s -> %s", w.Mtime, g.Mtime))
		}
		if len(diffs) > 0 {
			problems = append(problems, fmt.Sprintf("%s changed: %s", name, strings.Join(diffs, ", ")))
		}
	}
	if len(problems) > 0 {
		t.Fatalf("the directory trees differ:\n%s", strings.Join(problems, "\n"))
	}
}

// pdGitRepo initialises repo as a git repository with a local user name and
// email, writes the repository's own ignore rule for the persistence
// directory's state/ as a user would, commits its whole content, and fails the
// test unless every step succeeds.
func pdGitRepo(t *testing.T, node *harness.Node, repo string) {
	t.Helper()
	ignorePath := filepath.Join(repo, ".gitignore")
	script := `set -eu
p=$1
if [ ! -e "$p" ]; then
  printf '/state/\n' > "$p"
elif ! grep -qxF '/state/' "$p"; then
  printf '/state/\n' >> "$p"
fi`
	if res := node.Exec(t, []string{"sh", "-c", script, "sh", ignorePath}, nil); res.ExitCode != 0 {
		t.Fatalf("writing %s: exit %d: %s", ignorePath, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	for _, args := range [][]string{
		{"git", "-C", repo, "init", "-q"},
		{"git", "-C", repo, "config", "user.name", "peers e2e"},
		{"git", "-C", repo, "config", "user.email", "peers-e2e@example.test"},
		{"git", "-C", repo, "config", "commit.gpgsign", "false"},
		{"git", "-C", repo, "add", "-A"},
		{"git", "-C", repo, "commit", "-q", "-m", "commit persistence directory"},
	} {
		res := node.Exec(t, args, nil)
		if res.ExitCode != 0 {
			t.Fatalf("%v exited %d: %s", args, res.ExitCode, strings.TrimSpace(res.Stderr))
		}
	}
}

// pdGitClone clones repo to dest on node and fails the test unless it succeeds.
func pdGitClone(t *testing.T, node *harness.Node, repo, dest string) {
	t.Helper()
	res := node.Exec(t, []string{"git", "clone", "-q", "--", repo, dest}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("git clone %s %s exited %d: %s", repo, dest, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
}

// pdGitClean fails the test unless git status --porcelain --untracked-files=all
// of repo is empty.
func pdGitClean(t *testing.T, node *harness.Node, repo string) {
	t.Helper()
	res := node.Exec(t, []string{"git", "-C", repo, "status", "--porcelain", "--untracked-files=all"}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("git status in %s exited %d: %s", repo, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	if out := strings.TrimSpace(res.Stdout); out != "" {
		t.Fatalf("git status in %s reports changes:\n%s", repo, out)
	}
}

// pdMoveAside renames path into a fresh directory under the account home, one
// per call.
func pdMoveAside(t *testing.T, node *harness.Node, path string) {
	t.Helper()
	script := `set -eu
home=$1
src=$2
d=$(mktemp -d "$home/.pd-aside.XXXXXX")
mv -- "$src" "$d/$(basename -- "$src")"`
	res := node.Exec(t, []string{"sh", "-c", script, "sh", node.AccountHome(), path}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("moving %s aside exited %d: %s", path, res.ExitCode, strings.TrimSpace(res.Stderr))
	}
}

// pdNoBrokerLeft fails when a peers or peers-broker process other than the
// sessions the test started is running on node, or a peers local socket exists
// under the account's runtime directory or home.
func pdNoBrokerLeft(t *testing.T, node *harness.Node) {
	t.Helper()
	script := `ps -eo pid=,args= 2>/dev/null | while IFS= read -r line; do
  set -- $line
  [ $# -ge 2 ] || continue
  pid=$1; shift
  base=${1##*/}
  if [ "$base" = peers ] || [ "$base" = peers-broker ]; then
    case " $* " in
      *" mcp "*) ;;
      *) echo "process $pid: $base $*" ;;
    esac
  fi
done
uid=$(id -u)
for s in "$HOME/.peers/broker.sock" "/tmp/peers-$uid/broker.sock" "/run/user/$uid/peers/broker.sock" "/run/peers/broker.sock"; do
  if [ -e "$s" ] || [ -L "$s" ]; then echo "socket $s"; fi
done
if [ -n "${PEERS_TEST_RUNTIME_ROOT:-}" ]; then
  find "$PEERS_TEST_RUNTIME_ROOT" -name broker.sock -print 2>/dev/null || true
fi
find "$HOME" -name broker.sock -print 2>/dev/null || true`
	res := node.Exec(t, []string{"sh", "-c", script}, nil)
	if res.ExitCode != 0 {
		t.Fatalf("checking for leftover Broker processes and sockets exited %d: %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	if out := strings.TrimSpace(res.Stdout); out != "" {
		t.Fatalf("a Broker process or local socket remains on the node:\n%s", out)
	}
}

// pdRelayConns returns the number of records in the relay's connection log,
// both authenticated and unauthenticated.
func pdRelayConns(t *testing.T, relay *harness.RelayNode) int {
	t.Helper()
	records, unauth := relay.ConnLog(t)
	return len(records) + len(unauth)
}
