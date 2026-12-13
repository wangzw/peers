package transfer

import (
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"unicode"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

// hardLinkWalkMax is how many regular files under the policy entries the
// hard-link check examines before it reports its result incomplete.
const hardLinkWalkMax = 10_000

// homes supplies the `~/` expansion of a policy entry: the adapter's account,
// or every account when the effective uid is 0.
type homes struct {
	euid     int
	home     string   // the adapter account's home directory
	allHomes []string // every account's home directory, used when euid is 0
}

// expandEntry expands a leading `~/` in entry. It returns the entry unchanged
// when it does not begin with `~/`; a lone `~` is not expanded.
func expandEntry(entry string, h homes) []string {
	if !strings.HasPrefix(entry, "~/") {
		return []string{entry}
	}
	rest := strings.TrimPrefix(entry, "~/")
	if h.euid == 0 {
		expanded := make([]string, 0, len(h.allHomes))
		for _, home := range h.allHomes {
			expanded = append(expanded, joinRaw(home, rest))
		}
		return expanded
	}
	return []string{joinRaw(h.home, rest)}
}

// resolveEntry resolves every symbolic link on p, as far as the path exists,
// and returns an absolute path.
func resolveEntry(p string) string {
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		if abs, err := filepath.Abs(resolved); err == nil {
			return filepath.Clean(abs)
		}
		return filepath.Clean(resolved)
	}
	dir, base := filepath.Dir(p), filepath.Base(p)
	if dir == p {
		return filepath.Clean(p)
	}
	return filepath.Join(resolveEntry(dir), base)
}

// resolveDirs resolves every directory component of p through the kernel,
// leaving its last component as written. It does not clean p lexically. A
// parent the kernel cannot open as a directory leaves p unchanged.
func resolveDirs(p string) string {
	sep := string(filepath.Separator)
	i := strings.LastIndex(p, sep)
	if i < 0 {
		return p
	}
	dir, base := p[:i], p[i+1:]
	if dir == "" {
		dir = sep
	}
	resolved, err := dirPath(dir)
	if err != nil {
		return p
	}
	if base == "" {
		return resolved
	}
	return resolved + sep + base
}

// dirPath returns the path of the open directory dir.
func dirPath(dir string) (string, error) {
	fd, err := unix.Openat(unix.AT_FDCWD, dir, resolveDirFlags, 0)
	if err != nil {
		return "", err
	}
	f := os.NewFile(uintptr(fd), dir)
	defer func() { _ = f.Close() }()
	return dirCanonicalPath(f)
}

// resolvedEntry is one policy entry after `~/` expansion and link resolution:
// the path as written and the path with every link resolved, each covering
// itself and every path below it, or, for an entry with no separator such as
// `.git`, a path component to match.
type resolvedEntry struct {
	text      string // the entry as configured, for the refusal text
	written   string // the expanded entry before resolving its links
	resolved  string // the entry with every link resolved
	component string // a component entry; empty for a path entry
}

// entryMatcher matches paths against the resolved entries of one policy list.
type entryMatcher struct {
	entries []resolvedEntry
	fold    bool // the volume holding the checked path compares names without regard to case
}

// newEntryMatcher expands and resolves entries. `~/` entries come first, then
// the others, each in list order, so the hard-link walk visits them in that
// order.
func newEntryMatcher(entries []string, h homes, fold bool) *entryMatcher {
	m := &entryMatcher{fold: fold}
	for _, entry := range entries {
		for _, written := range expandEntry(entry, h) {
			if written == "" {
				continue
			}
			re := resolvedEntry{text: entry}
			if !strings.Contains(written, string(filepath.Separator)) && !filepath.IsAbs(written) {
				re.component = written
			} else {
				re.written = written
				re.resolved = resolveEntry(written)
				if underOtherHome(written, h) {
					// As root, a link inside another account's home is not
					// followed; the entry is compared as written.
					re.resolved = filepath.Clean(written)
				}
			}
			m.entries = append(m.entries, re)
		}
	}
	sort.SliceStable(m.entries, func(i, j int) bool {
		return isHomeEntry(m.entries[i].text) && !isHomeEntry(m.entries[j].text)
	})
	return m
}

// isHomeEntry reports whether the configured entry begins with `~/`.
func isHomeEntry(entry string) bool { return strings.HasPrefix(entry, "~/") }

// underOtherHome reports whether p lies under an account's home other than the
// adapter account's own, when the adapter runs as root.
func underOtherHome(p string, h homes) bool {
	if h.euid != 0 {
		return false
	}
	for _, home := range h.allHomes {
		if home == "" || home == h.home || home == string(filepath.Separator) {
			continue
		}
		if pathCovers(home, p, false) {
			return true
		}
	}
	return false
}

// effectiveNeverSend is the policy's list followed by the request's additions,
// which carry an embedded Broker's persistence directory.
func effectiveNeverSend(p Policy, extra []string) []string {
	out := make([]string, 0, len(p.NeverSend)+len(extra))
	out = append(out, p.NeverSend...)
	out = append(out, extra...)
	return out
}

// match returns the entry that covers path, and whether one does.
func (m *entryMatcher) match(path string) (entry string, ok bool) {
	entry, _, ok = m.matchAny(path)
	return entry, ok
}

// matchAny returns the entry that covers any of paths, the candidate it covered,
// and whether one did.
func (m *entryMatcher) matchAny(paths ...string) (entry, matched string, ok bool) {
	for _, path := range paths {
		if path == "" {
			continue
		}
		for _, e := range m.entries {
			if e.matches(path, m.fold) {
				return e.text, path, true
			}
		}
	}
	return "", "", false
}

// matches reports whether e covers candidate, as written or resolved.
func (e resolvedEntry) matches(candidate string, fold bool) bool {
	if e.component != "" {
		for _, part := range pathComponents(candidate) {
			if equalPath(part, e.component, fold) {
				return true
			}
		}
		return false
	}
	if e.written != "" && pathCovers(e.written, candidate, fold) {
		return true
	}
	return e.resolved != "" && pathCovers(e.resolved, candidate, fold)
}

// pathCovers reports whether entry is candidate or one of its ancestors,
// compared by whole components without lexical cleaning.
func pathCovers(entry, candidate string, fold bool) bool {
	sep := string(filepath.Separator)
	entry = foldPath(entry, fold)
	candidate = foldPath(candidate, fold)
	switch entry {
	case candidate:
		return true
	case sep:
		return strings.HasPrefix(candidate, sep)
	case "", ".":
		return false
	}
	entry = strings.TrimSuffix(entry, sep)
	if entry == "" {
		entry = sep
	}
	return strings.HasPrefix(candidate, entry+sep)
}

// pathComponents returns the whole components of p without lexical cleaning.
func pathComponents(p string) []string {
	parts := strings.Split(p, string(filepath.Separator))
	out := parts[:0]
	for _, part := range parts {
		if part != "" {
			out = append(out, part)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// foldPath maps each code point of p to its simple lowercase when fold is true,
// leaving the bytes of an invalid sequence unchanged.
func foldPath(p string, fold bool) string {
	if !fold {
		return p
	}
	var b strings.Builder
	b.Grow(len(p))
	for i := 0; i < len(p); {
		r, size := utf8.DecodeRuneInString(p[i:])
		if r == utf8.RuneError && size == 1 {
			b.WriteByte(p[i])
			i++
			continue
		}
		b.WriteRune(unicode.ToLower(r))
		i += size
	}
	return b.String()
}

// equalPath compares two components, without regard to case when fold is true.
func equalPath(a, b string, fold bool) bool {
	return foldPath(a, fold) == foldPath(b, fold)
}

// hardLinkMatches returns the entry under which a file with device dev and
// inode ino is one of the regular files, the link found there, and whether one
// did. It visits only entries on dev and never crosses into another device. It
// examines at most hardLinkWalkMax regular files and logs once when that bound
// cuts the walk short.
func (m *entryMatcher) hardLinkMatches(dev, ino uint64, log *slog.Logger) (entry, link string, ok bool) {
	seen := 0
	for _, e := range m.entries {
		if e.resolved == "" {
			continue
		}
		root, err := os.Lstat(e.resolved)
		if err != nil {
			continue
		}
		st, ok := root.Sys().(*syscall.Stat_t)
		if !ok || uint64(st.Dev) != dev {
			continue
		}
		matched := ""
		truncated := false
		_ = filepath.WalkDir(e.resolved, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				if d != nil && d.IsDir() {
					return fs.SkipDir
				}
				return nil
			}
			info, ierr := d.Info()
			if ierr != nil {
				return nil
			}
			if info.IsDir() {
				if st, ok := info.Sys().(*syscall.Stat_t); ok && uint64(st.Dev) != dev {
					return fs.SkipDir
				}
				return nil
			}
			if !info.Mode().IsRegular() {
				return nil
			}
			seen++
			if seen > hardLinkWalkMax {
				truncated = true
				return fs.SkipAll
			}
			if st, ok := info.Sys().(*syscall.Stat_t); ok && uint64(st.Dev) == dev && uint64(st.Ino) == ino {
				matched = path
				return fs.SkipAll
			}
			return nil
		})
		if matched != "" {
			return e.text, matched, true
		}
		if truncated {
			if log != nil {
				log.Warn("the never-send hard-link check is incomplete", "files", hardLinkWalkMax)
			}
			return "", "", false
		}
	}
	return "", "", false
}

// ownHome returns the adapter's home: an absolute `HOME`, or else the account
// database's entry for euid.
func ownHome(euid int, getenv func(string) string, passwdData []byte) (string, error) {
	if home := getenv("HOME"); home != "" && filepath.IsAbs(home) {
		return home, nil
	}
	if home := homeFromPasswd(passwdData, euid); home != "" {
		return home, nil
	}
	return "", errors.New("the account database has no home for this account")
}

// homeFromPasswd returns the home directory of uid in /etc/passwd data.
func homeFromPasswd(data []byte, uid int) string {
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Split(line, ":")
		if len(fields) < 6 {
			continue
		}
		id, err := strconv.Atoi(fields[2])
		if err == nil && id == uid {
			return fields[5]
		}
	}
	return ""
}

// currentHomes reads the adapter's homes: its own, and, when it runs as root,
// every account's.
func currentHomes() (homes, error) {
	euid := os.Geteuid()
	var passwd []byte
	if home := os.Getenv("HOME"); home == "" || !filepath.IsAbs(home) {
		data, err := os.ReadFile("/etc/passwd")
		if err != nil {
			return homes{}, err
		}
		passwd = data
	}
	home, err := ownHome(euid, os.Getenv, passwd)
	if err != nil {
		return homes{}, err
	}
	h := homes{euid: euid, home: home}
	if h.euid == 0 {
		h.allHomes, err = accountHomes()
		if err != nil {
			return homes{}, err
		}
	}
	return h, nil
}

// accountHomes returns the home directories of every account: those in
// /etc/passwd and, on macOS, every directory directly under /Users other than
// Shared.
func accountHomes() ([]string, error) {
	data, err := os.ReadFile("/etc/passwd")
	if err != nil {
		return nil, err
	}
	var extra []string
	if runtime.GOOS == "darwin" {
		entries, err := os.ReadDir("/Users")
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if entry.IsDir() && entry.Name() != "Shared" {
				extra = append(extra, filepath.Join("/Users", entry.Name()))
			}
		}
	}
	return accountHomesFrom(data, extra), nil
}

// accountHomesFrom merges the home directories of the passwd entries with
// extra, dropping duplicates.
func accountHomesFrom(passwdData []byte, extra []string) []string {
	seen := make(map[string]bool)
	var out []string
	add := func(home string) {
		if home == "" || seen[home] {
			return
		}
		seen[home] = true
		out = append(out, home)
	}
	for _, line := range strings.Split(string(passwdData), "\n") {
		fields := strings.Split(line, ":")
		if len(fields) < 6 {
			continue
		}
		add(fields[5])
	}
	for _, home := range extra {
		add(home)
	}
	return out
}
