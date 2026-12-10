// Command render-tmpdir prints the directory the Mermaid renderer must run
// under when TMPDIR leaves no room for the Unix socket the headless browser
// creates, and prints nothing when TMPDIR fits unchanged. The caller passes a
// printed directory to scripts/tempdir-run's -root. The program exits 2 when
// TMPDIR does not fit and no fallback directory does either.
package main

import (
	"fmt"
	"os"
	"strings"
)

// maxSocketPath is the longest Unix socket path in bytes that binds on both
// linux and darwin, as in peerstest.MaxSocketPath.
const maxSocketPath = 103

// socketSuffix is the part the browser appends to its temporary directory for
// the process singleton socket: a directory named org.chromium.Chromium.
// followed by six random characters, then the socket file.
const socketSuffix = "/org.chromium.Chromium.XXXXXX/SingletonSocket"

// createdLen is the longest path tempdir-run adds below its -root: a separator
// and a directory named tmp. followed by up to ten random characters.
const createdLen = len("/tmp.XXXXXXXXXX")

// defaultTmpdir is where os.TempDir falls back when TMPDIR is unset.
const defaultTmpdir = "/tmp"

func main() {
	tmp := os.TempDir()
	root, err := choose(tmp, fallbackRoots())
	if err != nil {
		fmt.Fprintf(os.Stderr, "render-tmpdir: %v\n", err)
		os.Exit(2)
	}
	if root == "" {
		return
	}
	fmt.Fprintf(os.Stderr, "render-tmpdir: TMPDIR %s leaves no room for the browser socket within %d bytes; rendering under %s\n", tmp, maxSocketPath, root)
	fmt.Println(root)
}

// fallbackRoots returns the directories tried when TMPDIR does not fit, in
// order: the system temporary directory the gate passes in
// PEERS_TEST_SYSTEM_TMPDIR, then /tmp.
func fallbackRoots() []string {
	var roots []string
	if dir := os.Getenv("PEERS_TEST_SYSTEM_TMPDIR"); dir != "" {
		roots = append(roots, dir)
	}
	return append(roots, defaultTmpdir)
}

// socketFits reports whether the browser's socket under dir stays within
// maxSocketPath.
func socketFits(dir string) bool {
	return len(trimSeparators(dir))+len(socketSuffix) <= maxSocketPath
}

// rootFits reports whether the directory tempdir-run creates under root, at
// most createdLen bytes below it, still leaves room for the browser's socket.
func rootFits(root string) bool {
	return len(trimSeparators(root))+createdLen+len(socketSuffix) <= maxSocketPath
}

// trimSeparators returns dir without its trailing separators, the form the
// browser uses as the base of its temporary directory.
func trimSeparators(dir string) string {
	return strings.TrimRight(dir, "/")
}

// choose returns "" when tmp leaves room for the browser's socket, and
// otherwise the first root in roots that does. It returns an error naming tmp
// and the roots when none fits.
func choose(tmp string, roots []string) (string, error) {
	if socketFits(tmp) {
		return "", nil
	}
	for _, root := range roots {
		if rootFits(root) {
			return root, nil
		}
	}
	return "", fmt.Errorf("TMPDIR %q does not fit the %d-byte socket path limit, and neither does any fallback directory (%s)", tmp, maxSocketPath, strings.Join(roots, ", "))
}
