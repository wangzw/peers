//go:build peers_genman

package main

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

// TestGenManWritesTheThreeTrees checks the real trees: the client's pages are
// in section 1 and the two service programs' pages in section 8, the client's
// broker and relay groups get no page, their subcommand pages name peers(1) as
// parent, peers(1) names the service program pages, and both pages of the
// colliding peers-relay-remove pair exist.
func TestGenManWritesTheThreeTrees(t *testing.T) {
	a, _, _, _ := newDispatchApp("0.0.0-cmdtest")
	dir := t.TempDir()
	if err := generateManPages(a, dir); err != nil {
		t.Fatalf("generateManPages: %v", err)
	}

	clientRoot := readPage(t, dir, "peers.1")
	if !strings.Contains(clientRoot, `\fBpeers [flags]\fP`) {
		t.Errorf("peers.1 is not the client root page:\n%s", clientRoot)
	}
	for _, want := range []string{`\fBpeers-broker(8)\fP`, `\fBpeers-relay(8)\fP`} {
		if !strings.Contains(clientRoot, want) {
			t.Errorf("peers.1 does not name %s; the client group has no page:\n%s", want, clientRoot)
		}
	}

	brokerRoot := readPage(t, dir, "peers-broker.8")
	if !strings.Contains(brokerRoot, `\fBpeers-broker [flags]\fP`) {
		t.Errorf("peers-broker.8 is not the program root page; it does not run peers-broker:\n%s", brokerRoot)
	}
	relayRoot := readPage(t, dir, "peers-relay.8")
	if !strings.Contains(relayRoot, `\fBpeers-relay [flags]\fP`) {
		t.Errorf("peers-relay.8 is not the program root page; it does not run peers-relay:\n%s", relayRoot)
	}

	// The client's broker and relay groups get no page, so section 1 holds no
	// peers-broker.1 or peers-relay.1, and their subcommands name peers(1).
	for _, name := range []string{"peers-broker.1", "peers-relay.1"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
			t.Errorf("%s exists; the client group must get no page", name)
		}
	}
	for _, name := range []string{
		"peers-broker-connect.1",
		"peers-broker-disconnect.1",
		"peers-broker-list.1",
		"peers-relay-add.1",
		"peers-relay-change.1",
		"peers-relay-list.1",
		"peers-relay-remove.1",
	} {
		page := readPage(t, dir, name)
		if !strings.Contains(page, `\fBpeers(1)\fP`) {
			t.Errorf("%s does not name peers(1) as its parent:\n%s", name, page)
		}
	}

	if _, err := os.Stat(filepath.Join(dir, "peers-relay-user-add.8")); err != nil {
		t.Errorf("peers-relay-user-add.8: %v", err)
	}

	// The client's peers relay remove and the relay's peers-relay remove share
	// the command path; the section keeps both pages.
	clientRemove := readPage(t, dir, "peers-relay-remove.1")
	if !strings.Contains(clientRemove, `\fBpeers relay remove`) {
		t.Errorf("peers-relay-remove.1 is not the client command page:\n%s", clientRemove)
	}
	relayRemove := readPage(t, dir, "peers-relay-remove.8")
	if !strings.Contains(relayRemove, `\fBpeers-relay remove`) {
		t.Errorf("peers-relay-remove.8 is not the relay program page:\n%s", relayRemove)
	}
}

// TestGenManSkipsAGroupPage checks that a command named in groupPages gets no
// page, its subcommand names the tree root as parent, and a page that refers
// to the group names the page in the section the tree gives.
func TestGenManSkipsAGroupPage(t *testing.T) {
	dir := t.TempDir()
	tree := manTree{
		root:       fixtureRoot("peers", "broker", "list"),
		section:    clientManSection,
		groupPages: map[string]string{"peers broker": serviceManSection},
	}
	if err := writeManPages([]manTree{tree}, dir); err != nil {
		t.Fatalf("writeManPages: %v", err)
	}

	if _, err := os.Stat(filepath.Join(dir, "peers-broker.1")); err == nil {
		t.Error("the group page peers-broker.1 was written")
	}
	list := readPage(t, dir, "peers-broker-list.1")
	if !strings.Contains(list, `\fBpeers(1)\fP`) {
		t.Errorf("peers-broker-list.1 does not name peers(1) as its parent:\n%s", list)
	}
	root := readPage(t, dir, "peers.1")
	if !strings.Contains(root, `\fBpeers-broker(8)\fP`) {
		t.Errorf("peers.1 does not name the group's service program page:\n%s", root)
	}
}

// TestGenManDuplicateNameFailsWithoutWriting checks that two command paths of
// one section that want the same page name fail before the directory is
// touched, and that a name shared across sections is not a duplicate.
func TestGenManDuplicateNameFailsWithoutWriting(t *testing.T) {
	for _, section := range []string{clientManSection, serviceManSection} {
		t.Run("section "+section, func(t *testing.T) {
			dir := t.TempDir()
			err := writeManPages([]manTree{
				{root: fixtureRoot("peers-a", "b-c"), section: section},
				{root: fixtureRoot("peers-a-b", "c"), section: section},
			}, dir)
			if err == nil {
				t.Fatal("writeManPages with a duplicate page name succeeded")
			}
			for _, want := range []string{"peers-a b-c", "peers-a-b c", "peers-a-b-c." + section} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not name %q", err, want)
				}
			}
			assertNoPages(t, dir)
		})
	}

	t.Run("same name in two sections", func(t *testing.T) {
		dir := t.TempDir()
		if err := writeManPages([]manTree{
			{root: fixtureRoot("peers-a", "b-c"), section: clientManSection},
			{root: fixtureRoot("peers-a-b", "c"), section: serviceManSection},
		}, dir); err != nil {
			t.Fatalf("writeManPages refused a name shared across sections: %v", err)
		}
		for _, name := range []string{"peers-a-b-c.1", "peers-a-b-c.8"} {
			if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
				t.Errorf("%s: %v", name, err)
			}
		}
	})
}

// TestGenManSecondRunIsIdentical checks that regenerating the same trees twice
// produces byte-identical pages.
func TestGenManSecondRunIsIdentical(t *testing.T) {
	a, _, _, _ := newDispatchApp("0.0.0-cmdtest")
	first := t.TempDir()
	second := t.TempDir()
	if err := generateManPages(a, first); err != nil {
		t.Fatalf("first generateManPages: %v", err)
	}
	if err := generateManPages(a, second); err != nil {
		t.Fatalf("second generateManPages: %v", err)
	}

	firstFiles := pageNames(t, first)
	secondFiles := pageNames(t, second)
	if len(firstFiles) == 0 {
		t.Fatal("generateManPages wrote no page")
	}
	if strings.Join(firstFiles, ",") != strings.Join(secondFiles, ",") {
		t.Fatalf("page sets differ: first %v, second %v", firstFiles, secondFiles)
	}
	for _, name := range firstFiles {
		if firstBytes, secondBytes := readPage(t, first, name), readPage(t, second, name); firstBytes != secondBytes {
			t.Errorf("%s differs between two runs", name)
		}
	}
}

// fixtureRoot builds a root whose child chain names path, each command
// runnable so the tree has pages.
func fixtureRoot(use string, path ...string) *cobra.Command {
	run := func(*cobra.Command, []string) error { return nil }
	root := &cobra.Command{Use: use, RunE: run}
	parent := root
	for _, name := range path {
		child := &cobra.Command{Use: name, RunE: run}
		parent.AddCommand(child)
		parent = child
	}
	return root
}

func readPage(t *testing.T, dir, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatalf("reading %s: %v", name, err)
	}
	return string(data)
}

func pageNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	var names []string
	for _, entry := range entries {
		if !entry.IsDir() && isManPageFile(entry.Name()) {
			names = append(names, entry.Name())
		}
	}
	sort.Strings(names)
	return names
}

func assertNoPages(t *testing.T, dir string) {
	t.Helper()
	if names := pageNames(t, dir); len(names) != 0 {
		t.Fatalf("a refused generation wrote pages: %v", names)
	}
}
