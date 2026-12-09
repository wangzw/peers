//go:build peers_genman

package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/cobra/doc"

	"github.com/wangzw/peers/internal/progname"
)

func init() {
	addGenManCommand = addGenManCommandImpl
}

// manPageDate is fixed rather than taken from the clock, so regenerating an
// unchanged tree produces byte-identical pages for gen-check to compare.
var manPageDate = time.Date(2026, time.November, 21, 0, 0, 0, 0, time.UTC)

// The client's pages are in man section 1 and the two service programs' pages
// in section 8, so a client command and a service command that share a command
// path, such as the client's peers relay remove and the relay's peers-relay
// remove, own different files.
const (
	clientManSection  = "1"
	serviceManSection = "8"
)

func addGenManCommandImpl(root *cobra.Command, a *app) {
	root.AddCommand(&cobra.Command{
		Use:    "gen-man <dir>",
		Short:  "Generate the man pages for the three command trees",
		Hidden: true,
		Args:   cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			return generateManPages(a, args[0])
		},
	})
}

// manTree is one command tree and the man section its pages belong to.
type manTree struct {
	root    *cobra.Command
	section string
	// groupPages names the command paths of the tree that get no page of their
	// own, with the man section of the service program page their name refers
	// to. A subcommand of such a group names the tree root as its parent.
	groupPages map[string]string
}

// generateManPages writes one page per available command of the three program
// trees: the client's pages in section 1 and the Broker and relay programs'
// pages, roots and subcommands, in section 8. The client's broker and relay
// groups get no page of their own; their subcommands name peers(1) as parent,
// and peers(1) names the service program pages in section 8.
func generateManPages(a *app, dir string) error {
	return writeManPages([]manTree{
		{
			root:    a.newRootCommandFor(progname.Client),
			section: clientManSection,
			groupPages: map[string]string{
				progname.Client + " broker": serviceManSection,
				progname.Client + " relay":  serviceManSection,
			},
		},
		{root: a.newRootCommandFor(progname.Broker), section: serviceManSection},
		{root: a.newRootCommandFor(progname.Relay), section: serviceManSection},
	}, dir)
}

// writeManPages renders every available command of the trees, fails when two
// commands of the same section want the same page name, and only then removes
// the stale man page files in dir and writes the new pages. A duplicate name
// fails before dir is touched, so a bad tree never leaves a half-written
// directory, and no page is ever dropped to resolve a name.
func writeManPages(trees []manTree, dir string) error {
	pages, order, err := collectManPages(trees)
	if err != nil {
		return err
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("creating %s: %w", dir, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("reading %s: %w", dir, err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !isManPageFile(entry.Name()) {
			continue
		}
		if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
			return fmt.Errorf("removing stale page %s: %w", entry.Name(), err)
		}
	}
	for _, name := range order {
		if err := os.WriteFile(filepath.Join(dir, name), pages[name], 0o644); err != nil {
			return fmt.Errorf("writing %s: %w", name, err)
		}
	}
	return nil
}

// isManPageFile reports whether name is a man page file of a section the
// generator writes.
func isManPageFile(name string) bool {
	switch filepath.Ext(name) {
	case "." + clientManSection, "." + serviceManSection:
		return true
	}
	return false
}

// collectManPages renders every page in memory, keyed by file name, whose
// section makes a client page and a service page of the same command path
// distinct. Two commands of one section that want the same file name fail,
// naming both command paths.
func collectManPages(trees []manTree) (map[string][]byte, []string, error) {
	owners := make(map[string]string)
	pages := make(map[string][]byte)
	var order []string
	for _, tree := range trees {
		header := &doc.GenManHeader{
			Title:   "PEERS",
			Section: tree.section,
			Date:    &manPageDate,
		}
		if err := walkManPages(tree, tree.root, header, owners, pages, &order); err != nil {
			return nil, nil, err
		}
	}
	return pages, order, nil
}

// walkManPages descends the tree, skipping hidden and additional-help-topic
// commands like cobra's own man generator. A group command named in
// tree.groupPages gets no page, but its subcommands still do.
func walkManPages(tree manTree, cmd *cobra.Command, header *doc.GenManHeader, owners map[string]string, pages map[string][]byte, order *[]string) error {
	if _, noPage := tree.groupPages[cmd.CommandPath()]; !noPage {
		if !cmd.IsAvailableCommand() || cmd.IsAdditionalHelpTopicCommand() {
			return nil
		}
		name := strings.ReplaceAll(cmd.CommandPath(), " ", "-") + "." + header.Section
		data, err := renderManPage(cmd, header)
		if err != nil {
			return err
		}
		if previous, ok := owners[name]; ok {
			return fmt.Errorf("duplicate man page %s for %q and %q", name, previous, cmd.CommandPath())
		}
		owners[name] = cmd.CommandPath()
		pages[name] = rewriteSeeAlso(data, tree, cmd, header)
		*order = append(*order, name)
	}
	for _, child := range cmd.Commands() {
		if err := walkManPages(tree, child, header, owners, pages, order); err != nil {
			return err
		}
	}
	return nil
}

// renderManPage renders one command's page. Every command of the tree has its
// own page, so the SEE ALSO parent reference names a page that exists.
func renderManPage(cmd *cobra.Command, header *doc.GenManHeader) ([]byte, error) {
	var buf bytes.Buffer
	headerCopy := *header
	if err := doc.GenMan(cmd, &headerCopy, &buf); err != nil {
		return nil, fmt.Errorf("rendering %s: %w", cmd.CommandPath(), err)
	}
	return buf.Bytes(), nil
}

// rewriteSeeAlso corrects the references cobra rendered for a page. A
// subcommand of a page-less group names the tree root as its parent, and a
// page that refers to a page-less group names the service program page of the
// same name in the section the tree gives.
func rewriteSeeAlso(data []byte, tree manTree, cmd *cobra.Command, header *doc.GenManHeader) []byte {
	if parent := cmd.Parent(); parent != nil {
		if _, noPage := tree.groupPages[parent.CommandPath()]; noPage {
			old := manReference(parent.CommandPath(), header.Section)
			new := manReference(cmd.Root().CommandPath(), header.Section)
			return bytes.Replace(data, []byte(old), []byte(new), 1)
		}
	}
	for path, section := range tree.groupPages {
		old := manReference(path, header.Section)
		data = bytes.Replace(data, []byte(old), []byte(manReference(path, section)), 1)
	}
	return data
}

// manReference is the reference cobra renders in a page's SEE ALSO for a
// command path: the path with spaces replaced by dashes, the section and the
// man macros around them.
func manReference(path, section string) string {
	return `\fB` + strings.ReplaceAll(path, " ", "-") + "(" + section + `)\fP`
}
