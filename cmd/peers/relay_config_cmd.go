package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/relay"
)

// relayConfigFormat is the "format" member of the --json document the relay
// config commands write.
const relayConfigFormat = 1

func (a *app) newRelayConfigCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "config",
		Short: "Read and change the relay configuration",
	}
	cmd.AddCommand(
		a.newRelayConfigListCommand(),
		a.newRelayConfigGetCommand(),
		a.newRelayConfigSetCommand(),
	)
	return cmd
}

func (a *app) newRelayConfigListCommand() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List every configuration item",
		Args:  noPositionalArgs,
		RunE: func(*cobra.Command, []string) error {
			return a.runRelayConfigList(asJSON)
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, jsonFlagHelp)
	return cmd
}

func (a *app) newRelayConfigGetCommand() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:               "get <key>",
		Short:             "Show one configuration item",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: completeRelayConfigKey,
		RunE: func(_ *cobra.Command, args []string) error {
			return a.runRelayConfigGet(args[0], asJSON)
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, jsonFlagHelp)
	return cmd
}

func (a *app) newRelayConfigSetCommand() *cobra.Command {
	return &cobra.Command{
		Use:               "set <key> <value>",
		Short:             "Change one configuration item",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: completeRelayConfigKey,
		RunE: func(cmd *cobra.Command, args []string) error {
			return a.runRelayConfigSet(cmd.Context(), args[0], args[1])
		},
	}
}

// runRelayConfigList prints every key of the level's relay configuration file,
// each as a "<key> = <value>" line and its description indented four spaces, or
// as one JSON document with asJSON.
func (a *app) runRelayConfigList(asJSON bool) error {
	paths, err := a.deps.relayConfigPaths(a.deps.euid())
	if err != nil {
		return err
	}
	entries, err := a.deps.relayConfigList(paths.ConfigFile, paths.DataDir)
	if err != nil {
		return err
	}
	if asJSON {
		return termcmd.WriteJSON(a.stdout, relayConfigDocumentOf(entries))
	}
	return writeRelayConfigEntries(a.stdout, entries)
}

// runRelayConfigGet prints one key of the level's relay configuration file as a
// "<key> = <value>" line and its description indented four spaces, or as one
// JSON document with asJSON.
func (a *app) runRelayConfigGet(key string, asJSON bool) error {
	paths, err := a.deps.relayConfigPaths(a.deps.euid())
	if err != nil {
		return err
	}
	entry, err := a.deps.relayConfigGet(paths.ConfigFile, paths.DataDir, key)
	if err != nil {
		return err
	}
	if asJSON {
		return termcmd.WriteJSON(a.stdout, relayConfigDocumentOf([]relay.ConfigEntry{entry}))
	}
	return writeRelayConfigEntries(a.stdout, []relay.ConfigEntry{entry})
}

// runRelayConfigSet changes one key of the level's relay configuration file and
// prints the change. A key that applies while the relay runs is followed by a
// wait, up to the adoption bound, for the running relay to report adopting the
// written content; a key that applies only at the next start prints a second
// line instead and returns without waiting.
func (a *app) runRelayConfigSet(ctx context.Context, key, value string) error {
	paths, err := a.deps.relayConfigPaths(a.deps.euid())
	if err != nil {
		return err
	}
	change, err := a.deps.relayConfigSet(paths.ConfigFile, paths.DataDir, key, value)
	if err != nil {
		return err
	}
	oldText, newText := relayConfigValueText(change.Old), relayConfigValueText(change.New)
	if _, err := fmt.Fprintf(a.stdout, "Changed %s in the %s-level relay configuration file %s: %s -> %s\n",
		change.Key, relayLevelName(paths.Level), change.Path, oldText, newText); err != nil {
		return err
	}
	if !change.NextStart && oldText != newText {
		statusFile, err := a.deps.relayStatusFile(a.deps.euid())
		if err != nil {
			return err
		}
		if err := a.confirmRelayConfigAdoption(ctx, paths.Level, statusFile, change.Digest); err != nil {
			return err
		}
		return nil
	}
	if !change.NextStart || oldText == newText {
		return nil
	}
	_, err = io.WriteString(a.stdout, "The change applies at the next start of the relay service; restart it with peers-relay restart.\n")
	return err
}

// confirmRelayConfigAdoption waits for the running relay of the level to report
// adopting the written configuration, and prints a line when it has. No relay
// running, or a relay that is not serving, ends the wait at once without a line.
func (a *app) confirmRelayConfigAdoption(ctx context.Context, level relay.Level, statusFile, digest string) error {
	result, err := a.deps.relayWaitAdopted(ctx, relay.AdoptionRequest{
		StatusFile: statusFile,
		Digest:     digest,
		Bound:      relay.AdoptionBound,
		Config:     true,
	})
	if err != nil {
		var notAdopted *relay.NotAdoptedError
		if errors.As(err, &notAdopted) {
			return relayConfigAdoptionError(level, notAdopted.PID, notAdopted.Reason)
		}
		return err
	}
	if result.Adoption != relay.Adopted {
		return nil
	}
	_, err = fmt.Fprintf(a.stdout, "The running %s-level relay (pid %d) has adopted the change.\n",
		relayLevelName(level), result.PID)
	return err
}

// relayConfigAdoptionError renders the failure of a configuration change's
// wait, using the wording the user and key commands use.
func relayConfigAdoptionError(level relay.Level, pid int, reason string) error {
	relayText := fmt.Sprintf("the running %s-level relay", relayLevelName(level))
	if pid > 0 {
		relayText = fmt.Sprintf("the running %s-level relay (pid %d)", relayLevelName(level), pid)
	}
	return fmt.Errorf("cannot confirm that %s adopted the change: %s", relayText, reason)
}

func writeRelayConfigEntries(w io.Writer, entries []relay.ConfigEntry) error {
	sorted := append([]relay.ConfigEntry(nil), entries...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Key < sorted[j].Key })
	for _, entry := range sorted {
		if _, err := fmt.Fprintf(w, "%s = %s\n", entry.Key, relayConfigValueText(entry.Value)); err != nil {
			return err
		}
		if entry.Doc != "" {
			if _, err := fmt.Fprintf(w, "    %s\n", entry.Doc); err != nil {
				return err
			}
		}
	}
	return nil
}

// relayConfigValueText renders a configuration value as peers-broker config
// list does: an empty string is "-", a list is "[a, b]", and an integer, a
// boolean and a duration keep their Go spellings.
func relayConfigValueText(value any) string {
	switch v := value.(type) {
	case nil:
		return "-"
	case string:
		if v == "" {
			return "-"
		}
		return v
	case bool:
		return strconv.FormatBool(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case []string:
		return "[" + strings.Join(v, ", ") + "]"
	default:
		return fmt.Sprint(value)
	}
}

// relayConfigDocument is the document peers-relay config list --json and
// peers-relay config get --json write; Format comes first.
type relayConfigDocument struct {
	Format  int                    `json:"format"`
	Entries []relayConfigEntryJSON `json:"entries"`
}

// relayConfigEntryJSON is one entry of the configuration document.
type relayConfigEntryJSON struct {
	Key   string `json:"key"`
	Type  string `json:"type"`
	Value any    `json:"value"`
}

func relayConfigDocumentOf(entries []relay.ConfigEntry) relayConfigDocument {
	sorted := append([]relay.ConfigEntry(nil), entries...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Key < sorted[j].Key })
	doc := relayConfigDocument{Format: relayConfigFormat, Entries: make([]relayConfigEntryJSON, 0, len(sorted))}
	for _, entry := range sorted {
		doc.Entries = append(doc.Entries, relayConfigEntryJSON{
			Key:   entry.Key,
			Type:  entry.Type,
			Value: relayConfigJSONValue(entry.Value),
		})
	}
	return doc
}

// relayConfigJSONValue leaves an empty string list an empty array rather than
// null.
func relayConfigJSONValue(value any) any {
	if values, ok := value.([]string); ok && values == nil {
		return []string{}
	}
	return value
}

func completeRelayConfigKey(_ *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	if len(args) > 0 {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	names := relay.ConfigKeyNames()
	matches := make([]string, 0, len(names))
	for _, name := range names {
		if strings.HasPrefix(name, toComplete) {
			matches = append(matches, name)
		}
	}
	return matches, cobra.ShellCompDirectiveNoFileComp
}

// completeRelayNames offers the names one command's argument accepts, sorted
// and filtered by the typed word, and offers nothing once the command has its
// argument. A source that fails, such as a missing or unreadable file,
// completes nothing rather than failing.
func completeRelayNames(args []string, toComplete string, names func() ([]string, error)) ([]string, cobra.ShellCompDirective) {
	if len(args) > 0 {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	all, err := names()
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	sort.Strings(all)
	matches := make([]string, 0, len(all))
	for _, name := range all {
		if strings.HasPrefix(name, toComplete) {
			matches = append(matches, name)
		}
	}
	return matches, cobra.ShellCompDirectiveNoFileComp
}
