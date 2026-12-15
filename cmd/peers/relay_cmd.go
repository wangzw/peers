package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/netip"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/relay/relayusers"
)

func (a *app) newRelayUserCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "user",
		Short: "Manage the relay users",
	}
	cmd.AddCommand(
		a.newRelayUserAddCommand(),
		a.newRelayUserListCommand(),
		a.newRelayUserDisableCommand(true),
		a.newRelayUserDisableCommand(false),
		a.newRelayUserRemoveCommand(),
	)
	return cmd
}

func (a *app) newRelayUserAddCommand() *cobra.Command {
	var note, keyNote, keyFile string
	var issueKey bool
	cmd := &cobra.Command{
		Use:   "add <user>",
		Short: "Add a relay user",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := refuseRelayKeyAsUser(args[0]); err != nil {
				return err
			}
			if !issueKey && cmd.Flags().Changed("key-note") {
				return usageErrorf("--key-note applies only with --issue-key")
			}
			if !issueKey && cmd.Flags().Changed("key-file") {
				return usageErrorf("--key-file applies only with --issue-key")
			}
			euid := a.deps.euid()
			lvl, path, err := a.deps.relayUsersFile(euid)
			if err != nil {
				return err
			}
			var request *relayusers.IssueRequest
			if issueKey {
				request = &relayusers.IssueRequest{Note: keyNote, KeyFile: keyFile}
			}
			issued, err := a.deps.relayAddUser(path, args[0], note, request)
			if err != nil {
				if issued != nil {
					// The user and its key are in the file, because only the
					// directory sync after the rename failed; report both before
					// the failure.
					if _, werr := fmt.Fprintf(a.stdout, "Created relay user %s in the %s-level relay's users file %s.\n",
						args[0], relayLevelName(lvl), path); werr != nil {
						return werr
					}
					if werr := a.writeRelayIssued(euid, lvl, path, args[0], *issued); werr != nil {
						return werr
					}
				}
				return relayChangeError(lvl, path, err)
			}
			if _, err := fmt.Fprintf(a.stdout, "Created relay user %s in the %s-level relay's users file %s.\n",
				args[0], relayLevelName(lvl), path); err != nil {
				return err
			}
			if issued == nil {
				return nil
			}
			if err := a.writeRelayIssued(euid, lvl, path, args[0], *issued); err != nil {
				return err
			}
			result, err := a.relayWaitAdopted(cmd.Context(), euid, path, relay.ChangeUserAddedWithKey, issued.Digest,
				relayFileHasKeyAndUser(args[0], issued.Hash))
			if err != nil {
				var notAdopted *relay.NotAdoptedError
				if errors.As(err, &notAdopted) {
					return relayAdoptionError(lvl, notAdopted.PID, issued.ID, notAdopted.Reason)
				}
				return err
			}
			line, err := relayAdoptionLine(lvl, args[0], issued.UserDisabled, result)
			if err != nil {
				return err
			}
			_, err = io.WriteString(a.stdout, line)
			return err
		},
	}
	cmd.Flags().StringVar(&note, "note", "", "note to record with the user")
	cmd.Flags().BoolVar(&issueKey, "issue-key", false, "issue the new user a relay API key")
	cmd.Flags().StringVar(&keyNote, "key-note", "", "note to record with the issued key")
	cmd.Flags().StringVar(&keyFile, "key-file", "", "write the issued key to a new file instead of showing it")
	return cmd
}

func (a *app) newRelayUserListCommand() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List relay users",
		Args:  noPositionalArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			euid := a.deps.euid()
			lvl, path, err := a.deps.relayUsersFile(euid)
			if err != nil {
				return err
			}
			users, _, err := a.deps.relayList(path)
			if err != nil {
				return relayReadError(lvl, path, err)
			}
			paths, err := a.deps.relayPaths(euid)
			if err != nil {
				return err
			}
			listing := a.deps.relayUsage(paths)
			sort.SliceStable(users, func(i, j int) bool { return users[i].Name < users[j].Name })
			if asJSON {
				return termcmd.WriteJSON(a.stdout, newRelayUserListDocument(lvl, path, listing, users))
			}
			if _, err := fmt.Fprintln(a.stdout, relayUserListFirstLine(lvl, path, listing)); err != nil {
				return err
			}
			if len(users) == 0 {
				_, err := fmt.Fprintln(a.stdout, "Relay users: none")
				return err
			}
			rows := make([][]string, 0, len(users))
			for _, user := range users {
				state := "enabled"
				if user.Disabled {
					state = "disabled"
				}
				registrations, connections, sent, quota := relayUsageCells(listing, user.Name)
				rows = append(rows, []string{
					user.Name, state, strconv.Itoa(user.Keys),
					registrations, connections, sent, quota, relayCell(user.Note),
				})
			}
			return writeRelayTable(a.stdout,
				[]string{"NAME", "STATE", "KEYS", "REGISTRATIONS", "CONNECTIONS", "SENT", "QUOTA", "NOTE"}, rows)
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "print the result as one JSON document")
	return cmd
}

// relayUserListDocument is the one JSON document `peers-relay user list --json`
// writes. Counters a usage source does not give are left out rather than
// written as 0; a pointer stays non-nil for a real 0.
type relayUserListDocument struct {
	Format    int                `json:"format"`
	Level     string             `json:"level"`
	UsersFile string             `json:"users_file"`
	Usage     relayUsageDocument `json:"usage"`
	Users     []relayUserEntry   `json:"users"`
}

type relayUsageDocument struct {
	Source  string `json:"source"`
	SavedAt string `json:"saved_at,omitempty"`
	Reason  string `json:"reason,omitempty"`
}

type relayUserEntry struct {
	Name               string  `json:"name"`
	State              string  `json:"state"`
	Keys               int     `json:"keys"`
	Note               string  `json:"note"`
	Registrations      *int    `json:"registrations,omitempty"`
	RelayedConnections *int    `json:"relayed_connections,omitempty"`
	BytesSent          *int64  `json:"bytes_sent,omitempty"`
	Quota              *int64  `json:"quota,omitempty"`
	QuotaUsed          *int64  `json:"quota_used,omitempty"`
	QuotaResetsAt      *string `json:"quota_resets_at,omitempty"`
}

func newRelayUserListDocument(lvl relay.Level, path string, listing relay.UsageListing, users []relayUserRow) relayUserListDocument {
	doc := relayUserListDocument{
		Format:    1,
		Level:     relayLevelName(lvl),
		UsersFile: path,
		Usage:     relayUsageDocumentOf(listing),
		Users:     make([]relayUserEntry, 0, len(users)),
	}
	for _, user := range users {
		state := "enabled"
		if user.Disabled {
			state = "disabled"
		}
		entry := relayUserEntry{Name: user.Name, State: state, Keys: user.Keys, Note: user.Note}
		entry.Registrations, entry.RelayedConnections, entry.BytesSent = relayUsageCounts(listing, user.Name)
		if listing.Running && listing.Unavailable == "" {
			if u, ok := listing.Users[user.Name]; ok && u.Quota > 0 {
				quota, used := u.Quota, u.QuotaUsed
				entry.Quota = &quota
				entry.QuotaUsed = &used
				if !u.QuotaResetsAt.IsZero() {
					resets := u.QuotaResetsAt.UTC().Format(time.RFC3339)
					entry.QuotaResetsAt = &resets
				}
			}
		}
		doc.Users = append(doc.Users, entry)
	}
	return doc
}

// relayUsageDocumentOf maps a usage listing to the document's usage member,
// following the order relayUserListFirstLine uses.
func relayUsageDocumentOf(listing relay.UsageListing) relayUsageDocument {
	switch {
	case listing.Unavailable != "":
		return relayUsageDocument{Source: "unavailable", Reason: listing.Unavailable}
	case listing.Running:
		return relayUsageDocument{Source: "running"}
	case listing.NoneSaved:
		return relayUsageDocument{Source: "none_saved"}
	default:
		return relayUsageDocument{Source: "saved", SavedAt: listing.SavedAt.UTC().Format(time.RFC3339)}
	}
}

// relayUsageCounts returns the registrations, relayed connections and bytes
// sent a user shows, following relayUsageCells. A count the source does not
// give is nil and so left out; a real 0 is a non-nil pointer to 0.
func relayUsageCounts(listing relay.UsageListing, user string) (registrations, connections *int, sent *int64) {
	if listing.Unavailable != "" {
		return nil, nil, nil
	}
	u, ok := listing.Users[user]
	if listing.Running {
		if !ok {
			return nil, nil, nil
		}
		registrations, connections = &u.Registrations, &u.RelayedConnections
		return registrations, connections, &u.BytesSent
	}
	bytes := int64(0)
	if ok {
		bytes = u.BytesSent
	}
	return nil, nil, &bytes
}

// relayUserListFirstLine renders peers-relay user list's first line, which
// names where the usage columns came from.
func relayUserListFirstLine(lvl relay.Level, path string, listing relay.UsageListing) string {
	line := fmt.Sprintf("Relay users in the %s-level relay's users file %s", relayLevelName(lvl), path)
	switch {
	case listing.Unavailable != "":
		return line + " (usage not shown: " + listing.Unavailable + "):"
	case listing.Running:
		return line + ":"
	case listing.NoneSaved:
		return line + " (the relay is not running; no usage saved yet):"
	default:
		return line + " (the relay is not running; usage as saved at " + listing.SavedAt.UTC().Format(time.RFC3339) + "):"
	}
}

// relayUsageCells returns a relay user's REGISTRATIONS, CONNECTIONS, SENT and
// QUOTA cells. While the relay runs they come from its status record; while it
// does not, only the saved byte count is known. QUOTA shows the used and limit
// bytes only while the relay runs and the user has a quota, and "-" otherwise.
// A user without a usage entry shows "-" for every held count and "0 B" for
// SENT while the relay is not running.
func relayUsageCells(listing relay.UsageListing, user string) (registrations, connections, sent, quota string) {
	if listing.Unavailable != "" {
		return "-", "-", "-", "-"
	}
	u, ok := listing.Users[user]
	if listing.Running {
		if !ok {
			return "-", "-", "-", "-"
		}
		quota = "-"
		if u.Quota > 0 {
			quota = relay.FormatBytes(u.QuotaUsed) + " / " + relay.FormatBytes(u.Quota)
		}
		return strconv.Itoa(u.Registrations), strconv.Itoa(u.RelayedConnections), relay.FormatBytes(u.BytesSent), quota
	}
	if !ok {
		return "-", "-", "0 B", "-"
	}
	return "-", "-", relay.FormatBytes(u.BytesSent), "-"
}

// newRelayUserDisableCommand builds `user disable` when disable is true and
// `user enable` otherwise; the two differ only in the value and the wording.
func (a *app) newRelayUserDisableCommand(disable bool) *cobra.Command {
	verb, state, action := "disable", "disabled", "Disabled"
	short := "Disable a relay user"
	kind, holds := relay.ChangeUserDisabled, relayFileUserDisabled
	if !disable {
		verb, state, action = "enable", "enabled", "Enabled"
		short = "Enable a relay user"
		kind, holds = relay.ChangeUserEnabled, relayFileUserEnabled
	}
	return &cobra.Command{
		Use:               verb + " <user>",
		Short:             short,
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeRelayUser,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := refuseRelayKeyAsUser(args[0]); err != nil {
				return err
			}
			euid := a.deps.euid()
			lvl, path, err := a.deps.relayUsersFile(euid)
			if err != nil {
				return err
			}
			changed, digest, err := a.deps.relaySetDisabled(path, args[0], disable)
			if err != nil {
				return relayChangeError(lvl, path, err)
			}
			if !changed {
				_, err := fmt.Fprintf(a.stdout, "Relay user %s is already %s; the %s-level relay's users file %s was not changed.\n",
					args[0], state, relayLevelName(lvl), path)
				return err
			}
			if _, err := fmt.Fprintf(a.stdout, "%s relay user %s in the %s-level relay's users file %s.\n",
				action, args[0], relayLevelName(lvl), path); err != nil {
				return err
			}
			result, err := a.relayWaitAdopted(cmd.Context(), euid, path, kind, digest, holds(args[0]))
			if err != nil {
				var notAdopted *relay.NotAdoptedError
				if errors.As(err, &notAdopted) {
					return relayChangeAdoptionError(kind, lvl, args[0], "", notAdopted.PID, notAdopted.Reason)
				}
				return err
			}
			_, err = io.WriteString(a.stdout, relayChangeAdoptionLine(kind, lvl, args[0], result))
			return err
		},
	}
}

func (a *app) newRelayUserRemoveCommand() *cobra.Command {
	return &cobra.Command{
		Use:               "remove <user>",
		Short:             "Remove a relay user and its relay API keys",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeRelayUser,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := refuseRelayKeyAsUser(args[0]); err != nil {
				return err
			}
			euid := a.deps.euid()
			lvl, path, err := a.deps.relayUsersFile(euid)
			if err != nil {
				return err
			}
			keys, digest, err := a.deps.relayRemoveUser(path, args[0])
			if err != nil {
				return relayChangeError(lvl, path, err)
			}
			var line string
			switch keys {
			case 0:
				line = fmt.Sprintf("Removed relay user %s from the %s-level relay's users file %s.\n",
					args[0], relayLevelName(lvl), path)
			case 1:
				line = fmt.Sprintf("Removed relay user %s and its relay API key from the %s-level relay's users file %s.\n",
					args[0], relayLevelName(lvl), path)
			default:
				line = fmt.Sprintf("Removed relay user %s and its %d relay API keys from the %s-level relay's users file %s.\n",
					args[0], keys, relayLevelName(lvl), path)
			}
			if _, err := io.WriteString(a.stdout, line); err != nil {
				return err
			}
			result, err := a.relayWaitAdopted(cmd.Context(), euid, path, relay.ChangeUserRemoved, digest,
				relayFileUserAbsent(args[0]))
			if err != nil {
				var notAdopted *relay.NotAdoptedError
				if errors.As(err, &notAdopted) {
					return relayChangeAdoptionError(relay.ChangeUserRemoved, lvl, args[0], "", notAdopted.PID, notAdopted.Reason)
				}
				return err
			}
			_, err = io.WriteString(a.stdout, relayChangeAdoptionLine(relay.ChangeUserRemoved, lvl, args[0], result))
			return err
		},
	}
}

func (a *app) newRelayKeyCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "key",
		Short: "Manage the relay API keys",
	}
	cmd.AddCommand(
		a.newRelayKeyIssueCommand(),
		a.newRelayKeyListCommand(),
		a.newRelayKeyRevokeCommand(),
	)
	return cmd
}

func (a *app) newRelayKeyIssueCommand() *cobra.Command {
	var note, keyFile string
	cmd := &cobra.Command{
		Use:               "issue <user>",
		Short:             "Issue a relay API key to a relay user",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeRelayUser,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := refuseRelayKeyAsUser(args[0]); err != nil {
				return err
			}
			euid := a.deps.euid()
			lvl, path, err := a.deps.relayUsersFile(euid)
			if err != nil {
				return err
			}
			issued, err := a.deps.relayIssueKey(path, args[0], note, keyFile)
			if err != nil {
				if issued.ID != "" {
					// The file holds the new key's hash, because only the
					// directory sync after the rename failed; print the key as
					// usual before the failure.
					if werr := a.writeRelayIssued(euid, lvl, path, args[0], issued); werr != nil {
						return werr
					}
				}
				return relayChangeError(lvl, path, err)
			}
			// Print the key before the wait, so no wait outcome can lose it.
			if err := a.writeRelayIssued(euid, lvl, path, args[0], issued); err != nil {
				return err
			}
			result, err := a.relayWaitAdopted(cmd.Context(), euid, path, relay.ChangeKeyIssued, issued.Digest,
				relayFileHasValidKey(issued.Hash))
			if err != nil {
				var notAdopted *relay.NotAdoptedError
				if errors.As(err, &notAdopted) {
					return relayAdoptionError(lvl, notAdopted.PID, issued.ID, notAdopted.Reason)
				}
				return err
			}
			line, err := relayAdoptionLine(lvl, args[0], issued.UserDisabled, result)
			if err != nil {
				return err
			}
			_, err = io.WriteString(a.stdout, line)
			return err
		},
	}
	cmd.Flags().StringVar(&note, "note", "", "note to record with the key")
	cmd.Flags().StringVar(&keyFile, "key-file", "", "write the key to a new file instead of showing it")
	return cmd
}

// relayAdoptionLine renders the last output line of a confirmed outcome.
func relayAdoptionLine(lvl relay.Level, user string, disabled bool, result relay.AdoptionResult) (string, error) {
	switch result.Adoption {
	case relay.Adopted:
		if disabled {
			return fmt.Sprintf("The running %s-level relay (pid %d) has adopted the key; it takes effect when relay user %s is enabled.\n",
				relayLevelName(lvl), result.PID, user), nil
		}
		return fmt.Sprintf("The running %s-level relay (pid %d) has adopted the key; it is in effect now.\n",
			relayLevelName(lvl), result.PID), nil
	case relay.NotRunning:
		if disabled {
			return fmt.Sprintf("No %s-level relay is running; the key takes effect when the relay starts and relay user %s is enabled.\n",
				relayLevelName(lvl), user), nil
		}
		return fmt.Sprintf("No %s-level relay is running; the key takes effect when the relay starts.\n",
			relayLevelName(lvl)), nil
	}
	return "", fmt.Errorf("cannot confirm the relay's adoption: unexpected result %d", result.Adoption)
}

// writeRelayIssued prints the lines of an issued key — the key itself, or the
// file it was written to — and then the hint that tells how a Broker connects
// to this relay with it.
func (a *app) writeRelayIssued(euid int, lvl relay.Level, path, user string, issued relayusers.Issued) error {
	first := fmt.Sprintf("Issued relay API key %s to relay user %s in the %s-level relay's users file %s.\n",
		issued.ID, user, relayLevelName(lvl), path)
	if issued.KeyFile != "" {
		if _, err := fmt.Fprintf(a.stdout, "%sWrote relay API key %s to %s.\n", first, issued.ID, issued.KeyFile); err != nil {
			return err
		}
	} else if _, err := fmt.Fprintf(a.stdout, "%s%s\n", first, issued.Key); err != nil {
		return err
	}
	// The configuration file is read after the key or the Wrote line, so
	// nothing about it can lose or delay the key, and its outcome never
	// changes the exit status.
	configFile, settings, err := a.deps.relayConnectSettings(euid)
	_, werr := io.WriteString(a.stdout, relayConnectHint(configFile, settings, err, issued.KeyFile))
	return werr
}

// relayConnectHint renders the lines that tell how a Broker connects to this
// relay with an issued key, printed after the key or the Wrote line. keyFile is
// the file the command wrote the key to, empty when the key was shown. An error
// from the reader becomes the one-line form that says the settings cannot be
// read; an empty configFile means the file's path could not be resolved.
func relayConnectHint(configFile string, settings relay.ConnectSettings, readErr error, keyFile string) string {
	prefix := ""
	if keyFile == "" {
		prefix = "This key is not shown again. "
	}
	where := configFile
	if where == "" {
		where = "the relay configuration file"
	}
	switch {
	case readErr != nil:
		return prefix + fmt.Sprintf("Cannot read %s: %s; run peers relay add on the Broker's host with the relay.address and relay.tls of that file.\n", where, readErr)
	case settings.Address == "":
		return prefix + fmt.Sprintf("This relay has no relay.address yet and serves nothing; set relay.address in %s and restart it, then run peers relay add on the Broker's host.\n", where)
	}
	keyArg := "-"
	if keyFile != "" {
		keyArg = relayShellQuote(keyFile)
	}
	line := "  peers relay add " + relayHintName(settings.Address) +
		" --address " + relayShellQuote(settings.Address) + " --key-file " + keyArg
	if settings.SelfSigned {
		line += " --trust-self-signed"
	}
	var b strings.Builder
	b.WriteString(prefix)
	b.WriteString("To connect a Broker that speaks relay protocol version 2, run on its host:\n")
	b.WriteString(line + "\n")
	if keyFile == "" {
		b.WriteString("and paste the key when it asks.\n")
	} else {
		b.WriteString("after copying " + keyFile + " to that host with mode 0600.\n")
	}
	if settings.SelfSigned {
		b.WriteString("The relay's certificate is self-signed; --trust-self-signed accepts it.\n")
	}
	return b.String()
}

// relayHintName returns the relay entry name the hint's command line uses: the
// first label of the address's host, or relay for an IP address or a label that
// is not a valid relay entry name.
func relayHintName(address string) string {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return "relay"
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return "relay"
	}
	label, _, _ := strings.Cut(host, ".")
	if !config.ValidRelayName(label) {
		return "relay"
	}
	return label
}

// relayShellQuote writes a command-line argument as is when it is made only of
// characters a shell word accepts, and in single quotes otherwise.
func relayShellQuote(s string) string {
	if s != "" {
		safe := true
		for i := 0; i < len(s); i++ {
			c := s[i]
			switch {
			case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
			case c == '_', c == '@', c == '%', c == '+', c == '=', c == ':', c == ',', c == '.', c == '/', c == '-':
			default:
				safe = false
			}
		}
		if safe {
			return s
		}
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// relayWaitAdopted builds the adoption request for a change and waits for the
// running relay of the level.
func (a *app) relayWaitAdopted(ctx context.Context, euid int, usersFile string, kind relay.ChangeKind, digest string, holds func(relayusers.File) bool) (relay.AdoptionResult, error) {
	statusFile, err := a.deps.relayStatusFile(euid)
	if err != nil {
		return relay.AdoptionResult{}, err
	}
	return a.deps.relayWaitAdopted(ctx, relay.AdoptionRequest{
		StatusFile: statusFile,
		UsersFile:  usersFile,
		Kind:       kind,
		Digest:     digest,
		Holds:      holds,
		Bound:      relay.AdoptionBound,
	})
}

// relayFileHasValidKey reports whether the file holds the key hash and the key
// is not revoked.
func relayFileHasValidKey(hash string) func(relayusers.File) bool {
	return func(f relayusers.File) bool {
		for _, u := range f.Users {
			for _, k := range u.Keys {
				if k.Hash == hash && k.Revoked.IsZero() {
					return true
				}
			}
		}
		return false
	}
}

// relayFileHasKeyAndUser reports whether the file holds the user and the key
// hash.
func relayFileHasKeyAndUser(user, hash string) func(relayusers.File) bool {
	return func(f relayusers.File) bool {
		for _, u := range f.Users {
			if u.Name != user {
				continue
			}
			for _, k := range u.Keys {
				if k.Hash == hash {
					return true
				}
			}
			return false
		}
		return false
	}
}

// relayFileKeyRevokedOrAbsent reports whether the key id is marked revoked or
// is absent.
func relayFileKeyRevokedOrAbsent(id string) func(relayusers.File) bool {
	return func(f relayusers.File) bool {
		for _, u := range f.Users {
			for _, k := range u.Keys {
				if k.ID == id {
					return !k.Revoked.IsZero()
				}
			}
		}
		return true
	}
}

// relayFileUserDisabled reports whether the user is present and disabled.
func relayFileUserDisabled(name string) func(relayusers.File) bool {
	return func(f relayusers.File) bool {
		for _, u := range f.Users {
			if u.Name == name {
				return u.Disabled
			}
		}
		return false
	}
}

// relayFileUserEnabled reports whether the user is present and enabled.
func relayFileUserEnabled(name string) func(relayusers.File) bool {
	return func(f relayusers.File) bool {
		for _, u := range f.Users {
			if u.Name == name {
				return !u.Disabled
			}
		}
		return false
	}
}

// relayFileUserAbsent reports whether the user is absent.
func relayFileUserAbsent(name string) func(relayusers.File) bool {
	return func(f relayusers.File) bool {
		for _, u := range f.Users {
			if u.Name == name {
				return false
			}
		}
		return true
	}
}

// relayChangeAdoptionLine renders the adoption line of a change that is not a
// key issue.
func relayChangeAdoptionLine(kind relay.ChangeKind, lvl relay.Level, user string, result relay.AdoptionResult) string {
	switch result.Adoption {
	case relay.Adopted:
		relayText := fmt.Sprintf("The running %s-level relay (pid %d)", relayLevelName(lvl), result.PID)
		switch kind {
		case relay.ChangeKeyRevoked:
			return relayText + " has adopted the revocation; the key is refused now.\n"
		case relay.ChangeUserEnabled:
			return relayText + " has adopted the change; the active keys of relay user " + user + " are accepted now.\n"
		default:
			return relayText + " has adopted the change; the keys of relay user " + user + " are refused now.\n"
		}
	case relay.NotRunning:
		return fmt.Sprintf("No %s-level relay is running; the change takes effect when the relay starts.\n", relayLevelName(lvl))
	}
	return ""
}

// relayChangeAdoptionError renders the failure of a change's wait.
func relayChangeAdoptionError(kind relay.ChangeKind, lvl relay.Level, user, id string, pid int, reason string) error {
	relayText := fmt.Sprintf("the running %s-level relay", relayLevelName(lvl))
	if pid > 0 {
		relayText = fmt.Sprintf("the running %s-level relay (pid %d)", relayLevelName(lvl), pid)
	}
	switch kind {
	case relay.ChangeKeyRevoked:
		return fmt.Errorf("cannot confirm that %s adopted the revocation of relay API key %s: %s; "+
			"Brokers using the key may keep working until the relay adopts the file", relayText, id, reason)
	case relay.ChangeUserDisabled:
		return fmt.Errorf("cannot confirm that %s adopted the disabling of relay user %s: %s; "+
			"Brokers using the user's keys may keep working until the relay adopts the file", relayText, user, reason)
	case relay.ChangeUserEnabled:
		return fmt.Errorf("cannot confirm that %s adopted the enabling of relay user %s: %s; "+
			"the user's keys stay refused until the relay adopts the file", relayText, user, reason)
	case relay.ChangeUserRemoved:
		return fmt.Errorf("cannot confirm that %s adopted the removal of relay user %s: %s; "+
			"Brokers using the user's keys may keep working until the relay adopts the file", relayText, user, reason)
	}
	return fmt.Errorf("cannot confirm that %s adopted the change: %s", relayText, reason)
}

// relayAdoptionError renders the failure of a wait that was not confirmed.
func relayAdoptionError(lvl relay.Level, pid int, id, reason string) error {
	relayText := fmt.Sprintf("the running %s-level relay", relayLevelName(lvl))
	if pid > 0 {
		relayText = fmt.Sprintf("the running %s-level relay (pid %d)", relayLevelName(lvl), pid)
	}
	return fmt.Errorf("cannot confirm that %s adopted relay API key %s: %s; "+
		"a Broker that presents the key before the relay adopts it stops using the relay until its configuration changes or it restarts",
		relayText, id, reason)
}

func (a *app) newRelayKeyListCommand() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:               "list [<user>]",
		Short:             "List relay API keys",
		Args:              cobra.MaximumNArgs(1),
		ValidArgsFunction: a.completeRelayUser,
		RunE: func(_ *cobra.Command, args []string) error {
			if len(args) == 1 {
				if err := refuseRelayKeyAsUser(args[0]); err != nil {
					return err
				}
			}
			lvl, path, err := a.deps.relayUsersFile(a.deps.euid())
			if err != nil {
				return err
			}
			users, keys, err := a.deps.relayList(path)
			if err != nil {
				return relayReadError(lvl, path, err)
			}
			var filtered []relayKeyRow
			user := ""
			if len(args) == 1 {
				user = args[0]
				known := false
				for _, row := range users {
					if row.Name == user {
						known = true
						break
					}
				}
				if !known {
					return fmt.Errorf("no relay user %s in %s", user, path)
				}
				for _, key := range keys {
					if key.User == user {
						filtered = append(filtered, key)
					}
				}
			} else {
				filtered = keys
			}
			sort.SliceStable(filtered, func(i, j int) bool {
				left, right := filtered[i], filtered[j]
				if left.User != right.User {
					return left.User < right.User
				}
				if !left.Created.Equal(right.Created) {
					return left.Created.Before(right.Created)
				}
				return left.ID < right.ID
			})
			if asJSON {
				return termcmd.WriteJSON(a.stdout, newRelayKeyListDocument(lvl, path, user, filtered))
			}
			if user != "" {
				if _, err := fmt.Fprintf(a.stdout, "Relay API keys of relay user %s in the %s-level relay's users file %s:\n",
					user, relayLevelName(lvl), path); err != nil {
					return err
				}
			} else {
				if _, err := fmt.Fprintf(a.stdout, "Relay API keys in the %s-level relay's users file %s:\n",
					relayLevelName(lvl), path); err != nil {
					return err
				}
			}
			if len(filtered) == 0 {
				_, err := fmt.Fprintln(a.stdout, "Relay API keys: none")
				return err
			}
			rows := make([][]string, 0, len(filtered))
			for _, key := range filtered {
				rows = append(rows, []string{key.ID, key.User, relayKeyState(key.Revoked), relayCell(key.Note), relayTime(key.Created)})
			}
			return writeRelayTable(a.stdout, []string{"ID", "USER", "STATE", "NOTE", "CREATED"}, rows)
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "print the result as one JSON document")
	return cmd
}

// relayKeyListDocument is the one JSON document `peers-relay key list --json`
// writes. It carries key ids and states only: relayKeyRow holds neither a key
// nor a hash, and the document is built only from it.
type relayKeyListDocument struct {
	Format    int             `json:"format"`
	Level     string          `json:"level"`
	UsersFile string          `json:"users_file"`
	User      string          `json:"user,omitempty"`
	Keys      []relayKeyEntry `json:"keys"`
}

type relayKeyEntry struct {
	ID        string `json:"id"`
	User      string `json:"user"`
	State     string `json:"state"`
	RevokedAt string `json:"revoked_at,omitempty"`
	Note      string `json:"note"`
	CreatedAt string `json:"created_at,omitempty"`
}

func newRelayKeyListDocument(lvl relay.Level, path, user string, keys []relayKeyRow) relayKeyListDocument {
	doc := relayKeyListDocument{
		Format:    1,
		Level:     relayLevelName(lvl),
		UsersFile: path,
		User:      user,
		Keys:      make([]relayKeyEntry, 0, len(keys)),
	}
	for _, key := range keys {
		entry := relayKeyEntry{ID: key.ID, User: key.User, State: "active", Note: key.Note}
		if !key.Revoked.IsZero() {
			entry.State = "revoked"
			entry.RevokedAt = key.Revoked.UTC().Format(time.RFC3339)
		}
		if !key.Created.IsZero() {
			entry.CreatedAt = key.Created.UTC().Format(time.RFC3339)
		}
		doc.Keys = append(doc.Keys, entry)
	}
	return doc
}

func (a *app) newRelayKeyRevokeCommand() *cobra.Command {
	return &cobra.Command{
		Use:               "revoke <key id>",
		Short:             "Revoke a relay API key",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeRelayActiveKey,
		RunE: func(cmd *cobra.Command, args []string) error {
			id := strings.ToLower(args[0])
			if looksLikeRelayKey(id) {
				return errors.New("a relay API key is not a key id; pass the key's id")
			}
			euid := a.deps.euid()
			lvl, path, err := a.deps.relayUsersFile(euid)
			if err != nil {
				return err
			}
			revoked, err := a.deps.relayRevokeKey(path, id)
			if err != nil {
				return relayChangeError(lvl, path, err)
			}
			if !revoked.Changed {
				_, err = fmt.Fprintf(a.stdout, "Relay API key %s of relay user %s is already revoked; the %s-level relay's users file %s was not changed.\n",
					id, revoked.User, relayLevelName(lvl), path)
				return err
			}
			if _, err := fmt.Fprintf(a.stdout, "Revoked relay API key %s of relay user %s in the %s-level relay's users file %s.\n",
				id, revoked.User, relayLevelName(lvl), path); err != nil {
				return err
			}
			result, err := a.relayWaitAdopted(cmd.Context(), euid, path, relay.ChangeKeyRevoked, revoked.Digest,
				relayFileKeyRevokedOrAbsent(id))
			if err != nil {
				var notAdopted *relay.NotAdoptedError
				if errors.As(err, &notAdopted) {
					return relayChangeAdoptionError(relay.ChangeKeyRevoked, lvl, revoked.User, id, notAdopted.PID, notAdopted.Reason)
				}
				return err
			}
			_, err = io.WriteString(a.stdout, relayChangeAdoptionLine(relay.ChangeKeyRevoked, lvl, revoked.User, result))
			return err
		},
	}
}

// relayKeyState renders a key's state cell.
func relayKeyState(revoked time.Time) string {
	if revoked.IsZero() {
		return "active"
	}
	return "revoked " + relayTime(revoked)
}

const (
	relayKeyPrefix = "prk_"
	relayKeyLength = 56
)

// looksLikeRelayKey reports whether s has the shape of a relay API key.
// Surrounding whitespace is ignored, so a key padded to a different length is
// still recognized and refused rather than echoed by a name check.
func looksLikeRelayKey(s string) bool {
	s = strings.TrimSpace(s)
	return len(s) == relayKeyLength && strings.HasPrefix(strings.ToLower(s), relayKeyPrefix)
}

// refuseRelayKeyAsUser rejects an argument shaped like a relay API key where a
// user name is expected, with fixed text that never repeats the argument.
func refuseRelayKeyAsUser(s string) error {
	if looksLikeRelayKey(s) {
		return errors.New("a relay API key is not a user name; pass the user's name")
	}
	return nil
}

// relayLevelName renders a level as the commands name it.
func relayLevelName(lvl relay.Level) string {
	if lvl == relay.LevelSystem {
		return "system"
	}
	return "user"
}

// relayNotInstalledText is the failure text for a users file that does not
// exist; the system level is installed through sudo.
func relayNotInstalledText(lvl relay.Level, path string) string {
	install := "peers-relay install"
	if lvl == relay.LevelSystem {
		install = "sudo " + install
	}
	return fmt.Sprintf("no %s-level relay is installed for this account: %s does not exist; install one with %s",
		relayLevelName(lvl), path, install)
}

// relayChangeError maps the errors of opening the users file for a change to
// the command's own text; any other error keeps its text.
func relayChangeError(lvl relay.Level, path string, err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return errors.New(relayNotInstalledText(lvl, path))
	case errors.Is(err, fs.ErrPermission):
		return fmt.Errorf("cannot change %s: permission denied", path)
	}
	return err
}

// relayReadError maps the errors of opening the users file for a listing to
// the command's own text; any other error keeps its text.
func relayReadError(lvl relay.Level, path string, err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return errors.New(relayNotInstalledText(lvl, path))
	case errors.Is(err, fs.ErrPermission):
		return fmt.Errorf("cannot read %s: permission denied", path)
	}
	return err
}

func relayCell(v string) string {
	if v == "" {
		return "-"
	}
	return v
}

func relayTime(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}

// writeRelayTable lays out a table the way `peers broker list` does: two
// leading spaces on every line and space padding.
func writeRelayTable(w io.Writer, header []string, rows [][]string) error {
	tw := tabwriter.NewWriter(w, 0, 8, 2, ' ', 0)
	if _, err := fmt.Fprintf(tw, "  %s\n", strings.Join(header, "\t")); err != nil {
		return err
	}
	for _, row := range rows {
		if _, err := fmt.Fprintf(tw, "  %s\n", strings.Join(row, "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// completeRelayUser offers the relay user names of the level's users and keys
// file to the arguments that name an existing user.
func (a *app) completeRelayUser(_ *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	return completeRelayNames(args, toComplete, func() ([]string, error) {
		_, path, err := a.deps.relayUsersFile(a.deps.euid())
		if err != nil {
			return nil, err
		}
		users, _, err := a.deps.relayList(path)
		if err != nil {
			return nil, err
		}
		names := make([]string, 0, len(users))
		for _, user := range users {
			names = append(names, user.Name)
		}
		return names, nil
	})
}

// completeRelayActiveKey offers the ids of the keys that are not revoked.
func (a *app) completeRelayActiveKey(_ *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	return completeRelayNames(args, toComplete, func() ([]string, error) {
		_, path, err := a.deps.relayUsersFile(a.deps.euid())
		if err != nil {
			return nil, err
		}
		_, keys, err := a.deps.relayList(path)
		if err != nil {
			return nil, err
		}
		ids := make([]string, 0, len(keys))
		for _, key := range keys {
			if key.Revoked.IsZero() {
				ids = append(ids, key.ID)
			}
		}
		return ids, nil
	})
}
