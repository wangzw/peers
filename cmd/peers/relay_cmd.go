package main

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/relay"
)

func (a *app) newRelayCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "relay",
		Short:   "Manage the relay users and relay API keys of this host's relay",
		GroupID: groupRelay,
	}
	cmd.AddCommand(
		a.newRelayUserCommand(),
		a.newRelayKeyCommand(),
	)
	return cmd
}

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
	var note string
	cmd := &cobra.Command{
		Use:   "add <user>",
		Short: "Add a relay user",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			if err := refuseRelayKeyAsUser(args[0]); err != nil {
				return err
			}
			lvl, path, err := a.deps.relayUsersFile(a.deps.euid())
			if err != nil {
				return err
			}
			if _, err := a.deps.relayAddUser(path, args[0], note, nil); err != nil {
				return relayChangeError(lvl, path, err)
			}
			_, err = fmt.Fprintf(a.stdout, "Created relay user %s in the %s-level relay's users file %s.\n",
				args[0], relayLevelName(lvl), path)
			return err
		},
	}
	cmd.Flags().StringVar(&note, "note", "", "note to record with the user")
	return cmd
}

func (a *app) newRelayUserListCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List relay users",
		Args:  noPositionalArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			lvl, path, err := a.deps.relayUsersFile(a.deps.euid())
			if err != nil {
				return err
			}
			users, _, err := a.deps.relayList(path)
			if err != nil {
				return relayReadError(lvl, path, err)
			}
			if _, err := fmt.Fprintf(a.stdout, "Relay users in the %s-level relay's users file %s:\n",
				relayLevelName(lvl), path); err != nil {
				return err
			}
			if len(users) == 0 {
				_, err := fmt.Fprintln(a.stdout, "Relay users: none")
				return err
			}
			sort.SliceStable(users, func(i, j int) bool { return users[i].Name < users[j].Name })
			rows := make([][]string, 0, len(users))
			for _, user := range users {
				state := "enabled"
				if user.Disabled {
					state = "disabled"
				}
				rows = append(rows, []string{user.Name, state, strconv.Itoa(user.Keys), relayCell(user.Note)})
			}
			return writeRelayTable(a.stdout, []string{"NAME", "STATE", "KEYS", "NOTE"}, rows)
		},
	}
}

// newRelayUserDisableCommand builds `user disable` when disable is true and
// `user enable` otherwise; the two differ only in the value and the wording.
func (a *app) newRelayUserDisableCommand(disable bool) *cobra.Command {
	verb, state, action := "disable", "disabled", "Disabled"
	short := "Disable a relay user"
	if !disable {
		verb, state, action = "enable", "enabled", "Enabled"
		short = "Enable a relay user"
	}
	return &cobra.Command{
		Use:   verb + " <user>",
		Short: short,
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			if err := refuseRelayKeyAsUser(args[0]); err != nil {
				return err
			}
			lvl, path, err := a.deps.relayUsersFile(a.deps.euid())
			if err != nil {
				return err
			}
			changed, _, err := a.deps.relaySetDisabled(path, args[0], disable)
			if err != nil {
				return relayChangeError(lvl, path, err)
			}
			if !changed {
				_, err := fmt.Fprintf(a.stdout, "Relay user %s is already %s; the %s-level relay's users file %s was not changed.\n",
					args[0], state, relayLevelName(lvl), path)
				return err
			}
			_, err = fmt.Fprintf(a.stdout, "%s relay user %s in the %s-level relay's users file %s.\n",
				action, args[0], relayLevelName(lvl), path)
			return err
		},
	}
}

func (a *app) newRelayUserRemoveCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "remove <user>",
		Short: "Remove a relay user and its relay API keys",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			if err := refuseRelayKeyAsUser(args[0]); err != nil {
				return err
			}
			lvl, path, err := a.deps.relayUsersFile(a.deps.euid())
			if err != nil {
				return err
			}
			keys, _, err := a.deps.relayRemoveUser(path, args[0])
			if err != nil {
				return relayChangeError(lvl, path, err)
			}
			switch keys {
			case 0:
				_, err = fmt.Fprintf(a.stdout, "Removed relay user %s from the %s-level relay's users file %s.\n",
					args[0], relayLevelName(lvl), path)
			case 1:
				_, err = fmt.Fprintf(a.stdout, "Removed relay user %s and its relay API key from the %s-level relay's users file %s.\n",
					args[0], relayLevelName(lvl), path)
			default:
				_, err = fmt.Fprintf(a.stdout, "Removed relay user %s and its %d relay API keys from the %s-level relay's users file %s.\n",
					args[0], keys, relayLevelName(lvl), path)
			}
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
	var note string
	cmd := &cobra.Command{
		Use:   "issue <user>",
		Short: "Issue a relay API key to a relay user",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := refuseRelayKeyAsUser(args[0]); err != nil {
				return err
			}
			euid := a.deps.euid()
			lvl, path, err := a.deps.relayUsersFile(euid)
			if err != nil {
				return err
			}
			issued, err := a.deps.relayIssueKey(path, args[0], note, "")
			if err != nil {
				return relayChangeError(lvl, path, err)
			}
			// Print the key before the wait, so no wait outcome can lose it.
			if _, err := fmt.Fprintf(a.stdout, "Issued relay API key %s to relay user %s in the %s-level relay's users file %s.\n%s\n"+
				"This key is not shown again. Set it as relays.<name>.api_key in the Broker's configuration file.\n",
				issued.ID, args[0], relayLevelName(lvl), path, issued.Key); err != nil {
				return err
			}
			result, err := a.deps.relayWaitAdopted(cmd.Context(), euid, path, issued)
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
	return cmd
}

// relayAdoptionLine renders the fourth output line of a confirmed outcome.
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
	return &cobra.Command{
		Use:   "list [<user>]",
		Short: "List relay API keys",
		Args:  cobra.MaximumNArgs(1),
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
			if len(args) == 1 {
				user := args[0]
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
				if _, err := fmt.Fprintf(a.stdout, "Relay API keys of relay user %s in the %s-level relay's users file %s:\n",
					user, relayLevelName(lvl), path); err != nil {
					return err
				}
			} else {
				filtered = keys
				if _, err := fmt.Fprintf(a.stdout, "Relay API keys in the %s-level relay's users file %s:\n",
					relayLevelName(lvl), path); err != nil {
					return err
				}
			}
			if len(filtered) == 0 {
				_, err := fmt.Fprintln(a.stdout, "Relay API keys: none")
				return err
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
			rows := make([][]string, 0, len(filtered))
			for _, key := range filtered {
				rows = append(rows, []string{key.ID, key.User, relayKeyState(key.Revoked), relayCell(key.Note), relayTime(key.Created)})
			}
			return writeRelayTable(a.stdout, []string{"ID", "USER", "STATE", "NOTE", "CREATED"}, rows)
		},
	}
}

func (a *app) newRelayKeyRevokeCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "revoke <key id>",
		Short: "Revoke a relay API key",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			id := strings.ToLower(args[0])
			if looksLikeRelayKey(id) {
				return errors.New("a relay API key is not a key id; pass the key's id")
			}
			lvl, path, err := a.deps.relayUsersFile(a.deps.euid())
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
			_, err = fmt.Fprintf(a.stdout, "Revoked relay API key %s of relay user %s in the %s-level relay's users file %s.\n",
				id, revoked.User, relayLevelName(lvl), path)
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
	install := "peers service install --relay"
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
