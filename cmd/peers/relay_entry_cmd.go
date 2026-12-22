package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

const earlierReleaseRelayText = "the running Broker is of an earlier release and cannot report whether it adopted the change; update it with peers update and run the command again"

// relayOutcomeBound is how long add and change wait for a relay entry's outcome
// after the Broker adopted the change.
const relayOutcomeBound = 60 * time.Second

// relayTarget is the Broker and relays file a relay entry command acts on.
type relayTarget struct {
	status      termcmd.RelayStatus
	running     bool
	level       string
	mode        config.Mode
	files       config.RelayFiles
	noBrokerErr error
	// dir is the persistence directory a --dir command acts on; empty for the
	// account-based path.
	dir string
}

// relaysPath returns the path every output line names.
func (t relayTarget) relaysPath() string { return t.files.RelaysFile }

// brokerPhrase is the phrase naming the Broker whose file is edited.
func (t relayTarget) brokerPhrase() string {
	if t.dir != "" {
		return "Broker of persistence directory " + t.dir
	}
	return t.level + "-level Broker"
}

func (a *app) newConfigRelayCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "relay",
		Short: "Add, change, remove and list relay entries",
	}
	cmd.AddCommand(
		a.newConfigRelayAddCommand(),
		a.newConfigRelayChangeCommand(),
		a.newConfigRelayRemoveCommand(),
		a.newConfigRelayListCommand(),
	)
	return cmd
}

func (a *app) newConfigRelayAddCommand() *cobra.Command {
	var dir string
	cmd := &cobra.Command{
		Use:   "add <name>",
		Short: "Add a relay entry",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			addressSet := cmd.Flags().Changed("address")
			keyFileSet := cmd.Flags().Changed("key-file")
			keyEnvSet := cmd.Flags().Changed("key-env")
			if !addressSet || (dir == "" && !keyFileSet && !keyEnvSet) {
				return usageErrorf("peers relay add needs --address and one of --key-file and --key-env")
			}
			if keyFileSet && keyEnvSet {
				return usageErrorf("--key-file and --key-env cannot be given together")
			}
			if err := checkRelayDirFlag(dir); err != nil {
				return err
			}
			if dir != "" && keyFileSet {
				return keyFileForDirError()
			}
			address, _ := cmd.Flags().GetString("address")
			keyFile, _ := cmd.Flags().GetString("key-file")
			keyEnv, _ := cmd.Flags().GetString("key-env")
			if dir != "" && !keyEnvSet {
				keyEnv = config.RelayKeyVariable(args[0])
				keyEnvSet = true
			}
			if keyEnvSet {
				if !config.ValidRelayKeyVariable(keyEnv) {
					return usageErrorf("--key-env must match [A-Za-z_][A-Za-z0-9_]{0,127} and must not have the form of a relay API key; give the name of the environment variable that holds the key")
				}
			}
			register, _ := cmd.Flags().GetBool("register")
			trust, _ := cmd.Flags().GetBool("trust-self-signed")
			return a.runConfigRelayAdd(cmd.Context(), dir, args[0], address, keyFile, keyFileSet, keyEnv, keyEnvSet, register, trust)
		},
	}
	cmd.Flags().String("address", "", "the relay's host or host:port; the port defaults to 443")
	cmd.Flags().String("key-file", "", "a file holding the relay API key, or - for standard input")
	cmd.Flags().String("key-env", "", "the name of the environment variable that holds the relay API key")
	cmd.Flags().Bool("register", true, "advertise the relay")
	cmd.Flags().Bool("trust-self-signed", false, "accept the relay's self-signed certificate")
	addDirFlag(cmd, &dir)
	return cmd
}

func (a *app) newConfigRelayChangeCommand() *cobra.Command {
	var dir string
	cmd := &cobra.Command{
		Use:               "change <name>",
		Short:             "Change a relay entry",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeRelayEntry,
		RunE: func(cmd *cobra.Command, args []string) error {
			address, _ := cmd.Flags().GetString("address")
			keyFile, _ := cmd.Flags().GetString("key-file")
			keyFileSet := cmd.Flags().Changed("key-file")
			keyEnv, _ := cmd.Flags().GetString("key-env")
			keyEnvSet := cmd.Flags().Changed("key-env")
			if keyFileSet && keyEnvSet {
				return usageErrorf("--key-file and --key-env cannot be given together")
			}
			if err := checkRelayDirFlag(dir); err != nil {
				return err
			}
			if dir != "" && keyFileSet {
				return keyFileForDirError()
			}
			if keyEnvSet {
				if !config.ValidRelayKeyVariable(keyEnv) {
					return usageErrorf("--key-env must match [A-Za-z_][A-Za-z0-9_]{0,127} and must not have the form of a relay API key; give the name of the environment variable that holds the key")
				}
			}
			register, _ := cmd.Flags().GetBool("register")
			trust, _ := cmd.Flags().GetBool("trust-self-signed")
			return a.runConfigRelayChange(cmd.Context(), dir, args[0],
				address, cmd.Flags().Changed("address"),
				keyFile, keyFileSet,
				keyEnv, keyEnvSet,
				register, cmd.Flags().Changed("register"),
				trust, cmd.Flags().Changed("trust-self-signed"))
		},
	}
	cmd.Flags().String("address", "", "the relay's host or host:port; the port defaults to 443")
	cmd.Flags().String("key-file", "", "a file holding the new relay API key, or - for standard input")
	cmd.Flags().String("key-env", "", "the name of the environment variable that holds the new relay API key")
	cmd.Flags().Bool("register", false, "advertise the relay")
	cmd.Flags().Bool("trust-self-signed", false, "accept the relay's self-signed certificate")
	addDirFlag(cmd, &dir)
	return cmd
}

func (a *app) newConfigRelayRemoveCommand() *cobra.Command {
	var dir string
	cmd := &cobra.Command{
		Use:               "remove <name>",
		Short:             "Remove a relay entry",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeRelayEntry,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := checkRelayDirFlag(dir); err != nil {
				return err
			}
			return a.runConfigRelayRemove(cmd.Context(), dir, args[0])
		},
	}
	addDirFlag(cmd, &dir)
	return cmd
}

func (a *app) newConfigRelayListCommand() *cobra.Command {
	var asJSON bool
	var dir string
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List the relay entries and their state",
		Args:  noPositionalArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := checkRelayDirFlag(dir); err != nil {
				return err
			}
			return a.runConfigRelayList(cmd.Context(), dir, asJSON)
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, jsonFlagHelp)
	addDirFlag(cmd, &dir)
	return cmd
}

// checkRelayDirFlag refuses a relative --dir as a usage error before a relay
// entry command opens or changes anything.
func checkRelayDirFlag(dir string) error {
	if dir != "" && !filepath.IsAbs(dir) {
		return usageErrorf("--dir: must be an absolute path")
	}
	return nil
}

// holdRelayDir holds the persistence directory a --dir relay entry command
// acts on, and returns the function releasing it. Without --dir it does
// nothing.
func (a *app) holdRelayDir(ctx context.Context, dir string) (func(), error) {
	if dir == "" {
		return func() {}, nil
	}
	_, done, err := a.selector(ctx, dir)
	if err != nil {
		return nil, err
	}
	return done, nil
}

// relayTargetFor resolves the target of a relay entry command: the persistence
// directory when dir is given, with no Broker status read, and otherwise the
// account-based target.
func (a *app) relayTargetFor(ctx context.Context, dir string, requireLevel bool) (relayTarget, error) {
	if dir == "" {
		return a.relayTarget(ctx, requireLevel)
	}
	return relayTarget{
		dir:   dir,
		level: "embedded",
		files: config.RelayFilesForDir(dir),
	}, nil
}

// relayTarget resolves the Broker and the configuration file. requireLevel makes
// a Broker that reports no level a refusal, which the changing commands need
// before they write; list falls back to the file of the level chosen without a
// Broker.
func (a *app) relayTarget(ctx context.Context, requireLevel bool) (relayTarget, error) {
	status, err := a.deps.relayStatus(ctx)
	if err == nil {
		if status.Level == "" && requireLevel {
			return relayTarget{}, errors.New(earlierReleaseRelayText)
		}
		return a.relayTargetAt(status, true)
	}
	var denied *localclient.NoPermissionError
	if errors.As(err, &denied) {
		return relayTarget{}, denied
	}
	if !errors.Is(err, localclient.ErrNoBroker) {
		return relayTarget{}, err
	}
	noBrokerErr := err
	target, targetErr := a.relayTargetAt(termcmd.RelayStatus{}, false)
	if targetErr != nil {
		return relayTarget{}, targetErr
	}
	// list fails as peers broker list does when it cannot read relays.yaml and
	// no Broker runs; the other commands report the missing file on their own.
	target.noBrokerErr = noBrokerErr
	return target, nil
}

func (a *app) relayTargetAt(status termcmd.RelayStatus, running bool) (relayTarget, error) {
	mode, err := a.relayMode(status, running)
	if err != nil {
		return relayTarget{}, err
	}
	files, err := a.deps.relayFiles(mode)
	if err != nil {
		return relayTarget{}, err
	}
	level := "user"
	if mode == config.ModeSystem {
		level = "system"
	}
	return relayTarget{status: status, running: running, level: level, mode: mode, files: files}, nil
}

// relayMode returns the mode whose relay entries file a relay entry command
// acts on.
func (a *app) relayMode(status termcmd.RelayStatus, running bool) (config.Mode, error) {
	if !running {
		return a.relayModeWithoutBroker()
	}
	if status.Level == "system" || status.Level == "" && a.deps.euid() == 0 {
		return config.ModeSystem, nil
	}
	return config.ModeUser, nil
}

// relayModeWithoutBroker returns the mode a relay entry command acts on when no
// Broker runs. A user-level Broker service takes precedence over a system-level
// one.
func (a *app) relayModeWithoutBroker() (config.Mode, error) {
	if a.deps.euid() == 0 {
		return config.ModeSystem, nil
	}
	installed, err := a.deps.serviceInstalled(service.LevelUser)
	if err != nil {
		return config.ModeUser, err
	}
	if installed {
		return config.ModeUser, nil
	}
	installed, err = a.deps.serviceInstalled(service.LevelSystem)
	if err != nil {
		return config.ModeUser, err
	}
	if installed {
		return config.ModeSystem, nil
	}
	return config.ModeUser, nil
}

func (a *app) runConfigRelayAdd(ctx context.Context, dir, name, address, keyFile string, keyFileSet bool, keyEnv string, keyEnvSet, register, trust bool) error {
	done, err := a.holdRelayDir(ctx, dir)
	if err != nil {
		return err
	}
	defer done()
	target, err := a.relayTargetFor(ctx, dir, true)
	if err != nil {
		return err
	}
	toAdd := config.RelayEntry{Name: name, Address: address, Register: register, TrustSelfSigned: trust}
	if dir != "" {
		if keyFileSet {
			return keyFileForDirError()
		}
		if !keyEnvSet {
			keyEnv = config.RelayKeyVariable(name)
			keyEnvSet = true
		}
	}
	if keyEnvSet {
		toAdd.APIKeyEnv = keyEnv
	} else {
		key, err := a.readRelayKey(ctx, keyFile)
		if err != nil {
			return err
		}
		toAdd.APIKey = key
	}
	var entry config.RelayEntry
	digest, err := a.editRelay(target.files, "add", func(r *config.RelayEntries) error {
		if err := r.Add(toAdd); err != nil {
			return err
		}
		found := relayEntryNamed(r, name)
		if found == nil {
			return fmt.Errorf("relay entry %q is missing from %s after the change", name, target.relaysPath())
		}
		entry = *found
		return nil
	})
	if digest != "" {
		if err := a.reportRelayWrite("add", name, entry.Address, target); err != nil {
			return err
		}
	}
	if err != nil {
		return err
	}
	return a.finishRelayChange(ctx, target, digest, name, entry.Address, entry.Register, "add")
}

func (a *app) runConfigRelayChange(ctx context.Context, dir, name, address string, addressSet bool, keyFile string, keyFileSet bool, keyEnv string, keyEnvSet bool, register bool, registerSet, trust bool, trustSet bool) error {
	done, err := a.holdRelayDir(ctx, dir)
	if err != nil {
		return err
	}
	defer done()
	target, err := a.relayTargetFor(ctx, dir, true)
	if err != nil {
		return err
	}
	if dir != "" && keyFileSet {
		return keyFileForDirError()
	}
	if !addressSet && !keyFileSet && !keyEnvSet && !registerSet && !trustSet {
		entries, err := a.deps.relayRead(target.files)
		if err != nil {
			return err
		}
		if len(entries.ObsoleteFields(name)) == 0 {
			return usageErrorf("peers relay change needs at least one of --address, --key-file, --key-env, --register and --trust-self-signed")
		}
	}
	var key string
	if keyFileSet {
		key, err = a.readRelayKey(ctx, keyFile)
		if err != nil {
			return err
		}
	}
	change := config.RelayChange{}
	if addressSet {
		change.Address = &address
	}
	if keyFileSet {
		change.APIKey = &key
	}
	if keyEnvSet {
		change.APIKeyEnv = &keyEnv
	}
	if registerSet {
		change.Register = &register
	}
	if trustSet {
		change.TrustSelfSigned = &trust
	}
	var entry config.RelayEntry
	digest, err := a.editRelay(target.files, "change", func(r *config.RelayEntries) error {
		if err := r.Change(name, change); err != nil {
			return err
		}
		found := relayEntryNamed(r, name)
		if found == nil {
			return fmt.Errorf("relay entry %q is missing from %s after the change", name, target.relaysPath())
		}
		entry = *found
		return nil
	})
	if digest != "" {
		if err := a.reportRelayWrite("change", name, entry.Address, target); err != nil {
			return err
		}
	}
	if err != nil {
		return err
	}
	return a.finishRelayChange(ctx, target, digest, name, entry.Address, entry.Register, "change")
}

func (a *app) runConfigRelayRemove(ctx context.Context, dir, name string) error {
	done, err := a.holdRelayDir(ctx, dir)
	if err != nil {
		return err
	}
	defer done()
	target, err := a.relayTargetFor(ctx, dir, true)
	if err != nil {
		return err
	}
	address := ""
	digest, err := a.editRelay(target.files, "remove", func(r *config.RelayEntries) error {
		if entry := relayEntryNamed(r, name); entry != nil {
			address = entry.Address
		}
		return r.Remove(name)
	})
	if digest != "" {
		if err := a.reportRelayWrite("remove", name, address, target); err != nil {
			return err
		}
	}
	if err != nil {
		return err
	}
	return a.finishRelayChange(ctx, target, digest, name, address, false, "remove")
}

// relayListFormatVersion is the value of the format member of the document
// `peers relay list --json` writes.
const relayListFormatVersion = 1

// relayListDocument is the document `peers relay list --json` writes.
type relayListDocument struct {
	Format  int                  `json:"format"`
	Level   string               `json:"level"`
	File    string               `json:"file"`
	Entries []relayListEntryJSON `json:"entries"`
}

// relayListEntryJSON is one entry of a relay list document. Register,
// TrustSelfSigned, APIKeySet and APIKeyEnv come from the file and are left out
// when the account may not read it; APIKeySet is always true because every
// entry the document reads carries a key or names the variable that holds it,
// APIKeyEnv names that variable for an entry that names one, and the key
// itself is never read into the document. State, User, Connections,
// ConnectionLimit and Detail are the live members of the relay of the same
// name and address, named as the relays of the status document name them;
// User, Connections and ConnectionLimit are left out until the relay has
// answered.
type relayListEntryJSON struct {
	Name            string   `json:"name"`
	Address         string   `json:"address"`
	Register        *bool    `json:"register,omitempty"`
	TrustSelfSigned *bool    `json:"trust_self_signed,omitempty"`
	APIKeySet       *bool    `json:"api_key_set,omitempty"`
	APIKeyEnv       *string  `json:"api_key_env,omitempty"`
	State           string   `json:"state"`
	User            *string  `json:"user,omitempty"`
	Connections     *int64   `json:"connections,omitempty"`
	ConnectionLimit *int64   `json:"connection_limit,omitempty"`
	Detail          string   `json:"detail"`
	ObsoleteFields  []string `json:"obsolete_fields,omitempty"`
}

// relayListDocumentOf builds the document from the file's entries in file
// order. Address is the canonical host:port the file holds, not the display
// form the table writes. The live members come from the running Broker's relay
// of the same name and address and are empty when no Broker runs or none
// matches.
func relayListDocumentOf(target relayTarget, entries *config.RelayEntries, list []config.RelayEntry) relayListDocument {
	doc := relayListDocument{
		Format:  relayListFormatVersion,
		Level:   target.level,
		File:    target.relaysPath(),
		Entries: make([]relayListEntryJSON, 0, len(list)),
	}
	for _, entry := range list {
		register, trust, keySet := entry.Register, entry.TrustSelfSigned, true
		var keyEnv *string
		if entry.APIKeyEnv != "" {
			keyEnv = &entry.APIKeyEnv
		}
		out := relayListEntryJSON{
			Name:            entry.Name,
			Address:         entry.Address,
			Register:        &register,
			TrustSelfSigned: &trust,
			APIKeySet:       &keySet,
			APIKeyEnv:       keyEnv,
			ObsoleteFields:  entries.ObsoleteFields(entry.Name),
		}
		if target.running {
			if status := relayStatusNamed(target.status.Relays, entry.Name, entry.Address); status != nil {
				out.State = status.State
				out.Detail = status.Detail
				if status.Answered {
					user := status.User
					connections, limit := status.Connections, status.ConnectionLimit
					out.User = &user
					out.Connections = &connections
					out.ConnectionLimit = &limit
				}
			}
		}
		doc.Entries = append(doc.Entries, out)
	}
	return doc
}

// relayLiveDocumentOf builds the document from the running Broker's relays when
// the account may not read relays.yaml: the live members only, with the file
// members left out.
func relayLiveDocumentOf(target relayTarget) relayListDocument {
	doc := relayListDocument{
		Format:  relayListFormatVersion,
		Level:   target.level,
		File:    target.relaysPath(),
		Entries: make([]relayListEntryJSON, 0, len(target.status.Relays)),
	}
	for _, relay := range target.status.Relays {
		out := relayListEntryJSON{Name: relay.Name, Address: relay.Address, State: relay.State, Detail: relay.Detail}
		if relay.Answered {
			user := relay.User
			connections, limit := relay.Connections, relay.ConnectionLimit
			out.User = &user
			out.Connections = &connections
			out.ConnectionLimit = &limit
		}
		doc.Entries = append(doc.Entries, out)
	}
	return doc
}

func (a *app) runConfigRelayList(ctx context.Context, dir string, asJSON bool) error {
	done, err := a.holdRelayDir(ctx, dir)
	if err != nil {
		return err
	}
	defer done()
	target, err := a.relayTargetFor(ctx, dir, false)
	if err != nil {
		return err
	}
	entries, err := a.deps.relayRead(target.files)
	if err != nil {
		if target.dir != "" || !errors.Is(err, fs.ErrPermission) {
			return err
		}
		// The account may use the Broker but may not read relays.yaml: the live
		// columns still come from the running Broker.
		if !target.running {
			// relayTarget sets noBrokerErr whenever no Broker runs.
			return target.noBrokerErr
		}
		return a.writeRelayLiveList(target, asJSON)
	}
	list := entries.Entries()
	if asJSON {
		return termcmd.WriteJSON(a.stdout, relayListDocumentOf(target, entries, list))
	}
	if len(list) == 0 {
		if _, err := fmt.Fprintf(a.stdout, "No relay entry in %s.\n", target.relaysPath()); err != nil {
			return err
		}
	} else {
		if err := writeRelayEntryTable(a.stdout, list, target); err != nil {
			return err
		}
		for _, entry := range list {
			for _, key := range entries.ObsoleteFields(entry.Name) {
				if _, err := fmt.Fprintf(a.stdout, "ignored: %s is no longer used; remove it with peers relay change %s\n", key, entry.Name); err != nil {
					return err
				}
			}
		}
	}
	if !target.running {
		_, err := fmt.Fprintln(a.stdout, "No Broker is running; the relay entries are shown with no state.")
		return err
	}
	return nil
}

// writeRelayLiveList prints the running Broker's relays when the account may
// not read relays.yaml: the live columns only, then one line naming the file and
// the missing permission.
func (a *app) writeRelayLiveList(target relayTarget, asJSON bool) error {
	if asJSON {
		return termcmd.WriteJSON(a.stdout, relayLiveDocumentOf(target))
	}
	if err := writeRelayLiveTable(a.stdout, target.status.Relays); err != nil {
		return err
	}
	_, err := fmt.Fprintf(a.stdout, "Cannot read %s: permission denied; showing the running Broker's relays only.\n", target.relaysPath())
	return err
}

func relayEntryNamed(entries *config.RelayEntries, name string) *config.RelayEntry {
	if entries == nil {
		return nil
	}
	for _, entry := range entries.Entries() {
		if entry.Name == name {
			entry := entry
			return &entry
		}
	}
	return nil
}

// editRelay applies edit and turns config's owner error into the terminal text
// naming the subcommand. The digest the editor returns beside an error means
// the file holds the edit, so the caller reports the write it did make.
func (a *app) editRelay(files config.RelayFiles, verb string, edit func(*config.RelayEntries) error) (string, error) {
	digest, err := a.deps.relayEdit(files, edit)
	if err == nil {
		return digest, nil
	}
	var keep *config.KeepOwnerError
	if errors.As(err, &keep) {
		return "", fmt.Errorf("%s is owned by %s:%s with mode %04o, which peers relay %s cannot keep when it replaces the file; run the command as %s or as root",
			keep.Path, keep.Owner, keep.Group, keep.Mode.Perm(), verb, keep.Owner)
	}
	return digest, err
}

func (a *app) reportRelayWrite(verb, name, address string, target relayTarget) error {
	var line string
	switch verb {
	case "add":
		line = fmt.Sprintf("Added relay entry %s (%s) to the %s's relay entries file %s.", name, relayaddr.Display(address), target.brokerPhrase(), target.relaysPath())
	case "change":
		line = fmt.Sprintf("Changed relay entry %s (%s) in the %s's relay entries file %s.", name, relayaddr.Display(address), target.brokerPhrase(), target.relaysPath())
	default:
		line = fmt.Sprintf("Removed relay entry %s (%s) from the %s's relay entries file %s.", name, relayaddr.Display(address), target.brokerPhrase(), target.relaysPath())
	}
	_, err := fmt.Fprintln(a.stdout, line)
	return err
}

func (a *app) finishRelayChange(ctx context.Context, target relayTarget, digest, name, address string, register bool, verb string) error {
	if target.dir != "" {
		_, err := fmt.Fprintln(a.stdout, "No Broker runs on this directory; the change applies when an embedded Broker next starts with it.")
		return err
	}
	if !target.running {
		_, err := fmt.Fprintln(a.stdout, "No Broker is running; the change applies when the Broker starts.")
		return err
	}
	if err := a.waitRelayAdoption(ctx, digest); err != nil {
		if errors.Is(err, errRelayWaitInterrupted) {
			return err
		}
		_, _ = fmt.Fprintln(a.stdout, err.Error())
		return &exitError{code: exitFailure}
	}
	if verb == "remove" {
		_, err := fmt.Fprintln(a.stdout, "The Broker adopted it.")
		return err
	}
	if !register {
		return a.waitRelayRegistrationOff(ctx, name, address)
	}
	return a.waitRelayOutcome(ctx, name, address)
}

// errRelayWaitInterrupted is the interruption error; the command path app.run
// prefixes names the command and the change stays in the file.
var errRelayWaitInterrupted = errors.New("interrupted while waiting for the Broker; the change stays in the file, and peers-broker status shows the outcome")

func (a *app) waitRelayAdoption(ctx context.Context, digest string) error {
	now, sleep := a.relayClock()
	deadline := now().Add(10 * time.Second)
	for {
		if err := ctx.Err(); err != nil {
			return errRelayWaitInterrupted
		}
		if !now().Before(deadline) {
			return errors.New("the running Broker has not adopted the change within 10 seconds; its run log gives the reason")
		}
		if status, err := a.relayStatusBefore(ctx, deadline); err == nil {
			if status.RelaysDigest == digest {
				return nil
			}
			// A Broker that reports no relays digest but a configuration digest
			// predates this relays file and cannot adopt the change.
			if status.RelaysDigest == "" && status.ConfigDigest != "" {
				return errors.New(earlierReleaseRelayText)
			}
		}
		sleep(time.Second)
	}
}

// waitRelayOutcome reads Status for an entry set to register until the outcome
// is known or the bound passes. It keeps waiting while the state is registering,
// whatever its detail, and ends early when the Broker's next attempt is not due
// within the bound. It says once, on standard error, that an attempt failed and
// that it waits for the next attempt.
func (a *app) waitRelayOutcome(ctx context.Context, name, address string) error {
	now, sleep := a.relayClock()
	deadline := now().Add(relayOutcomeBound)
	detail := ""
	notified := false
	for {
		if err := ctx.Err(); err != nil {
			return errRelayWaitInterrupted
		}
		if !now().Before(deadline) {
			return a.printRelayOutcomeTimeout(name, detail)
		}
		if status, err := a.relayStatusBefore(ctx, deadline); err == nil {
			if entry := relayStatusNamed(status.Relays, name, address); entry != nil {
				detail = entry.Detail
				switch entry.State {
				case "registered":
					_, err := fmt.Fprintf(a.stdout, "The Broker adopted it; relay %s is registered.\n", name)
					return err
				case "registration failed":
					return a.printRelayFailure(name, entry)
				case "registering":
					if relayWaitEndsEarly(entry, deadline) {
						return a.printRelayOutcomeTimeout(name, detail)
					}
					if !notified && detail != "" {
						if _, err := fmt.Fprintf(a.stderr, "An attempt to register at relay %s failed: %s; waiting for the next attempt.\n", name, detail); err != nil {
							return err
						}
						notified = true
					}
				default:
					return a.printRelayFailure(name, entry)
				}
			}
		}
		sleep(time.Second)
	}
}

// printRelayOutcomeTimeout prints the pending timeout line and returns the
// failure: the detailed line when detail is known, the short line otherwise.
func (a *app) printRelayOutcomeTimeout(name, detail string) error {
	var line string
	if detail != "" {
		line = fmt.Sprintf("The Broker adopted it; relay %s is registering: %s; the Broker keeps trying, and peers-broker status shows the outcome.\n", name, detail)
	} else {
		line = fmt.Sprintf("relay %s is still registering; the Broker keeps trying, and peers-broker status shows the outcome\n", name)
	}
	if _, err := fmt.Fprint(a.stdout, line); err != nil {
		return err
	}
	return &exitError{code: exitFailure}
}

// printRelayFailure prints the final state line and returns the failure, with
// "-" as the detail when the Broker gives none.
func (a *app) printRelayFailure(name string, entry *termcmd.RelayEntryStatus) error {
	detail := entry.Detail
	if detail == "" {
		detail = "-"
	}
	if _, err := fmt.Fprintf(a.stdout, "The Broker adopted it; relay %s is %s: %s.\n", name, entry.State, detail); err != nil {
		return err
	}
	return &exitError{code: exitFailure}
}

// waitRelayRegistrationOff reads Status for an entry with registration off until
// the relay reports the entry's relay user, the Broker stops using the relay, or
// the bound passes. A dial failure or a dial wait in the detail no longer ends
// the wait; the Broker's next attempt time says when it is still trying. It says
// once, on standard error, that an attempt failed and when the next attempt is
// due.
func (a *app) waitRelayRegistrationOff(ctx context.Context, name, address string) error {
	now, sleep := a.relayClock()
	deadline := now().Add(relayOutcomeBound)
	notified := false
	for {
		if err := ctx.Err(); err != nil {
			return errRelayWaitInterrupted
		}
		if !now().Before(deadline) {
			return a.printRelayRegistrationOffTimeout(name)
		}
		if status, err := a.relayStatusBefore(ctx, deadline); err == nil {
			if entry := relayStatusNamed(status.Relays, name, address); entry != nil {
				if entry.Stopped {
					if _, err := fmt.Fprintf(a.stdout, "The Broker adopted it; relay %s is registration off: %s.\n", name, entry.Detail); err != nil {
						return err
					}
					return &exitError{code: exitFailure}
				}
				if entry.User != "" {
					_, err := fmt.Fprintf(a.stdout, "The Broker adopted it; relay %s is registration off and the relay accepted its key.\n", name)
					return err
				}
				if relayWaitEndsEarly(entry, deadline) {
					return a.printRelayRegistrationOffTimeout(name)
				}
				if !notified && !entry.WaitingUntil.IsZero() {
					if _, err := fmt.Fprintf(a.stderr, "An attempt to confirm the key at relay %s failed; waiting for the next attempt at %s.\n", name, entry.WaitingUntil.UTC().Format(time.RFC3339)); err != nil {
						return err
					}
					notified = true
				}
			}
		}
		sleep(time.Second)
	}
}

// printRelayRegistrationOffTimeout prints the pending line of an entry with
// registration off and returns the failure.
func (a *app) printRelayRegistrationOffTimeout(name string) error {
	if _, err := fmt.Fprintf(a.stdout, "relay %s has not yet confirmed its key; the Broker keeps trying, and peers-broker status shows the outcome\n", name); err != nil {
		return err
	}
	return &exitError{code: exitFailure}
}

// relayWaitEndsEarly reports whether the Broker's next attempt is at or after
// the deadline, so no bound the command waits through can cover the wait. A
// waiting_until in the past means an attempt is running.
func relayWaitEndsEarly(entry *termcmd.RelayEntryStatus, deadline time.Time) bool {
	return !entry.WaitingUntil.IsZero() && !entry.WaitingUntil.Before(deadline)
}

// relayStatusBefore asks the Broker for its status with the wait's own deadline
// on the call, so one call cannot outlast the wait.
func (a *app) relayStatusBefore(ctx context.Context, deadline time.Time) (termcmd.RelayStatus, error) {
	callCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	return a.deps.relayStatus(callCtx)
}

func (a *app) relayClock() (func() time.Time, func(time.Duration)) {
	now, sleep := a.deps.now, a.deps.sleep
	if now == nil {
		now = time.Now
	}
	if sleep == nil {
		sleep = time.Sleep
	}
	return now, sleep
}

func relayStatusNamed(relays []termcmd.RelayEntryStatus, name, address string) *termcmd.RelayEntryStatus {
	for i := range relays {
		if relays[i].Name == name && relays[i].Address == address {
			return &relays[i]
		}
	}
	return nil
}

// writeRelayEntryTable writes the list's table. STATE, USER, CONNECTIONS and
// DETAIL come from the running Broker's relay of the same name and address and
// are "-" when it runs no matching relay or none at all; the USER and
// CONNECTIONS cells are the ones the Relays table of peers-broker status
// prints.
func writeRelayEntryTable(w io.Writer, entries []config.RelayEntry, target relayTarget) error {
	tw := tabwriter.NewWriter(w, 0, 8, 2, ' ', 0)
	header := []string{"NAME", "ADDRESS", "REGISTER", "TRUST-SELF-SIGNED", "API-KEY", "STATE", "USER", "CONNECTIONS", "DETAIL"}
	if _, err := fmt.Fprintf(tw, "  %s\n", strings.Join(header, "\t")); err != nil {
		return err
	}
	for _, entry := range entries {
		state, user, connections, detail := "-", "-", "-", "-"
		if target.running {
			if status := relayStatusNamed(target.status.Relays, entry.Name, entry.Address); status != nil {
				if status.State != "" {
					state = status.State
				}
				user = termcmd.RelayUserCell(status.User)
				connections = termcmd.RelayConnectionsCell(status.Answered, status.Connections, status.ConnectionLimit)
				if status.Detail != "" {
					detail = status.Detail
				}
			}
		}
		apiKey := "set"
		if entry.APIKeyEnv != "" {
			apiKey = "env:" + entry.APIKeyEnv
		}
		row := []string{
			entry.Name,
			relayaddr.Display(entry.Address),
			strconv.FormatBool(entry.Register),
			strconv.FormatBool(entry.TrustSelfSigned),
			apiKey,
			state,
			user,
			connections,
			detail,
		}
		if _, err := fmt.Fprintf(tw, "  %s\n", strings.Join(row, "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// completeRelayEntry offers the relay entry names of the file the command acts
// on, resolved through the same target the command uses.
func (a *app) completeRelayEntry(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	return completeRelayNames(args, toComplete, func() ([]string, error) {
		ctx := context.Background()
		if cmd != nil {
			ctx = cmd.Context()
		}
		target, err := a.relayTarget(ctx, false)
		if err != nil {
			return nil, err
		}
		entries, err := a.deps.relayRead(target.files)
		if err != nil {
			return nil, err
		}
		names := make([]string, 0, len(entries.Entries()))
		for _, entry := range entries.Entries() {
			names = append(names, entry.Name)
		}
		return names, nil
	})
}

// writeRelayLiveTable writes the list's table when the account may not read
// relays.yaml: the live columns only, in the order the Broker returns its
// relays.
func writeRelayLiveTable(w io.Writer, relays []termcmd.RelayEntryStatus) error {
	tw := tabwriter.NewWriter(w, 0, 8, 2, ' ', 0)
	header := []string{"NAME", "ADDRESS", "STATE", "USER", "CONNECTIONS", "DETAIL"}
	if _, err := fmt.Fprintf(tw, "  %s\n", strings.Join(header, "\t")); err != nil {
		return err
	}
	for _, relay := range relays {
		state, detail := "-", "-"
		if relay.State != "" {
			state = relay.State
		}
		if relay.Detail != "" {
			detail = relay.Detail
		}
		row := []string{
			relay.Name,
			relayaddr.Display(relay.Address),
			state,
			termcmd.RelayUserCell(relay.User),
			termcmd.RelayConnectionsCell(relay.Answered, relay.Connections, relay.ConnectionLimit),
			detail,
		}
		if _, err := fmt.Fprintf(tw, "  %s\n", strings.Join(row, "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}
