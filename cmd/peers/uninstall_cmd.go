package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/spf13/cobra"
	"github.com/wangzw/peers/internal/progname"
	"github.com/wangzw/peers/internal/service"
)

const uninstallRootDataPrompt = "Also remove configuration, identity, audit and service logs? [y/N] "

// uninstallSystemPrompt is written to standard error, like every other
// confirmation question.
const uninstallSystemPrompt = "Remove the system installation through sudo? [y/N] "

func uninstallAccountDataPrompt(dataDir string) string {
	return fmt.Sprintf("Also remove configuration, identity, audit and service logs, and the chat sessions and their message records in %s? [y/N] ", dataDir)
}

func uninstallPurgePrompt(dataDir string) string {
	return fmt.Sprintf("Remove %s, including the chat sessions and their message records? [y/N] ", dataDir)
}

// The test seams replace the installation steps so the command can be checked
// without touching the system.
var (
	uninstallOptionsFn            = service.DefaultOptions
	uninstallInstalledFn          = installedAtLevel
	uninstallServiceFn            = service.Uninstall
	uninstallServiceBinaryFn      = service.ServiceBinary
	uninstallRemoveRuntimeDirFn   = service.RemoveRuntimeDir
	uninstallPurgeDataFn          = service.PurgeData
	uninstallOtherAccountsFn      = service.OtherAccountBrokers
	uninstallMCPFn                = defaultRemoveMCPRegistration
	uninstallMCPLookupFn          = defaultLookupPeerMCP
	uninstallCodexFn              = defaultRemoveCodexRegistration
	uninstallExecutableFn         = os.Executable
	uninstallEvalSymlinksFn       = filepath.EvalSymlinks
	uninstallGetenvFn             = os.Getenv
	uninstallFileOwnerFn          = fileOwner
	uninstallRemoveFileFn         = os.Remove
	uninstallSystemInstalledCheck = systemInstallationPresent
	uninstallSudoFn               = runSudoUninstall
)

func kindOptions(opts service.Options, kind service.Kind) service.Options {
	opts.Kind = kind
	if kind == service.KindRelay {
		opts.Ready = service.RelayReady(opts)
	}
	return opts
}

func installedAtLevel(opts service.Options) (bool, error) {
	for _, kind := range []service.Kind{service.KindBroker, service.KindRelay} {
		installed, err := service.Installed(kindOptions(opts, kind))
		if err != nil {
			return false, err
		}
		if installed {
			return true, nil
		}
	}
	return false, nil
}

func systemInstallationPresent(opts service.Options) bool {
	installed, err := installedAtLevel(opts)
	return err == nil && installed
}

func newUninstallCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "uninstall",
		Short:   "Remove the peers installation",
		GroupID: groupInstall,
		Args:    noPositionalArgs,
	}
	purge := cmd.Flags().Bool("purge", false, "also remove configuration, identity, audit and service logs, an account's chat sessions, and the relay account and group the installation created")
	yes := addYesFlag(cmd)
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		return a.uninstallCmd(cmd.Context(), *purge, *yes)
	}
	return cmd
}

func mcpPeerCommand(account, exe string) bool {
	reg := uninstallMCPLookupFn(account)
	if reg.command == "" {
		return false
	}
	if mcpCommandNames(reg.command, exe) {
		return true
	}
	client, err := progname.ClientBinary(exe)
	return err == nil && mcpCommandNames(reg.command, client)
}

func installationBinary(opts service.Options, account, exe string) (string, bool) {
	defaultPath := defaultInstallPath(opts)
	if !samePath(exe, defaultPath) && !samePath(exe, rootedPath(opts, defaultPath)) {
		return "", false
	}
	if mcpPeerCommand(account, exe) {
		return resolvePath(exe), true
	}
	if mcpPeerCommand(account, defaultPath) {
		return resolvePath(defaultPath), true
	}
	return "", false
}

func samePath(a, b string) bool {
	return filepath.Clean(a) == filepath.Clean(b)
}

func defaultInstallPath(opts service.Options) string {
	if opts.Level == service.LevelSystem {
		return "/usr/local/bin/peers"
	}
	return filepath.Join(opts.Home, ".local", "bin", "peers")
}

func defaultLookupPeerMCP(account string) mcpRegistration {
	return lookupPeerMCP(runMCPCommand, account)
}

func defaultRemoveMCPRegistration(account string, binaries []string) (string, error) {
	return removeMCPRegistration(runMCPCommand, account, binaries)
}

func defaultRemoveCodexRegistration(account string, binaries []string) (string, error) {
	return removeCodexRegistration(runMCPCommand, account, binaries)
}

func runMCPCommand(name string, args ...string) ([]byte, error) {
	return exec.Command(name, args...).CombinedOutput()
}

func (a *app) uninstallCmd(ctx context.Context, purge, yes bool) error {
	userOpts, err := uninstallOptionsFn(service.LevelUser)
	if err != nil {
		return uninstallError("cannot determine the options", err)
	}
	if !filepath.IsAbs(userOpts.Home) {
		return uninstallError("cannot determine the options",
			fmt.Errorf("the home directory %q is not an absolute path", userOpts.Home))
	}
	systemOpts, err := uninstallOptionsFn(service.LevelSystem)
	if err != nil {
		return uninstallError("cannot determine the options", err)
	}

	if a.deps.euid() == 0 {
		return a.uninstallAsRoot(ctx, systemOpts, purge, yes)
	}
	return a.uninstallAsAccount(ctx, userOpts, systemOpts, purge, yes)
}

func (a *app) uninstallAsRoot(ctx context.Context, opts service.Options, purge, yes bool) error {
	noServiceBinary := ""
	installed, err := uninstallInstalledFn(opts)
	if err != nil {
		return uninstallError("cannot inspect the installation", err)
	}
	if !installed {
		exe, err := uninstallExecutableFn()
		if err != nil {
			return uninstallError("cannot locate the executable", err)
		}
		accounts := []string{""}
		if user := uninstallGetenvFn("SUDO_USER"); user != "" && user != "root" {
			accounts = append(accounts, user)
		}
		for _, account := range accounts {
			if binary, ok := installationBinary(opts, account, exe); ok {
				noServiceBinary = binary
				installed = true
				break
			}
		}
	}
	if !installed {
		_, _ = fmt.Fprintln(a.stdout, "peers is not installed")
		return nil
	}
	return a.uninstallLevel(ctx, opts, true, purge, yes, noServiceBinary)
}

func (a *app) uninstallAsAccount(ctx context.Context, userOpts, systemOpts service.Options, purge, yes bool) error {
	noServiceBinary := ""
	installed, err := uninstallInstalledFn(userOpts)
	if err != nil {
		return uninstallError("cannot inspect the installation", err)
	}
	if !installed {
		exe, err := uninstallExecutableFn()
		if err != nil {
			return uninstallError("cannot locate the executable", err)
		}
		if binary, ok := installationBinary(userOpts, "", exe); ok {
			noServiceBinary = binary
			installed = true
		}
	}
	if installed {
		if purge && !yes && isTerminal(a.stdin) {
			confirmed, err := a.confirm(uninstallPurgePrompt(userDataDir(userOpts)), false)
			if err != nil {
				return uninstallError("cannot confirm the data removal", err)
			}
			if !confirmed {
				_, _ = fmt.Fprintln(a.stdout, "Nothing was removed.")
				return nil
			}
		}
		if err := a.uninstallLevel(ctx, userOpts, false, purge, yes, noServiceBinary); err != nil {
			return err
		}
		if uninstallSystemInstalledCheck(systemOpts) {
			_, _ = fmt.Fprintf(a.stdout, "A system installation is still present; run: %s\n", sudoUninstallCommand(purge))
		}
		return nil
	}

	systemInstalled, err := uninstallInstalledFn(systemOpts)
	if err != nil {
		return uninstallError("cannot inspect the installation", err)
	}
	if purge && userDataDirExists(userOpts) {
		return a.purgeAccountData(ctx, userOpts, systemInstalled, yes)
	}
	if !systemInstalled {
		_, _ = fmt.Fprintln(a.stdout, "peers is not installed")
		return nil
	}

	if yes {
		return a.sudoUninstall(ctx, purge, true)
	}
	if isTerminal(a.stdin) {
		confirmed, err := a.confirm(uninstallSystemPrompt, false)
		if err != nil {
			return uninstallError("cannot confirm the system uninstall", err)
		}
		if confirmed {
			// The answer approves only the sudo rerun, so the child asks the
			// data question on the caller's terminal.
			return a.sudoUninstall(ctx, purge, false)
		}
		_, _ = fmt.Fprintf(a.stdout, "Run: %s\n", sudoUninstallCommand(purge))
		return nil
	}
	return fmt.Errorf("only a system installation is present; run: %s", sudoUninstallCommand(purge))
}

// purgeAccountData removes the data of an account with no user-level
// installation, then reruns the system uninstall through sudo when the host
// has one. A purge failure stops the command before the sudo rerun.
func (a *app) purgeAccountData(ctx context.Context, userOpts service.Options, systemInstalled, yes bool) error {
	if !yes {
		if !isTerminal(a.stdin) {
			if systemInstalled {
				return fmt.Errorf("only a system installation is present; run: %s", sudoUninstallCommand(true))
			}
			return errNeedsYes
		}
		confirmed, err := a.confirm(uninstallPurgePrompt(userDataDir(userOpts)), false)
		if err != nil {
			return uninstallError("cannot confirm the data removal", err)
		}
		if !confirmed {
			_, _ = fmt.Fprintln(a.stdout, "Nothing was removed.")
			return nil
		}
	}
	if err := a.purgeLevel(userOpts); err != nil {
		return err
	}
	if !systemInstalled {
		return nil
	}
	if yes {
		return a.sudoUninstall(ctx, true, true)
	}
	confirmed, err := a.confirm(uninstallSystemPrompt, false)
	if err != nil {
		return uninstallError("cannot confirm the system uninstall", err)
	}
	if confirmed {
		return a.sudoUninstall(ctx, true, false)
	}
	_, _ = fmt.Fprintf(a.stdout, "Run: %s\n", sudoUninstallCommand(true))
	return nil
}

// sudoUninstall forwards --yes only when the caller gave it, and runs the
// current executable's path rather than the name on PATH, because sudo's
// secure_path may not contain it.
func (a *app) sudoUninstall(ctx context.Context, purge, yes bool) error {
	exe, err := uninstallExecutableFn()
	if err != nil {
		return uninstallError("cannot locate the executable", err)
	}
	client, err := progname.ClientBinary(exe)
	if err != nil {
		return uninstallError("cannot locate the executable", err)
	}
	args := []string{"uninstall"}
	if purge {
		args = append(args, "--purge")
	}
	if yes {
		args = append(args, "--yes")
	}
	if err := uninstallSudoFn(ctx, client, args, a.stdin, a.stdout, a.stderr); err != nil {
		return uninstallError("cannot run sudo", err)
	}
	return nil
}

func runSudoUninstall(ctx context.Context, exe string, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	cmd := exec.CommandContext(ctx, "sudo", append([]string{exe}, args...)...)
	cmd.Stdin = stdin
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	err := cmd.Run()
	if err == nil {
		return nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return &exitError{code: exitErr.ExitCode()}
	}
	return err
}

func sudoUninstallCommand(purge bool) string {
	command := "sudo peers uninstall"
	if purge {
		command += " --purge"
	}
	return command + " --yes"
}

func (a *app) uninstallLevel(ctx context.Context, opts service.Options, system, purge, yes bool, noServiceBinary string) error {
	_, _ = fmt.Fprintf(a.stdout, "Removing the %s-level installation.\n", opts.Level)

	account := ""
	if system {
		account = uninstallGetenvFn("SUDO_USER")
		if account == "root" {
			account = ""
		}
	}

	// Confirmation comes after the level is known but before anything is read
	// or removed. Without a terminal, a command that would remove data needs
	// --yes and fails before touching anything otherwise.
	purgeData := purge
	if !yes {
		if !isTerminal(a.stdin) {
			return errNeedsYes
		}
		if !purgeData {
			prompt := uninstallRootDataPrompt
			if !system {
				prompt = uninstallAccountDataPrompt(userDataDir(opts))
			}
			confirmed, err := a.confirm(prompt, false)
			if err != nil {
				return uninstallError("cannot confirm the data removal", err)
			}
			purgeData = confirmed
		}
	}

	binaries, brokerBinary, err := a.installationBinaries(opts, account, noServiceBinary)
	if err != nil {
		return err
	}

	// The relay service comes first, then the Broker service.
	relayOpts := kindOptions(opts, service.KindRelay)
	relayResult, err := uninstallServiceFn(relayOpts)
	if err != nil {
		return uninstallError("cannot stop and remove the relay service", err)
	}
	a.printServiceRemoval(relayResult, relayOpts)

	result, err := uninstallServiceFn(opts)
	if err != nil {
		return uninstallError("cannot stop and remove the service", err)
	}
	a.printServiceRemoval(result, opts)

	if len(binaries) == 0 {
		_, _ = fmt.Fprintln(a.stdout, "skipped the peer MCP registration: the installation's binary is unknown")
	} else if system && account == "" {
		_, _ = fmt.Fprintln(a.stdout, "skipped the peer MCP registration; run claude mcp remove -s user peer, codex mcp remove peer, and remove the peer entry from opencode's mcp.servers in each account that registered it")
	} else {
		outcome, err := uninstallMCPFn(account, binaries)
		if err != nil {
			return uninstallError("cannot remove the MCP registration", err)
		}
		_, _ = fmt.Fprintln(a.stdout, outcome)

		// Codex CLI holds a separate registration of the same binary.
		codexOutcome, err := uninstallCodexFn(account, binaries)
		if err != nil {
			return uninstallError("cannot remove the Codex MCP registration", err)
		}
		if codexOutcome != "" {
			_, _ = fmt.Fprintln(a.stdout, codexOutcome)
		}
	}

	if err := a.removeInstallationFiles(opts, system); err != nil {
		return uninstallError("cannot remove the shell completions and man pages", err)
	}

	removedDirs, err := uninstallRemoveRuntimeDirFn(opts)
	if err != nil {
		return uninstallError("cannot remove the runtime directory", err)
	}
	if len(removedDirs) == 0 {
		_, _ = fmt.Fprintln(a.stdout, "the runtime directory was already gone")
	}
	for _, path := range removedDirs {
		_, _ = fmt.Fprintf(a.stdout, "removed %s\n", path)
	}

	if purgeData {
		if err := a.purgeLevel(opts); err != nil {
			return err
		}
	} else {
		_, _ = fmt.Fprintf(a.stdout, "kept configuration, data and logs: %s\n", strings.Join(keptPaths(opts), ", "))
	}

	if system {
		accounts, err := uninstallOtherAccountsFn(opts)
		if err != nil {
			return uninstallError("cannot list other accounts' Brokers", err)
		}
		if len(accounts) > 0 {
			_, _ = fmt.Fprintf(a.stdout, "Other accounts run a user Broker: %s.\n", strings.Join(accounts, ", "))
			if brokerBinary != "" {
				_, _ = fmt.Fprintf(a.stdout, "Their Brokers will fail to start after %s is removed.\n", brokerBinary)
			} else {
				_, _ = fmt.Fprintln(a.stdout, "Their Brokers may fail to start if the shared binary is removed.")
			}
		}
	}

	for _, binary := range binaries {
		if err := a.removeServiceBinary(opts, system, binary); err != nil {
			return uninstallError("cannot remove the binary", err)
		}
	}

	if system {
		_, _ = fmt.Fprintln(a.stdout, "each account that registered the peer MCP server must remove it with: claude mcp remove -s user peer, codex mcp remove peer, and remove the peer entry from opencode's mcp.servers")
	}
	return nil
}

func (a *app) installationBinaries(opts service.Options, account, noServiceBinary string) (binaries []string, brokerBinary string, err error) {
	if noServiceBinary != "" {
		return []string{noServiceBinary}, noServiceBinary, nil
	}
	for _, kind := range []service.Kind{service.KindBroker, service.KindRelay} {
		path, ok, err := uninstallServiceBinaryFn(kindOptions(opts, kind))
		if err != nil {
			return nil, "", uninstallError("cannot read the service definition", err)
		}
		if !ok {
			continue
		}
		// Only a program-name link is resolved to the client binary behind it.
		// A definition naming a legacy path is used as it is, so a link there
		// is removed itself and its target kept.
		client := path
		if path != "" {
			if resolved, err := progname.ClientBinary(rootedPath(opts, path)); err == nil {
				client = unrootedPath(opts, resolved)
			}
		}
		if kind == service.KindBroker {
			brokerBinary = client
		}
		binaries = appendUniquePath(binaries, client)
	}
	if len(binaries) > 0 {
		if brokerBinary == "" {
			brokerBinary = binaries[0]
		}
		return binaries, brokerBinary, nil
	}
	exe, err := uninstallExecutableFn()
	if err != nil {
		return nil, "", uninstallError("cannot locate the executable", err)
	}
	if candidate, ok := installationBinary(opts, account, exe); ok {
		return []string{candidate}, candidate, nil
	}
	_, _ = fmt.Fprintf(a.stdout, "kept the running executable %s: it is not the installation binary at %s\n",
		exe, defaultInstallPath(opts))
	return nil, "", nil
}

// unrootedPath maps a path under opts.Root back to the path a definition or a
// user names, so a resolved link is reported and re-rooted like the paths it
// came from. A root that is itself reached through a symbolic link is compared
// in its resolved spelling too.
func unrootedPath(opts service.Options, path string) string {
	if opts.Root == "" {
		return path
	}
	roots := []string{opts.Root}
	if resolved, err := filepath.EvalSymlinks(opts.Root); err == nil && resolved != opts.Root {
		roots = append(roots, resolved)
	}
	for _, root := range roots {
		rel, err := filepath.Rel(root, path)
		if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			continue
		}
		return string(filepath.Separator) + rel
	}
	return path
}

func appendUniquePath(paths []string, path string) []string {
	for _, existing := range paths {
		if existing == path {
			return paths
		}
	}
	return append(paths, path)
}

// removeInstallationFiles deletes the shell completion files the install script
// wrote for the level and, for a system installation, this project's man pages.
// A completion is removed only when its content carries cobra's marker for its
// own program; any other file or a directory at those paths is kept, and every
// removed and kept path is reported. A path that is already gone is not an error.
func (a *app) removeInstallationFiles(opts service.Options, system bool) error {
	for _, file := range completionFiles(opts, system) {
		if err := a.removeCompletion(file.path, file.name); err != nil {
			return err
		}
	}
	if system {
		// The client's pages are in man section 1 and the service programs'
		// pages in section 8. The narrow patterns keep another program's man
		// page such as peerstat.1.
		for _, pages := range []struct {
			dir      string
			patterns []string
		}{
			{"/usr/local/share/man/man1", []string{"peers.1", "peers-*.1"}},
			{"/usr/local/share/man/man8", []string{"peers-*.8"}},
		} {
			for _, pattern := range pages.patterns {
				glob := filepath.Join(rootedPath(opts, pages.dir), pattern)
				found, err := filepath.Glob(glob)
				if err != nil {
					return fmt.Errorf("cannot list %s: %w", glob, err)
				}
				for _, path := range found {
					if err := a.removeInstallationFile(path); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func (a *app) removeCompletion(path, name string) error {
	info, err := os.Lstat(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("cannot inspect %s: %w", path, err)
	}
	if info.IsDir() {
		_, _ = fmt.Fprintf(a.stdout, "kept %s: it is a directory\n", path)
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("cannot read %s: %w", path, err)
	}
	if !generatedCompletion(data, name) {
		_, _ = fmt.Fprintf(a.stdout, "kept %s: it was not written by peers\n", path)
		return nil
	}
	return a.removeInstallationFile(path)
}

// generatedCompletion reports whether data is cobra's completion for name. The
// marker is compared with the whole trimmed line, so the marker for peers does
// not match a peers-broker file and the reverse; the padding cobra writes after
// a bash or fish name is allowed.
func generatedCompletion(data []byte, name string) bool {
	markers := []string{
		"# bash completion V2 for " + name,
		"#compdef " + name,
		"# fish completion for " + name,
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		for _, marker := range markers {
			if line == marker || strings.HasPrefix(line, marker+" ") {
				return true
			}
		}
	}
	return false
}

func (a *app) removeInstallationFile(path string) error {
	info, err := os.Lstat(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("cannot inspect %s: %w", path, err)
	}
	if info.IsDir() {
		_, _ = fmt.Fprintf(a.stdout, "kept %s: it is a directory\n", path)
		return nil
	}
	if err := os.Remove(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("cannot remove %s: %w", path, err)
	}
	_, _ = fmt.Fprintf(a.stdout, "removed %s\n", path)
	return nil
}

// completionFile is one completion path the install script writes and the
// program name whose marker identifies its content.
type completionFile struct {
	path string
	name string
}

// The user installation never writes the zsh completion, so a user-level
// uninstall never removes it.
func completionFiles(opts service.Options, system bool) []completionFile {
	names := []string{progname.Client, progname.Broker, progname.Relay}
	var files []completionFile
	if system {
		for _, name := range names {
			files = append(files,
				completionFile{rootedPath(opts, "/usr/local/share/bash-completion/completions/"+name), name},
				completionFile{rootedPath(opts, "/usr/local/share/zsh/site-functions/_"+name), name},
				completionFile{rootedPath(opts, "/usr/local/share/fish/vendor_completions.d/"+name+".fish"), name},
			)
		}
		return files
	}
	for _, name := range names {
		files = append(files,
			completionFile{rootedPath(opts, filepath.Join(opts.Home, ".local", "share", "bash-completion", "completions", name)), name},
			completionFile{rootedPath(opts, filepath.Join(opts.Home, ".config", "fish", "completions", name+".fish")), name},
		)
	}
	return files
}

// serviceBinaryNoun names what a kept line reports. A path carrying a
// program-name is a link that could not be resolved to the client binary, so it
// is called a link and no links beside it are left to mention; any other path is
// the client binary, whose program-name links are kept with it.
func serviceBinaryNoun(binary string) (noun, linksSuffix string) {
	switch filepath.Base(binary) {
	case progname.Broker, progname.Relay:
		return "link", ""
	}
	return "binary", "; its links are kept"
}

func (a *app) removeServiceBinary(opts service.Options, system bool, binary string) error {
	path := rootedPath(opts, binary)
	if _, err := os.Lstat(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			_, _ = fmt.Fprintf(a.stdout, "the binary %s was already gone\n", binary)
			return nil
		}
		return fmt.Errorf("cannot inspect %s: %w", binary, err)
	}
	if reason := serviceBinaryIdentity(opts, binary); reason != "" {
		noun, links := serviceBinaryNoun(binary)
		_, _ = fmt.Fprintf(a.stdout, "kept the %s %s: %s%s\n", noun, binary, reason, links)
		return nil
	}
	if !system {
		uid, err := uninstallFileOwnerFn(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				_, _ = fmt.Fprintf(a.stdout, "the binary %s was already gone\n", binary)
				return nil
			}
			return fmt.Errorf("cannot inspect %s: %w", binary, err)
		}
		if uid != uint32(opts.EUID) {
			noun, links := serviceBinaryNoun(binary)
			_, _ = fmt.Fprintf(a.stdout, "kept the %s %s: it belongs to another account%s\n", noun, binary, links)
			return nil
		}
	}
	if err := a.removeProgramNameLinks(opts, system, binary); err != nil {
		return err
	}
	if err := uninstallRemoveFileFn(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			_, _ = fmt.Fprintf(a.stdout, "the binary %s was already gone\n", binary)
			return nil
		}
		return fmt.Errorf("cannot remove %s: %w", binary, err)
	}
	_, _ = fmt.Fprintf(a.stdout, "removed the binary %s\n", binary)
	return nil
}

// removeProgramNameLinks removes the peers-broker and peers-relay links beside
// clientBinary that resolve to it, before the binary itself goes. A name that
// is absent is skipped; a regular file, a directory and a link to another file
// are kept, so a name is only removed when it is a link to this binary.
// Removal is never recursive.
func (a *app) removeProgramNameLinks(opts service.Options, system bool, clientBinary string) error {
	clientPath := rootedPath(opts, clientBinary)
	clientInfo, err := os.Stat(clientPath)
	if err != nil {
		return fmt.Errorf("cannot inspect %s: %w", clientBinary, err)
	}
	dir := filepath.Dir(clientBinary)
	for _, name := range []string{progname.Broker, progname.Relay} {
		display := filepath.Join(dir, name)
		path := rootedPath(opts, display)
		info, err := os.Lstat(path)
		switch {
		case errors.Is(err, os.ErrNotExist):
			continue
		case err != nil:
			return fmt.Errorf("cannot inspect %s: %w", display, err)
		}
		remove := false
		// The client binary exists here, so a link that does not resolve to a
		// file cannot be a link to this binary and is kept below.
		if info.Mode()&os.ModeSymlink != 0 {
			if target, err := os.Stat(path); err == nil {
				remove = os.SameFile(clientInfo, target)
			}
		}
		if !remove {
			_, _ = fmt.Fprintf(a.stdout, "kept %s: it is not a link to %s\n", display, clientBinary)
			continue
		}
		if !system {
			uid, err := uninstallFileOwnerFn(path)
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				return fmt.Errorf("cannot inspect %s: %w", display, err)
			}
			if uid != uint32(opts.EUID) {
				_, _ = fmt.Fprintf(a.stdout, "kept %s: it belongs to another account\n", display)
				continue
			}
		}
		if err := uninstallRemoveFileFn(path); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("cannot remove %s: %w", display, err)
		}
		_, _ = fmt.Fprintf(a.stdout, "removed the link %s\n", display)
	}
	return nil
}

// serviceBinaryIdentity returns why binary is not this installation's peers
// binary, or an empty string when it is. A file qualifies only by the name
// peers and by being the running executable; nothing else is deleted with
// root's permission, and an unrelated file is never executed to find out.
func serviceBinaryIdentity(opts service.Options, binary string) string {
	manual := "remove it manually with: rm " + binary
	if !filepath.IsAbs(binary) {
		return "it is not an absolute path; " + manual
	}
	if filepath.Base(binary) != progname.Client {
		return "its name is not peers; " + manual
	}
	path := rootedPath(opts, binary)
	info, err := os.Stat(path)
	if err != nil {
		return "it could not be inspected: " + err.Error() + "; " + manual
	}
	if exe, err := uninstallExecutableFn(); err == nil {
		// os.Stat follows a symbolic link, so a program-name link is compared
		// by the file it resolves to without resolving it first.
		if exeInfo, err := os.Stat(exe); err == nil && os.SameFile(info, exeInfo) {
			return ""
		}
	}
	return "it is not this peers binary; " + manual
}

// purgeLevel removes the data PurgeData lists for opts' level and, after the
// call returns, prints each result before reporting a purge failure.
func (a *app) purgeLevel(opts service.Options) error {
	// The relay account and group are named by the relay hook, so a purge can
	// remove only what the installation recorded creating.
	opts.Relay = bindRelayHooks(opts.Relay, opts.Home)
	removed, err := uninstallPurgeDataFn(opts)
	for _, entry := range removed {
		switch {
		case strings.HasPrefix(entry, "kept "):
			_, _ = fmt.Fprintln(a.stdout, entry)
		case strings.HasPrefix(entry, "link "):
			_, _ = fmt.Fprintf(a.stdout, "removed the %s\n", entry)
		default:
			_, _ = fmt.Fprintf(a.stdout, "removed %s\n", entry)
		}
	}
	if err != nil {
		return uninstallError("cannot remove the data", err)
	}
	if len(removed) == 0 {
		_, _ = fmt.Fprintln(a.stdout, "no configuration, data or logs were present")
	}
	return nil
}

func userDataDir(opts service.Options) string {
	return filepath.Join(opts.Home, ".peers")
}

func userDataDirExists(opts service.Options) bool {
	_, err := os.Lstat(rootedPath(opts, userDataDir(opts)))
	return err == nil || !errors.Is(err, os.ErrNotExist)
}

func keptPaths(opts service.Options) []string {
	var paths []string
	if opts.Level == service.LevelSystem {
		paths = append(paths, "/etc/peers", "/var/lib/peers")
		if opts.GOOS == "darwin" {
			paths = append(paths, "/var/log/peers")
		} else {
			paths = append(paths, "/var/log/peers/audit.log")
		}
		return paths
	}
	paths = append(paths, filepath.Join(opts.Home, ".peers"))
	if opts.GOOS == "darwin" {
		paths = append(paths, filepath.Join(opts.Home, "Library", "Logs", "peers"))
	}
	return paths
}

func rootedPath(opts service.Options, path string) string {
	if opts.Root == "" {
		return path
	}
	return filepath.Join(opts.Root, path)
}

func resolvePath(path string) string {
	if resolved, err := uninstallEvalSymlinksFn(path); err == nil {
		return resolved
	}
	return path
}

func fileOwner(path string) (uint32, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return 0, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, fmt.Errorf("no owner information for %s", path)
	}
	return st.Uid, nil
}

func uninstallError(step string, err error) error {
	return fmt.Errorf("%s: %w", step, err)
}
