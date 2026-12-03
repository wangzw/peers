package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/spf13/cobra"
	"golang.org/x/term"

	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/internal/update"
)

// updateLocalTakesEffectHint follows a local replacement; its wording is fixed
// and a change must update the tests.
const updateLocalTakesEffectHint = "The new binary takes effect the next time the Broker starts."

// errSystemLevelNeedsRoot refuses a caller other than root whose binary is the
// one the system-level service definition starts.
var errSystemLevelNeedsRoot = errors.New("the system-level installation is updated as root; run sudo peers update")

// These are test seams for the parts of the update command that reach the
// operating system.
var (
	updateExecutable    = os.Executable
	updateEvalSymlinks  = filepath.EvalSymlinks
	updateNewClient     = func() *http.Client { return &http.Client{Transport: http.DefaultTransport} }
	updateGOOS          = runtime.GOOS
	updateGOARCH        = runtime.GOARCH
	updateSystemOptions = func() (service.Options, error) { return service.DefaultOptions(service.LevelSystem) }
)

func newUpdateCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "update",
		Short:   "Install the latest release of peers",
		GroupID: groupInstall,
		Args:    noPositionalArgs,
	}
	yes := addYesFlag(cmd)
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		return a.updateCmd(cmd.Context(), *yes)
	}
	return cmd
}

func (a *app) updateCmd(ctx context.Context, yes bool) error {
	current := strings.TrimPrefix(a.version, "v")
	if !update.IsReleaseVersion(current) {
		return fmt.Errorf("version %q is not a release build; only release builds can update themselves", a.version)
	}
	if err := a.refuseNonRootSystemInstallation(); err != nil {
		return err
	}

	if !yes {
		confirmed, err := a.confirm(fmt.Sprintf("peers %s is installed. Update to the latest release? [y/N] ", current), false)
		if err != nil {
			return err
		}
		if !confirmed {
			_, _ = fmt.Fprintln(a.stdout, "Update canceled; nothing was changed.")
			return nil
		}
	}

	return a.updateLocal(ctx, current)
}

// refuseNonRootSystemInstallation refuses a caller other than root when its
// binary is the one a system-level service definition starts, because that
// installation is updated only as root. It asks no Broker anything.
func (a *app) refuseNonRootSystemInstallation() error {
	if a.deps.euid() == 0 {
		return nil
	}
	opts, err := updateSystemOptions()
	if err != nil {
		return err
	}
	binary, ok, err := service.ServiceBinary(opts)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	target, err := updateTarget()
	if err != nil {
		return err
	}
	// A definition whose binary cannot be resolved starts no file that is
	// running, so it cannot be the running executable.
	systemBinary, err := updateEvalSymlinks(binary)
	if err != nil {
		return nil
	}
	if systemBinary == target {
		return errSystemLevelNeedsRoot
	}
	return nil
}

// updateLocal replaces this account's binary in place and starts or stops no
// service, which may have been stopped on purpose.
func (a *app) updateLocal(ctx context.Context, current string) error {
	target, err := updateTarget()
	if err != nil {
		return err
	}
	if err := checkTargetDirWritable(filepath.Dir(target)); err != nil {
		// The framework prefixes the first line with the command path; the
		// sudo hint is a separate line.
		return fmt.Errorf("%w\nrun \"sudo peers update\" to update a system installation", err)
	}

	api := a.deps.updateAPIBase()
	client := updateNewClient()
	release, err := a.deps.updateLatest(ctx, client, api)
	if err != nil {
		return err
	}
	if !a.deps.updateNewer(current, release.Version) {
		_, _ = fmt.Fprintf(a.stdout, "peers %s is up to date\n", current)
		return nil
	}

	_, _ = fmt.Fprintf(a.stdout, "peers %s is installed; version %s is available.\n", current, release.Version)
	if release.URL != "" {
		_, _ = fmt.Fprintf(a.stdout, "Release: %s\n", release.URL)
	}

	if err := a.deps.updateApply(ctx, update.ApplyOptions{
		Target:  target,
		Version: release.Version,
		API:     api,
		Client:  client,
		GOOS:    updateGOOS,
		GOARCH:  updateGOARCH,
	}); err != nil {
		return err
	}
	_, _ = fmt.Fprintln(a.stdout, updateLocalTakesEffectHint)
	return nil
}

func updateTarget() (string, error) {
	exe, err := updateExecutable()
	if err != nil {
		return "", fmt.Errorf("cannot locate the executable: %w", err)
	}
	real, err := updateEvalSymlinks(exe)
	if err != nil {
		return "", fmt.Errorf("cannot resolve the executable %q: %w", exe, err)
	}
	return real, nil
}

// checkTargetDirWritable proves the directory will accept the temporary file
// and rename Apply needs, before anything is downloaded.
func checkTargetDirWritable(dir string) error {
	f, err := os.CreateTemp(dir, ".peers-update-check-*")
	if err != nil {
		return fmt.Errorf("cannot write to %s: %w", dir, err)
	}
	name := f.Name()
	closeErr := f.Close()
	removeErr := os.Remove(name)
	if closeErr != nil {
		return fmt.Errorf("cannot write to %s: %w", dir, closeErr)
	}
	if removeErr != nil {
		return fmt.Errorf("cannot remove the probe file in %s: %w", dir, removeErr)
	}
	return nil
}

// isTerminal is a variable so a test can answer a confirmation question without
// a pseudo-terminal.
var isTerminal = func(r io.Reader) bool {
	f, ok := r.(*os.File)
	if !ok {
		return false
	}
	return term.IsTerminal(int(f.Fd()))
}

// readAnswer reads one line from r; end of input before a newline still counts
// as the answer, not an error.
func readAnswer(r io.Reader) (string, error) {
	line, err := bufio.NewReader(r).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	return strings.TrimSpace(line), nil
}

func isYes(answer string) bool {
	return strings.EqualFold(answer, "y") || strings.EqualFold(answer, "yes")
}
