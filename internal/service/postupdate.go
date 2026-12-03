package service

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/procsig"
)

const (
	// LaunchdHelperLogName is the file in the level's service log directory
	// that receives the detached helper's output.
	LaunchdHelperLogName = "post-update.log"

	launchdHelperWaitBound = 60 * time.Second

	processExitPollInterval = 100 * time.Millisecond
)

// ExecutableID identifies an executable by the device and inode of its file.
type ExecutableID struct {
	// Dev is the device number of the file.
	Dev uint64
	// Ino is the inode number of the file.
	Ino uint64
}

type savedUnit struct {
	exists  bool
	content []byte
	mode    fs.FileMode
}

// PostUpdate rewrites the service definition of opts' level in this binary's
// format without restarting the Broker; only the main unit file or plist is
// replaced, so systemd drop-ins and a plist's EnvironmentVariables survive.
// Linux reloads synchronously and macOS starts a detached helper. A failed
// reload restores the main unit file and reports the restore in the error.
func PostUpdate(opts Options) error {
	if err := checkPlatform(opts, "update the service definition"); err != nil {
		return err
	}

	path, err := unitPath(opts)
	if err != nil {
		return err
	}
	// Resolve the launchd domain before writing, so a missing domain fails
	// without leaving a half-applied definition behind.
	domain := ""
	if opts.GOOS == "darwin" {
		domain, err = launchdDomain(opts)
		if err != nil {
			return err
		}
	}

	saved, err := saveUnit(opts, path)
	if err != nil {
		return err
	}
	if _, err := writeUnit(opts); err != nil {
		return err
	}

	if opts.GOOS == "linux" {
		var res Result
		if err := runSystemctlCommand(opts, &res, "daemon-reload"); err != nil {
			return restoreAfterFailure(opts, path, saved, err)
		}
		return nil
	}
	if err := startLaunchdReload(opts, domain, path); err != nil {
		return restoreAfterFailure(opts, path, saved, err)
	}
	return nil
}

func restoreAfterFailure(opts Options, path string, saved savedUnit, cause error) error {
	if err := restoreUnit(opts, path, saved); err != nil {
		auditUnitRestoreFailure(opts, err)
		return fmt.Errorf("%w; %v", cause, err)
	}
	return fmt.Errorf("%w; the previous service definition was restored", cause)
}

func saveUnit(opts Options, path string) (savedUnit, error) {
	fsPath := rooted(opts, path)
	info, err := os.Stat(fsPath)
	if errors.Is(err, fs.ErrNotExist) {
		return savedUnit{}, nil
	}
	if err != nil {
		return savedUnit{}, fmt.Errorf("cannot inspect %s before rewriting it: %w", path, err)
	}
	content, err := os.ReadFile(fsPath)
	if err != nil {
		return savedUnit{}, fmt.Errorf("cannot read %s before rewriting it: %w", path, err)
	}
	return savedUnit{exists: true, content: content, mode: info.Mode().Perm()}, nil
}

func restoreUnit(opts Options, path string, saved savedUnit) error {
	fsPath := rooted(opts, path)
	if saved.exists {
		if err := writeFileAtomic(fsPath, string(saved.content), saved.mode); err != nil {
			return fmt.Errorf("the service definition could not be restored: %w", err)
		}
	} else if err := os.Remove(fsPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("the service definition could not be restored: %w", err)
	}
	if opts.GOOS == "linux" {
		var res Result
		if err := runSystemctlCommand(opts, &res, "daemon-reload"); err != nil {
			return fmt.Errorf("the service definition was restored but the service manager did not reload it: %w", err)
		}
	}
	return nil
}

func auditUnitRestoreFailure(opts Options, cause error) {
	_ = config.AppendAudit(rooted(opts, auditLogPath(opts)), config.Event{
		Event:  config.EventUpdateFailed,
		Detail: cause.Error(),
	})
}

// savedDefinition is one definition file as SaveDefinitions or
// RewriteDefinitions read it before a change.
type savedDefinition struct {
	path    string
	content []byte
	mode    fs.FileMode
}

// Saved holds the definitions of one level as SaveDefinitions read them. The
// zero value restores nothing.
type Saved struct {
	opts  Options
	files []savedDefinition
}

// SaveDefinitions reads the bytes and mode of every definition installed at
// opts' level. A kind with no definition file is not recorded, so restoring
// leaves it as it is.
func SaveDefinitions(opts Options) (Saved, error) {
	if err := checkPlatform(opts, "save the service definitions"); err != nil {
		return Saved{}, err
	}
	paths, err := definitionPaths(opts)
	if err != nil {
		return Saved{}, err
	}
	saved := Saved{opts: opts}
	for _, path := range paths {
		unit, err := saveUnit(opts, path)
		if err != nil {
			return Saved{}, err
		}
		if !unit.exists {
			continue
		}
		saved.files = append(saved.files, savedDefinition{path: path, content: unit.content, mode: unit.mode})
	}
	return saved, nil
}

// Restore writes every saved definition back through a temporary file and
// rename, keeping its mode, and then reloads the unit database on Linux. It
// attempts every file even after one fails. The result is nil or a
// *RestoreError.
func (s Saved) Restore() error {
	var (
		failed   []string
		firstErr error
	)
	for _, file := range s.files {
		if err := writeFileAtomic(rooted(s.opts, file.path), string(file.content), file.mode); err != nil {
			failed = append(failed, file.path)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	var reloadErr error
	if s.opts.GOOS == "linux" && len(s.files) > 0 {
		var res Result
		reloadErr = runSystemctlCommand(s.opts, &res, "daemon-reload")
	}
	if firstErr == nil && reloadErr == nil {
		return nil
	}
	return &RestoreError{Paths: failed, Reload: reloadErr, Err: firstErr}
}

// RestoreError reports what a Saved.Restore could not do.
type RestoreError struct {
	// Paths lists the definitions that could not be written back, each with
	// its path.
	Paths []string
	// Reload is the Linux failure to reload the unit database after writing
	// the definitions back; nil otherwise.
	Reload error
	// Err is the first write error; nil when only Reload failed.
	Err error
}

func (e *RestoreError) Error() string {
	switch {
	case len(e.Paths) > 0 && e.Reload != nil:
		return fmt.Sprintf("the service definitions at %s could not be restored: %v; the service manager did not reload them: %v", strings.Join(e.Paths, ", "), e.Err, e.Reload)
	case len(e.Paths) > 0:
		return fmt.Sprintf("the service definitions at %s could not be restored: %v", strings.Join(e.Paths, ", "), e.Err)
	default:
		return fmt.Sprintf("the service manager did not reload the restored service definitions: %v", e.Reload)
	}
}

// RewriteDefinitions rewrites every definition installed at opts' level in
// this binary's format, naming opts.Exe. It keeps a definition's mode, carries
// over a plist's EnvironmentVariables, and creates nothing for a kind with no
// definition file. On Linux it then runs daemon-reload; on macOS it runs no
// launchctl command. Any failure restores every file already rewritten, reloads
// again on Linux, and returns the first failure with any restore failure
// appended.
func RewriteDefinitions(opts Options) error {
	if err := checkPlatform(opts, "rewrite the service definition"); err != nil {
		return err
	}
	paths, err := definitionPaths(opts)
	if err != nil {
		return err
	}

	var rewritten []savedDefinition
	for _, path := range paths {
		unit, err := saveUnit(opts, path)
		if err != nil {
			return err
		}
		if !unit.exists {
			continue
		}
		content, err := definitionContent(opts, path)
		if err != nil {
			return rollBackRewrite(opts, rewritten, err)
		}
		if err := writeFileAtomic(rooted(opts, path), content, unit.mode); err != nil {
			return rollBackRewrite(opts, rewritten, err)
		}
		rewritten = append(rewritten, savedDefinition{path: path, content: unit.content, mode: unit.mode})
	}

	if opts.GOOS == "linux" {
		var res Result
		if err := runSystemctlCommand(opts, &res, "daemon-reload"); err != nil {
			return rollBackRewrite(opts, rewritten, err)
		}
	}
	return nil
}

func rollBackRewrite(opts Options, rewritten []savedDefinition, cause error) error {
	if len(rewritten) == 0 {
		return cause
	}
	var failures []string
	for _, file := range rewritten {
		if err := writeFileAtomic(rooted(opts, file.path), string(file.content), file.mode); err != nil {
			failures = append(failures, fmt.Sprintf("cannot restore %s: %v", file.path, err))
		}
	}
	if opts.GOOS == "linux" {
		var res Result
		if err := runSystemctlCommand(opts, &res, "daemon-reload"); err != nil {
			failures = append(failures, err.Error())
		}
	}
	if len(failures) > 0 {
		return fmt.Errorf("%w; %s", cause, strings.Join(failures, "; "))
	}
	return fmt.Errorf("%w; the previous service definition was restored", cause)
}

// DefinitionsLoaded reports whether the service manager loaded every definition
// installed at opts' level as it is on disk. On Linux each installed unit's
// loaded ExecStart and Environment must equal those its file and drop-ins
// declare; on macOS it returns nil without running a command.
func DefinitionsLoaded(opts Options) error {
	if err := checkPlatform(opts, "check the loaded service definitions"); err != nil {
		return err
	}
	if opts.GOOS != "linux" {
		return nil
	}
	paths, err := definitionPaths(opts)
	if err != nil {
		return err
	}
	for _, path := range paths {
		exists, err := serviceFileExists(opts, path)
		if err != nil {
			return err
		}
		if !exists {
			continue
		}
		want, err := declaredUnit(opts, path)
		if err != nil {
			return err
		}
		args := systemdArgs(opts, "show", UnitName, "-p", "ExecStart", "-p", "Environment")
		out, err := opts.Run("systemctl", args...)
		if err != nil {
			return commandError("cannot run systemctl "+strings.Join(args, " "), out, err)
		}
		got := loadedUnit(string(out))
		if !slices.Equal(got.execStart, want.execStart) {
			return fmt.Errorf("the service manager has not loaded the rewritten definition of %s: ExecStart is %q, want %q", UnitName, strings.Join(got.execStart, " "), strings.Join(want.execStart, " "))
		}
		if !maps.Equal(got.environment, want.environment) {
			return fmt.Errorf("the service manager has not loaded the rewritten definition of %s: Environment is %q, want %q", UnitName, formatEnvironment(got.environment), formatEnvironment(want.environment))
		}
	}
	return nil
}

// unitDefinition is the command and environment a unit file and its drop-ins
// declare, or those systemd reports it loaded.
type unitDefinition struct {
	execStart   []string
	environment map[string]string
}

// declaredUnit reads the definition at path and its drop-ins and returns the
// ExecStart and Environment they declare. ExecStart comes from the unit file;
// Environment is merged across the file and its drop-ins in name order, the
// later assignment of a name winning.
func declaredUnit(opts Options, path string) (unitDefinition, error) {
	base, err := os.ReadFile(rooted(opts, path))
	if err != nil {
		return unitDefinition{}, fmt.Errorf("cannot read %s to check the loaded definition: %w", path, err)
	}
	declared := unitDefinition{environment: map[string]string{}}
	declared.execStart = declaredExecStart(string(base))
	declared.applyEnvironment(string(base))

	dropinDir := filepath.Join(filepath.Dir(path), UnitName+".d")
	entries, err := os.ReadDir(rooted(opts, dropinDir))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return unitDefinition{}, fmt.Errorf("cannot read the drop-ins of %s: %w", path, err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".conf") {
			continue
		}
		dropin := filepath.Join(dropinDir, entry.Name())
		data, err := os.ReadFile(rooted(opts, dropin))
		if err != nil {
			return unitDefinition{}, fmt.Errorf("cannot read the drop-in %s: %w", dropin, err)
		}
		declared.applyEnvironment(string(data))
	}
	return declared, nil
}

// declaredExecStart returns the command of the unit's first ExecStart line.
func declaredExecStart(content string) []string {
	for _, line := range serviceDirectives(content) {
		key, value, ok := strings.Cut(line, "=")
		if !ok || key != "ExecStart" {
			continue
		}
		fields := systemdFields(strings.TrimLeft(strings.TrimSpace(value), "-@+!:"))
		for i := range fields {
			fields[i] = strings.ReplaceAll(strings.ReplaceAll(fields[i], "%%", "%"), "$$", "$")
		}
		return fields
	}
	return nil
}

// applyEnvironment merges the Environment lines of one file into the declared
// environment; an empty assignment clears what earlier files declared.
func (d *unitDefinition) applyEnvironment(content string) {
	for _, line := range serviceDirectives(content) {
		key, value, ok := strings.Cut(line, "=")
		if !ok || key != "Environment" {
			continue
		}
		value = strings.TrimSpace(value)
		if value == "" {
			d.environment = map[string]string{}
			continue
		}
		for _, field := range systemdFields(value) {
			name, val, ok := strings.Cut(field, "=")
			if ok {
				d.environment[name] = val
			}
		}
	}
}

// serviceDirectives returns the non-comment lines of a unit file's [Service]
// section.
func serviceDirectives(content string) []string {
	var lines []string
	inService := false
	for _, raw := range strings.Split(content, "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			inService = line == "[Service]"
			continue
		}
		if inService {
			lines = append(lines, line)
		}
	}
	return lines
}

// loadedUnit parses the ExecStart and Environment properties systemctl show
// printed.
func loadedUnit(out string) unitDefinition {
	loaded := unitDefinition{environment: map[string]string{}}
	for _, line := range strings.Split(out, "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), "=")
		if !ok {
			continue
		}
		switch key {
		case "ExecStart":
			loaded.execStart = loadedExecStart(value)
		case "Environment":
			for _, field := range systemdFields(value) {
				name, val, ok := strings.Cut(field, "=")
				if ok {
					loaded.environment[name] = val
				}
			}
		}
	}
	return loaded
}

// loadedExecStart returns the command of a show ExecStart property, which
// systemd prints as a brace-delimited record such as
// "{ path=/bin/sleep ; argv[]=/bin/sleep 600 ; ... }".
func loadedExecStart(value string) []string {
	var path string
	var argv []string
	for _, part := range strings.Split(value, ";") {
		part = strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(part), "{"), "}"))
		key, val, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		switch strings.TrimSpace(key) {
		case "path":
			path = strings.TrimSpace(val)
		case "argv[]":
			argv = systemdFields(strings.TrimSpace(val))
		}
	}
	if len(argv) > 0 {
		return argv
	}
	if path != "" {
		return []string{path}
	}
	return nil
}

// systemdFields splits one systemd value into fields, honouring quotes and
// backslash escapes as the unit file parser does.
func systemdFields(value string) []string {
	var (
		fields  []string
		field   strings.Builder
		quote   byte
		started bool
	)
	flush := func() {
		if started {
			fields = append(fields, field.String())
			field.Reset()
			started = false
		}
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c == '\\' && quote != '\'' && i+1 < len(value) {
			i++
			field.WriteByte(systemdUnescape(value[i]))
			started = true
			continue
		}
		if quote == 0 && (c == '"' || c == '\'') {
			quote = c
			started = true
			continue
		}
		if quote != 0 && c == quote {
			quote = 0
			started = true
			continue
		}
		if quote == 0 && (c == ' ' || c == '\t') {
			flush()
			continue
		}
		field.WriteByte(c)
		started = true
	}
	flush()
	return fields
}

// formatEnvironment renders an environment the way systemctl show prints it.
func formatEnvironment(environment map[string]string) string {
	names := make([]string, 0, len(environment))
	for name := range environment {
		names = append(names, name)
	}
	sort.Strings(names)
	fields := make([]string, 0, len(names))
	for _, name := range names {
		fields = append(fields, name+"="+environment[name])
	}
	return strings.Join(fields, " ")
}

// definitionPaths lists the definition files of the kinds installed at opts'
// level.
func definitionPaths(opts Options) ([]string, error) {
	path, err := unitPath(opts)
	if err != nil {
		return nil, err
	}
	return []string{path}, nil
}

// definitionContent renders this binary's definition for the kind whose file
// is at path, carrying over a plist's EnvironmentVariables.
func definitionContent(opts Options, path string) (string, error) {
	var (
		content string
		err     error
	)
	switch {
	case opts.GOOS == "linux" && opts.Level != LevelSystem:
		content, err = SystemdUserUnit(opts.Exe)
	case opts.GOOS == "linux" && opts.Level == LevelSystem:
		content, err = SystemdSystemUnit(opts.Exe)
	case opts.GOOS == "darwin" && opts.Level != LevelSystem:
		logPath := filepath.Join(opts.Home, "Library", "Logs", "peers", "broker.log")
		content, err = LaunchAgentPlist(opts.Exe, logPath)
	case opts.GOOS == "darwin" && opts.Level == LevelSystem:
		content, err = LaunchDaemonPlist(opts.Exe)
	default:
		return "", fmt.Errorf("cannot render the service definition on platform %q", opts.GOOS)
	}
	if err != nil {
		return "", err
	}
	if opts.GOOS == "darwin" {
		env, err := plistEnvironment(rooted(opts, path))
		if err != nil {
			return "", fmt.Errorf("cannot read the environment variables of %s: %w", path, err)
		}
		content = withPlistEnvironment(content, env)
	}
	return content, nil
}

func startLaunchdReload(opts Options, domain, plistPath string) error {
	callerPID := os.Getppid()
	if opts.PPID != nil {
		callerPID = opts.PPID()
	}
	exeID, err := executableID(rooted(opts, opts.Exe))
	if err != nil {
		return fmt.Errorf("cannot identify the binary that will reload the service: %w", err)
	}
	logPath, err := launchdHelperLogPath(opts)
	if err != nil {
		return err
	}
	if err := checkLogDir(opts, filepath.Dir(rooted(opts, logPath))); err != nil {
		return err
	}
	logFile, err := os.OpenFile(rooted(opts, logPath), os.O_CREATE|os.O_WRONLY|os.O_APPEND|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return fmt.Errorf("cannot open the post-update log %s: %w", logPath, err)
	}
	stdin, err := os.OpenFile(os.DevNull, os.O_RDONLY, 0)
	if err != nil {
		_ = logFile.Close()
		return fmt.Errorf("cannot open %s for the post-update helper: %w", os.DevNull, err)
	}

	cmd := exec.Command(opts.Exe, "internal", "launchd-reload",
		"--level", opts.Level.String(),
		"--domain", domain,
		"--plist", plistPath,
		"--pid", strconv.Itoa(callerPID),
		"--exe-dev", strconv.FormatUint(exeID.Dev, 10),
		"--exe-ino", strconv.FormatUint(exeID.Ino, 10),
		"--audit", auditLogPath(opts),
	)
	cmd.Stdin = stdin
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = detachedSysProcAttr()

	var startErr error
	if start := opts.StartDetached; start != nil {
		startErr = start(cmd)
	} else {
		// The helper's own pid is not used here: --pid above is the Broker's.
		_, startErr = startDetachedProcess(cmd)
	}
	logCloseErr := logFile.Close()
	stdinCloseErr := stdin.Close()
	if startErr != nil {
		return fmt.Errorf("cannot start the post-update helper: %w", startErr)
	}
	if logCloseErr != nil {
		return fmt.Errorf("cannot close the post-update log %s: %w", logPath, logCloseErr)
	}
	if stdinCloseErr != nil {
		return fmt.Errorf("cannot close %s for the post-update helper: %w", os.DevNull, stdinCloseErr)
	}
	return nil
}

func checkLogDir(opts Options, dir string) error {
	if opts.Owner == nil {
		return fmt.Errorf("cannot inspect the post-update log directory %s", dir)
	}
	uid, mode, err := opts.Owner(dir)
	if err != nil {
		return fmt.Errorf("cannot inspect the post-update log directory %s: %w", dir, err)
	}
	if !mode.IsDir() {
		return fmt.Errorf("cannot use the post-update log directory %s: it is not a directory", dir)
	}
	if want := uint32(opts.EUID); uid != want {
		return fmt.Errorf("cannot use the post-update log directory %s: it is owned by uid %d, want %d", dir, uid, want)
	}
	if mode.Perm()&0o022 != 0 {
		return fmt.Errorf("cannot use the post-update log directory %s: it is writable by group or others (%#o)", dir, mode.Perm())
	}
	return nil
}

// Release sets cmd.Process.Pid to -1, so the pid must be read first and
// returned: kill(-1, sig) signals every process the account may signal.
func startDetachedProcess(cmd *exec.Cmd) (int, error) {
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	pid := cmd.Process.Pid
	if err := cmd.Process.Release(); err != nil {
		return 0, err
	}
	return pid, nil
}

func launchdHelperLogPath(opts Options) (string, error) {
	switch {
	case opts.GOOS != "darwin":
		return "", fmt.Errorf("cannot find a launchd post-update log on %q", opts.GOOS)
	case opts.Level == LevelSystem:
		return filepath.Join(systemLogDir, LaunchdHelperLogName), nil
	case opts.Home == "":
		return "", errors.New("cannot place the post-update log: the user installation needs a home directory")
	default:
		return filepath.Join(opts.Home, "Library", "Logs", "peers", LaunchdHelperLogName), nil
	}
}

// RelaunchOptions returns the Options the detached launchd reload helper needs:
// it runs as the current account, only calls launchctl, and logs to standard
// error, which is the post-update log.
func RelaunchOptions(system bool) Options {
	return Options{
		Level: levelFor(system),
		GOOS:  "darwin",
		EUID:  os.Geteuid(),
		UID:   os.Getuid(),
		Run: func(name string, args ...string) ([]byte, error) {
			return exec.Command(name, args...).CombinedOutput()
		},
		Logf: func(format string, args ...any) {
			_, _ = fmt.Fprintf(os.Stderr, format+"\n", args...)
		},
	}
}

// LaunchdReload is the deferred half of a macOS post-update: it waits for the
// Broker that answered the update to exit, then boots the label out and
// bootstraps the rewritten plist. The wait matters because bootout stops the
// job: reloading before the response is written would tear the Broker down
// while the caller is still waiting, and a child in the job would be stopped
// with it. The update caller already has its success response, so a failure is
// also recorded in the audit log and on standard error, which is the
// post-update log.
//
// It gives up without reloading when the Broker does not exit within
// launchdHelperWaitBound, or when the plist no longer starts the binary that
// started this helper: the update may have rolled back, and bootout would stop
// the Broker still serving the old version. callerPID at or below 1 means no
// Broker is left to wait for, so the reload proceeds at once and pid 1 is never
// signalled.
func LaunchdReload(opts Options, domain, plistPath string, callerPID int, expected ExecutableID, auditPath string) error {
	if callerPID > 1 {
		if err := waitProcessExit(opts, callerPID, launchdHelperWaitBound); err != nil {
			return abandonLaunchdReload(opts, auditPath, fmt.Sprintf(
				"the Broker process %d did not exit within %s, so the service definition was not reloaded: %v",
				callerPID, launchdHelperWaitBound, err))
		}
	}
	if err := plistRunsBinary(opts, plistPath, expected); err != nil {
		return abandonLaunchdReload(opts, auditPath,
			fmt.Sprintf("the service definition was not reloaded: %v", err))
	}
	if err := reloadLaunchd(opts, domain, plistPath); err != nil {
		auditLaunchdFailure(auditPath, "reloading the service definition after the update failed: "+err.Error())
		return err
	}
	return nil
}

func abandonLaunchdReload(opts Options, auditPath, detail string) error {
	logf(opts, "post-update helper: %s", detail)
	auditLaunchdFailure(auditPath, detail)
	return errors.New(detail)
}

func auditLaunchdFailure(auditPath, detail string) {
	if auditPath == "" {
		return
	}
	_ = config.AppendAudit(auditPath, config.Event{
		Event:  config.EventUpdateFailed,
		Detail: "second phase: " + detail,
	})
}

func executableID(path string) (ExecutableID, error) {
	info, err := os.Stat(path)
	if err != nil {
		return ExecutableID{}, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return ExecutableID{}, fmt.Errorf("no file identity for %s", path)
	}
	return ExecutableID{Dev: uint64(st.Dev), Ino: st.Ino}, nil
}

func plistRunsBinary(opts Options, plistPath string, expected ExecutableID) error {
	data, err := os.ReadFile(rooted(opts, plistPath))
	if err != nil {
		return fmt.Errorf("cannot read %s: %w", plistPath, err)
	}
	program, err := launchdProgramPath(data)
	if err != nil {
		return fmt.Errorf("cannot read %s: %w", plistPath, err)
	}
	got, err := executableID(rooted(opts, program))
	if err != nil {
		return fmt.Errorf("cannot inspect the executable %q named by %s: %w", program, plistPath, err)
	}
	if got != expected {
		return fmt.Errorf("the service definition starts %s, which is not the binary that started this helper", program)
	}
	return nil
}

func launchdProgramPath(data []byte) (string, error) {
	dec := xml.NewDecoder(bytes.NewReader(data))
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", err
		}
		start, ok := tok.(xml.StartElement)
		if !ok || start.Name.Local != "key" {
			continue
		}
		var key string
		if err := dec.DecodeElement(&key, &start); err != nil {
			return "", err
		}
		if key != "ProgramArguments" {
			continue
		}
		array, err := nextStartElement(dec)
		if err != nil {
			return "", fmt.Errorf("ProgramArguments is not an array: %w", err)
		}
		if array.Name.Local != "array" {
			return "", errors.New("ProgramArguments is not an array")
		}
		first, err := nextStartElement(dec)
		if err != nil {
			return "", fmt.Errorf("ProgramArguments has no first entry: %w", err)
		}
		if first.Name.Local != "string" {
			return "", errors.New("ProgramArguments has no first entry")
		}
		var program string
		if err := dec.DecodeElement(&program, &first); err != nil {
			return "", err
		}
		return program, nil
	}
	return "", errors.New("no ProgramArguments in the plist")
}

// The decoder reports the whitespace between two elements as character data,
// so a caller that wants the element after a key cannot take the very next
// token.
func nextStartElement(dec *xml.Decoder) (xml.StartElement, error) {
	for {
		tok, err := dec.Token()
		if err != nil {
			return xml.StartElement{}, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			return t, nil
		case xml.EndElement:
			return xml.StartElement{}, fmt.Errorf("unexpected closing element </%s>", t.Name.Local)
		}
	}
}

type plistEnvironmentEntry struct {
	Name  string
	Value string
}

func plistEnvironment(path string) ([]plistEnvironmentEntry, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	entries, err := parsePlistEnvironment(data)
	if err != nil {
		return nil, nil
	}
	return entries, nil
}

func parsePlistEnvironment(data []byte) ([]plistEnvironmentEntry, error) {
	dec := xml.NewDecoder(bytes.NewReader(data))
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		start, ok := tok.(xml.StartElement)
		if !ok || start.Name.Local != "key" {
			continue
		}
		var key string
		if err := dec.DecodeElement(&key, &start); err != nil {
			return nil, err
		}
		if key != "EnvironmentVariables" {
			continue
		}
		dict, err := nextStartElement(dec)
		if err != nil {
			return nil, fmt.Errorf("EnvironmentVariables is not a dictionary: %w", err)
		}
		if dict.Name.Local != "dict" {
			return nil, errors.New("EnvironmentVariables is not a dictionary")
		}
		entries, err := parsePlistStringDict(dec)
		if err != nil {
			return nil, err
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
		return entries, nil
	}
}

func parsePlistStringDict(dec *xml.Decoder) ([]plistEnvironmentEntry, error) {
	var (
		entries []plistEnvironmentEntry
		name    string
		hasName bool
	)
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "key":
				if err := dec.DecodeElement(&name, &t); err != nil {
					return nil, err
				}
				hasName = true
			case "string":
				var value string
				if err := dec.DecodeElement(&value, &t); err != nil {
					return nil, err
				}
				if hasName {
					entries = append(entries, plistEnvironmentEntry{Name: name, Value: value})
					hasName = false
				}
			default:
				if err := dec.Skip(); err != nil {
					return nil, err
				}
				hasName = false
			}
		case xml.EndElement:
			if t.Name.Local == "dict" {
				return entries, nil
			}
		}
	}
}

// A generated entry wins over a kept entry of the same name, so a variable
// this version sets cannot be shadowed by an older value.
func withPlistEnvironment(content string, kept []plistEnvironmentEntry) string {
	generated, err := parsePlistEnvironment([]byte(content))
	if err != nil {
		generated = nil
	}
	merged := mergePlistEnvironment(generated, kept)
	if len(merged) == 0 {
		return content
	}
	if len(generated) > 0 {
		content = removePlistEnvironment(content)
	}
	const documentEnd = "</dict>\n</plist>"
	if !strings.Contains(content, documentEnd) {
		return content
	}
	var block strings.Builder
	block.WriteString("\t<key>EnvironmentVariables</key>\n\t<dict>\n")
	for _, entry := range merged {
		fmt.Fprintf(&block, "\t\t<key>%s</key>\n\t\t<string>%s</string>\n", escapeXML(entry.Name), escapeXML(entry.Value))
	}
	block.WriteString("\t</dict>\n")
	return strings.Replace(content, documentEnd, block.String()+documentEnd, 1)
}

func mergePlistEnvironment(generated, kept []plistEnvironmentEntry) []plistEnvironmentEntry {
	seen := make(map[string]bool, len(generated)+len(kept))
	merged := make([]plistEnvironmentEntry, 0, len(generated)+len(kept))
	for _, list := range [][]plistEnvironmentEntry{generated, kept} {
		for _, entry := range list {
			if seen[entry.Name] {
				continue
			}
			seen[entry.Name] = true
			merged = append(merged, entry)
		}
	}
	sort.Slice(merged, func(i, j int) bool { return merged[i].Name < merged[j].Name })
	return merged
}

func removePlistEnvironment(content string) string {
	dec := xml.NewDecoder(strings.NewReader(content))
	for {
		start := dec.InputOffset()
		tok, err := dec.Token()
		if err != nil {
			return content
		}
		element, ok := tok.(xml.StartElement)
		if !ok || element.Name.Local != "key" {
			continue
		}
		var key string
		if err := dec.DecodeElement(&key, &element); err != nil {
			return content
		}
		if key != "EnvironmentVariables" {
			continue
		}
		dict, err := nextStartElement(dec)
		if err != nil || dict.Name.Local != "dict" {
			return content
		}
		if err := dec.Skip(); err != nil {
			return content
		}
		end := dec.InputOffset()
		prefix := strings.TrimRight(content[:start], " \t")
		return prefix + content[end:]
	}
}

// A bootout that reports the job was not loaded (exit status 3) is not a
// failure. It waits for launchd's asynchronous teardown before bootstrapping,
// and bootstrapService retries launchd's transient exit status 5.
func reloadLaunchd(opts Options, domain, plistPath string) error {
	var res Result
	if err := bootoutService(opts, domain, &res); err != nil {
		return err
	}
	budget := stopBound(opts)
	if err := waitServiceUnloaded(opts, domain, time.Now().Add(budget), budget, unloadAdvice(opts, domain, "peers internal post-update")); err != nil {
		return err
	}

	cmdline := "launchctl bootstrap " + domain + " " + plistPath
	out, err := bootstrapService(opts, domain, plistPath)
	if err != nil {
		return commandError("cannot run "+cmdline, out, err)
	}
	return nil
}

func waitProcessExit(opts Options, pid int, bound time.Duration) error {
	if opts.WaitProcessExit != nil {
		return opts.WaitProcessExit(pid, bound)
	}
	return waitProcessGone(pid, bound)
}

func waitProcessGone(pid int, bound time.Duration) error {
	deadline := time.Now().Add(bound)
	for {
		if processGone(pid) {
			return nil
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("process %d is still running after %s", pid, bound)
		}
		time.Sleep(processExitPollInterval)
	}
}

func processGone(pid int) bool {
	return !procsig.Alive(pid)
}

func logf(opts Options, format string, args ...any) {
	if opts.Logf != nil {
		opts.Logf(format, args...)
	}
}
