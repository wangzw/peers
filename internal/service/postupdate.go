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
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/wangzw/peers/internal/progname"
)

type savedUnit struct {
	exists  bool
	content []byte
	mode    fs.FileMode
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
	slots, err := definitionSlots(opts)
	if err != nil {
		return Saved{}, err
	}
	saved := Saved{opts: opts}
	for _, slot := range slots {
		unit, err := saveUnit(opts, slot.path)
		if err != nil {
			return Saved{}, err
		}
		if !unit.exists {
			continue
		}
		saved.files = append(saved.files, savedDefinition{path: slot.path, content: unit.content, mode: unit.mode})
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

// RewriteDefinitions rewrites the definitions installed at opts' level in this
// binary's format, naming opts.Exe: the Broker's, and the relay's only while
// the level's relay configuration sets relay.address. While it does not, only
// the relay definition's start command is rewritten to the peers-relay link and
// the rest of the file is left byte for byte. It keeps a definition's mode,
// carries over a plist's EnvironmentVariables, and creates nothing for a kind
// with no definition file. It first ensures the program-name links beside
// opts.Exe, on every run. On Linux it then runs daemon-reload; on macOS it runs
// no launchctl command. Any failure restores every file already rewritten,
// reloads again on Linux, and returns the first failure with any restore
// failure appended.
func RewriteDefinitions(opts Options) error {
	if err := checkPlatform(opts, "rewrite the service definition"); err != nil {
		return err
	}
	// The update always runs this step, so the links are ensured before any
	// definition is read, a level without a definition included.
	if err := opts.ensureLinks(opts.Exe); err != nil {
		return err
	}
	slots, err := definitionSlots(opts)
	if err != nil {
		return err
	}

	var rewritten []savedDefinition
	for _, slot := range slots {
		unit, err := saveUnit(opts, slot.path)
		if err != nil {
			return rollBackRewrite(opts, rewritten, err)
		}
		if !unit.exists {
			continue
		}
		var content string
		if slot.kind == KindRelay {
			rewrite, allowedErr := rewriteRelayAllowed(opts)
			if allowedErr != nil {
				return rollBackRewrite(opts, rewritten, allowedErr)
			}
			if rewrite {
				content, err = renderDefinition(opts, slot.kind, slot.path)
			} else {
				content, err = rewriteRelayStartCommand(opts, slot.path, string(unit.content))
			}
		} else {
			content, err = renderDefinition(opts, slot.kind, slot.path)
		}
		if err != nil {
			return rollBackRewrite(opts, rewritten, err)
		}
		if content == string(unit.content) {
			continue
		}
		if err := writeFileAtomic(rooted(opts, slot.path), content, unit.mode); err != nil {
			return rollBackRewrite(opts, rewritten, err)
		}
		rewritten = append(rewritten, savedDefinition{path: slot.path, content: unit.content, mode: unit.mode})
	}

	if opts.GOOS == "linux" {
		var res Result
		if err := runSystemctlCommand(opts, &res, "daemon-reload"); err != nil {
			return rollBackRewrite(opts, rewritten, err)
		}
	}
	return nil
}

// rewriteRelayStartCommand rewrites only the relay definition's start command to
// the peers-relay link beside opts.Exe, leaving every other byte as it is.
func rewriteRelayStartCommand(opts Options, path, content string) (string, error) {
	link := progname.Path(opts.Exe, progname.Relay)
	var (
		out string
		err error
	)
	if opts.GOOS == "darwin" {
		out, err = rewritePlistProgramArguments(content, link)
	} else {
		out, err = rewriteUnitExecStart(content, link)
	}
	if err != nil {
		return "", fmt.Errorf("cannot rewrite the start command of %s: %w", path, err)
	}
	return out, nil
}

// rewriteUnitExecStart replaces the first ExecStart= line of the unit's
// [Service] section, together with the continuation lines it joins, with one
// that runs link, keeping the line's indentation and end of line and every
// other byte. Spaces around the key are ignored.
func rewriteUnitExecStart(content, link string) (string, error) {
	exec, err := systemdExecStart(link)
	if err != nil {
		return "", err
	}
	want := "ExecStart=" + exec + " run"
	lines := strings.SplitAfter(content, "\n")
	var out strings.Builder
	inService := false
	replaced := false
	for i := 0; i < len(lines); i++ {
		raw := lines[i]
		body := strings.TrimSuffix(raw, "\n")
		trimmed := strings.TrimSpace(body)
		switch {
		case trimmed == "[Service]":
			inService = true
		case strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]"):
			inService = false
		case inService && !replaced:
			if key, _, ok := strings.Cut(trimmed, "="); ok && strings.TrimSpace(key) == "ExecStart" {
				indent := body[:len(body)-len(strings.TrimLeft(body, " \t"))]
				// A line that ends with a backslash continues on the next, so the
				// whole continued line is replaced; leaving the continuation
				// behind would put stray text in the unit.
				for continuedLine(lines[i]) && i+1 < len(lines) {
					i++
				}
				out.WriteString(indent + want + lineEnding(lines[i]))
				replaced = true
				continue
			}
		}
		out.WriteString(raw)
	}
	if !replaced {
		return "", errors.New("no ExecStart= line in the [Service] section")
	}
	return out.String(), nil
}

// lineEnding returns the end of line a SplitAfter line carries, "\n" or "".
func lineEnding(raw string) string {
	body := strings.TrimSuffix(raw, "\n")
	return raw[len(body):]
}

// continuedLine reports whether line ends with a backslash, joining it to the
// next line.
func continuedLine(line string) bool {
	body := strings.TrimRight(strings.TrimSuffix(line, "\n"), " \t")
	return strings.HasSuffix(body, "\\")
}

// rewritePlistProgramArguments replaces the ProgramArguments array of the plist
// at content with exactly link and run, keeping every other byte. The link must
// be an absolute path, and only whitespace may sit between the key and the
// array.
func rewritePlistProgramArguments(content, link string) (string, error) {
	if err := validatePath("executable", link); err != nil {
		return "", err
	}
	const key = "<key>ProgramArguments</key>"
	ki := strings.Index(content, key)
	if ki < 0 {
		return "", errors.New("no ProgramArguments key")
	}
	rest := content[ki+len(key):]
	ai := strings.Index(rest, "<array>")
	if ai < 0 {
		return "", errors.New("ProgramArguments is not an array")
	}
	if strings.TrimSpace(rest[:ai]) != "" {
		return "", errors.New("ProgramArguments is not followed by an array")
	}
	inner := rest[ai+len("<array>"):]
	ae := strings.Index(inner, "</array>")
	if ae < 0 {
		return "", errors.New("ProgramArguments array is not closed")
	}
	want := "\n\t\t<string>" + escapeXML(link) + "</string>\n\t\t<string>run</string>\n\t"
	if inner[:ae] == want {
		return content, nil
	}
	prefix := content[:ki+len(key)] + rest[:ai] + "<array>"
	return prefix + want + inner[ae:], nil
}

// rewriteRelayAllowed reports whether the post-update step may rewrite the
// level's relay definition. It may only while the level's relay configuration
// sets relay.address, which it asks through the relay hook AddressSet with the
// level's configuration file. It needs the Paths and AddressSet hooks. A
// configuration that cannot be read or does not parse is reported as false with
// no error, so the step rewrites only the relay definition's start command.
func rewriteRelayAllowed(opts Options) (bool, error) {
	if err := opts.Relay.rewriteHooksError(); err != nil {
		return false, err
	}
	configFile := opts.Relay.Paths(opts.EUID).ConfigFile
	set, err := opts.Relay.AddressSet(rooted(opts, configFile))
	if err != nil {
		return false, nil
	}
	return set, nil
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
	slots, err := definitionSlots(opts)
	if err != nil {
		return err
	}
	for _, slot := range slots {
		exists, err := serviceFileExists(opts, slot.path)
		if err != nil {
			return err
		}
		if !exists {
			continue
		}
		slotOpts := opts
		slotOpts.Kind = slot.kind
		name := DefinitionName(slotOpts)
		want, err := declaredUnit(slotOpts, slot.path)
		if err != nil {
			return err
		}
		args := systemdArgs(opts, "show", name, "-p", "ExecStart", "-p", "Environment")
		out, err := opts.Run("systemctl", args...)
		if err != nil {
			return commandError("cannot run systemctl "+strings.Join(args, " "), out, err)
		}
		got := loadedUnit(string(out))
		if !slices.Equal(got.execStart, want.execStart) {
			return fmt.Errorf("the service manager has not loaded the rewritten definition of %s: ExecStart is %q, want %q", name, strings.Join(got.execStart, " "), strings.Join(want.execStart, " "))
		}
		if !maps.Equal(got.environment, want.environment) {
			return fmt.Errorf("the service manager has not loaded the rewritten definition of %s: Environment is %q, want %q", name, formatEnvironment(got.environment), formatEnvironment(want.environment))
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

	dropinDir := filepath.Join(filepath.Dir(path), DefinitionName(opts)+".d")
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

// definitionSlot is one kind's definition path at a level.
type definitionSlot struct {
	kind Kind
	path string
}

// definitionSlots lists each kind's definition path at opts' level, the
// Broker's first. A slot whose file does not exist is still listed; callers
// skip it.
func definitionSlots(opts Options) ([]definitionSlot, error) {
	kinds := []Kind{KindBroker, KindRelay}
	slots := make([]definitionSlot, 0, len(kinds))
	for _, kind := range kinds {
		kindOpts := opts
		kindOpts.Kind = kind
		path, err := unitPath(kindOpts)
		if err != nil {
			return nil, err
		}
		slots = append(slots, definitionSlot{kind: kind, path: path})
	}
	return slots, nil
}

// definitionContent renders this binary's definition for the kind whose file
// is at path, carrying over a plist's EnvironmentVariables.
func definitionContent(opts Options, path string) (string, error) {
	return renderDefinition(opts, opts.Kind, path)
}

// renderDefinition renders this binary's definition of kind for the level,
// carrying over a plist's EnvironmentVariables.
func renderDefinition(opts Options, kind Kind, path string) (string, error) {
	renderOpts := opts
	renderOpts.Kind = kind
	accountUser, accountGroup := relayAccountNamesFor(opts)
	var (
		content string
		err     error
	)
	switch {
	case opts.GOOS == "linux" && opts.Level != LevelSystem:
		content, err = renderUserUnit(kind, opts.Exe)
	case opts.GOOS == "linux" && opts.Level == LevelSystem:
		content, err = renderSystemUnit(kind, opts.Exe, accountUser, accountGroup)
	case opts.GOOS == "darwin" && opts.Level != LevelSystem:
		logPath := filepath.Join(opts.Home, "Library", "Logs", "peers", runLogName(renderOpts))
		content, err = renderLaunchAgent(kind, opts.Exe, logPath)
	case opts.GOOS == "darwin" && opts.Level == LevelSystem:
		content, err = renderLaunchDaemon(kind, opts.Exe, accountUser, accountGroup)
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
		// The block's line ends after the closing dictionary; dropping that
		// newline too leaves the line before it as the document's last line.
		if end < int64(len(content)) && content[end] == '\n' {
			end++
		}
		prefix := strings.TrimRight(content[:start], " \t")
		return prefix + content[end:]
	}
}
