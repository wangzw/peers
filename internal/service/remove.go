package service

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/user"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
)

const (
	systemConfigDir = "/etc/peers"
	systemDataDir   = "/var/lib/peers"
)

// ServiceBinary returns the binary the service definition of opts' kind at its
// level starts: the first field of ExecStart, or the first ProgramArguments
// item. ok is false when there is no definition.
func ServiceBinary(opts Options) (path string, ok bool, err error) {
	defPath, err := unitPath(opts)
	if err != nil {
		return "", false, err
	}
	exists, err := serviceFileExists(opts, defPath)
	if err != nil {
		return "", false, err
	}
	if !exists {
		return "", false, nil
	}
	content, err := os.ReadFile(rooted(opts, defPath))
	if err != nil {
		return "", false, fmt.Errorf("cannot read %s: %w", defPath, err)
	}

	switch opts.GOOS {
	case "linux":
		path, err = systemdExecBinary(string(content), defPath)
	case "darwin":
		path, err = launchdProgramBinary(string(content), defPath)
	default:
		return "", false, fmt.Errorf("cannot read the service definition on platform %q", opts.GOOS)
	}
	if err != nil {
		return "", false, err
	}
	if path == "" {
		return "", false, fmt.Errorf("cannot read %s: it does not name the program the service starts", defPath)
	}
	return path, true, nil
}

func systemdExecBinary(content, defPath string) (string, error) {
	for _, line := range strings.Split(content, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "ExecStart=") {
			continue
		}
		value := strings.TrimSpace(strings.TrimPrefix(line, "ExecStart="))
		// systemd allows a run of prefix characters with special meanings.
		value = strings.TrimLeft(value, "-@+!:")
		field, ok := systemdFirstField(value)
		if !ok || field == "" {
			return "", fmt.Errorf("cannot read %s: the ExecStart line is empty", defPath)
		}
		// systemd escapes its specifier and variable sigils by doubling them.
		field = strings.ReplaceAll(field, "%%", "%")
		field = strings.ReplaceAll(field, "$$", "$")
		return field, nil
	}
	return "", nil
}

func systemdFirstField(line string) (string, bool) {
	var b strings.Builder
	quoted := false
	started := false
	for i := 0; i < len(line); i++ {
		c := line[i]
		if c == '\\' && i+1 < len(line) {
			i++
			b.WriteByte(systemdUnescape(line[i]))
			started = true
			continue
		}
		if c == '"' {
			quoted = !quoted
			started = true
			continue
		}
		if !quoted && (c == ' ' || c == '\t') {
			if started {
				break
			}
			continue
		}
		b.WriteByte(c)
		started = true
	}
	return b.String(), started
}

func systemdUnescape(c byte) byte {
	switch c {
	case 'n':
		return '\n'
	case 't':
		return '\t'
	case 'r':
		return '\r'
	case 's':
		return ' '
	default:
		return c
	}
}

func launchdProgramBinary(content, defPath string) (string, error) {
	dec := xml.NewDecoder(strings.NewReader(content))
	afterKey := false
	inArray := false
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return "", nil
		}
		if err != nil {
			return "", fmt.Errorf("cannot parse %s: %w", defPath, err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "key":
				var text string
				if err := dec.DecodeElement(&text, &t); err != nil {
					return "", fmt.Errorf("cannot parse %s: %w", defPath, err)
				}
				afterKey = strings.TrimSpace(text) == "ProgramArguments"
			case "array":
				if afterKey {
					inArray = true
					afterKey = false
				}
			case "string":
				if !inArray {
					continue
				}
				var text string
				if err := dec.DecodeElement(&text, &t); err != nil {
					return "", fmt.Errorf("cannot parse %s: %w", defPath, err)
				}
				return text, nil
			}
		case xml.EndElement:
			if t.Name.Local == "array" {
				inArray = false
			}
		}
	}
}

// RemoveRuntimeDir removes the runtime directory of opts' level.
func RemoveRuntimeDir(opts Options) ([]string, error) {
	if err := checkPlatform(opts, "remove the runtime directory"); err != nil {
		return nil, err
	}
	dir := filepath.Dir(localSocketPath(opts))
	removed, err := removePath(opts, dir)
	if err != nil {
		return nil, err
	}
	if !removed {
		return nil, nil
	}
	return []string{dir}, nil
}

// PurgeData removes the configuration, data, audit log and service log of opts'
// level, the systemd drop-in directories (peers.service.d and
// peers-relay.service.d), and for the system installation the admin group the
// installation recorded creating. The account data directory is removed last,
// so a purge that fails on an earlier path leaves it for a rerun. removed lists
// the paths removed, "link <path> (its target <target> is kept)" for a symbolic
// link whose target was kept, "group <name>" for a deleted group and "kept
// group <name>: <reason>" for a group left in place; a group that does not
// exist is skipped.
func PurgeData(opts Options) (removed []string, err error) {
	if err := checkPlatform(opts, "purge data"); err != nil {
		return nil, err
	}
	if opts.Level != LevelSystem && !filepath.IsAbs(opts.Home) {
		return nil, fmt.Errorf("cannot purge data: the home directory %q is not an absolute path", opts.Home)
	}

	// Read the group record, the relay account record and the configuration
	// file's owner before anything is removed, because the loop below deletes
	// the data directory holding both records.
	record := ""
	current := ""
	configExists := false
	relayRecord := relayAccountRecord{}
	if opts.Level == LevelSystem {
		record, err = readAdminGroupRecord(opts)
		if err != nil {
			return nil, err
		}
		relayRecord, err = readRelayAccountRecord(opts)
		if err != nil {
			return nil, err
		}
		current, _, configExists, err = currentAdminGroupName(opts)
		if err != nil {
			return nil, err
		}
	}

	// Read the relay data directory relay.data_dir names before anything is
	// removed, because the configuration file that names it is removed with the
	// configuration directory below.
	if entry := keptRelayDataDir(opts); entry != "" {
		removed = append(removed, entry)
	}

	for _, path := range purgePaths(opts) {
		entry, ok, err := removePurgePath(opts, path)
		if err != nil {
			return removed, err
		}
		if ok {
			removed = append(removed, entry)
		}
	}
	if opts.GOOS == "linux" && opts.Level == LevelSystem {
		generations, err := removeSystemAuditGenerations(opts)
		if err != nil {
			return removed, err
		}
		removed = append(removed, generations...)
		if pruned, err := pruneEmptyDir(opts, systemLogDir); err != nil {
			return removed, err
		} else if pruned {
			removed = append(removed, systemLogDir)
		}
	}

	if opts.Level == LevelSystem {
		accountEntries, err := purgeRelayAccount(opts, relayRecord)
		if err != nil {
			return removed, err
		}
		removed = append(removed, accountEntries...)

		deletedName, kept, err := purgeAdminGroup(opts, record, current, configExists)
		if err != nil {
			return removed, err
		}
		if deletedName != "" {
			removed = append(removed, "group "+deletedName)
		}
		if kept != "" {
			removed = append(removed, kept)
		}
	}
	return removed, nil
}

// relayAccountRecord names the relay account and group a peers installation
// created, each empty when this host's record does not name it.
type relayAccountRecord struct {
	account string
	group   string
}

// readRelayAccountRecord reads the relay account record. A missing record
// names neither.
func readRelayAccountRecord(opts Options) (relayAccountRecord, error) {
	data, err := os.ReadFile(rooted(opts, relayAccountRecordPath))
	if errors.Is(err, os.ErrNotExist) {
		return relayAccountRecord{}, nil
	}
	if err != nil {
		return relayAccountRecord{}, fmt.Errorf("cannot read %s: %w", relayAccountRecordPath, err)
	}
	var record relayAccountRecord
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		switch fields[0] {
		case "account":
			record.account = fields[1]
		case "group":
			record.group = fields[1]
		}
	}
	return record, nil
}

// purgeRelayAccount deletes the relay account and group the record names, after
// the relay's directories were removed. A failed deletion is reported as a kept
// entry and does not stop the purge. On Linux userdel removes a primary group
// with the account's name when no other account uses it, so the group is
// decided before userdel runs.
func purgeRelayAccount(opts Options, record relayAccountRecord) ([]string, error) {
	var entries []string

	if record.account != "" {
		user, found, err := lookupRelayAccount(opts, record.account)
		if err != nil {
			entries = append(entries, keptRelayAccountEntry(opts, record.account, err.Error()))
			found = false
		}
		if found {
			keep := false
			if opts.GOOS == "linux" && record.group == "" {
				// userdel would remove the same-named primary group, which this
				// installation did not create. When the group's state is unknown,
				// running userdel might remove it, so the account is kept.
				gid, exists, lookupErr := lookupGroup(opts, record.account)
				switch {
				case lookupErr != nil:
					keep = true
					entries = append(entries, keptRelayAccountEntry(opts, record.account,
						"its primary group "+record.account+" could not be looked up ("+lookupErr.Error()+") and userdel might remove it"))
				case exists && gid == int(user.GID):
					keep = true
					entries = append(entries, keptRelayAccountEntry(opts, record.account,
						"its primary group "+record.account+" existed before the installation and userdel would remove it"))
				}
			}
			if !keep {
				if err := deleteRelayAccount(opts, record.account); err != nil {
					entries = append(entries, keptRelayAccountEntry(opts, record.account, err.Error()))
				} else {
					entries = append(entries, "account "+record.account)
				}
			}
		}
	}

	if record.group != "" {
		_, exists, err := lookupGroup(opts, record.group)
		if err != nil {
			entries = append(entries, keptRelayGroupEntry(opts, record.group, err.Error()))
		} else if !exists {
			// userdel may have removed the group with the account.
			entries = append(entries, "group "+record.group)
		} else if err := deleteRelayGroup(opts, record.group); err != nil {
			entries = append(entries, keptRelayGroupEntry(opts, record.group, err.Error()))
		} else {
			entries = append(entries, "group "+record.group)
		}
	}
	return entries, nil
}

func keptRelayAccountEntry(opts Options, name, reason string) string {
	return fmt.Sprintf("kept account %s: %s; remove it manually with: %s", name, reason, relayAccountDeleteCommand(opts, name))
}

func keptRelayGroupEntry(opts Options, name, reason string) string {
	return fmt.Sprintf("kept group %s: %s; remove it manually with: %s", name, reason, relayGroupDeleteCommand(opts, name))
}

func relayAccountDeleteCommand(opts Options, name string) string {
	if opts.GOOS == "darwin" {
		return "dscl . -delete /Users/" + name
	}
	return "userdel " + name
}

func relayGroupDeleteCommand(opts Options, name string) string {
	if opts.GOOS == "darwin" {
		return "dscl . -delete /Groups/" + name
	}
	return "groupdel " + name
}

func deleteRelayAccount(opts Options, name string) error {
	var argv []string
	if opts.GOOS == "darwin" {
		argv = []string{"dscl", ".", "-delete", "/Users/" + name}
	} else {
		argv = []string{"userdel", name}
	}
	out, err := opts.Run(argv[0], argv[1:]...)
	if err != nil {
		return commandError("cannot run "+strings.Join(argv, " "), out, err)
	}
	return nil
}

func deleteRelayGroup(opts Options, name string) error {
	var argv []string
	if opts.GOOS == "darwin" {
		argv = []string{"dscl", ".", "-delete", "/Groups/" + name}
	} else {
		argv = []string{"groupdel", name}
	}
	out, err := opts.Run(argv[0], argv[1:]...)
	if err != nil {
		return commandError("cannot run "+strings.Join(argv, " "), out, err)
	}
	return nil
}

func purgePaths(opts Options) []string {
	if opts.Level == LevelSystem {
		paths := []string{systemConfigDir, systemDataDir, "/var/lib/peers-relay"}
		switch opts.GOOS {
		case "linux":
			paths = append(paths,
				"/run/peers-relay",
				filepath.Join(systemLogDir, "audit.log"),
				filepath.Join(systemdUnitDir, UnitName+".d"),
				filepath.Join(systemdUnitDir, RelayUnitName+".d"),
			)
		case "darwin":
			paths = append(paths, relayLogDir, systemLogDir)
		}
		return paths
	}
	var paths []string
	if opts.GOOS == "linux" {
		paths = []string{
			filepath.Join(configHome(opts), "systemd", "user", UnitName+".d"),
			filepath.Join(configHome(opts), "systemd", "user", RelayUnitName+".d"),
		}
	} else {
		paths = []string{filepath.Join(opts.Home, "Library", "Logs", "peers")}
	}
	// The data directory comes last: it is the path whose existence makes
	// `peers uninstall --purge` purge again, so a failure on an earlier path
	// leaves a rerun able to finish the purge.
	return append(paths, filepath.Join(opts.Home, ".peers"))
}

// relayConfigFile returns the relay configuration file of opts' level.
func relayConfigFile(opts Options) string {
	if opts.Level == LevelSystem {
		return filepath.Join(systemConfigDir, "relay.yaml")
	}
	return filepath.Join(opts.Home, ".peers", "relay.yaml")
}

// relayDefaultDataDir returns the relay's default data directory at opts'
// level.
func relayDefaultDataDir(opts Options) string {
	if opts.Level == LevelSystem {
		return "/var/lib/peers-relay"
	}
	return filepath.Join(opts.Home, ".peers", "relay")
}

// keptRelayDataDir reads relay.data_dir from the level's relay configuration
// file and returns the entry that keeps a directory the purge does not remove.
// It returns "" when the key is unset, names the default directory or lies under
// a path the purge removes. A hook error becomes the entry that keeps every
// directory the key could name.
func keptRelayDataDir(opts Options) string {
	if opts.Relay.DataDir == nil {
		return ""
	}
	configFile := relayConfigFile(opts)
	dir, set, err := opts.Relay.DataDir(rooted(opts, configFile))
	if err != nil {
		return fmt.Sprintf("kept any relay data directory relay.data_dir names: %s", err)
	}
	if !set || dir == relayDefaultDataDir(opts) {
		return ""
	}
	for _, path := range purgePaths(opts) {
		if dir == path || strings.HasPrefix(dir, path+string(filepath.Separator)) {
			return ""
		}
	}
	return fmt.Sprintf("kept the relay data directory %s: relay.data_dir in %s names it, and --purge removes only %s", dir, configFile, relayDefaultDataDir(opts))
}

// removeSystemAuditGenerations removes each rotated audit file beside the
// system audit log, recognized by the exact name pattern, and describes each
// one as removePurgePath does.
func removeSystemAuditGenerations(opts Options) ([]string, error) {
	dir := rooted(opts, systemLogDir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("cannot inspect %s: %w", systemLogDir, err)
	}
	var removed []string
	for _, entry := range entries {
		if entry.IsDir() || !isAuditGenerationName(entry.Name()) {
			continue
		}
		entryText, ok, err := removePurgePath(opts, filepath.Join(systemLogDir, entry.Name()))
		if err != nil {
			return removed, err
		}
		if ok {
			removed = append(removed, entryText)
		}
	}
	return removed, nil
}

// isAuditGenerationName reports whether name is audit.log followed by a
// generation number without a leading zero.
func isAuditGenerationName(name string) bool {
	const prefix = "audit.log."
	if !strings.HasPrefix(name, prefix) {
		return false
	}
	digits := name[len(prefix):]
	if digits == "" || digits[0] == '0' {
		return false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return false
		}
	}
	return true
}

// removePurgePath removes one purge target, removing only the link when the
// target is a symbolic link, and describes what it did: the path, or
// "link <path> (its target <target> is kept)".
func removePurgePath(opts Options, path string) (entry string, ok bool, err error) {
	rootedPath := rooted(opts, path)
	info, err := os.Lstat(rootedPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("cannot inspect %s: %w", path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		target, err := os.Readlink(rootedPath)
		if err != nil {
			return "", false, fmt.Errorf("cannot read the link %s: %w", path, err)
		}
		if err := os.Remove(rootedPath); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return "", false, nil
			}
			return "", false, fmt.Errorf("cannot remove %s: %w", path, err)
		}
		return "link " + path + " (its target " + target + " is kept)", true, nil
	}
	if err := os.RemoveAll(rootedPath); err != nil {
		return "", false, fmt.Errorf("cannot remove %s: %w", path, err)
	}
	return path, true, nil
}

func removePath(opts Options, path string) (ok bool, err error) {
	rootedPath := rooted(opts, path)
	if _, err := os.Lstat(rootedPath); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("cannot inspect %s: %w", path, err)
	}
	if err := os.RemoveAll(rootedPath); err != nil {
		return false, fmt.Errorf("cannot remove %s: %w", path, err)
	}
	return true, nil
}

func pruneEmptyDir(opts Options, path string) (bool, error) {
	rootedPath := rooted(opts, path)
	entries, err := os.ReadDir(rootedPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("cannot inspect %s: %w", path, err)
	}
	if len(entries) != 0 {
		return false, nil
	}
	if err := os.Remove(rootedPath); err != nil {
		return false, fmt.Errorf("cannot remove %s: %w", path, err)
	}
	return true, nil
}

func readAdminGroupRecord(opts Options) (string, error) {
	path := adminGroupRecordPath
	data, err := os.ReadFile(rooted(opts, path))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", nil
		}
		return "", fmt.Errorf("cannot read %s: %w", path, err)
	}
	return strings.TrimSpace(string(data)), nil
}

func currentAdminGroupName(opts Options) (name string, gid int, exists bool, err error) {
	path := configFilePath(opts)
	info, err := os.Lstat(rooted(opts, path))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", -1, false, nil
		}
		return "", -1, false, fmt.Errorf("cannot inspect %s: %w", path, err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return "", -1, true, fmt.Errorf("cannot read the group owner of %s", path)
	}
	gid = int(st.Gid)
	name, err = groupNameByGID(opts, gid)
	if err != nil {
		return "", gid, true, err
	}
	return name, gid, true, nil
}

func purgeAdminGroup(opts Options, record, current string, configExists bool) (deletedName, kept string, err error) {
	if record == "" {
		name := DefaultAdminGroup
		if configExists {
			if current == "" {
				return "", "", nil
			}
			name = current
		}
		_, exists, err := lookupGroup(opts, name)
		if err != nil {
			return "", "", err
		}
		if !exists {
			return "", "", nil
		}
		return "", keptGroupMessage(opts, name, "the installation did not record creating it"), nil
	}
	if !ValidAdminGroupName(record) {
		return "", keptGroupMessage(opts, record, "the recorded name is not a valid group name"), nil
	}
	if configExists {
		if current == "" {
			return "", keptGroupMessage(opts, record, "the configuration file's group could not be read"), nil
		}
		if current != record {
			return "", keptGroupMessage(opts, record, "the configuration file belongs to group "+current), nil
		}
	}

	gid, exists, err := lookupGroup(opts, record)
	if err != nil {
		return "", "", err
	}
	if !exists {
		return "", "", nil
	}
	if gid == 0 {
		return "", keptGroupMessage(opts, record, "it has group id 0"), nil
	}
	primary, err := primaryGroupOfAnyAccount(opts, gid)
	if err != nil {
		return "", keptGroupMessage(opts, record,
			"whether an account uses it as its primary group could not be checked: "+err.Error()+
				"; groupdel refuses to delete a local account's primary group anyway"), nil
	}
	if primary {
		return "", keptGroupMessage(opts, record,
			"it is an account's primary group; only accounts the directory lookup enumerates are checked, and groupdel refuses a local account's primary group anyway"), nil
	}
	if err := deleteAdminGroup(opts, record); err != nil {
		return "", "", err
	}
	return record, "", nil
}

func keptGroupMessage(opts Options, name, reason string) string {
	return fmt.Sprintf("kept group %s: %s; remove it manually with: %s",
		name, reason, adminGroupDeleteCommand(opts, name))
}

func adminGroupDeleteCommand(opts Options, name string) string {
	if opts.GOOS == "darwin" {
		return "dseditgroup -o delete " + name
	}
	return "groupdel " + name
}

func primaryGroupAccounts(opts Options, gid int) ([]string, error) {
	if opts.PrimaryGroupAccounts != nil {
		return opts.PrimaryGroupAccounts(gid)
	}
	id := strconv.Itoa(gid)
	switch opts.GOOS {
	case "linux":
		out, err := opts.Run("getent", "passwd")
		if err != nil {
			return nil, fmt.Errorf("cannot list accounts: %w", err)
		}
		var names []string
		for _, line := range strings.Split(string(out), "\n") {
			fields := strings.Split(line, ":")
			if len(fields) >= 4 && fields[3] == id && fields[0] != "" {
				names = append(names, fields[0])
			}
		}
		return names, nil
	case "darwin":
		out, err := opts.Run("dscl", ".", "-list", "/Users", "PrimaryGroupID")
		if err != nil {
			return nil, fmt.Errorf("cannot list accounts: %w", err)
		}
		var names []string
		for _, line := range strings.Split(string(out), "\n") {
			fields := strings.Fields(line)
			if len(fields) == 2 && fields[1] == id {
				names = append(names, fields[0])
			}
		}
		return names, nil
	default:
		return nil, fmt.Errorf("cannot check the primary group on platform %q", opts.GOOS)
	}
}

func primaryGroupOfAnyAccount(opts Options, gid int) (bool, error) {
	accounts, err := primaryGroupAccounts(opts, gid)
	if err != nil {
		return false, err
	}
	return len(accounts) > 0, nil
}

func groupNameByGID(opts Options, gid int) (string, error) {
	id := strconv.Itoa(gid)
	switch opts.GOOS {
	case "linux":
		out, err := opts.Run("getent", "group", id)
		if err != nil {
			if exitStatus(err) == 2 {
				return "", nil
			}
			return "", fmt.Errorf("cannot look up group %s: %w", id, err)
		}
		fields := strings.Split(strings.TrimSpace(string(out)), ":")
		if len(fields) == 0 || fields[0] == "" {
			return "", fmt.Errorf("cannot read group %s: unexpected getent output %q", id, strings.TrimSpace(string(out)))
		}
		return fields[0], nil
	case "darwin":
		out, err := opts.Run("dscl", ".", "-list", "/Groups", "PrimaryGroupID")
		if err != nil {
			return "", fmt.Errorf("cannot list groups: %w", err)
		}
		for _, line := range strings.Split(string(out), "\n") {
			fields := strings.Fields(line)
			if len(fields) == 2 && fields[1] == id {
				return fields[0], nil
			}
		}
		return "", nil
	default:
		return "", fmt.Errorf("cannot look up the group on platform %q", opts.GOOS)
	}
}

func deleteAdminGroup(opts Options, name string) error {
	var argv []string
	switch opts.GOOS {
	case "linux":
		argv = []string{"groupdel", name}
	case "darwin":
		argv = []string{"dseditgroup", "-o", "delete", name}
	default:
		return fmt.Errorf("cannot delete the group on platform %q", opts.GOOS)
	}
	cmdline := strings.Join(argv, " ")
	out, err := opts.Run(argv[0], argv[1:]...)
	if err != nil {
		return commandError("cannot run "+cmdline, out, err)
	}
	return nil
}

// OtherAccountBrokers lists the accounts other than opts.UID whose user Broker
// answers on /tmp/peers-<uid>/broker.sock, sorted by uid.
func OtherAccountBrokers(opts Options) (accounts []string, err error) {
	tmp := rooted(opts, "/tmp")
	entries, err := os.ReadDir(tmp)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("cannot read %s: %w", tmp, err)
	}
	if opts.Probe == nil {
		return nil, nil
	}

	type broker struct {
		uid  int
		name string
	}
	var found []broker
	for _, entry := range entries {
		name := entry.Name()
		uidText, ok := strings.CutPrefix(name, "peers-")
		if !ok {
			continue
		}
		uid, err := strconv.Atoi(uidText)
		if err != nil || uid == opts.UID {
			continue
		}
		socket := filepath.Join("/tmp", name, "broker.sock")
		if _, answering := opts.Probe(socket); !answering {
			continue
		}
		found = append(found, broker{uid: uid, name: accountName(opts, uid)})
	}
	sort.Slice(found, func(i, j int) bool { return found[i].uid < found[j].uid })

	accounts = make([]string, len(found))
	for i, b := range found {
		accounts[i] = b.name
	}
	return accounts, nil
}

func accountName(opts Options, uid int) string {
	id := strconv.Itoa(uid)
	switch opts.GOOS {
	case "linux":
		if out, err := opts.Run("getent", "passwd", id); err == nil {
			if fields := strings.Split(strings.TrimSpace(string(out)), ":"); len(fields) > 0 && fields[0] != "" {
				return fields[0]
			}
		}
	case "darwin":
		if out, err := opts.Run("dscl", ".", "-list", "/Users", "UniqueID"); err == nil {
			for _, line := range strings.Split(string(out), "\n") {
				fields := strings.Fields(line)
				if len(fields) == 2 && fields[1] == id {
					return fields[0]
				}
			}
		}
	}
	if u, err := user.LookupId(id); err == nil && u.Username != "" {
		return u.Username
	}
	return id
}
