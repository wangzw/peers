package relay

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
	"gopkg.in/yaml.v3"

	"github.com/wangzw/peers/internal/relay/relayusers"
)

// The kind of a configuration entry's value, as the configuration document
// names it.
const (
	ConfigTypeString     = "string"
	ConfigTypeBool       = "bool"
	ConfigTypeInt        = "int"
	ConfigTypeDuration   = "duration"
	ConfigTypeStringList = "string_list"
)

// ConfigEntry is one key of a relay configuration file. Type is one of the
// ConfigType constants and Value matches it: a string for ConfigTypeString, a
// bool, an int64, a Go duration string such as "15m0s", or a []string. Doc is
// the key's one-sentence description.
type ConfigEntry struct {
	Key   string
	Type  string
	Value any
	Doc   string
}

// ConfigChange reports one change a call to SetConfigValue made, or the change
// a set already in force does not need. Old and New are typed as ConfigEntry
// values. Digest is the digest of the configuration bytes in force after the
// call, in the form relayusers.Digest returns. NextStart reports whether the key
// applies only at the next start.
type ConfigChange struct {
	Path      string
	Key       string
	Old       any
	New       any
	Digest    string
	NextStart bool
}

// ConfigKeyNames returns the fixed configuration key names, sorted, for
// completion. The per-user limit keys are not included.
func ConfigKeyNames() []string {
	names := make([]string, 0, len(configKeyTable))
	for i := range configKeyTable {
		if _, perUser := userLimitLeaf(configKeyTable[i].name); perUser {
			continue
		}
		names = append(names, configKeyTable[i].name)
	}
	sort.Strings(names)
	return names
}

// ListConfigValues returns every fixed key of the relay configuration file at
// path with the value the file sets or its default, and every per-user limit
// key the file sets. defaultDataDir is the level's data directory, shown as
// relay.data_dir's value when the file sets none. The entries are sorted by
// key. A missing file, an unreadable one, a symbolic link and a file the
// loader refuses each fail.
func ListConfigValues(path, defaultDataDir string) ([]ConfigEntry, error) {
	cfg, err := loadConfigForRead(path)
	if err != nil {
		return nil, err
	}
	entries := make([]ConfigEntry, 0, len(configKeyTable))
	for i := range configKeyTable {
		spec := &configKeyTable[i]
		if _, perUser := userLimitLeaf(spec.name); perUser {
			continue
		}
		entries = append(entries, configEntryFor(cfg, spec, defaultDataDir))
	}
	entries = append(entries, userLimitEntries(cfg)...)
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	return entries, nil
}

// GetConfigValue returns the entry for one key of the relay configuration file
// at path. An unknown key and an obsolete key each fail with their own reason.
// An unset per-user limit shows the effective limit for its user.
func GetConfigValue(path, defaultDataDir, key string) (ConfigEntry, error) {
	ref, err := parseConfigKeyRef(key)
	if err != nil {
		return ConfigEntry{}, err
	}
	cfg, err := loadConfigForRead(path)
	if err != nil {
		return ConfigEntry{}, err
	}
	return ref.entry(cfg, defaultDataDir), nil
}

// SetConfigValue changes one key of the relay configuration file at path to
// value, validates the whole resulting configuration with the relay's loader,
// and replaces the file atomically with its owner, group and mode kept. The
// value text is parsed as one YAML value, so an integer key takes an integer, a
// duration key a duration such as "10s", a boolean key true or false and
// relay.trusted_gateways a flow sequence such as "[127.0.0.1, 10.0.0.0/8]".
// The document node is edited, so the file's comments and the order of its keys
// are kept, and a commented placeholder line of the template is filled in when
// the key is absent. A change of the effective listen address is probed by
// binding it first; one that cannot be bound is refused with the installation's
// wording and nothing is written. An invalid key or value writes nothing and
// names every error. defaultDataDir reports relay.data_dir's old value when the
// file sets none.
func SetConfigValue(path, defaultDataDir, key, value string) (ConfigChange, error) {
	ref, err := parseConfigKeyRef(key)
	if err != nil {
		return ConfigChange{}, err
	}
	valueNode, err := parseConfigValueText(value)
	if err != nil {
		return ConfigChange{}, fmt.Errorf("%s: %w", key, err)
	}

	configSetMu.Lock()
	defer configSetMu.Unlock()

	f, err := openRelayConfigWrite(path)
	if err != nil {
		return ConfigChange{}, err
	}
	defer func() { _ = f.Close() }()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX); err != nil {
		return ConfigChange{}, fmt.Errorf("cannot change %s: %w", path, err)
	}
	configSetAfterLockHook()
	for reopens := 0; ; reopens++ {
		names, err := configPathNamesFile(path, f)
		if err != nil {
			return ConfigChange{}, err
		}
		if names {
			break
		}
		if reopens >= configSetReopenLimit {
			return ConfigChange{}, fmt.Errorf("cannot change %s: another writer kept replacing it; try again", path)
		}
		next, err := openRelayConfigWrite(path)
		if err != nil {
			return ConfigChange{}, err
		}
		_ = f.Close()
		f = next
		if err := unix.Flock(int(f.Fd()), unix.LOCK_EX); err != nil {
			return ConfigChange{}, fmt.Errorf("cannot change %s: %w", path, err)
		}
		configSetAfterLockHook()
	}

	data, err := readRelayConfigBytes(path, f)
	if err != nil {
		return ConfigChange{}, err
	}
	document, root, err := parseRelayConfigDoc(data)
	if err != nil {
		return ConfigChange{}, fmt.Errorf("%s: %w", path, err)
	}
	oldCfg, _ := decodeRelayConfigCollecting(path, root)
	oldValue := ref.value(oldCfg, defaultDataDir)

	doc := &relayConfigDoc{document: document, root: root}
	if root == nil {
		doc.headComment = leadingRelayComment(data)
		doc.reset()
	}
	present := ref.presentIn(root)
	if err := doc.set(ref, valueNode); err != nil {
		return ConfigChange{}, err
	}
	edited, err := doc.bytes()
	if err != nil {
		return ConfigChange{}, err
	}
	newCfg, err := decodeRelayConfigBytes(path, edited)
	if err != nil {
		return ConfigChange{}, err
	}
	newValue := ref.value(newCfg, defaultDataDir)

	// A changed effective listen address is probed before anything is written,
	// so a port that cannot be bound is refused with the file untouched. An
	// unchanged address is not probed, since a running relay holds it.
	if newCfg.Listen() != oldCfg.Listen() {
		if err := probeChangedRelayListen(path, newCfg.Listen()); err != nil {
			return ConfigChange{}, err
		}
	}

	chosen := edited
	if !present {
		if valueText, err := encodeConfigValueText(valueNode); err == nil {
			if candidate, ok := replaceConfigPlaceholderLine(data, ref.section(), ref.leaf, valueText); ok {
				if candCfg, err := decodeRelayConfigBytes(path, candidate); err == nil &&
					reflect.DeepEqual(ref.value(candCfg, defaultDataDir), newValue) {
					chosen = candidate
				}
			}
		}
	}

	digest := relayusers.Digest(chosen)
	if bytes.Equal(chosen, data) {
		return ConfigChange{
			Path: path, Key: ref.name, Old: oldValue, New: newValue,
			Digest: digest, NextStart: ref.nextStart(),
		}, nil
	}

	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return ConfigChange{}, fmt.Errorf("cannot change %s: %w", path, err)
	}
	if err := replaceRelayConfigBytes(path, chosen, st); err != nil {
		return ConfigChange{}, err
	}
	return ConfigChange{
		Path: path, Key: ref.name, Old: oldValue, New: newValue,
		Digest: digest, NextStart: ref.nextStart(),
	}, nil
}

// configSetMu serializes sets within one process, so writers here do not chase
// each other through the inode check; the flock still serializes writers in
// other processes.
var configSetMu sync.Mutex

// configSetReopenLimit bounds how often a set reopens a path another writer kept
// replacing.
const configSetReopenLimit = 3

// The seams a test replaces to drive the set's locking, reopening and
// replacement failures and timing; production code never replaces them.
var (
	configSetFchown    = unix.Fchown
	configSetFchmod    = unix.Fchmod
	configSetSyncDir   = syncDir
	configSetAfterLock func()
)

// configSetProbeAddr reports whether addr can be bound; tests replace it to
// drive the listen probe. Production code never replaces it.
var configSetProbeAddr = probeListenAddress

// probeListenAddress binds addr and closes the listener, as the installation's
// probe does. An empty addr binds nothing.
func probeListenAddress(addr string) error {
	if addr == "" {
		return nil
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return ln.Close()
}

// probeChangedRelayListen probes addr before a set writes it and refuses with
// the installation's wording when it cannot be bound.
func probeChangedRelayListen(path, addr string) error {
	if err := configSetProbeAddr(addr); err != nil {
		if errors.Is(err, syscall.EADDRINUSE) {
			return fmt.Errorf("cannot use relay.listen %q from %s: the address is already in use; change relay.listen to another port and run peers-relay install again", addr, path)
		}
		return fmt.Errorf("cannot bind relay.listen %q from %s: %w; change relay.listen to another port and run peers-relay install again", addr, path, err)
	}
	return nil
}

// configSetAfterLockHook calls the after-lock seam when a test set one.
func configSetAfterLockHook() {
	if configSetAfterLock != nil {
		configSetAfterLock()
	}
}

// configKeyRef is one key of the relay configuration file a caller named:
// either a fixed key or a per-user limit.
type configKeyRef struct {
	name string
	spec *configKey
	user string // the relay user of a per-user limit, empty for a fixed key
	leaf string
}

// section returns the top-level section the key belongs to.
func (r configKeyRef) section() string {
	if r.user != "" {
		return "user_limits"
	}
	if i := strings.IndexByte(r.name, '.'); i >= 0 {
		return r.name[:i]
	}
	return r.name
}

// nextStart reports whether the key applies only at the next start.
func (r configKeyRef) nextStart() bool {
	return r.user == "" && isNextStartKey(r.name)
}

// entry returns the key's entry from cfg.
func (r configKeyRef) entry(cfg Config, defaultDataDir string) ConfigEntry {
	if r.user != "" {
		return ConfigEntry{
			Key: r.name, Type: configTypeName(r.spec.format),
			Value: userLimitValue(cfg, r.user, r.leaf),
			Doc:   r.spec.doc,
		}
	}
	return configEntryFor(cfg, r.spec, defaultDataDir)
}

// value returns the key's value from cfg.
func (r configKeyRef) value(cfg Config, defaultDataDir string) any {
	return r.entry(cfg, defaultDataDir).Value
}

// presentIn reports whether root holds the key.
func (r configKeyRef) presentIn(root *yaml.Node) bool {
	mapping, ok := findChildMapping(root, r.section())
	if !ok {
		return false
	}
	if r.user != "" {
		mapping, ok = findChildMapping(mapping, r.user)
		if !ok {
			return false
		}
	}
	_, ok = findMappingValue(mapping, r.leaf)
	return ok
}

// parseConfigKeyRef resolves a key a caller named. An obsolete key and an
// unknown key each fail with their own reason.
func parseConfigKeyRef(key string) (configKeyRef, error) {
	if obsoleteKeys[key] {
		return configKeyRef{}, fmt.Errorf("%s is no longer used", key)
	}
	if spec, ok := configKeySpecs[key]; ok {
		if i := strings.IndexByte(key, '.'); i >= 0 {
			return configKeyRef{name: key, spec: spec, leaf: key[i+1:]}, nil
		}
		return configKeyRef{}, fmt.Errorf("unknown configuration key %s", key)
	}
	if strings.HasPrefix(key, "user_limits.") {
		parts := strings.Split(key, ".")
		if len(parts) == 3 && parts[0] == "user_limits" {
			relayUser, leaf := parts[1], parts[2]
			if obsoleteKeys["user_limits."+leaf] {
				return configKeyRef{}, fmt.Errorf("%s is no longer used", key)
			}
			if spec, ok := configKeySpecs["user_limits.<user>."+leaf]; ok && validRelayUserName(relayUser) {
				return configKeyRef{
					name: key, spec: spec, user: relayUser, leaf: leaf,
				}, nil
			}
		}
	}
	return configKeyRef{}, fmt.Errorf("unknown configuration key %s", key)
}

// configEntryFor returns the fixed key's entry from cfg.
func configEntryFor(cfg Config, spec *configKey, defaultDataDir string) ConfigEntry {
	return ConfigEntry{Key: spec.name, Type: configTypeName(spec.format), Value: configValue(cfg, spec, defaultDataDir), Doc: spec.doc}
}

// configTypeName returns the configuration document's name for a key format.
func configTypeName(format configKeyFormat) string {
	switch format {
	case formatInt:
		return ConfigTypeInt
	case formatDuration:
		return ConfigTypeDuration
	case formatBool:
		return ConfigTypeBool
	case formatGatewayList:
		return ConfigTypeStringList
	case formatQuotaPeriod:
		return ConfigTypeString
	default:
		return ConfigTypeString
	}
}

// configValue returns the value cfg holds for a fixed key, as its entry's type.
func configValue(cfg Config, spec *configKey, defaultDataDir string) any {
	switch spec.name {
	case "relay.address":
		return cfg.address
	case "relay.tls":
		return string(cfg.tls)
	case "relay.listen":
		return cfg.Listen()
	case "relay.data_dir":
		if cfg.dataDirSet {
			return cfg.dataDir
		}
		return defaultDataDir
	case "relay.trusted_gateways":
		prefixes := make([]string, len(cfg.trusted))
		for i, prefix := range cfg.trusted {
			prefixes[i] = prefix.String()
		}
		return prefixes
	case "relay.client_address_header":
		return cfg.header
	case "relay.max_connections":
		return int64(cfg.maxConns)
	case "relay.max_unauthenticated":
		return int64(cfg.maxUnauth)
	case "relay.max_unauthenticated_per_source":
		return int64(cfg.maxUnAuthPS)
	case "relay.max_relayed_connections":
		return int64(cfg.maxRelayed)
	case "relay.bandwidth":
		return cfg.bandwidth
	case "relay.handshake_timeout":
		return cfg.handshake.String()
	case "relay.heartbeat_interval":
		return cfg.heartbeat.String()
	case "relay.registration_timeout":
		return cfg.registration.String()
	case "relay.stream_write_timeout":
		return cfg.streamWrite.String()
	case "relay.accept_timeout":
		return cfg.accept.String()
	case "relay.token_lifetime":
		return cfg.tokenLifetime.String()
	case "relay.pair_timeout":
		return cfg.pair.String()
	case "relay.idle_timeout":
		return cfg.idle.String()
	case "relay.usage_log_interval":
		return cfg.usageLog.String()
	case "limits.registrations":
		return int64(cfg.limits.registrations)
	case "limits.relayed_connections":
		return int64(cfg.limits.relayedConnections)
	case "limits.control_connections":
		if cfg.limits.controlConnections != 0 {
			return int64(cfg.limits.controlConnections)
		}
		return int64(4 * cfg.limits.registrations)
	case "limits.attempts_per_minute":
		return int64(cfg.limits.attemptsPerMinute)
	case "limits.dials_per_target_per_minute":
		return int64(cfg.limits.dialsPerTarget)
	case "limits.bandwidth":
		return cfg.limits.bandwidth
	case "limits.link_connection_bandwidth":
		return cfg.limits.linkConnectionBandwidth
	case "limits.file_connection_bandwidth":
		return cfg.limits.fileConnectionBandwidth
	case "limits.quota":
		return cfg.limits.quota
	case "limits.quota_period":
		return string(cfg.limits.quotaPeriod)
	case "log.level":
		return cfg.logLevel
	case "update.check":
		return cfg.updateCheck
	case "update.check_interval":
		return cfg.updateCheckPeriod.String()
	}
	panic("relay: unhandled configuration key " + spec.name)
}

// userLimitEntries returns an entry for every per-user limit key the file sets.
func userLimitEntries(cfg Config) []ConfigEntry {
	users := make([]string, 0, len(cfg.userLimits))
	for name := range cfg.userLimits {
		users = append(users, name)
	}
	sort.Strings(users)
	var entries []ConfigEntry
	for _, name := range users {
		override := cfg.userLimits[name]
		for i := range configKeyTable {
			spec := &configKeyTable[i]
			leaf, ok := userLimitLeaf(spec.name)
			if !ok {
				continue
			}
			if userLimitSet(override, leaf) {
				entries = append(entries, ConfigEntry{
					Key:   "user_limits." + name + "." + leaf,
					Type:  configTypeName(spec.format),
					Value: userLimitOverrideValue(override, leaf),
					Doc:   spec.doc,
				})
			}
		}
	}
	return entries
}

// userLimitLeaf returns the leaf of a per-user limit key of the table.
func userLimitLeaf(name string) (string, bool) {
	const prefix = "user_limits.<user>."
	if !strings.HasPrefix(name, prefix) {
		return "", false
	}
	return name[len(prefix):], true
}

// userLimitValue returns the limit that applies to one relay user's leaf.
func userLimitValue(cfg Config, relayUser, leaf string) any {
	effective := cfg.limitsFor(relayUser)
	switch leaf {
	case "quota":
		return effective.quota
	case "quota_period":
		return string(effective.quotaPeriod)
	}
	return limitField(effective, leaf)
}

// userLimitSet reports whether override sets leaf.
func userLimitSet(override limitSet, leaf string) bool {
	switch leaf {
	case "quota":
		return override.quotaSet
	case "quota_period":
		return override.quotaPeriodSet
	}
	return limitField(override, leaf) != 0
}

// userLimitOverrideValue returns the value override sets for leaf.
func userLimitOverrideValue(override limitSet, leaf string) any {
	switch leaf {
	case "quota":
		return override.quota
	case "quota_period":
		return string(override.quotaPeriod)
	}
	return limitField(override, leaf)
}

// limitField returns the named integer limit of l.
func limitField(l limitSet, leaf string) int64 {
	switch leaf {
	case "registrations":
		return int64(l.registrations)
	case "relayed_connections":
		return int64(l.relayedConnections)
	case "control_connections":
		return int64(l.controlConnections)
	case "attempts_per_minute":
		return int64(l.attemptsPerMinute)
	case "dials_per_target_per_minute":
		return int64(l.dialsPerTarget)
	case "bandwidth":
		return l.bandwidth
	case "link_connection_bandwidth":
		return l.linkConnectionBandwidth
	case "file_connection_bandwidth":
		return l.fileConnectionBandwidth
	}
	panic("relay: unhandled limit " + leaf)
}

// loadConfigForRead reads and decodes the configuration file at path for list
// and get, refusing a symbolic link and naming every validation error.
func loadConfigForRead(path string) (Config, error) {
	f, err := openRelayConfigRead(path)
	if err != nil {
		return Config{}, err
	}
	defer func() { _ = f.Close() }()
	data, err := readRelayConfigBytes(path, f)
	if err != nil {
		return Config{}, err
	}
	return decodeRelayConfigBytes(path, data)
}

// decodeRelayConfigBytes decodes data as the configuration file at path,
// refusing the file and naming every error the collecting decoder reports.
func decodeRelayConfigBytes(path string, data []byte) (Config, error) {
	root, err := parseRelayConfig(data)
	if err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	cfg, errs := decodeRelayConfigCollecting(path, root)
	if len(errs) != 0 {
		return Config{}, errors.Join(errs...)
	}
	return cfg, nil
}

// readRelayConfigBytes reads the rest of f under the configuration file's size
// limit, naming path when a step fails.
func readRelayConfigBytes(path string, f *os.File) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(f, maxRelayConfigFileBytes+1))
	if err != nil {
		return nil, relayConfigPathError(path, err)
	}
	if len(data) > maxRelayConfigFileBytes {
		return nil, fmt.Errorf("%s: the file is larger than 1 MiB", path)
	}
	return data, nil
}

// openRelayConfigRead opens the configuration file at path for reading without
// following a symbolic link.
func openRelayConfigRead(path string) (*os.File, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, configFileAccessError(path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, configSymlinkError(path)
	}
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, configSymlinkError(path)
		}
		return nil, relayConfigPathError(path, err)
	}
	return f, nil
}

// openRelayConfigWrite opens the configuration file at path for replacement
// without following a symbolic link.
func openRelayConfigWrite(path string) (*os.File, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, configFileAccessError(path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, configSymlinkError(path)
	}
	f, err := os.OpenFile(path, os.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, configSymlinkError(path)
		}
		return nil, relayConfigPathError(path, err)
	}
	return f, nil
}

// configFileAccessError wraps an error opening the configuration file, with the
// hint the installation command gives when the file is missing.
func configFileAccessError(path string, err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%s: the relay configuration file does not exist; run peers-relay install to create it", path)
	}
	return relayConfigPathError(path, err)
}

// configSymlinkError reports a configuration file that is a symbolic link.
func configSymlinkError(path string) error {
	target, err := os.Readlink(path)
	if err != nil {
		target = "its target"
	}
	return fmt.Errorf("cannot use %s: the file is a symbolic link to %s", path, target)
}

// configPathNamesFile reports whether path still names the file f holds open.
func configPathNamesFile(path string, f *os.File) (bool, error) {
	var held, named unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &held); err != nil {
		return false, fmt.Errorf("cannot change %s: %w", path, err)
	}
	if err := unix.Lstat(path, &named); err != nil {
		return false, configFileAccessError(path, err)
	}
	return held.Dev == named.Dev && held.Ino == named.Ino, nil
}

// relayConfigDoc holds a configuration file's parsed document for editing.
type relayConfigDoc struct {
	document    *yaml.Node
	root        *yaml.Node
	headComment string
}

// reset gives an empty document a root mapping.
func (d *relayConfigDoc) reset() {
	d.root = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	d.document = &yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{d.root}}
}

// set replaces the value of ref or adds the key and its section.
func (d *relayConfigDoc) set(ref configKeyRef, value *yaml.Node) error {
	if d.root == nil {
		d.reset()
	}
	mapping, err := ensureChildMapping(d.root, ref.section())
	if err != nil {
		return err
	}
	if ref.user != "" {
		mapping, err = ensureChildMapping(mapping, ref.user)
		if err != nil {
			return err
		}
	}
	setMappingValue(mapping, ref.leaf, value)
	return nil
}

// bytes encodes the edited document, keeping the comments the nodes carry.
func (d *relayConfigDoc) bytes() ([]byte, error) {
	var buf bytes.Buffer
	if d.headComment != "" {
		buf.WriteString(strings.TrimRight(d.headComment, "\n"))
		buf.WriteString("\n")
	}
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(d.document); err != nil {
		return nil, fmt.Errorf("cannot encode the relay configuration: %w", err)
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("cannot encode the relay configuration: %w", err)
	}
	out := buf.Bytes()
	if len(out) == 0 || out[len(out)-1] != '\n' {
		out = append(out, '\n')
	}
	return out, nil
}

// ensureChildMapping returns the mapping under name in parent, creating the
// pair at the end of parent when it is absent.
func ensureChildMapping(parent *yaml.Node, name string) (*yaml.Node, error) {
	if mapping, ok := findChildMapping(parent, name); ok {
		return mapping, nil
	}
	if key, _, ok := findMappingPair(parent, name); ok {
		return nil, fmt.Errorf("%s must be a mapping at line %d", name, key.Line)
	}
	mapping := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	parent.Content = append(parent.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: name}, mapping)
	return mapping, nil
}

// findChildMapping returns the mapping under name in parent.
func findChildMapping(parent *yaml.Node, name string) (*yaml.Node, bool) {
	if parent == nil || parent.Kind != yaml.MappingNode {
		return nil, false
	}
	for i := 0; i+1 < len(parent.Content); i += 2 {
		k := parent.Content[i]
		if k.Kind == yaml.ScalarNode && k.Value == name {
			v := parent.Content[i+1]
			if v.Kind == yaml.MappingNode {
				return v, true
			}
			return nil, false
		}
	}
	return nil, false
}

// findMappingPair returns the key and value nodes under name in parent.
func findMappingPair(parent *yaml.Node, name string) (key, value *yaml.Node, ok bool) {
	if parent == nil || parent.Kind != yaml.MappingNode {
		return nil, nil, false
	}
	for i := 0; i+1 < len(parent.Content); i += 2 {
		k := parent.Content[i]
		if k.Kind == yaml.ScalarNode && k.Value == name {
			return k, parent.Content[i+1], true
		}
	}
	return nil, nil, false
}

// findMappingValue returns the value node under leaf in mapping.
func findMappingValue(mapping *yaml.Node, leaf string) (*yaml.Node, bool) {
	_, value, ok := findMappingPair(mapping, leaf)
	return value, ok
}

// setMappingValue replaces the value under leaf, keeping its comments and
// quoting, or appends the field when leaf is absent.
func setMappingValue(mapping *yaml.Node, leaf string, newValue *yaml.Node) {
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		k := mapping.Content[i]
		if k.Kind != yaml.ScalarNode || k.Value != leaf {
			continue
		}
		old := mapping.Content[i+1]
		newValue.HeadComment = old.HeadComment
		newValue.LineComment = old.LineComment
		newValue.FootComment = old.FootComment
		if newValue.Kind == yaml.ScalarNode && old.Style&yaml.DoubleQuotedStyle != 0 {
			newValue.Style = yaml.DoubleQuotedStyle
		}
		mapping.Content[i+1] = newValue
		return
	}
	keyNode := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: leaf}
	mapping.Content = append(mapping.Content, keyNode, newValue)
}

// parseConfigValueText parses text as one YAML value. Empty text is a null,
// which the loader reports as a missing value.
func parseConfigValueText(text string) (*yaml.Node, error) {
	dec := yaml.NewDecoder(strings.NewReader(text))
	var doc yaml.Node
	err := dec.Decode(&doc)
	if errors.Is(err, io.EOF) {
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!null"}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("the value is not one YAML value: %w", err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err == nil && extra.Kind != 0 {
		return nil, errors.New("the value is more than one YAML value")
	} else if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("the value is not one YAML value: %w", err)
	}
	node := &doc
	if node.Kind == yaml.DocumentNode {
		if len(node.Content) == 0 {
			return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!null"}, nil
		}
		node = node.Content[0]
	}
	if node == nil || node.Kind == 0 {
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!null"}, nil
	}
	return node, nil
}

// encodeConfigValueText renders one YAML value as the text of a placeholder
// line, a sequence in flow style.
func encodeConfigValueText(value *yaml.Node) (string, error) {
	node := *value
	if node.Kind == yaml.SequenceNode {
		node.Style = yaml.FlowStyle
	}
	data, err := yaml.Marshal(&node)
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(string(data), "\n"), nil
}

// leadingRelayComment returns the whole of data when it contains only blank
// lines and comments, whose text no node carries.
func leadingRelayComment(data []byte) string {
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" && !strings.HasPrefix(trimmed, "#") {
			return ""
		}
	}
	return string(data)
}

// replaceConfigPlaceholderLine fills in the commented placeholder line of leaf
// inside section, as the installer's template writes it, and reports whether it
// found one.
func replaceConfigPlaceholderLine(data []byte, section, leaf, text string) ([]byte, bool) {
	lines := strings.Split(string(data), "\n")
	for i := 0; i < len(lines); i++ {
		indent, ok := relaySectionHeaderIndent(lines[i], section)
		if !ok {
			continue
		}
		for j := i + 1; j < len(lines); j++ {
			if strings.TrimSpace(lines[j]) == "" {
				continue
			}
			if relayLineIndent(lines[j]) <= indent {
				break
			}
			at, ok := relayPlaceholderIndent(lines[j], leaf)
			if !ok {
				continue
			}
			cr := ""
			if strings.HasSuffix(lines[j], "\r") {
				cr = "\r"
			}
			lines[j] = lines[j][:at] + leaf + ": " + text + cr
			return []byte(strings.Join(lines, "\n")), true
		}
	}
	return nil, false
}

// relaySectionHeaderIndent returns the indent of the line that opens section.
func relaySectionHeaderIndent(line, section string) (int, bool) {
	indent := relayLineIndent(line)
	rest := line[indent:]
	if !strings.HasPrefix(rest, section) {
		return 0, false
	}
	after := rest[len(section):]
	if !strings.HasPrefix(after, ":") {
		return 0, false
	}
	trimmed := strings.TrimSpace(after[1:])
	if trimmed != "" && !strings.HasPrefix(trimmed, "#") {
		return 0, false
	}
	return indent, true
}

// relayPlaceholderIndent returns the indent of a commented placeholder line for
// leaf.
func relayPlaceholderIndent(line, leaf string) (int, bool) {
	indent := relayLineIndent(line)
	rest := line[indent:]
	if !strings.HasPrefix(rest, "#") {
		return 0, false
	}
	rest = strings.TrimLeft(rest[1:], " \t")
	if !strings.HasPrefix(rest, leaf) {
		return 0, false
	}
	after := rest[len(leaf):]
	if !strings.HasPrefix(after, ":") {
		return 0, false
	}
	after = after[1:]
	if after != "" && after[0] != ' ' && after[0] != '\t' && after[0] != '\r' {
		return 0, false
	}
	return indent, true
}

func relayLineIndent(line string) int {
	i := 0
	for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
		i++
	}
	return i
}

// replaceRelayConfigBytes writes data to a temporary file beside path, gives it
// the replaced file's owner and group when they differ and its mode, syncs it,
// renames it over path and syncs the directory. A step that cannot keep the
// owner, group or mode fails with nothing replaced.
func replaceRelayConfigBytes(path string, data []byte, st unix.Stat_t) error {
	dir := filepath.Dir(path)
	tf, err := createTempFile(dir, filepath.Base(path))
	if err != nil {
		return err
	}
	tmp := tf.Name()
	remove := true
	defer func() {
		if remove {
			_ = os.Remove(tmp)
		}
	}()
	var newSt unix.Stat_t
	if err := unix.Fstat(int(tf.Fd()), &newSt); err != nil {
		_ = tf.Close()
		return fmt.Errorf("cannot change %s: %w", path, err)
	}
	if newSt.Uid != st.Uid || newSt.Gid != st.Gid {
		if err := configSetFchown(int(tf.Fd()), int(st.Uid), int(st.Gid)); err != nil {
			_ = tf.Close()
			return newConfigKeepError(path, st, err)
		}
	}
	if err := configSetFchmod(int(tf.Fd()), uint32(st.Mode)&0o7777); err != nil {
		_ = tf.Close()
		return newConfigKeepError(path, st, err)
	}
	if _, err := tf.Write(data); err != nil {
		_ = tf.Close()
		return fmt.Errorf("cannot write %s: %w", path, err)
	}
	if err := tf.Sync(); err != nil {
		_ = tf.Close()
		return fmt.Errorf("cannot write %s: %w", path, err)
	}
	if err := tf.Close(); err != nil {
		return fmt.Errorf("cannot write %s: %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("cannot replace %s: %w", path, err)
	}
	remove = false
	if err := configSetSyncDir(dir); err != nil {
		return fmt.Errorf("%s was changed, but its directory %s could not be synced: %w", path, dir, err)
	}
	return nil
}

// configKeepError is a temporary file that cannot be given the replaced file's
// owner, group and mode.
type configKeepError struct {
	path  string
	owner string
	group string
	mode  string
	cause error
}

func newConfigKeepError(path string, st unix.Stat_t, cause error) *configKeepError {
	return &configKeepError{
		path:  path,
		owner: configAccountName(st.Uid),
		group: configGroupName(st.Gid),
		mode:  fmt.Sprintf("%04o", st.Mode&0o7777),
		cause: cause,
	}
}

func (e *configKeepError) Error() string {
	return fmt.Sprintf("cannot change %s: cannot give the new file the owner %s, group %s and mode %s of the file it replaces: %v",
		e.path, e.owner, e.group, e.mode, e.cause)
}

func (e *configKeepError) Unwrap() error { return e.cause }

// configAccountName returns the account name for uid, or the numeric id.
func configAccountName(uid uint32) string {
	id := strconv.FormatUint(uint64(uid), 10)
	if u, err := user.LookupId(id); err == nil && u.Username != "" {
		return u.Username
	}
	return id
}

// configGroupName returns the group name for gid, or the numeric id.
func configGroupName(gid uint32) string {
	id := strconv.FormatUint(uint64(gid), 10)
	if g, err := user.LookupGroupId(id); err == nil && g.Name != "" {
		return g.Name
	}
	return id
}
