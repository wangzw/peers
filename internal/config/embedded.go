package config

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// embeddedFixedKeys are the keys an embedded Broker holds at an empty value; a
// value in its persistence directory is ignored.
var embeddedFixedKeys = []string{
	"broker.listen",
	"broker.advertise",
	"broker.advertise_extra",
	"broker.local_socket_group",
	"broker.local_socket_mode",
}

func isEmbeddedFixedKey(name string) bool {
	for _, key := range embeddedFixedKeys {
		if key == name {
			return true
		}
	}
	return false
}

// embeddedFixedValue is the empty value an embedded Broker holds for name.
func embeddedFixedValue(name string) Value {
	if name == "broker.advertise_extra" {
		return stringListValue(nil)
	}
	return stringValue("")
}

// LoadEmbedded loads the configuration of an embedded Broker, with Mode
// ModeEmbedded. Like Load it succeeds only once and ends with Close. It panics
// when o.Logger is nil.
func LoadEmbedded(o EmbeddedOptions) error {
	if o.Logger == nil {
		panic("config: LoadEmbedded called with a nil Logger")
	}
	global.mu.Lock()
	defer global.mu.Unlock()
	if global.core != nil {
		return ErrAlreadyLoaded
	}
	c := newCore()
	c.mode = ModeEmbedded
	c.logger = o.Logger
	if err := c.loadEmbedded(o); err != nil {
		c.close()
		return err
	}
	global.core = c
	return nil
}

// embeddedPaths resolves the paths of an embedded Broker: every path is empty
// and InMemory is set without a persistence directory, and the files and state
// directory live in it otherwise.
func embeddedPaths(persistDir string) (PathSet, error) {
	if persistDir == "" {
		return PathSet{InMemory: true}, nil
	}
	if !filepath.IsAbs(persistDir) {
		return PathSet{}, fmt.Errorf("%w: --persist-dir: must be an absolute path", ErrInvalidValue)
	}
	stateDir := filepath.Join(persistDir, "state")
	return PathSet{
		DataDir:    persistDir,
		StateDir:   stateDir,
		ConfigFile: filepath.Join(persistDir, "config.yaml"),
		RelaysFile: filepath.Join(persistDir, "relays.yaml"),
		AuditLog:   filepath.Join(stateDir, "audit.log"),
	}, nil
}

func (c *core) loadEmbedded(o EmbeddedOptions) error {
	paths, err := embeddedPaths(o.PersistDir)
	if err != nil {
		return err
	}
	c.paths = paths

	doc, err := c.readEmbeddedConfig(paths)
	if err != nil {
		return err
	}
	c.file = &doc
	if doc.exists {
		c.lastFileHash = doc.contentHash
	}
	c.adoptIgnoredRelaysSection(&doc)
	if err := c.adoptEmbeddedValues(&doc); err != nil {
		return err
	}
	if err := c.validateEmbeddedValues(); err != nil {
		return err
	}
	if err := c.applyEmbeddedRelays(o); err != nil {
		return err
	}

	if !paths.InMemory {
		audit, err := openAudit(paths.AuditLog, c.now, c.logger)
		if err != nil {
			return c.dataUnavailable(paths, err)
		}
		audit.limits = c.auditLimitValues
		c.auditMu.Lock()
		c.audit = audit
		c.auditMu.Unlock()
	}
	if c.notify == nil {
		c.notify = newNotifier(c.logger)
	}
	return nil
}

// readEmbeddedConfig reads the persistence directory's configuration file; a
// missing file is an empty configuration and a read failure is a data
// availability error, while a parse failure is returned as it is.
func (c *core) readEmbeddedConfig(paths PathSet) (configDocument, error) {
	if paths.InMemory {
		doc := emptyDocument()
		doc.empty = true
		return doc, nil
	}
	data, err := c.readFile(paths.ConfigFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			doc := emptyDocument()
			doc.empty = true
			return doc, nil
		}
		return configDocument{}, c.dataUnavailable(paths, err)
	}
	if len(data) > maxConfigFileBytes {
		return configDocument{}, fmt.Errorf("cannot read %s: the file is larger than 1 MiB", paths.ConfigFile)
	}
	doc, err := parseConfigFile(data)
	if err != nil {
		return configDocument{}, err
	}
	doc.exists = true
	doc.contentHash = sha256.Sum256(data)
	return doc, nil
}

func (c *core) adoptEmbeddedValues(doc *configDocument) error {
	for _, name := range allKeyNames() {
		spec, ok := lookupKey(name)
		if !ok {
			continue
		}
		if isEmbeddedFixedKey(name) || name == "pairing.static_key" {
			if doc.present[name] {
				c.warnIgnoredEmbeddedKey(name)
			}
			if isEmbeddedFixedKey(name) {
				c.values[name] = embeddedFixedValue(name)
			} else {
				c.values[name] = secretValue("")
			}
			continue
		}
		if err, bad := doc.invalid[name]; bad {
			return err
		}
		if doc.present[name] {
			c.values[name] = copyValue(doc.values[name])
			if name == "broker.alias" {
				c.explicitAlias = true
			}
			continue
		}
		if spec.Dynamic {
			continue
		}
		c.values[name] = defaultValue(spec, defaultContext{})
	}

	if !c.explicitAlias {
		spec, _ := lookupKey("broker.alias")
		c.values["broker.alias"] = defaultValue(spec, defaultContext{
			mode:     c.mode,
			hostname: c.hostnameString(),
			account:  c.accountString(),
		})
	}
	c.publishAuditLimitsLocked()
	return nil
}

// embeddedStoredRelayKeyError refuses a persistence directory whose
// relays.yaml stores api_key. It carries design-config's text and matches
// ErrStoredRelayKey and ErrInvalidValue.
type embeddedStoredRelayKeyError struct {
	name string
	path string
	dir  string
}

func (e *embeddedStoredRelayKeyError) Error() string {
	return fmt.Sprintf("relay entry %s in %s stores its relay API key; a persistence directory stores none: replace api_key with api_key_env naming the variable that holds the key, for example with peers relay change %s --dir %s --key-env <variable>", e.name, e.path, e.name, e.dir)
}

func (e *embeddedStoredRelayKeyError) Unwrap() []error {
	return []error{ErrStoredRelayKey, ErrInvalidValue}
}

func (c *core) storedRelayKeyError(name string) error {
	return &embeddedStoredRelayKeyError{name: name, path: c.paths.RelaysFile, dir: c.paths.DataDir}
}

// embeddedRelaysEqual reports whether stored and entries hold the same relay
// entries in the same order: name, address, register, trust_self_signed and
// api_key_env.
func embeddedRelaysEqual(a, b []RelayEntry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || a[i].Address != b[i].Address ||
			a[i].Register != b[i].Register || a[i].TrustSelfSigned != b[i].TrustSelfSigned ||
			a[i].APIKeyEnv != b[i].APIKeyEnv {
			return false
		}
	}
	return true
}

// applyEmbeddedRelays sets the relay entries of an embedded Broker: the startup
// options when there are any, replacing the stored entries as a whole and, with
// a persistence directory, written to its relays.yaml with api_key_env only
// when they differ from the stored entries; otherwise the entries stored in
// relays.yaml. Under Offline no variable is resolved, an entry storing api_key
// is accepted, and no relay entry is written.
func (c *core) applyEmbeddedRelays(o EmbeddedOptions) error {
	if len(o.Relays) > 0 {
		entries, err := normalizeStartupRelayEntries(o.Relays)
		if err != nil {
			return err
		}
		var stored []RelayEntry
		hasStorage := !c.paths.InMemory
		if hasStorage {
			stored, _, err = c.readEmbeddedRelays()
			if err != nil {
				return err
			}
			if !o.Offline {
				if entry, ok := firstStoredRelayKey(stored); ok {
					return c.storedRelayKeyError(entry.Name)
				}
			}
		}
		if !o.Offline {
			entries, err = resolveRelayKeyVariables(entries, o.LookupEnv)
			if err != nil {
				return err
			}
		}
		c.relays = entries
		c.relaysObsolete = nil
		if hasStorage && !o.Offline && !embeddedRelaysEqual(stored, entries) {
			return c.writeEmbeddedRelays(entries)
		}
		return nil
	}
	if c.paths.InMemory {
		return nil
	}
	entries, obsolete, err := c.readEmbeddedRelays()
	if err != nil {
		return err
	}
	if !o.Offline {
		if entry, ok := firstStoredRelayKey(entries); ok {
			return c.storedRelayKeyError(entry.Name)
		}
		entries, err = resolveRelayKeyVariables(entries, o.LookupEnv)
		if err != nil {
			return fmt.Errorf("%s: %w", c.paths.RelaysFile, err)
		}
	}
	c.relays = copyRelays(entries)
	c.relaysObsolete = obsolete
	for _, key := range c.relaysObsolete {
		c.logger.Warn(obsoleteKeyWarning(key))
	}
	return nil
}

// readEmbeddedRelays reads P/relays.yaml for an embedded Broker: a missing file
// is no entry, a read failure is a data availability error like P/config.yaml's,
// and an invalid file is returned as it is.
func (c *core) readEmbeddedRelays() ([]RelayEntry, []string, error) {
	data, err := c.readFile(c.paths.RelaysFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, nil
		}
		return nil, nil, c.dataUnavailable(c.paths, err)
	}
	if len(data) > maxConfigFileBytes {
		return nil, nil, fmt.Errorf("cannot read %s: the file is larger than 1 MiB", c.paths.RelaysFile)
	}
	doc, err := parseRelaysDocument(data)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", c.paths.RelaysFile, err)
	}
	return copyRelays(doc.relays), copyStrings(doc.relaysObsolete), nil
}

// warnIgnoredEmbeddedKey writes the one Warn line for a key an embedded Broker
// holds fixed or empty that appears in the persistence directory.
func (c *core) warnIgnoredEmbeddedKey(name string) {
	if name == "pairing.static_key" {
		c.logger.Warn("config: ignoring pairing.static_key; an embedded Broker has no pre-provisioned static key", "key", name)
		return
	}
	c.logger.Warn("config: ignoring a fixed key of an embedded Broker", "key", name)
}

func (c *core) validateEmbeddedValues() error {
	for _, name := range allKeyNames() {
		if isEmbeddedFixedKey(name) || name == "pairing.static_key" {
			continue
		}
		spec, ok := lookupKey(name)
		if !ok {
			continue
		}
		v, ok := c.values[name]
		if !ok {
			return wrapInvalid(name, "missing value")
		}
		if err := validateValue(spec, v); err != nil {
			return wrapInvalid(name, err.Error())
		}
	}
	return validateCrossKeys(c.values)
}
