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
// and InMemory is set without a persistence directory, and the three files live
// in it otherwise.
func embeddedPaths(persistDir string) (PathSet, error) {
	if persistDir == "" {
		return PathSet{InMemory: true}, nil
	}
	if !filepath.IsAbs(persistDir) {
		return PathSet{}, fmt.Errorf("%w: --persist-dir: must be an absolute path", ErrInvalidValue)
	}
	return PathSet{
		DataDir:    persistDir,
		ConfigFile: filepath.Join(persistDir, "config.yaml"),
		AuditLog:   filepath.Join(persistDir, "audit.log"),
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
	if err := c.adoptEmbeddedValues(&doc); err != nil {
		return err
	}
	if err := c.validateEmbeddedValues(); err != nil {
		return err
	}
	if err := c.applyEmbeddedRelays(&doc, o.Relays); err != nil {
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

// applyEmbeddedRelays sets the relay entries of an embedded Broker: the startup
// options when there are any, replacing the stored entries as a whole and, with
// a persistence directory, written to its configuration file; otherwise the
// entries stored there.
func (c *core) applyEmbeddedRelays(doc *configDocument, options []RelayEntry) error {
	if len(options) > 0 {
		entries, err := normalizeStartupRelayEntries(options)
		if err != nil {
			return err
		}
		c.relays = entries
		c.relaysObsolete = nil
		if !c.paths.InMemory {
			return c.writeEmbeddedRelays(doc, entries)
		}
		return nil
	}
	if doc.relaysInvalid != nil {
		if c.paths.InMemory {
			return doc.relaysInvalid
		}
		return fmt.Errorf("%s: %w", c.paths.ConfigFile, doc.relaysInvalid)
	}
	c.relays = copyRelays(doc.relays)
	c.relaysObsolete = copyStrings(doc.relaysObsolete)
	for _, key := range c.relaysObsolete {
		c.logger.Warn(obsoleteKeyWarning(key))
	}
	return nil
}

// writeEmbeddedRelays replaces the relays section of the persistence
// directory's configuration file with entries and writes it; a write failure is
// a data availability error.
func (c *core) writeEmbeddedRelays(doc *configDocument, entries []RelayEntry) error {
	doc.setRelays(entries)
	data, err := doc.bytes()
	if err != nil {
		return err
	}
	if err := c.writeFile(c.paths.ConfigFile, data, c.mode); err != nil {
		return c.dataUnavailable(c.paths, err)
	}
	c.lastFileHash = sha256.Sum256(data)
	return nil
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
