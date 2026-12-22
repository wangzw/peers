package config

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// readRelaysFile reads relays.yaml with the configuration file's reader rules:
// the 1 MiB limit, no anchors, aliases or merge keys, and one YAML document. A
// missing file is no relay entry; the returned data is nil, so its digest is the
// digest of the empty input. An invalid relays section is an error naming the
// file and the key.
func (c *core) readRelaysFile() (configBytes, configDocument, error) {
	data, err := c.readFile(c.paths.RelaysFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return configBytes{}, emptyDocument(), nil
		}
		return configBytes{}, configDocument{}, fmt.Errorf("cannot read %s: %w", c.paths.RelaysFile, err)
	}
	doc, err := parseRelaysDocument(data)
	if err != nil {
		return configBytes{}, configDocument{}, fmt.Errorf("%s: %w", c.paths.RelaysFile, err)
	}
	return configBytes{data: data, exists: true}, doc, nil
}

// ignoredRelaysSectionWarning is the one Warn line for a relays section left in
// the configuration file. The arguments are the paths it names.
func ignoredRelaysSectionWarning(configPath, relaysPath string) string {
	return fmt.Sprintf("config: ignoring the relays section of %s; relay entries are read only from %s; move them there by hand", configPath, relaysPath)
}

// adoptIgnoredRelaysSection records whether doc has a relays section and, when
// it does, writes the Warn line naming relays.yaml. Load and reload call it with
// the parsed configuration document.
func (c *core) adoptIgnoredRelaysSection(doc *configDocument) {
	c.ignoredRelaysSection = doc.hasRelaysSection
	if c.ignoredRelaysSection {
		c.logger.Warn(ignoredRelaysSectionWarning(c.paths.ConfigFile, c.paths.RelaysFile))
	}
}

// loadRelaysFile reads relays.yaml into the core at Load. A missing file gives no
// entry and the digest of the empty input.
func (c *core) loadRelaysFile() error {
	if c.paths.RelaysFile == "" {
		return nil
	}
	read, doc, err := c.readRelaysFile()
	if err != nil {
		return err
	}
	entries, err := resolveRelayKeyVariables(doc.relays, lookupRelayEnv)
	if err != nil {
		return fmt.Errorf("%s: %w", c.paths.RelaysFile, err)
	}
	c.relays = copyRelays(entries)
	c.relaysObsolete = copyStrings(doc.relaysObsolete)
	for _, key := range c.relaysObsolete {
		c.logger.Warn(obsoleteKeyWarning(key))
	}
	c.lastRelaysHash = sha256.Sum256(read.data)
	c.relaysDigest = digestString(read.data)
	return nil
}

// writeEmbeddedRelays writes entries to an embedded Broker's relays.yaml with
// api_key_env and never a key. A write failure is a data availability error.
func (c *core) writeEmbeddedRelays(entries []RelayEntry) error {
	safe := make([]RelayEntry, len(entries))
	copy(safe, entries)
	for i := range safe {
		if safe[i].APIKeyEnv == "" {
			safe[i].APIKeyEnv = RelayKeyVariable(safe[i].Name)
		}
		safe[i].APIKey = ""
	}
	doc := emptyDocument()
	doc.setRelays(safe)
	data, err := doc.bytes()
	if err != nil {
		return err
	}
	if err := c.writeRelaysFile(data); err != nil {
		return c.dataUnavailable(c.paths, err)
	}
	return nil
}

// statRelaysOwnerFile stats the configuration file whose owner, group and mode a
// created relays.yaml copies. Tests replace it to supply an owner and group
// different from the process's, since an unprivileged test cannot chown the
// configuration file to another account.
var statRelaysOwnerFile = os.Stat

// writeRelaysFile writes data to the relays file: in place of an existing file
// with its owner, group and mode kept, or in a new file with the configuration
// file's owner, group and mode, and 0600 with the caller as owner when that file
// is missing.
func (c *core) writeRelaysFile(data []byte) error {
	path := c.paths.RelaysFile
	info, err := os.Lstat(path)
	switch {
	case err == nil:
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%s is a symbolic link", path)
		}
		original, _, readErr := readRelayFile(path)
		if readErr != nil {
			return readErr
		}
		_, err := replaceRelayFile(path, original, info, data)
		return err
	case !errors.Is(err, os.ErrNotExist):
		return err
	}
	uid, gid, mode := os.Geteuid(), os.Getegid(), os.FileMode(0o600)
	if cinfo, cerr := statRelaysOwnerFile(c.paths.ConfigFile); cerr == nil {
		if st, ok := cinfo.Sys().(*syscall.Stat_t); ok {
			uid, gid = int(st.Uid), int(st.Gid)
		}
		mode = cinfo.Mode().Perm()
	}
	return createRelaysFileOwned(path, data, uid, gid, mode)
}

// createRelaysFileOwned writes data to a new file at path with the given owner,
// group and mode, creating its directory. It links a temporary file to path, so a
// file another writer created first is not replaced.
func createRelaysFileOwned(path string, data []byte, uid, gid int, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, editorDirMode(path)); err != nil {
		return fmt.Errorf("cannot create %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".peers-relays-*")
	if err != nil {
		return fmt.Errorf("cannot create a file in %s: %w", dir, err)
	}
	name := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(name)
	}
	if err := editorChown(tmp, uid, gid); err != nil {
		cleanup()
		return fmt.Errorf("cannot give %s its owner: %w", path, err)
	}
	if err := tmp.Chmod(mode.Perm()); err != nil {
		cleanup()
		return err
	}
	if err := writeEditorContents(tmp, data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(name)
		return err
	}
	if err := os.Link(name, path); err != nil {
		_ = os.Remove(name)
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("%s changed while it was being written; run again", path)
		}
		return err
	}
	if err := removeRelayFile(name); err != nil {
		return fmt.Errorf("%s was written, but the temporary file %s could not be removed: %w", path, name, err)
	}
	return editorSyncDir(dir)
}
