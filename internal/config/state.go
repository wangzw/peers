package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"sort"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

func (c *core) getLocked(key string) (Value, error) {
	spec, ok := lookupKey(key)
	if !ok {
		name, field, relayKey := parseRelayKey(key)
		if !relayKey {
			return Value{}, fmt.Errorf("%w: %s", ErrUnknownKey, key)
		}
		if c.closed {
			return Value{}, ErrNotLoaded
		}
		entry, found := c.relayEntryLocked(name)
		if !found {
			return Value{}, &unknownRelayError{name: name, path: c.paths.RelaysFile}
		}
		return relayFieldValue(entry, field), nil
	}
	return presentedValue(spec, c.values[key]), nil
}

func presentedValue(spec *keySpec, v Value) Value {
	if spec.Secret {
		return Value{Kind: KindSecret, SecretIsSet: v.String != ""}
	}
	return copyValue(v)
}

func (c *core) allLocked() []Entry {
	names := allKeyNames()
	out := make([]Entry, 0, len(names)+len(relayFields)*len(c.relays))
	for _, name := range names {
		spec, _ := lookupKey(name)
		out = append(out, Entry{Key: name, Value: presentedValue(spec, c.values[name])})
	}
	for _, entry := range c.relays {
		for _, field := range relayFields {
			if field == "api_key_env" && entry.APIKeyEnv == "" {
				continue
			}
			out = append(out, Entry{Key: "relays." + entry.Name + "." + field, Value: relayFieldValue(entry, field)})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// relayEntryLocked returns the entry named name, or false when no entry has it.
func (c *core) relayEntryLocked(name string) (RelayEntry, bool) {
	for _, entry := range c.relays {
		if entry.Name == name {
			return entry, true
		}
	}
	return RelayEntry{}, false
}

// relayFieldValue returns one field of entry as Get and All present it; an API
// key is a secret without its value.
func relayFieldValue(entry RelayEntry, field string) Value {
	switch field {
	case "address":
		return stringValue(entry.Address)
	case "api_key":
		return Value{Kind: KindSecret, SecretIsSet: entry.APIKey != "" || entry.APIKeyEnv != ""}
	case "api_key_env":
		return stringValue(entry.APIKeyEnv)
	case "register":
		return boolValue(entry.Register)
	case "trust_self_signed":
		return boolValue(entry.TrustSelfSigned)
	}
	return Value{}
}

func copyRelays(in []RelayEntry) []RelayEntry {
	if in == nil {
		return nil
	}
	return append([]RelayEntry(nil), in...)
}

func copyStrings(in []string) []string {
	if in == nil {
		return nil
	}
	return append([]string(nil), in...)
}

func stringsEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func relaysEqual(a, b []RelayEntry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// hasRelayKeyLocked reports whether an entry has relay's canonical address.
func (c *core) hasRelayKeyLocked(relay string) bool {
	if c.closed {
		return false
	}
	canonical, err := relayaddr.Canonical(relay)
	if err != nil {
		return false
	}
	for _, entry := range c.relays {
		if entry.Address == canonical {
			return true
		}
	}
	return false
}

// setLocalFingerprintLocked stores fp, recomputes an embedded Broker's default
// alias and the advertised address list, and notifies each subscriber whose
// value differs. An alias configured explicitly is kept whole.
func (c *core) setLocalFingerprintLocked(fp [32]byte) {
	if c.closed {
		return
	}
	c.relayFP = fp
	c.relayFPSet = true
	if c.mode == ModeEmbedded && !c.explicitAlias {
		oldAlias := c.values["broker.alias"]
		newAlias := stringValue(c.defaultAliasLocked())
		if !valueEqual(oldAlias, newAlias) {
			c.values["broker.alias"] = newAlias
			c.notifyKeyLocked("broker.alias", oldAlias, newAlias)
		}
	}
	old := copyAddresses(c.advertised)
	next := c.composeAdvertised(directAddresses(c.advertised))
	c.advertised = next
	if !sameAddresses(old, next) {
		c.notifyAdvertisedLocked(old, next)
	}
}

// composeAdvertised appends the relay items to the direct items once
// SetLocalFingerprint has given the fingerprint.
func (c *core) composeAdvertised(direct []AdvertisedAddr) []AdvertisedAddr {
	if !c.relayFPSet {
		return direct
	}
	items := relayItems(c.relays, c.relayFP)
	if len(items) == 0 {
		return direct
	}
	out := make([]AdvertisedAddr, 0, len(direct)+len(items))
	out = append(out, direct...)
	out = append(out, items...)
	return out
}

func directAddresses(list []AdvertisedAddr) []AdvertisedAddr {
	out := make([]AdvertisedAddr, 0, len(list))
	for _, item := range list {
		if item.Kind == AdvertisedKindRelay {
			continue
		}
		out = append(out, item)
	}
	return out
}

// relayAdoption is one config_file_changed record of a reloaded relay section;
// a nil old or new marks an added or removed key.
type relayAdoption struct {
	key string
	old *Value
	new *Value
}

// relayAuditAdoptions lists the records of a relay change: one per added or
// removed key, one per changed field, and a lone key for an API key.
func relayAuditAdoptions(oldEntries, newEntries []RelayEntry) []relayAdoption {
	oldByName := make(map[string]RelayEntry, len(oldEntries))
	for _, entry := range oldEntries {
		oldByName[entry.Name] = entry
	}
	newByName := make(map[string]RelayEntry, len(newEntries))
	for _, entry := range newEntries {
		newByName[entry.Name] = entry
	}
	var out []relayAdoption
	for _, entry := range newEntries {
		old, existed := oldByName[entry.Name]
		for _, field := range relayFields {
			key := "relays." + entry.Name + "." + field
			if field == "api_key" {
				if !existed || old.APIKey != entry.APIKey {
					out = append(out, relayAdoption{key: key})
				}
				continue
			}
			if field == "api_key_env" && entry.APIKeyEnv == "" && (!existed || old.APIKeyEnv == "") {
				continue
			}
			if !existed {
				out = append(out, relayAdoption{key: key, new: ptrRelayFieldValue(entry, field)})
				continue
			}
			if relayFieldEqual(old, entry, field) {
				continue
			}
			var oldValue, newValue *Value
			if field != "api_key_env" || old.APIKeyEnv != "" {
				oldValue = ptrRelayFieldValue(old, field)
			}
			if field != "api_key_env" || entry.APIKeyEnv != "" {
				newValue = ptrRelayFieldValue(entry, field)
			}
			out = append(out, relayAdoption{key: key, old: oldValue, new: newValue})
		}
	}
	for _, entry := range oldEntries {
		if _, ok := newByName[entry.Name]; ok {
			continue
		}
		for _, field := range relayFields {
			if field == "api_key_env" && entry.APIKeyEnv == "" {
				continue
			}
			key := "relays." + entry.Name + "." + field
			if field == "api_key" {
				out = append(out, relayAdoption{key: key})
				continue
			}
			out = append(out, relayAdoption{key: key, old: ptrRelayFieldValue(entry, field)})
		}
	}
	return out
}

func relayFieldEqual(a, b RelayEntry, field string) bool {
	switch field {
	case "address":
		return a.Address == b.Address
	case "api_key":
		return a.APIKey == b.APIKey
	case "api_key_env":
		return a.APIKeyEnv == b.APIKeyEnv
	case "register":
		return a.Register == b.Register
	case "trust_self_signed":
		return a.TrustSelfSigned == b.TrustSelfSigned
	}
	return false
}

func ptrRelayFieldValue(entry RelayEntry, field string) *Value {
	v := relayFieldValue(entry, field)
	return &v
}

func (c *core) notifyRelaysLocked(old, new []RelayEntry) {
	oldCopy := copyRelays(old)
	newCopy := copyRelays(new)
	for _, fn := range c.relaySubs {
		fn := fn
		c.notify.enqueue(func() { fn(oldCopy, newCopy) })
	}
}

func (c *core) secretLocked(key string) string {
	if c.closed {
		return ""
	}
	spec, ok := lookupKey(key)
	if !ok || !spec.Secret {
		return ""
	}
	// An embedded Broker has no pre-provisioned static key and no file watch, so
	// a read returns the empty string without reloading the file.
	if c.mode == ModeEmbedded {
		return ""
	}
	if _, err := c.reloadLocked(); err != nil {
		c.logger.Error("config: cannot refresh the configuration for a secret", "error", err)
	}
	return c.values[key].String
}

func (c *core) setLocked(actor Actor, key string, v Value) (Value, error) {
	if c.closed {
		return Value{}, ErrNotLoaded
	}
	// Every key that begins with relays. is refused before the file is read and
	// whatever the value is; the text names the terminal commands a person uses,
	// or, for an embedded Broker, the --relay options that set the entries.
	if name, relayKey := relayEntryName(key); relayKey {
		if c.mode == ModeEmbedded {
			return Value{}, &relayEntryReadOnlyError{embedded: true}
		}
		_, found := c.relayEntryLocked(name)
		return Value{}, &relayEntryReadOnlyError{name: name, path: c.paths.RelaysFile, add: !found}
	}
	spec, ok := lookupKey(key)
	if !ok {
		return Value{}, fmt.Errorf("%w: %s", ErrUnknownKey, key)
	}
	if spec.Secret {
		return Value{}, fmt.Errorf("%w: %s", ErrSecretKey, key)
	}
	// An embedded Broker holds the address and local socket keys at a fixed
	// empty value, so none of them can change.
	if c.mode == ModeEmbedded && isEmbeddedFixedKey(key) {
		return Value{}, fmt.Errorf("%w; %s cannot be set", ErrEmbeddedFixed, key)
	}
	if c.listenOverride && key == "broker.listen" {
		return Value{}, fmt.Errorf("%w: %s", ErrListenOverridden, key)
	}
	// A privileged port check runs before any pending external change is
	// adopted and before anything is written, so a refused caller leaves both
	// the file and memory untouched.
	if key == "broker.listen" && c.mode == ModeSystem && lowPrivilegedListenPort(v) {
		if err := c.checkLowPortAllowed(actor, v); err != nil {
			return Value{}, err
		}
	}
	// Adopt the pending external change first, by the reload rules and with its
	// audits, so validation starts from the values on disk. The bytes read here
	// are reused by the write-back and the restore after a failed write. An
	// embedded Broker adopts no change another writer makes to its file: it
	// reads the bytes only to rewrite them with the one key, and an in-memory
	// instance has no file to read.
	var read configBytes
	if !c.paths.InMemory {
		var err error
		if c.mode == ModeEmbedded {
			read, err = c.readConfigData()
		} else {
			read, err = c.reloadLocked()
		}
		if err != nil {
			// A read failure is internal, not invalid_argument: the caller's value
			// is fine and the file cannot be read for reasons outside its control.
			return Value{}, fmt.Errorf("cannot read %s: %w", c.paths.ConfigFile, err)
		}
	}
	if v.Kind != valueKindForSpec(spec) {
		return Value{}, wrapInvalid(key, "type does not match the key")
	}
	v = copyValue(v)
	if err := validateValue(spec, v); err != nil {
		return Value{}, wrapInvalid(key, err.Error())
	}

	candidate := copyValues(c.values)
	old := c.values[key]
	candidate[key] = v
	effective := c.effectiveListen
	if key == "broker.listen" {
		parsed, err := parseListen(v.String)
		if err != nil {
			return Value{}, wrapInvalid(key, err.Error())
		}
		effective = parsed
	}
	inGroup := isAddressGroupKey(key)
	var newAdvertised []AdvertisedAddr
	if inGroup {
		adv, err := c.buildAdvertised(candidate, effective, true)
		if err != nil {
			return Value{}, err
		}
		newAdvertised = adv
	}
	if err := crossKeyError(candidate, key); err != nil {
		return Value{}, err
	}
	for _, check := range c.validators[key] {
		if err := check(old, v); err != nil {
			return Value{}, wrapInvalid(key, err.Error())
		}
	}
	// Compare the derived alias even though a listen change cannot alter it, so
	// a future derivation change still passes the broker.alias validators.
	if key == "broker.listen" && !c.explicitAlias {
		derived := stringValue(c.defaultAliasLocked())
		if !valueEqual(derived, c.values["broker.alias"]) {
			for _, check := range c.validators["broker.alias"] {
				if err := check(c.values["broker.alias"], derived); err != nil {
					return Value{}, wrapInvalid("broker.alias", err.Error())
				}
			}
		}
	}

	// The bytes read above feed both parsing and the restore after a failed
	// write, so a concurrent external write cannot enter the file unadopted. An
	// in-memory instance commits without touching any file.
	var (
		doc   configDocument
		data  []byte
		wrote bool
	)
	if !c.paths.InMemory {
		original := read.data
		existed := read.exists
		parsed, err := parseConfigFile(original)
		if err != nil {
			return Value{}, fmt.Errorf("%w: %s: config file cannot be parsed", ErrInvalidValue, key)
		}
		if err := parsed.setKey(key, v); err != nil {
			return Value{}, err
		}
		data, err = parsed.bytes()
		if err != nil {
			return Value{}, err
		}
		if err := c.writeConfigBytes(data, original, existed); err != nil {
			return Value{}, err
		}
		doc = parsed
		wrote = true
	}

	oldAlias := c.values["broker.alias"]
	oldAdvertised := copyAddresses(c.advertised)

	c.values[key] = v
	if key == "broker.listen" {
		c.effectiveListen = effective
	}
	if key == "broker.alias" {
		c.explicitAlias = true
	}
	newAlias := c.values["broker.alias"]
	if key == "broker.listen" && !c.explicitAlias {
		newAlias = stringValue(c.defaultAliasLocked())
		c.values["broker.alias"] = newAlias
	}
	if inGroup {
		c.advertised = c.composeAdvertised(newAdvertised)
	}
	if wrote {
		c.file = &doc
		c.lastFileHash = sha256.Sum256(data)
	}
	c.publishAuditLimitsLocked()

	if key == "broker.address_check_interval" {
		c.startAddressTickerLocked(v.Duration)
	}

	if !valueEqual(old, v) {
		c.auditAppend(Event{
			Event:   EventConfigSet,
			Actor:   actor.Agent,
			Account: actor.Account,
			Key:     key,
			Old:     ptrValue(old),
			New:     ptrValue(v),
		})
	}
	c.notifyKeyLocked(key, old, v)
	if !valueEqual(oldAlias, newAlias) && key != "broker.alias" {
		c.notifyKeyLocked("broker.alias", oldAlias, newAlias)
	}
	if inGroup && !sameAddresses(oldAdvertised, c.advertised) {
		c.notifyAdvertisedLocked(oldAdvertised, c.advertised)
	}
	// An embedded Broker adopts no file, so its digest stays empty.
	if wrote && c.mode != ModeEmbedded {
		c.enqueueDigestLocked(data)
	}
	return old, nil
}

// writeConfigBytes writes the rewritten configuration in place; because the
// write truncates first, a failure puts the previous bytes back and records
// whatever remains on disk as adopted.
func (c *core) writeConfigBytes(data, original []byte, existed bool) error {
	if err := c.writeFile(c.paths.ConfigFile, data, c.mode); err != nil {
		c.logger.Error("config: cannot write the configuration file", "error", err)
		if existed {
			if restoreErr := c.writeFile(c.paths.ConfigFile, original, c.mode); restoreErr != nil {
				c.logger.Error("config: cannot restore the configuration file after a failed write", "error", restoreErr)
			}
		}
		if current, hashErr := readConfigFileLimited(c.paths.ConfigFile); hashErr == nil {
			c.lastFileHash = sha256.Sum256(current)
		} else if errors.Is(hashErr, os.ErrNotExist) {
			c.lastFileHash = sha256.Sum256(nil)
		} else {
			c.logger.Error("config: cannot read the configuration file after a failed write", "error", hashErr)
		}
		return err
	}
	return nil
}

// digestString returns ConfigDigest's form of the digest of data.
func digestString(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// enqueueDigestLocked makes the digest of data visible once every notification
// already queued for the same adoption has been delivered, so a caller that
// reads the new digest finds the subscribers reconfigured. The caller holds
// c.mu.
func (c *core) enqueueDigestLocked(data []byte) {
	digest := digestString(data)
	c.notify.enqueue(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.closed {
			return
		}
		c.digest = digest
	})
}

// enqueueRelaysDigestLocked makes the relays digest visible after the relay
// notifications of the same adoption, like enqueueDigestLocked. The caller holds
// c.mu.
func (c *core) enqueueRelaysDigestLocked(data []byte) {
	digest := digestString(data)
	c.notify.enqueue(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.closed {
			return
		}
		c.relaysDigest = digest
	})
}

func ptrValue(v Value) *Value {
	out := copyValue(v)
	return &out
}

func copyValues(in map[string]Value) map[string]Value {
	out := make(map[string]Value, len(in))
	for k, v := range in {
		out[k] = copyValue(v)
	}
	return out
}

func (c *core) notifyKeyLocked(key string, old, new Value) {
	oldCopy := copyValue(old)
	newCopy := copyValue(new)
	for _, fn := range c.subs[key] {
		fn := fn
		c.notify.enqueue(func() { fn(oldCopy, newCopy) })
	}
}

func (c *core) notifyAdvertisedLocked(old, new []AdvertisedAddr) {
	oldCopy := copyAddresses(old)
	newCopy := copyAddresses(new)
	for _, fn := range c.advSubs {
		fn := fn
		c.notify.enqueue(func() { fn(oldCopy, newCopy) })
	}
}

func (c *core) addressConfig(values map[string]Value, effective listenAddr) (advertiseSpec, []AdvertisedAddr, error) {
	adv, err := parseAdvertise(values["broker.advertise"].String)
	if err != nil {
		return advertiseSpec{}, nil, wrapInvalid("broker.advertise", err.Error())
	}
	extra, err := parseExtra(values["broker.advertise_extra"].Strings, adv, effective)
	if err != nil {
		return advertiseSpec{}, nil, wrapInvalid("broker.advertise_extra", err.Error())
	}
	return adv, extra, nil
}

func (c *core) buildAdvertised(values map[string]Value, effective listenAddr, forceRoutes bool) ([]AdvertisedAddr, error) {
	adv, extra, err := c.addressConfig(values, effective)
	if err != nil {
		return nil, err
	}
	var routes []netip.Addr
	if needsRoutes(effective, adv) {
		routes, err = c.routesForLocked(forceRoutes)
		if err != nil {
			c.logger.Error("config: cannot enumerate the default-route addresses; keeping the previous list", "error", err)
			routes = c.routes
		}
	}
	return computeAdvertised(effective, adv, extra, routes)
}

func (c *core) routesForLocked(force bool) ([]netip.Addr, error) {
	if c.routesValid && !force {
		return c.routes, nil
	}
	addrs, err := c.routesSrc.DefaultRouteAddresses()
	if err != nil {
		return c.routes, err
	}
	c.routes = addrs
	c.routesValid = true
	return addrs, nil
}

// tickerExitReporter is implemented by tickers whose driving goroutine signals
// its exit; the address-ticker tests use it to assert no old goroutine remains.
type tickerExitReporter interface {
	tickerExited()
}

func (c *core) startAddressTickerLocked(d time.Duration) {
	// An embedded Broker has no address-check ticker.
	if c.noBackground || c.mode == ModeEmbedded {
		return
	}
	if c.addrTicker != nil {
		c.addrTicker.Stop()
		if c.addrTickerDone != nil {
			close(c.addrTickerDone)
		}
	}
	done := make(chan struct{})
	t := c.newTicker(d)
	c.addrTicker = t
	c.addrTickerDone = done
	go func() {
		if reporter, ok := t.(tickerExitReporter); ok {
			defer reporter.tickerExited()
		}
		for {
			select {
			case <-t.C():
				c.reevaluateAdvertised()
			case <-done:
				return
			}
		}
	}()
}

func (c *core) reevaluateAdvertised() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	adv, _, err := c.addressConfig(c.values, c.effectiveListen)
	if err != nil {
		c.logger.Error("config: cannot parse the address configuration", "error", err)
		return
	}
	if !needsRoutes(c.effectiveListen, adv) {
		return
	}
	if _, err := c.routesForLocked(true); err != nil {
		c.logger.Error("config: cannot re-enumerate the default-route addresses; keeping the previous list", "error", err)
		return
	}
	newList, err := c.buildAdvertised(c.values, c.effectiveListen, false)
	if err != nil {
		c.logger.Error("config: cannot recompute the advertised addresses", "error", err)
		return
	}
	newList = c.composeAdvertised(newList)
	if sameAddresses(c.advertised, newList) {
		return
	}
	old := copyAddresses(c.advertised)
	c.advertised = newList
	c.notifyAdvertisedLocked(old, newList)
}

func (c *core) reloadFromDisk() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if _, err := c.reloadLocked(); err != nil {
		c.logger.Error("config: reload failed", "error", err)
	}
	if err := c.reloadRelaysLocked(); err != nil {
		c.logger.Error("config: reload failed", "error", err)
	}
}

type configBytes struct {
	data   []byte
	exists bool
}

func (c *core) readConfigData() (configBytes, error) {
	data, err := c.readFile(c.paths.ConfigFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return configBytes{}, nil
		}
		return configBytes{}, err
	}
	return configBytes{data: data, exists: true}, nil
}

func (c *core) reloadLocked() (configBytes, error) {
	read, err := c.readConfigData()
	if err != nil {
		return configBytes{}, err
	}
	data := read.data
	hash := sha256.Sum256(data)
	if hash == c.lastFileHash {
		return read, nil
	}
	c.lastFileHash = hash

	doc, err := parseConfigFile(data)
	if err != nil {
		c.logger.Error("config: configuration file cannot be parsed; keeping the current values", "error", err)
		return read, nil
	}
	if doc.empty {
		// An empty file during a reload is the truncation window of an in-place
		// rewrite, not a request to reset every value. Only Load treats an
		// empty file as an empty configuration.
		c.logger.Error("config: configuration file is empty or missing; keeping the current values")
		return read, nil
	}
	c.file = &doc
	// A configuration file change re-evaluates the ignored relays section; the
	// relay entries themselves come from relays.yaml and are left alone.
	if doc.hasRelaysSection != c.ignoredRelaysSection {
		c.ignoredRelaysSection = doc.hasRelaysSection
		if doc.hasRelaysSection {
			c.logger.Warn(ignoredRelaysSectionWarning(c.paths.ConfigFile, c.paths.RelaysFile))
		}
	}

	// Snapshot the pre-reload values. Adoption writes into c.values, so a
	// reference to the live map would make every later comparison see the new
	// value as old and skip the effective listen address and ticker updates.
	values := copyValues(c.values)
	// group refers to the package-level addressGroupKeys slice. It is read
	// only and must never be modified here: every reload shares the same slice.
	group := addressGroupKeys

	if c.listenOverride {
		c.noteIgnoredListen(doc)
	}

	candidate := copyValues(values)
	groupValid := true
	for _, name := range group {
		if c.listenOverride && name == "broker.listen" {
			candidate[name] = values[name]
			continue
		}
		if bad, ok := doc.invalid[name]; ok {
			c.logger.Error("config: keeping the current value of an invalid key", "key", name, "error", bad)
			groupValid = false
			continue
		}
		spec, _ := lookupKey(name)
		if !doc.present[name] {
			candidate[name] = defaultValue(spec, defaultContext{})
		} else {
			candidate[name] = copyValue(doc.values[name])
		}
		if err := validateValue(spec, candidate[name]); err != nil {
			c.logger.Error("config: keeping the current value of an invalid key", "key", name, "error", err)
			groupValid = false
		}
	}

	effective := c.effectiveListen
	if !c.listenOverride && groupValid {
		parsed, err := parseListen(candidate["broker.listen"].String)
		if err != nil {
			c.logger.Error("config: keeping the current listen address group", "key", "broker.listen", "error", err)
			groupValid = false
		} else {
			effective = parsed
		}
	}
	if groupValid {
		if _, err := c.buildAdvertised(candidate, effective, false); err != nil {
			c.logger.Error("config: keeping the current listen and advertised address group", "error", err)
			groupValid = false
		}
	}
	if groupValid {
		for _, name := range group {
			if valueEqual(candidate[name], values[name]) {
				continue
			}
			for _, check := range c.validators[name] {
				if err := check(values[name], candidate[name]); err != nil {
					c.logger.Error("config: a validator rejected a reloaded value", "key", name, "error", err)
					groupValid = false
					break
				}
			}
			if !groupValid {
				break
			}
		}
	}
	if groupValid && c.rejectReloadedLowPort(values["broker.listen"], candidate["broker.listen"]) {
		groupValid = false
	}
	if !groupValid {
		for _, name := range group {
			candidate[name] = values[name]
		}
		effective = c.effectiveListen
	}

	type adoption struct {
		key   string
		old   Value
		new   Value
		audit bool
	}
	var adoptions []adoption

	// Cross-key groups are judged as a whole, not member by member, or the result
	// would depend on the lexicographic order of the keys.
	for _, members := range crossKeyGroups {
		groupCandidate := copyValues(candidate)
		groupOK := true
		for _, name := range members {
			spec, _ := lookupKey(name)
			if bad, ok := doc.invalid[name]; ok {
				c.logger.Error("config: keeping a cross-key group; a member is invalid", "key", name, "error", bad)
				groupOK = false
				break
			}
			var next Value
			if doc.present[name] {
				next = copyValue(doc.values[name])
			} else {
				next = defaultValue(spec, defaultContext{})
			}
			if err := validateValue(spec, next); err != nil {
				c.logger.Error("config: keeping a cross-key group; a member is invalid", "key", name, "error", err)
				groupOK = false
				break
			}
			groupCandidate[name] = next
		}
		if groupOK {
			if err := validateCrossKeys(groupCandidate); err != nil {
				c.logger.Error("config: keeping a cross-key group; the combination is invalid", "group", members[0], "error", err)
				groupOK = false
			}
		}
		if groupOK {
			for _, name := range members {
				if valueEqual(groupCandidate[name], values[name]) {
					continue
				}
				for _, check := range c.validators[name] {
					if err := check(values[name], groupCandidate[name]); err != nil {
						c.logger.Error("config: keeping a cross-key group; a validator rejected a member", "key", name, "error", err)
						groupOK = false
						break
					}
				}
				if !groupOK {
					break
				}
			}
		}
		if !groupOK {
			for _, name := range members {
				candidate[name] = values[name]
			}
			continue
		}
		for _, name := range members {
			candidate[name] = groupCandidate[name]
			if !valueEqual(groupCandidate[name], values[name]) {
				adoptions = append(adoptions, adoption{key: name, old: values[name], new: groupCandidate[name], audit: true})
			}
		}
	}

	for _, name := range allKeyNames() {
		if isAddressGroupKey(name) || name == "broker.alias" || groupForKey(name) != nil {
			continue
		}
		if bad, ok := doc.invalid[name]; ok {
			c.logger.Error("config: keeping the current value of an invalid key", "key", name, "error", bad)
			candidate[name] = values[name]
			continue
		}
		var next Value
		spec, _ := lookupKey(name)
		if doc.present[name] {
			next = copyValue(doc.values[name])
		} else {
			next = defaultValue(spec, defaultContext{})
		}
		if err := validateValue(spec, next); err != nil {
			c.logger.Error("config: keeping the current value of an invalid key", "key", name, "error", err)
			continue
		}
		if valueEqual(next, values[name]) {
			continue
		}
		probe := copyValues(candidate)
		probe[name] = next
		if err := crossKeyError(probe, name); err != nil {
			c.logger.Error("config: keeping the current value; it conflicts with another key", "key", name, "error", err)
			continue
		}
		rejected := false
		for _, check := range c.validators[name] {
			if err := check(values[name], next); err != nil {
				c.logger.Error("config: a validator rejected a reloaded value", "key", name, "error", err)
				rejected = true
				break
			}
		}
		if rejected {
			continue
		}
		candidate[name] = next
		adoptions = append(adoptions, adoption{key: name, old: values[name], new: next, audit: true})
	}

	wasExplicit := c.explicitAlias
	var aliasOld, aliasNew Value
	if bad, ok := doc.invalid["broker.alias"]; ok {
		c.logger.Error("config: keeping the current alias; the file value is invalid", "error", bad)
	} else if !doc.present["broker.alias"] {
		newAlias := stringValue(c.defaultAliasLocked())
		accepted := true
		if !valueEqual(newAlias, values["broker.alias"]) {
			// Run the broker.alias validators on the derived alias before
			// adopting it; a rejection keeps the previous value.
			for _, check := range c.validators["broker.alias"] {
				if err := check(values["broker.alias"], newAlias); err != nil {
					c.logger.Error("config: keeping the current alias; a validator rejected the derived alias", "key", "broker.alias", "error", err)
					accepted = false
					break
				}
			}
			if accepted {
				aliasOld = values["broker.alias"]
				aliasNew = newAlias
				candidate["broker.alias"] = newAlias
				adoptions = append(adoptions, adoption{key: "broker.alias", old: aliasOld, new: aliasNew, audit: wasExplicit})
			} else {
				// Keeping the old alias keeps the listen address group at its old
				// values as well, so the alias decision and the listener move
				// together.
				for _, name := range group {
					candidate[name] = values[name]
				}
				effective = c.effectiveListen
				groupValid = false
			}
		}
		// A rejected derivation leaves the previous value in effect, so keep
		// the explicit flag as it was; only an adopted or unchanged
		// derivation makes the alias derived again.
		if accepted {
			c.explicitAlias = false
		}
	} else {
		newAlias := copyValue(doc.values["broker.alias"])
		spec, _ := lookupKey("broker.alias")
		if err := validateValue(spec, newAlias); err != nil {
			c.logger.Error("config: keeping the current alias; the file value is invalid", "key", "broker.alias", "error", err)
		} else {
			// Run the broker.alias validators on a changed configured alias; a
			// rejection keeps the previous alias.
			accepted := true
			if !valueEqual(newAlias, values["broker.alias"]) {
				for _, check := range c.validators["broker.alias"] {
					if err := check(values["broker.alias"], newAlias); err != nil {
						c.logger.Error("config: keeping the current alias; a validator rejected the reloaded alias", "key", "broker.alias", "error", err)
						accepted = false
						break
					}
				}
			}
			if accepted {
				if !valueEqual(newAlias, values["broker.alias"]) {
					aliasOld = values["broker.alias"]
					aliasNew = newAlias
					candidate["broker.alias"] = newAlias
					adoptions = append(adoptions, adoption{key: "broker.alias", old: aliasOld, new: aliasNew, audit: true})
				}
				c.explicitAlias = true
			} else {
				// Keeping the old alias means the listen address group must
				// keep its old values too, as on the derived-alias path.
				for _, name := range group {
					candidate[name] = values[name]
				}
				effective = c.effectiveListen
				groupValid = false
			}
		}
	}

	oldAdvertised := copyAddresses(c.advertised)
	for _, name := range group {
		if valueEqual(candidate[name], values[name]) {
			continue
		}
		adoptions = append(adoptions, adoption{key: name, old: values[name], new: candidate[name], audit: true})
	}
	for _, a := range adoptions {
		c.values[a.key] = a.new
	}
	c.publishAuditLimitsLocked()
	if !c.listenOverride && !valueEqual(candidate["broker.listen"], values["broker.listen"]) {
		c.effectiveListen = effective
	}

	recomputed := false
	if groupValid {
		if newList, err := c.buildAdvertised(c.values, c.effectiveListen, false); err == nil {
			c.advertised = c.composeAdvertised(newList)
			recomputed = true
		}
	}
	if !recomputed {
		c.advertised = c.composeAdvertised(directAddresses(c.advertised))
	}

	for _, a := range adoptions {
		if a.audit {
			c.auditAppend(Event{
				Event: EventConfigFileChanged,
				Key:   a.key,
				Old:   ptrValue(a.old),
				New:   ptrValue(a.new),
			})
		}
		c.notifyKeyLocked(a.key, a.old, a.new)
	}
	if !sameAddresses(oldAdvertised, c.advertised) {
		c.notifyAdvertisedLocked(oldAdvertised, c.advertised)
	}
	if !valueEqual(c.values["broker.address_check_interval"], values["broker.address_check_interval"]) {
		c.startAddressTickerLocked(c.values["broker.address_check_interval"].Duration)
	}
	c.enqueueDigestLocked(data)
	return read, nil
}

// reloadRelaysLocked reads relays.yaml and adopts its entries under the same
// rule the configuration file's relays section had: an invalid file keeps every
// current entry. A change writes one config_file_changed record per changed
// relay key, notifies the relay subscribers once and then moves the relays
// digest through the notification queue.
func (c *core) reloadRelaysLocked() error {
	if c.paths.RelaysFile == "" {
		return nil
	}
	read, doc, err := c.readRelaysFile()
	if err != nil {
		c.logger.Error("config: keeping the current relay entries; relays.yaml cannot be used", "error", err)
		return nil
	}
	hash := sha256.Sum256(read.data)
	if hash == c.lastRelaysHash {
		return nil
	}
	resolved, err := resolveRelayKeyVariables(doc.relays, lookupRelayEnv)
	if err != nil {
		c.logger.Error("config: keeping the current relay entries; relays.yaml cannot be used", "error", err)
		return nil
	}
	c.lastRelaysHash = hash

	old := copyRelays(c.relays)
	oldObsolete := copyStrings(c.relaysObsolete)
	changed := !relaysEqual(old, resolved)
	var adoptions []relayAdoption
	if changed {
		adoptions = relayAuditAdoptions(old, resolved)
	}
	c.relays = copyRelays(resolved)
	c.relaysObsolete = copyStrings(doc.relaysObsolete)
	if !stringsEqual(oldObsolete, c.relaysObsolete) {
		for _, key := range c.relaysObsolete {
			c.logger.Warn(obsoleteKeyWarning(key))
		}
	}

	oldAdvertised := copyAddresses(c.advertised)
	if newList, err := c.buildAdvertised(c.values, c.effectiveListen, false); err == nil {
		c.advertised = c.composeAdvertised(newList)
	} else {
		c.advertised = c.composeAdvertised(directAddresses(c.advertised))
	}
	for _, a := range adoptions {
		c.auditAppend(Event{Event: EventConfigFileChanged, Key: a.key, Old: a.old, New: a.new})
	}
	if changed {
		c.notifyRelaysLocked(old, c.relays)
	}
	if !sameAddresses(oldAdvertised, c.advertised) {
		c.notifyAdvertisedLocked(oldAdvertised, c.advertised)
	}
	c.enqueueRelaysDigestLocked(read.data)
	return nil
}

func (c *core) noteIgnoredListen(doc configDocument) {
	raw := ""
	if n := doc.nodeFor("broker.listen"); n != nil {
		raw = n.Value
	}
	if raw == c.lastIgnoredListen {
		return
	}
	c.lastIgnoredListen = raw
	c.logger.Error("config: ignoring broker.listen because the command line fixed the listen address")
}
