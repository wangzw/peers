package relay

import (
	"bytes"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/wangzw/peers/internal/relay/relayusers"
	relayserver "github.com/wangzw/peers/pkg/relay"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

const maxRelayConfigFileBytes = 1 << 20

// Config is a parsed relay configuration file.
type Config struct {
	address        string // relay.address in canonical form, empty when unset
	addressSet     bool
	addressHasPort bool // relay.address names a port, not only a host
	tls            relayserver.Mode
	listen         string // the effective relay.listen value
	listenSet      bool
	dataDir        string // the effective relay.data_dir value
	dataDirSet     bool
	trusted        []netip.Prefix
	header         string
	maxConns       int
	maxUnauth      int
	maxUnAuthPS    int
	maxRelayed     int
	bandwidth      int64

	handshake         time.Duration
	heartbeat         time.Duration
	registration      time.Duration
	streamWrite       time.Duration
	accept            time.Duration
	tokenLifetime     time.Duration
	pair              time.Duration
	idle              time.Duration
	usageLog          time.Duration
	limits            limitSet
	userLimits        map[string]limitSet
	logLevel          string
	updateCheck       bool
	updateCheckPeriod time.Duration

	// The obsolete keys the file sets, in file order; their values are ignored.
	obsolete []string

	keyLines map[string]int
}

// limitSet holds the limits block or one relay user's overrides; a zero field
// in an override means the limit was not set. controlConnections is zero when
// the file sets none, which the engine reads as four times registrations.
// quotaSet and quotaPeriodSet distinguish an explicit quota of 0, and an
// explicit period, from an absent override.
type limitSet struct {
	registrations           int
	relayedConnections      int
	controlConnections      int
	attemptsPerMinute       int
	dialsPerTarget          int
	bandwidth               int64
	linkConnectionBandwidth int64
	fileConnectionBandwidth int64
	quota                   int64
	quotaSet                bool
	quotaPeriod             relayserver.QuotaPeriod
	quotaPeriodSet          bool
}

type configKeyFormat int

const (
	formatAddress configKeyFormat = iota
	formatTLSMode
	formatListen
	formatGatewayList
	formatHeader
	formatLogLevel
	formatInt
	formatDuration
	formatBool
	formatDataDir
	formatQuotaPeriod
)

// configKey is one key of the relay configuration file. def is the default as
// the reference page shows it; empty and derived mark the keys whose default is
// spelled as a word there. doc is the one-sentence description the text output
// of config list and config get prints below the key. secret marks a key whose
// value must not appear in the run log; no key in this release sets it.
type configKey struct {
	name    string
	format  configKeyFormat
	doc     string
	def     string
	empty   bool
	derived bool
	secret  bool
	minInt  int64
	minDur  time.Duration
	maxDur  time.Duration
}

// obsoleteKeys are the keys a version 1 configuration may still set. They are
// accepted, ignored and warned about.
var obsoleteKeys = map[string]bool{
	"relay.tls_cert_file": true,
	"relay.tls_key_file":  true,
}

var configKeyTable = []configKey{
	{name: "relay.address", format: formatAddress, doc: "The address Brokers use to reach this relay, as host or host:port; the port defaults to 443.", empty: true},
	{name: "relay.tls", format: formatTLSMode, doc: "How TLS is terminated on the listener: self_signed or off.", def: string(relayserver.ModeSelfSigned)},
	{name: "relay.listen", format: formatListen, doc: "Address and port to listen on; an empty host means every local address.", derived: true},
	{name: "relay.data_dir", format: formatDataDir, doc: "The data directory relay.data_dir names must already exist, with owner the relay's account, group the relay's group and mode 0700; without it the level's data directory is used.", derived: true},
	{name: "relay.trusted_gateways", format: formatGatewayList, doc: "Gateways whose forwarding headers are trusted, as IP addresses or prefixes.", empty: true},
	{name: "relay.client_address_header", format: formatHeader, doc: "The header a trusted gateway sets with the client's address.", def: relayserver.DefaultConfig().ClientAddressHeader},
	{name: "relay.max_connections", format: formatInt, doc: "Largest number of open TCP connections of every kind.", def: strconv.Itoa(relayserver.DefaultConfig().MaxConnections), minInt: 1},
	{name: "relay.max_unauthenticated", format: formatInt, doc: "Largest number of connections held before authentication.", def: strconv.Itoa(relayserver.DefaultConfig().MaxUnauthenticated), minInt: 1},
	{name: "relay.max_unauthenticated_per_source", format: formatInt, doc: "Largest number of unauthenticated connections from one source.", def: strconv.Itoa(relayserver.DefaultConfig().MaxUnauthenticatedPerSource), minInt: 1},
	{name: "relay.max_relayed_connections", format: formatInt, doc: "Largest number of relayed connections, pending dials included.", def: strconv.Itoa(relayserver.DefaultConfig().MaxRelayedConnections), minInt: 1},
	{name: "relay.bandwidth", format: formatInt, doc: "Bytes per second forwarded for the whole relay.", def: strconv.FormatInt(relayserver.DefaultConfig().Bandwidth, 10), minInt: 1},
	{name: "relay.handshake_timeout", format: formatDuration, doc: "Time allowed to send a complete request.", def: shortestDuration(relayserver.DefaultConfig().HandshakeTimeout)},
	{name: "relay.heartbeat_interval", format: formatDuration, doc: "Interval of a registration stream's heartbeats.", def: shortestDuration(relayserver.DefaultConfig().HeartbeatInterval), minDur: 5 * time.Second, maxDur: 60 * time.Second},
	{name: "relay.registration_timeout", format: formatDuration, doc: "Time a registration may go without a keepalive.", def: shortestDuration(relayserver.DefaultConfig().RegistrationTimeout)},
	{name: "relay.stream_write_timeout", format: formatDuration, doc: "Time allowed for one write to a registration stream.", def: shortestDuration(relayserver.DefaultConfig().StreamWriteTimeout)},
	{name: "relay.accept_timeout", format: formatDuration, doc: "Time a target has to accept or decline a dial.", def: shortestDuration(relayserver.DefaultConfig().AcceptTimeout)},
	{name: "relay.token_lifetime", format: formatDuration, doc: "Lifetime of a data connection's token.", def: shortestDuration(relayserver.DefaultConfig().TokenLifetime)},
	{name: "relay.pair_timeout", format: formatDuration, doc: "Time one data connection waits for its peer.", def: shortestDuration(relayserver.DefaultConfig().PairTimeout)},
	{name: "relay.idle_timeout", format: formatDuration, doc: "Time a relayed connection may carry no payload byte.", def: shortestDuration(relayserver.DefaultConfig().IdleTimeout)},
	{name: "relay.usage_log_interval", format: formatDuration, doc: "Interval of the usage log lines.", def: shortestDuration(relayserver.DefaultConfig().UsageLogInterval), minDur: time.Minute},
	{name: "limits.registrations", format: formatInt, doc: "Registrations each relay user may hold.", def: strconv.Itoa(relayserver.DefaultLimits().Registrations), minInt: 1},
	{name: "limits.relayed_connections", format: formatInt, doc: "Relayed connections each relay user may have joined or pending.", def: strconv.Itoa(relayserver.DefaultLimits().RelayedConnections), minInt: 1},
	{name: "limits.control_connections", format: formatInt, doc: "Control-plane connections each relay user may hold; four times that user's registrations unless set.", derived: true, minInt: 1},
	{name: "limits.attempts_per_minute", format: formatInt, doc: "Registration and dial attempts each relay user may make per minute.", def: strconv.Itoa(relayserver.DefaultLimits().AttemptsPerMinute), minInt: 1},
	{name: "limits.dials_per_target_per_minute", format: formatInt, doc: "Dials each relay user may make to one rendezvous id per minute.", def: strconv.Itoa(relayserver.DefaultLimits().DialsPerTargetPerMinute), minInt: 1},
	{name: "limits.bandwidth", format: formatInt, doc: "Bytes per second each relay user may send.", def: strconv.FormatInt(relayserver.DefaultLimits().Bandwidth, 10), minInt: 1},
	{name: "limits.link_connection_bandwidth", format: formatInt, doc: "Bytes per second each relay user may send over one relayed connection whose connection type is link.", def: strconv.FormatInt(relayserver.DefaultLimits().LinkConnectionBandwidth, 10), minInt: 1},
	{name: "limits.file_connection_bandwidth", format: formatInt, doc: "Bytes per second each relay user may send over one relayed connection whose connection type is file.", def: strconv.FormatInt(relayserver.DefaultLimits().FileConnectionBandwidth, 10), minInt: 1},
	{name: "limits.quota", format: formatInt, doc: "Payload bytes each relay user may send through the relay in one calendar quota period (day from 00:00 UTC, week from Monday 00:00 UTC, month from the first day 00:00 UTC); 0 means no quota.", def: strconv.FormatInt(relayserver.DefaultLimits().Quota, 10), minInt: 0},
	{name: "limits.quota_period", format: formatQuotaPeriod, doc: "Calendar period the traffic quota covers, in UTC: day from 00:00, week from Monday 00:00 or month from the first day 00:00.", def: string(relayserver.DefaultLimits().QuotaPeriod)},
	{name: "user_limits.<user>.registrations", format: formatInt, doc: "Override of limits.registrations for one relay user; unset, the limits value applies.", derived: true, minInt: 1},
	{name: "user_limits.<user>.relayed_connections", format: formatInt, doc: "Override of limits.relayed_connections for one relay user; unset, the limits value applies.", derived: true, minInt: 1},
	{name: "user_limits.<user>.control_connections", format: formatInt, doc: "Override of limits.control_connections for one relay user; unset, the limits value applies.", derived: true, minInt: 1},
	{name: "user_limits.<user>.attempts_per_minute", format: formatInt, doc: "Override of limits.attempts_per_minute for one relay user; unset, the limits value applies.", derived: true, minInt: 1},
	{name: "user_limits.<user>.dials_per_target_per_minute", format: formatInt, doc: "Override of limits.dials_per_target_per_minute for one relay user; unset, the limits value applies.", derived: true, minInt: 1},
	{name: "user_limits.<user>.bandwidth", format: formatInt, doc: "Override of limits.bandwidth for one relay user; unset, the limits value applies.", derived: true, minInt: 1},
	{name: "user_limits.<user>.link_connection_bandwidth", format: formatInt, doc: "Override of limits.link_connection_bandwidth for one relay user; unset, the limits value applies.", derived: true, minInt: 1},
	{name: "user_limits.<user>.file_connection_bandwidth", format: formatInt, doc: "Override of limits.file_connection_bandwidth for one relay user; unset, the limits value applies.", derived: true, minInt: 1},
	{name: "user_limits.<user>.quota", format: formatInt, doc: "Override of limits.quota for one relay user; 0 means no quota for that user.", derived: true, minInt: 0},
	{name: "user_limits.<user>.quota_period", format: formatQuotaPeriod, doc: "Override of limits.quota_period for one relay user; unset, the limits value applies.", derived: true},
	{name: "log.level", format: formatLogLevel, doc: "Log level: debug, info, warn or error.", def: "info"},
	{name: "update.check", format: formatBool, doc: "Whether to check GitHub for a newer release.", def: "true"},
	{name: "update.check_interval", format: formatDuration, doc: "Interval between the checks, at least 1h.", def: "24h", minDur: time.Hour},
}

var configKeySpecs = func() map[string]*configKey {
	specs := make(map[string]*configKey, len(configKeyTable))
	for i := range configKeyTable {
		specs[configKeyTable[i].name] = &configKeyTable[i]
	}
	return specs
}()

var relayLogLevels = map[string]bool{"debug": true, "info": true, "warn": true, "error": true}

func defaultConfig() Config {
	dc := relayserver.DefaultConfig()
	dl := relayserver.DefaultLimits()
	return Config{
		tls:           dc.Mode,
		header:        dc.ClientAddressHeader,
		maxConns:      dc.MaxConnections,
		maxUnauth:     dc.MaxUnauthenticated,
		maxUnAuthPS:   dc.MaxUnauthenticatedPerSource,
		maxRelayed:    dc.MaxRelayedConnections,
		bandwidth:     dc.Bandwidth,
		handshake:     dc.HandshakeTimeout,
		heartbeat:     dc.HeartbeatInterval,
		registration:  dc.RegistrationTimeout,
		streamWrite:   dc.StreamWriteTimeout,
		accept:        dc.AcceptTimeout,
		tokenLifetime: dc.TokenLifetime,
		pair:          dc.PairTimeout,
		idle:          dc.IdleTimeout,
		usageLog:      dc.UsageLogInterval,
		limits: limitSet{
			registrations:           dl.Registrations,
			relayedConnections:      dl.RelayedConnections,
			attemptsPerMinute:       dl.AttemptsPerMinute,
			dialsPerTarget:          dl.DialsPerTargetPerMinute,
			bandwidth:               dl.Bandwidth,
			linkConnectionBandwidth: dl.LinkConnectionBandwidth,
			fileConnectionBandwidth: dl.FileConnectionBandwidth,
			quota:                   dl.Quota,
			quotaPeriod:             dl.QuotaPeriod,
		},
		userLimits:        make(map[string]limitSet),
		logLevel:          "info",
		updateCheck:       true,
		updateCheckPeriod: 24 * time.Hour,
		keyLines:          make(map[string]int),
	}
}

// LoadConfig reads and validates a relay configuration file. A file without
// relay.address is valid; AddressSet reports whether it sets the address.
func LoadConfig(path string) (Config, error) {
	data, err := readRelayConfigFile(path)
	if err != nil {
		return Config{}, err
	}
	return decodeRelayConfig(path, data)
}

// AddressSetInFile reports whether the configuration file at path parses and
// sets relay.address, whatever the validation of its other keys. A file that
// cannot be read or does not parse is an error. Installation asks this because
// a relay holds, serving nothing, exactly when its file parses without
// relay.address.
func AddressSetInFile(path string) (bool, error) {
	data, err := readRelayConfigFile(path)
	if err != nil {
		return false, err
	}
	root, err := parseRelayConfig(data)
	if err != nil {
		return false, fmt.Errorf("%s: %w", path, err)
	}
	cfg, _ := decodeRelayConfigCollecting(path, root)
	return cfg.AddressSet(), nil
}

// DataDirInFile reads relay.data_dir from the relay configuration file at
// path. A missing file sets no directory; a file that cannot be read or
// parsed, or an invalid value, gives an error naming the file or the key.
// Other keys are not validated.
func DataDirInFile(path string) (string, bool, error) {
	data, err := readRelayConfigFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", false, nil
		}
		return "", false, err
	}
	root, err := parseRelayConfig(data)
	if err != nil {
		return "", false, fmt.Errorf("%s: %w", path, err)
	}
	cfg, errs := decodeRelayConfigCollecting(path, root)
	for _, err := range errs {
		if strings.Contains(err.Error(), "relay.data_dir") {
			return "", false, fmt.Errorf("%s: %w", path, err)
		}
	}
	dir, set := cfg.DataDir()
	return dir, set, nil
}

// decodeRelayConfig parses and validates data as the configuration file at
// path.
func decodeRelayConfig(path string, data []byte) (Config, error) {
	cfg := defaultConfig()
	root, err := parseRelayConfig(data)
	if err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	if root != nil {
		if err := cfg.apply(root); err != nil {
			return Config{}, fmt.Errorf("%s: %w", path, err)
		}
	}
	if err := cfg.validateCrossKeys(); err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

// loadConfigForStart opens the configuration file at path without following a
// symbolic link, checks the owner only, reads and parses it, and applies every
// key. It returns the digest of the bytes it read and the validation errors in
// file order rather than the first, so a holding relay can name them all. A
// file that cannot be read or does not parse refuses the start.
func loadConfigForStart(path string, rule fileRule) (Config, string, []error, error) {
	f, err := openAndCheck(path, rule)
	if err != nil {
		return Config{}, "", nil, err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxRelayConfigFileBytes+1))
	if err != nil {
		return Config{}, "", nil, fmt.Errorf("cannot read the relay configuration %s: %w", path, err)
	}
	if len(data) > maxRelayConfigFileBytes {
		return Config{}, "", nil, fmt.Errorf("%s: the file is larger than 1 MiB", path)
	}
	root, err := parseRelayConfig(data)
	if err != nil {
		return Config{}, "", nil, fmt.Errorf("%s: %w", path, err)
	}
	cfg, errs := decodeRelayConfigCollecting(path, root)
	return cfg, relayusers.Digest(data), errs, nil
}

// configError pairs a validation error with the line it belongs to, so the
// holding warning can list the errors in file order.
type configError struct {
	line int
	err  error
}

// decodeRelayConfigCollecting applies every key and returns the key and
// cross-key errors in file order, each wrapped with the path as a start with
// relay.address set reports it. The valid keys are applied, so AddressSet and
// the obsolete keys are known even when another key fails.
func decodeRelayConfigCollecting(path string, root *yaml.Node) (Config, []error) {
	cfg := defaultConfig()
	var collected []configError
	if root != nil {
		cfg.applyCollecting(root, &collected)
	}
	// Cross-key rules run only when every key is valid, as a start with
	// relay.address set reports a key error before it reaches them.
	if len(collected) == 0 {
		cfg.validateCrossKeysCollecting(&collected)
	}
	sort.SliceStable(collected, func(i, j int) bool { return collected[i].line < collected[j].line })
	if len(collected) == 0 {
		return cfg, nil
	}
	errs := make([]error, len(collected))
	for i, c := range collected {
		errs[i] = fmt.Errorf("%s: %w", path, c.err)
	}
	return cfg, errs
}

// applyCollecting applies every section, collecting each key error instead of
// stopping at the first.
func (c *Config) applyCollecting(root *yaml.Node, errs *[]configError) {
	for i := 0; i+1 < len(root.Content); i += 2 {
		key := root.Content[i]
		value := root.Content[i+1]
		switch key.Value {
		case "relay", "limits", "log", "update":
			c.applySectionCollecting(key, value, errs)
		case "user_limits":
			c.applyUserLimitsCollecting(key, value, errs)
		default:
			*errs = append(*errs, configError{key.Line, fmt.Errorf("%s at line %d: unknown section", key.Value, key.Line)})
		}
	}
}

// applySectionCollecting applies one section, collecting each key error.
func (c *Config) applySectionCollecting(key, node *yaml.Node, errs *[]configError) {
	if node.Kind != yaml.MappingNode {
		*errs = append(*errs, configError{node.Line, fmt.Errorf("%s at line %d: section must be a mapping", key.Value, key.Line)})
		return
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		leaf := node.Content[i]
		full := key.Value + "." + leaf.Value
		if obsoleteKeys[full] {
			c.markObsolete(full)
			continue
		}
		spec, ok := configKeySpecs[full]
		if !ok {
			*errs = append(*errs, configError{leaf.Line, fmt.Errorf("%s at line %d: unknown key", full, leaf.Line)})
			continue
		}
		if err := c.setKey(spec, leaf.Line, node.Content[i+1]); err != nil {
			*errs = append(*errs, configError{leaf.Line, err})
			continue
		}
		c.keyLines[full] = leaf.Line
	}
}

// applyUserLimitsCollecting applies the per-user limits, collecting each error.
func (c *Config) applyUserLimitsCollecting(key, node *yaml.Node, errs *[]configError) {
	if node.Kind != yaml.MappingNode {
		*errs = append(*errs, configError{node.Line, fmt.Errorf("%s at line %d: section must be a mapping", key.Value, key.Line)})
		return
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		user := node.Content[i]
		entry := node.Content[i+1]
		if !validRelayUserName(user.Value) {
			*errs = append(*errs, configError{user.Line, fmt.Errorf("user_limits.%s at line %d: invalid relay user name", user.Value, user.Line)})
			continue
		}
		if entry.Kind != yaml.MappingNode {
			*errs = append(*errs, configError{entry.Line, fmt.Errorf("user_limits.%s at line %d: must be a mapping", user.Value, user.Line)})
			continue
		}
		var limits limitSet
		for j := 0; j+1 < len(entry.Content); j += 2 {
			leaf := entry.Content[j]
			full := "user_limits.<user>." + leaf.Value
			spec, ok := configKeySpecs[full]
			if !ok {
				*errs = append(*errs, configError{leaf.Line, fmt.Errorf("user_limits.%s.%s at line %d: unknown key", user.Value, leaf.Value, leaf.Line)})
				continue
			}
			if err := applyUserLimit(&limits, leaf.Value, spec, leaf.Line, entry.Content[j+1]); err != nil {
				*errs = append(*errs, configError{leaf.Line, err})
			}
		}
		c.userLimits[user.Value] = limits
	}
}

// validateCrossKeysCollecting checks the cross-key rules, collecting each
// violation.
func (c *Config) validateCrossKeysCollecting(errs *[]configError) {
	if c.maxUnauth > c.maxConns {
		*errs = append(*errs, configError{c.keyLines["relay.max_unauthenticated"],
			crossKeyError("relay.max_unauthenticated", c.keyLines["relay.max_unauthenticated"],
				"must not exceed", "relay.max_connections", c.keyLines["relay.max_connections"])})
	}
	if c.registration < 2*c.heartbeat {
		*errs = append(*errs, configError{c.keyLines["relay.registration_timeout"],
			crossKeyError("relay.registration_timeout", c.keyLines["relay.registration_timeout"],
				"must be at least twice", "relay.heartbeat_interval", c.keyLines["relay.heartbeat_interval"])})
	}
	if c.tokenLifetime < c.pair {
		*errs = append(*errs, configError{c.keyLines["relay.token_lifetime"],
			crossKeyError("relay.token_lifetime", c.keyLines["relay.token_lifetime"],
				"must be at least", "relay.pair_timeout", c.keyLines["relay.pair_timeout"])})
	}
}

func readRelayConfigFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, relayConfigPathError(path, err)
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxRelayConfigFileBytes+1))
	if err != nil {
		return nil, relayConfigPathError(path, err)
	}
	if len(data) > maxRelayConfigFileBytes {
		return nil, fmt.Errorf("%s: the file is larger than 1 MiB", path)
	}
	return data, nil
}

// relayConfigPathError wraps an error that may already name the path, keeping
// one copy of it.
func relayConfigPathError(path string, err error) error {
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return fmt.Errorf("%s: %w", path, pathErr.Err)
	}
	return fmt.Errorf("%s: %w", path, err)
}

// AddressSet reports whether the configuration file sets relay.address.
func (c Config) AddressSet() bool { return c.addressSet }

// DataDir returns the data directory relay.data_dir names and whether the
// file sets it.
func (c Config) DataDir() (string, bool) { return c.dataDir, c.dataDirSet }

// Listen returns the effective relay.listen value: the value the file sets, or
// the mode-dependent default.
func (c Config) Listen() string {
	if c.listenSet {
		return c.listen
	}
	return c.defaultListen()
}

// defaultListen returns the mode-dependent default listen address. With TLS it
// is :443 when relay.address names no port, and :17444 when it names one, so a
// configuration written for a release that required the port keeps its listener.
func (c Config) defaultListen() string {
	if c.tls == relayserver.ModeOff {
		return "127.0.0.1:17444"
	}
	if c.addressHasPort {
		return ":17444"
	}
	return ":443"
}

// limitsFor returns the limits that apply to one relay user: the limits block
// with the user's overrides applied over it.
func (c Config) limitsFor(user string) limitSet {
	effective := c.limits
	override, ok := c.userLimits[user]
	if !ok {
		return effective
	}
	effective.override(override)
	return effective
}

// override replaces the limits that o sets, leaving the others.
func (l *limitSet) override(o limitSet) {
	if o.registrations != 0 {
		l.registrations = o.registrations
	}
	if o.relayedConnections != 0 {
		l.relayedConnections = o.relayedConnections
	}
	if o.controlConnections != 0 {
		l.controlConnections = o.controlConnections
	}
	if o.attemptsPerMinute != 0 {
		l.attemptsPerMinute = o.attemptsPerMinute
	}
	if o.dialsPerTarget != 0 {
		l.dialsPerTarget = o.dialsPerTarget
	}
	if o.bandwidth != 0 {
		l.bandwidth = o.bandwidth
	}
	if o.linkConnectionBandwidth != 0 {
		l.linkConnectionBandwidth = o.linkConnectionBandwidth
	}
	if o.fileConnectionBandwidth != 0 {
		l.fileConnectionBandwidth = o.fileConnectionBandwidth
	}
	if o.quotaSet {
		l.quota = o.quota
	}
	if o.quotaPeriodSet {
		l.quotaPeriod = o.quotaPeriod
	}
}

// relayLimits returns the engine limits in force for one relay user.
func (c Config) relayLimits(user string) relayserver.Limits {
	l := c.limitsFor(user)
	return relayserver.Limits{
		Registrations:           l.registrations,
		RelayedConnections:      l.relayedConnections,
		ControlConnections:      l.controlConnections,
		AttemptsPerMinute:       l.attemptsPerMinute,
		DialsPerTargetPerMinute: l.dialsPerTarget,
		Bandwidth:               l.bandwidth,
		LinkConnectionBandwidth: l.linkConnectionBandwidth,
		FileConnectionBandwidth: l.fileConnectionBandwidth,
		Quota:                   l.quota,
		QuotaPeriod:             l.quotaPeriod,
	}
}

// configLimitSource is the engine's LimitSource over the adopted configuration.
type configLimitSource struct {
	cfg *atomic.Pointer[Config]
}

// LimitsFor returns the limits the adopted configuration sets for user.
func (s configLimitSource) LimitsFor(user string) relayserver.Limits {
	c := s.cfg.Load()
	if c == nil {
		return relayserver.DefaultLimits()
	}
	return c.relayLimits(user)
}

// engineConfig returns the engine configuration the adopted file describes,
// with the given TLS configuration.
func (c Config) engineConfig(tlsConfig *tls.Config) relayserver.Config {
	return relayserver.Config{
		Address:                     c.address,
		Mode:                        c.tls,
		TLS:                         tlsConfig,
		TrustedGateways:             c.trusted,
		ClientAddressHeader:         c.header,
		MaxConnections:              c.maxConns,
		MaxUnauthenticated:          c.maxUnauth,
		MaxUnauthenticatedPerSource: c.maxUnAuthPS,
		MaxRelayedConnections:       c.maxRelayed,
		Bandwidth:                   c.bandwidth,
		HandshakeTimeout:            c.handshake,
		HeartbeatInterval:           c.heartbeat,
		RegistrationTimeout:         c.registration,
		StreamWriteTimeout:          c.streamWrite,
		AcceptTimeout:               c.accept,
		TokenLifetime:               c.tokenLifetime,
		PairTimeout:                 c.pair,
		IdleTimeout:                 c.idle,
		UsageLogInterval:            c.usageLog,
	}
}

// parseRelayConfig returns the document's root mapping, or nil for an empty
// or comment-only file.
func parseRelayConfig(data []byte) (*yaml.Node, error) {
	_, root, err := parseRelayConfigDoc(data)
	return root, err
}

// parseRelayConfigDoc returns the parsed document and its root mapping, both nil
// for an empty or comment-only file.
func parseRelayConfigDoc(data []byte) (document, root *yaml.Node, err error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	err = dec.Decode(&doc)
	if errors.Is(err, io.EOF) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("parse error: %w", err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err == nil && extra.Kind != 0 {
		return nil, nil, errors.New("multiple YAML documents")
	} else if err != nil && !errors.Is(err, io.EOF) {
		return nil, nil, fmt.Errorf("parse error: %w", err)
	}
	root = &doc
	if root.Kind == yaml.DocumentNode {
		if len(root.Content) == 0 {
			return nil, nil, nil
		}
		root = root.Content[0]
	}
	if root == nil || root.Kind == 0 {
		return nil, nil, nil
	}
	if err := checkRelayConfigStructure(root, 1); err != nil {
		return nil, nil, err
	}
	if root.Kind != yaml.MappingNode {
		return nil, nil, fmt.Errorf("top level must be a mapping at line %d, column %d", root.Line, root.Column)
	}
	return &doc, root, nil
}

const maxRelayConfigNesting = 32

func checkRelayConfigStructure(n *yaml.Node, depth int) error {
	if n == nil {
		return errors.New("empty node")
	}
	if n.Kind == yaml.AliasNode || n.Anchor != "" {
		return fmt.Errorf("anchors and aliases are not supported at line %d, column %d", n.Line, n.Column)
	}
	switch n.Kind {
	case yaml.MappingNode, yaml.SequenceNode:
		if depth > maxRelayConfigNesting {
			return fmt.Errorf("nesting is deeper than %d levels at line %d, column %d", maxRelayConfigNesting, n.Line, n.Column)
		}
	}
	switch n.Kind {
	case yaml.MappingNode:
		seen := make(map[string]bool, len(n.Content)/2)
		for i := 0; i+1 < len(n.Content); i += 2 {
			k := n.Content[i]
			if k == nil {
				return errors.New("empty node")
			}
			if k.Kind == yaml.AliasNode || k.Anchor != "" {
				return fmt.Errorf("anchors and aliases are not supported at line %d, column %d", k.Line, k.Column)
			}
			if k.Kind != yaml.ScalarNode {
				return fmt.Errorf("mapping key at line %d, column %d is not a scalar", k.Line, k.Column)
			}
			if k.Value == "<<" {
				return fmt.Errorf("merge keys are not supported at line %d, column %d", k.Line, k.Column)
			}
			if seen[k.Value] {
				return fmt.Errorf("duplicate key %q at line %d, column %d", k.Value, k.Line, k.Column)
			}
			seen[k.Value] = true
			if err := checkRelayConfigStructure(n.Content[i+1], depth+1); err != nil {
				return err
			}
		}
	case yaml.SequenceNode:
		for _, item := range n.Content {
			if err := checkRelayConfigStructure(item, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Config) apply(root *yaml.Node) error {
	for i := 0; i+1 < len(root.Content); i += 2 {
		key := root.Content[i]
		value := root.Content[i+1]
		switch key.Value {
		case "relay", "limits", "log", "update":
			if err := c.applySection(key, value); err != nil {
				return err
			}
		case "user_limits":
			if err := c.applyUserLimits(key, value); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%s at line %d: unknown section", key.Value, key.Line)
		}
	}
	return nil
}

func (c *Config) applySection(key, node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("%s at line %d: section must be a mapping", key.Value, key.Line)
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		leaf := node.Content[i]
		full := key.Value + "." + leaf.Value
		if obsoleteKeys[full] {
			c.markObsolete(full)
			continue
		}
		spec, ok := configKeySpecs[full]
		if !ok {
			return fmt.Errorf("%s at line %d: unknown key", full, leaf.Line)
		}
		if err := c.setKey(spec, leaf.Line, node.Content[i+1]); err != nil {
			return err
		}
		c.keyLines[full] = leaf.Line
	}
	return nil
}

// markObsolete records an obsolete key; its value is ignored.
func (c *Config) markObsolete(name string) {
	c.obsolete = append(c.obsolete, name)
}

func (c *Config) applyUserLimits(key, node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("%s at line %d: section must be a mapping", key.Value, node.Line)
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		user := node.Content[i]
		entry := node.Content[i+1]
		if !validRelayUserName(user.Value) {
			return fmt.Errorf("user_limits.%s at line %d: invalid relay user name", user.Value, user.Line)
		}
		if entry.Kind != yaml.MappingNode {
			return fmt.Errorf("user_limits.%s at line %d: must be a mapping", user.Value, user.Line)
		}
		var limits limitSet
		for j := 0; j+1 < len(entry.Content); j += 2 {
			leaf := entry.Content[j]
			spec, ok := configKeySpecs["user_limits.<user>."+leaf.Value]
			if !ok {
				return fmt.Errorf("user_limits.%s.%s at line %d: unknown key", user.Value, leaf.Value, leaf.Line)
			}
			actual := *spec
			actual.name = "user_limits." + user.Value + "." + leaf.Value
			if err := applyUserLimit(&limits, leaf.Value, &actual, leaf.Line, entry.Content[j+1]); err != nil {
				return err
			}
		}
		c.userLimits[user.Value] = limits
	}
	return nil
}

// applyUserLimit sets one per-user limit from node on limits.
func applyUserLimit(limits *limitSet, leaf string, spec *configKey, line int, node *yaml.Node) error {
	switch spec.format {
	case formatInt:
		value, err := parseInt(spec, line, node)
		if err != nil {
			return err
		}
		switch leaf {
		case "registrations":
			limits.registrations = value
		case "relayed_connections":
			limits.relayedConnections = value
		case "control_connections":
			limits.controlConnections = value
		case "attempts_per_minute":
			limits.attemptsPerMinute = value
		case "dials_per_target_per_minute":
			limits.dialsPerTarget = value
		case "bandwidth":
			limits.bandwidth = int64(value)
		case "link_connection_bandwidth":
			limits.linkConnectionBandwidth = int64(value)
		case "file_connection_bandwidth":
			limits.fileConnectionBandwidth = int64(value)
		case "quota":
			limits.quota = int64(value)
			limits.quotaSet = true
		}
		return nil
	case formatQuotaPeriod:
		period, err := parseQuotaPeriod(spec, line, node)
		if err != nil {
			return err
		}
		limits.quotaPeriod = period
		limits.quotaPeriodSet = true
		return nil
	default:
		return keyError(spec.name, line, "is not a per-user limit")
	}
}

func (c *Config) setKey(spec *configKey, line int, node *yaml.Node) error {
	switch spec.format {
	case formatInt:
		value, err := parseInt(spec, line, node)
		if err != nil {
			return err
		}
		switch spec.name {
		case "relay.max_connections":
			c.maxConns = value
		case "relay.max_unauthenticated":
			c.maxUnauth = value
		case "relay.max_unauthenticated_per_source":
			c.maxUnAuthPS = value
		case "relay.max_relayed_connections":
			c.maxRelayed = value
		case "relay.bandwidth":
			c.bandwidth = int64(value)
		case "limits.registrations":
			c.limits.registrations = value
		case "limits.relayed_connections":
			c.limits.relayedConnections = value
		case "limits.control_connections":
			c.limits.controlConnections = value
		case "limits.attempts_per_minute":
			c.limits.attemptsPerMinute = value
		case "limits.dials_per_target_per_minute":
			c.limits.dialsPerTarget = value
		case "limits.bandwidth":
			c.limits.bandwidth = int64(value)
		case "limits.link_connection_bandwidth":
			c.limits.linkConnectionBandwidth = int64(value)
		case "limits.file_connection_bandwidth":
			c.limits.fileConnectionBandwidth = int64(value)
		case "limits.quota":
			c.limits.quota = int64(value)
			c.limits.quotaSet = true
		default:
			panic("relay: unhandled integer key " + spec.name)
		}
	case formatDuration:
		value, err := parseDuration(spec, line, node)
		if err != nil {
			return err
		}
		switch spec.name {
		case "relay.handshake_timeout":
			c.handshake = value
		case "relay.heartbeat_interval":
			c.heartbeat = value
		case "relay.registration_timeout":
			c.registration = value
		case "relay.stream_write_timeout":
			c.streamWrite = value
		case "relay.accept_timeout":
			c.accept = value
		case "relay.token_lifetime":
			c.tokenLifetime = value
		case "relay.pair_timeout":
			c.pair = value
		case "relay.idle_timeout":
			c.idle = value
		case "relay.usage_log_interval":
			c.usageLog = value
		case "update.check_interval":
			c.updateCheckPeriod = value
		default:
			panic("relay: unhandled duration key " + spec.name)
		}
	case formatBool:
		value, err := parseBool(spec, line, node)
		if err != nil {
			return err
		}
		switch spec.name {
		case "update.check":
			c.updateCheck = value
		default:
			panic("relay: unhandled boolean key " + spec.name)
		}
	case formatAddress:
		c.addressSet = true
		value, err := parseConfigString(spec, line, node)
		if err != nil {
			return err
		}
		canonical, err := relayaddr.CanonicalInput(value)
		if err != nil {
			return keyError(spec.name, line, err.Error())
		}
		_, portErr := relayaddr.Canonical(value)
		c.addressHasPort = portErr == nil
		c.address = canonical
	case formatTLSMode:
		value, err := parseConfigString(spec, line, node)
		if err != nil {
			return err
		}
		switch relayserver.Mode(value) {
		case relayserver.ModeOff, relayserver.ModeSelfSigned:
			c.tls = relayserver.Mode(value)
		default:
			return keyError(spec.name, line, "must be self_signed or off")
		}
	case formatListen:
		value, err := parseConfigString(spec, line, node)
		if err != nil {
			return err
		}
		if err := validateRelayListen(value); err != nil {
			return keyError(spec.name, line, err.Error())
		}
		c.listen = value
		c.listenSet = true
	case formatDataDir:
		value, err := parseConfigString(spec, line, node)
		if err != nil || value == "" || value[0] != '/' {
			return keyError(spec.name, line, "must be an absolute path")
		}
		c.dataDir = filepath.Clean(value)
		c.dataDirSet = true
	case formatQuotaPeriod:
		value, err := parseQuotaPeriod(spec, line, node)
		if err != nil {
			return err
		}
		c.limits.quotaPeriod = value
		c.limits.quotaPeriodSet = true
	case formatGatewayList:
		prefixes, err := parseGatewayList(spec, line, node)
		if err != nil {
			return err
		}
		c.trusted = prefixes
	case formatHeader:
		value, err := parseConfigString(spec, line, node)
		if err != nil {
			return err
		}
		if !validHeaderName(value) {
			return keyError(spec.name, line, "must be an HTTP header name")
		}
		c.header = value
	case formatLogLevel:
		value, err := parseConfigString(spec, line, node)
		if err != nil {
			return err
		}
		if !relayLogLevels[value] {
			return keyError(spec.name, line, "must be one of debug, info, warn, error")
		}
		c.logLevel = value
	}
	return nil
}

// validateCrossKeys checks the rules that span two keys, naming both.
func (c *Config) validateCrossKeys() error {
	if c.maxUnauth > c.maxConns {
		return crossKeyError("relay.max_unauthenticated", c.keyLines["relay.max_unauthenticated"],
			"must not exceed", "relay.max_connections", c.keyLines["relay.max_connections"])
	}
	if c.registration < 2*c.heartbeat {
		return crossKeyError("relay.registration_timeout", c.keyLines["relay.registration_timeout"],
			"must be at least twice", "relay.heartbeat_interval", c.keyLines["relay.heartbeat_interval"])
	}
	if c.tokenLifetime < c.pair {
		return crossKeyError("relay.token_lifetime", c.keyLines["relay.token_lifetime"],
			"must be at least", "relay.pair_timeout", c.keyLines["relay.pair_timeout"])
	}
	return nil
}

// configKeyText names key at its line, or says the file does not set it and its
// default applies, so a cross-key error never names line 0.
func configKeyText(name string, line int) string {
	if line > 0 {
		return fmt.Sprintf("%s at line %d", name, line)
	}
	return fmt.Sprintf("%s (which the file does not set, so its default applies)", name)
}

// crossKeyError returns an error naming one key and, in its reason, the other.
func crossKeyError(name string, line int, verb, other string, otherLine int) error {
	return fmt.Errorf("%s: %s %s", configKeyText(name, line), verb, configKeyText(other, otherLine))
}

func keyError(name string, line int, reason string) error {
	return fmt.Errorf("%s at line %d: %s", name, line, reason)
}

func isMissingNode(node *yaml.Node) bool {
	if node == nil {
		return true
	}
	return node.Kind == yaml.ScalarNode && (node.Tag == "!!null" || node.Value == "")
}

func parseInt(spec *configKey, line int, node *yaml.Node) (int, error) {
	if isMissingNode(node) {
		return 0, keyError(spec.name, line, "missing value")
	}
	if node.Kind != yaml.ScalarNode || node.Tag != "!!int" {
		return 0, keyError(spec.name, line, "must be a YAML integer")
	}
	var value int64
	if err := node.Decode(&value); err != nil {
		return 0, keyError(spec.name, line, "must be a YAML integer")
	}
	if value < spec.minInt {
		if spec.minInt == 0 {
			return 0, keyError(spec.name, line, "must be 0 or greater")
		}
		return 0, keyError(spec.name, line, "must be greater than 0")
	}
	return int(value), nil
}

func parseQuotaPeriod(spec *configKey, line int, node *yaml.Node) (relayserver.QuotaPeriod, error) {
	value, err := parseConfigString(spec, line, node)
	if err != nil {
		return "", err
	}
	switch period := relayserver.QuotaPeriod(value); period {
	case relayserver.QuotaPeriodDay, relayserver.QuotaPeriodWeek, relayserver.QuotaPeriodMonth:
		return period, nil
	default:
		return "", keyError(spec.name, line, "must be day, week or month")
	}
}

func parseDuration(spec *configKey, line int, node *yaml.Node) (time.Duration, error) {
	if isMissingNode(node) {
		return 0, keyError(spec.name, line, "missing value")
	}
	if node.Kind != yaml.ScalarNode || node.Tag != "!!str" {
		return 0, keyError(spec.name, line, "must be a YAML string holding a duration")
	}
	value, err := time.ParseDuration(node.Value)
	if err != nil {
		return 0, keyError(spec.name, line, "must be a duration such as 10s or 500ms")
	}
	if value <= 0 {
		return 0, keyError(spec.name, line, "must be greater than 0")
	}
	if spec.minDur != 0 && value < spec.minDur {
		return 0, keyError(spec.name, line, "must be at least "+shortestDuration(spec.minDur))
	}
	if spec.maxDur != 0 && value > spec.maxDur {
		return 0, keyError(spec.name, line, "must be at most "+shortestDuration(spec.maxDur))
	}
	return value, nil
}

func parseBool(spec *configKey, line int, node *yaml.Node) (bool, error) {
	if isMissingNode(node) {
		return false, keyError(spec.name, line, "missing value")
	}
	if node.Kind != yaml.ScalarNode || node.Tag != "!!bool" {
		return false, keyError(spec.name, line, "must be a YAML boolean")
	}
	var value bool
	if err := node.Decode(&value); err != nil {
		return false, keyError(spec.name, line, "must be a YAML boolean")
	}
	return value, nil
}

func parseConfigString(spec *configKey, line int, node *yaml.Node) (string, error) {
	if isMissingNode(node) {
		return "", keyError(spec.name, line, "missing value")
	}
	if node.Kind != yaml.ScalarNode || node.Tag != "!!str" {
		return "", keyError(spec.name, line, "must be a YAML string")
	}
	return node.Value, nil
}

// parseGatewayList parses a sequence of IP addresses or prefixes into prefixes,
// a bare address being a full-length prefix.
func parseGatewayList(spec *configKey, line int, node *yaml.Node) ([]netip.Prefix, error) {
	if isMissingNode(node) {
		return nil, keyError(spec.name, line, "missing value")
	}
	if node.Kind != yaml.SequenceNode {
		return nil, keyError(spec.name, line, "must be a YAML list of IP addresses or prefixes")
	}
	prefixes := make([]netip.Prefix, 0, len(node.Content))
	for _, item := range node.Content {
		if item.Kind != yaml.ScalarNode || item.Tag != "!!str" {
			return nil, keyError(spec.name, item.Line, "must be a YAML string holding an IP address or prefix")
		}
		prefix, err := parseGateway(item.Value)
		if err != nil {
			return nil, keyError(spec.name, item.Line, err.Error())
		}
		prefixes = append(prefixes, prefix)
	}
	return prefixes, nil
}

// parseGateway parses one trusted gateway entry.
func parseGateway(value string) (netip.Prefix, error) {
	if strings.Contains(value, "/") {
		prefix, err := netip.ParsePrefix(value)
		if err != nil {
			return netip.Prefix{}, fmt.Errorf("%q is not an IP address or prefix", value)
		}
		return prefix.Masked(), nil
	}
	addr, err := netip.ParseAddr(value)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("%q is not an IP address or prefix", value)
	}
	addr = addr.Unmap()
	return netip.PrefixFrom(addr, addr.BitLen()), nil
}

// validateRelayListen checks a relay.listen value split the way net.SplitHostPort
// splits it, with a decimal port from 0 to 65535.
func validateRelayListen(value string) error {
	host, port, err := net.SplitHostPort(value)
	if err != nil {
		return errors.New("must be host:port")
	}
	if port == "" {
		return errors.New("port is empty")
	}
	for i := 0; i < len(port); i++ {
		if port[i] < '0' || port[i] > '9' {
			return errors.New("port must be a decimal number")
		}
	}
	n, err := strconv.Atoi(port)
	if err != nil || n > 65535 {
		return errors.New("port must be between 0 and 65535")
	}
	if host != "" && !relayaddr.ValidHost(host) {
		return fmt.Errorf("host %q is not a valid host name", host)
	}
	return nil
}

// validHeaderName reports whether s is an HTTP token.
func validHeaderName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
			continue
		case c == '!', c == '#', c == '$', c == '%', c == '&', c == '\'', c == '*', c == '+',
			c == '-', c == '.', c == '^', c == '_', c == '`', c == '|', c == '~':
			continue
		}
		return false
	}
	return true
}

// shortestDuration returns d as the shortest Go duration string that parses
// back, so 2m rather than 2m0s.
func shortestDuration(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}

// validRelayUserName reports whether name is a valid relay user name.
func validRelayUserName(name string) bool {
	if len(name) == 0 || len(name) > 32 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case i > 0 && (c == '-' || c == '_'):
		default:
			return false
		}
	}
	return true
}

// ConfigTemplate returns the relay configuration file the installer writes
// when none exists.
func ConfigTemplate() []byte {
	return []byte(relayConfigTemplate)
}

const relayConfigTemplate = `# peers relay configuration file.
#
# The relay serves nothing until relay.address is set; set it to the host or
# host:port Brokers use to reach this relay, then start the relay. It listens
# with a self-signed certificate on port 443 when relay.address names no port
# and on port 17444 when it names one, unless relay.tls or relay.listen says
# otherwise. Change this file by editing it or with the peers-relay config set command.

relay:
  # The address Brokers use to reach this relay, as host or host:port; the port defaults to 443.
  # address: relay.example.test
  # How TLS is terminated on the listener: self_signed or off.
  tls: self_signed
  # Address and port to listen on; an empty host means every local address.
  # listen: ":17444"
  # The data directory relay.data_dir names must already exist, with owner the
  # relay's account, group the relay's group and mode 0700; without it the
  # level's data directory is used.
  # data_dir: /srv/peers-relay
  # Gateways whose forwarding headers are trusted, as IP addresses or prefixes.
  # trusted_gateways:
  #   - 127.0.0.1
  # The header a trusted gateway sets with the client's address.
  client_address_header: X-Forwarded-For
  # Largest number of open TCP connections of every kind.
  max_connections: 2048
  # Largest number of connections held before authentication.
  max_unauthenticated: 512
  # Largest number of unauthenticated connections from one source.
  max_unauthenticated_per_source: 16
  # Largest number of relayed connections, pending dials included.
  max_relayed_connections: 512
  # Bytes per second forwarded for the whole relay.
  bandwidth: 67108864
  # Time allowed to send a complete request.
  handshake_timeout: 10s
  # Interval of a registration stream's heartbeats.
  heartbeat_interval: 15s
  # Time a registration may go without a keepalive.
  registration_timeout: 45s
  # Time allowed for one write to a registration stream.
  stream_write_timeout: 30s
  # Time a target has to accept or decline a dial.
  accept_timeout: 10s
  # Lifetime of a data connection's token.
  token_lifetime: 15s
  # Time one data connection waits for its peer.
  pair_timeout: 10s
  # Time a relayed connection may carry no payload byte.
  idle_timeout: 2m
  # Interval of the usage log lines.
  usage_log_interval: 15m

limits:
  # Registrations each relay user may hold.
  registrations: 64
  # Relayed connections each relay user may have joined or pending.
  relayed_connections: 32
  # Control-plane connections each relay user may hold; four times that user's
  # registrations unless set.
  # control_connections: 256
  # Registration and dial attempts each relay user may make per minute.
  attempts_per_minute: 600
  # Dials each relay user may make to one rendezvous id per minute.
  dials_per_target_per_minute: 120
  # Bytes per second each relay user may send.
  bandwidth: 1048576
  # Bytes per second each relay user may send over one relayed connection whose
  # connection type is link.
  link_connection_bandwidth: 1048576
  # Bytes per second each relay user may send over one relayed connection whose
  # connection type is file.
  file_connection_bandwidth: 524288
  # Payload bytes each relay user may send through the relay in one calendar quota period (day from 00:00 UTC, week from Monday 00:00 UTC, month from the first day 00:00 UTC); 0 means no quota.
  quota: 0
  # Calendar period the traffic quota covers, in UTC: day from 00:00, week from Monday 00:00 or month from the first day 00:00.
  quota_period: month

# Per-user overrides of the limits above; an unset limit uses its limits value.
# An entry for a user not in the users and keys file has no effect.
# user_limits:
#   alice:
#     registrations: 64
#     relayed_connections: 32
#     control_connections: 256
#     attempts_per_minute: 600
#     dials_per_target_per_minute: 120
#     bandwidth: 1048576
#     link_connection_bandwidth: 1048576
#     file_connection_bandwidth: 524288
#     quota: 10485760
#     quota_period: day

log:
  # Log level: debug, info, warn or error.
  level: info

update:
  # Whether to check GitHub for a newer release.
  check: true
  # Interval between the checks, at least 1h.
  check_interval: 24h
`
