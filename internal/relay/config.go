package relay

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/wangzw/peers/relayaddr"
)

const maxRelayConfigFileBytes = 1 << 20

// Config is a parsed relay configuration file.
type Config struct {
	listen                      string
	tlsCertFile                 string
	tlsKeyFile                  string
	maxConnections              int
	maxUnauthenticatedPerSource int
	handshakeTimeout            time.Duration
	idleTimeout                 time.Duration
	limits                      limitSet
	userLimits                  map[string]limitSet
	logLevel                    string
	updateCheck                 bool
	updateCheckInterval         time.Duration
}

// limitSet holds the limits block or one relay user's overrides; a zero field
// in an override means the limit was not set.
type limitSet struct {
	registrations      int
	relayedConnections int
	attemptsPerMinute  int
	bandwidth          int
}

type configKeyFormat int

const (
	formatListen configKeyFormat = iota
	formatAbsPath
	formatLogLevel
	formatInt
	formatDuration
	formatBool
)

// configKey is one key of the relay configuration file. def is the default as
// the reference page shows it; empty and derived mark the keys whose default is
// spelled as a word there.
type configKey struct {
	name    string
	format  configKeyFormat
	def     string
	empty   bool
	derived bool
	minInt  int64
	minDur  time.Duration
}

var configKeyTable = []configKey{
	{name: "relay.listen", format: formatListen, def: ":17444"},
	{name: "relay.tls_cert_file", format: formatAbsPath, empty: true},
	{name: "relay.tls_key_file", format: formatAbsPath, empty: true},
	{name: "relay.max_connections", format: formatInt, def: "10000", minInt: 1},
	{name: "relay.max_unauthenticated_per_source", format: formatInt, def: "16", minInt: 1},
	{name: "relay.handshake_timeout", format: formatDuration, def: "10s"},
	{name: "relay.idle_timeout", format: formatDuration, def: "2m"},
	{name: "limits.registrations", format: formatInt, def: "64", minInt: 1},
	{name: "limits.relayed_connections", format: formatInt, def: "1024", minInt: 1},
	{name: "limits.attempts_per_minute", format: formatInt, def: "120", minInt: 1},
	{name: "limits.bandwidth", format: formatInt, def: "4194304", minInt: 1},
	{name: "user_limits.<user>.registrations", format: formatInt, derived: true, minInt: 1},
	{name: "user_limits.<user>.relayed_connections", format: formatInt, derived: true, minInt: 1},
	{name: "user_limits.<user>.attempts_per_minute", format: formatInt, derived: true, minInt: 1},
	{name: "user_limits.<user>.bandwidth", format: formatInt, derived: true, minInt: 1},
	{name: "log.level", format: formatLogLevel, def: "info"},
	{name: "update.check", format: formatBool, def: "true"},
	{name: "update.check_interval", format: formatDuration, def: "24h", minDur: time.Hour},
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
	return Config{
		listen:                      ":17444",
		maxConnections:              10000,
		maxUnauthenticatedPerSource: 16,
		handshakeTimeout:            10 * time.Second,
		idleTimeout:                 2 * time.Minute,
		limits: limitSet{
			registrations:      64,
			relayedConnections: 1024,
			attemptsPerMinute:  120,
			bandwidth:          4194304,
		},
		userLimits:          make(map[string]limitSet),
		logLevel:            "info",
		updateCheck:         true,
		updateCheckInterval: 24 * time.Hour,
	}
}

// LoadConfig reads and validates a relay configuration file. A file that
// names no certificate is valid.
func LoadConfig(path string) (Config, error) {
	data, err := readRelayConfigFile(path)
	if err != nil {
		return Config{}, err
	}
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
	return cfg, nil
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

// CertificateNamed reports whether both relay.tls_cert_file and
// relay.tls_key_file are set.
func (c Config) CertificateNamed() bool {
	return c.tlsCertFile != "" && c.tlsKeyFile != ""
}

// AddressSet reports whether the configuration file sets relay.address.
func (c Config) AddressSet() bool {
	return false
}

// Listen returns the effective relay.listen value, ":17444" when the file
// sets none.
func (c Config) Listen() string {
	return c.listen
}

// limitsFor returns the limits that apply to one relay user: the limits block
// with the user's overrides applied over it.
func (c Config) limitsFor(user string) limitSet {
	effective := c.limits
	override, ok := c.userLimits[user]
	if !ok {
		return effective
	}
	if override.registrations != 0 {
		effective.registrations = override.registrations
	}
	if override.relayedConnections != 0 {
		effective.relayedConnections = override.relayedConnections
	}
	if override.attemptsPerMinute != 0 {
		effective.attemptsPerMinute = override.attemptsPerMinute
	}
	if override.bandwidth != 0 {
		effective.bandwidth = override.bandwidth
	}
	return effective
}

// parseRelayConfig returns the document's root mapping, or nil for an empty
// or comment-only file.
func parseRelayConfig(data []byte) (*yaml.Node, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	err := dec.Decode(&doc)
	if errors.Is(err, io.EOF) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("parse error: %w", err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err == nil && extra.Kind != 0 {
		return nil, errors.New("multiple YAML documents")
	} else if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parse error: %w", err)
	}
	root := &doc
	if root.Kind == yaml.DocumentNode {
		if len(root.Content) == 0 {
			return nil, nil
		}
		root = root.Content[0]
	}
	if root == nil || root.Kind == 0 {
		return nil, nil
	}
	if err := checkRelayConfigStructure(root, 1); err != nil {
		return nil, err
	}
	if root.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("top level must be a mapping at line %d, column %d", root.Line, root.Column)
	}
	return root, nil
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
		spec, ok := configKeySpecs[full]
		if !ok {
			return fmt.Errorf("%s at line %d: unknown key", full, leaf.Line)
		}
		if err := c.setKey(spec, leaf.Line, node.Content[i+1]); err != nil {
			return err
		}
	}
	return nil
}

func (c *Config) applyUserLimits(key, node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("%s at line %d: section must be a mapping", key.Value, key.Line)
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
			value, err := parseInt(spec, leaf.Line, entry.Content[j+1])
			if err != nil {
				return err
			}
			setUserLimit(&limits, leaf.Value, value)
		}
		c.userLimits[user.Value] = limits
	}
	return nil
}

func setUserLimit(limits *limitSet, leaf string, value int) {
	switch leaf {
	case "registrations":
		limits.registrations = value
	case "relayed_connections":
		limits.relayedConnections = value
	case "attempts_per_minute":
		limits.attemptsPerMinute = value
	case "bandwidth":
		limits.bandwidth = value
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
			c.maxConnections = value
		case "relay.max_unauthenticated_per_source":
			c.maxUnauthenticatedPerSource = value
		case "limits.registrations":
			c.limits.registrations = value
		case "limits.relayed_connections":
			c.limits.relayedConnections = value
		case "limits.attempts_per_minute":
			c.limits.attemptsPerMinute = value
		case "limits.bandwidth":
			c.limits.bandwidth = value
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
			c.handshakeTimeout = value
		case "relay.idle_timeout":
			c.idleTimeout = value
		case "update.check_interval":
			c.updateCheckInterval = value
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
	case formatListen:
		value, err := parseConfigString(spec, line, node)
		if err != nil {
			return err
		}
		if err := validateRelayListen(value); err != nil {
			return keyError(spec.name, line, err.Error())
		}
		c.listen = value
	case formatAbsPath:
		value, err := parseConfigString(spec, line, node)
		if err != nil {
			return err
		}
		if !filepath.IsAbs(value) {
			return keyError(spec.name, line, "must be an absolute path")
		}
		switch spec.name {
		case "relay.tls_cert_file":
			c.tlsCertFile = value
		case "relay.tls_key_file":
			c.tlsKeyFile = value
		default:
			panic("relay: unhandled path key " + spec.name)
		}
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
		return 0, keyError(spec.name, line, "must be greater than 0")
	}
	return int(value), nil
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
	if spec.minDur == time.Hour {
		if value < time.Hour {
			return 0, keyError(spec.name, line, "must be at least 1h")
		}
		return value, nil
	}
	if value <= 0 {
		return 0, keyError(spec.name, line, "must be greater than 0")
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
# The relay starts only once relay.tls_cert_file and relay.tls_key_file name
# the certificate and its key; until then it does not start and says why. It
# listens on port 17444 unless relay.listen says otherwise. The relay rereads
# this file when it changes, except relay.listen, which applies at the next
# start. Change this file only by editing it; peers config does not manage it.

relay:
  # Address and port to listen on; an empty host means every local address.
  listen: ":17444"
  # Path of the PEM certificate chain, leaf first.
  # tls_cert_file: /etc/peers/relay.crt
  # Path of the PEM private key of the leaf above.
  # tls_key_file: /etc/peers/relay.key
  # Largest number of open TCP connections of every kind.
  max_connections: 10000
  # Largest number of unauthenticated connections from one source.
  max_unauthenticated_per_source: 16
  # Time allowed to finish the TLS handshake and the first request.
  handshake_timeout: 10s
  # Time after which an idle connection is closed.
  idle_timeout: 2m

limits:
  # Registrations each relay user may hold.
  registrations: 64
  # Relayed connections each relay user may have joined or pending.
  relayed_connections: 1024
  # Registration and dial attempts each relay user may make per minute.
  attempts_per_minute: 120
  # Bytes per second copied for each relay user.
  bandwidth: 4194304

# Per-user overrides of the limits above; an unset limit uses its limits value.
# An entry for a user not in the users file has no effect.
# user_limits:
#   alice:
#     registrations: 64
#     relayed_connections: 1024
#     attempts_per_minute: 120
#     bandwidth: 4194304

log:
  # Log level: debug, info, warn or error.
  level: info

update:
  # Whether to check GitHub for a newer release.
  check: true
  # Interval between the checks, at least 1h.
  check_interval: 24h
`
