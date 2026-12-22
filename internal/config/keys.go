package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

// KeyKind is a configuration key's type.
type KeyKind uint8

const (
	keyString KeyKind = iota
	keyBool
	keyInt
	keyDuration
	keyStringList
	keySecret
)

type keySpec struct {
	Name     string
	Kind     KeyKind
	Default  Value
	Dynamic  bool
	Secret   bool
	Doc      string
	MinInt   int64
	MaxInt   int64
	HasMax   bool
	MinDur   time.Duration
	MaxDur   time.Duration
	Validate func(Value) error
}

type listenAddr struct {
	set  bool // false means not listening
	all  bool // true means every local address
	host string
	port int
}

type defaultContext struct {
	mode     Mode
	hostname string
	account  string
}

func stringValue(s string) Value { return Value{Kind: KindString, String: s} }
func boolValue(b bool) Value     { return Value{Kind: KindBool, Bool: b} }
func intValue(i int64) Value     { return Value{Kind: KindInt, Int: i} }
func durationValue(d time.Duration) Value {
	return Value{Kind: KindDuration, Duration: d}
}
func stringListValue(s []string) Value {
	return Value{Kind: KindStringList, Strings: append([]string(nil), s...)}
}
func secretValue(s string) Value {
	return Value{Kind: KindSecret, String: s, SecretIsSet: s != ""}
}

func positiveInt() func(Value) error {
	return func(v Value) error {
		if v.Int <= 0 {
			return errors.New("must be greater than 0")
		}
		return nil
	}
}

func nonNegativeInt() func(Value) error {
	return func(v Value) error {
		if v.Int < 0 {
			return errors.New("must be greater than or equal to 0")
		}
		return nil
	}
}

func intBetween(min, max int64) func(Value) error {
	return func(v Value) error {
		if v.Int < min || v.Int > max {
			return fmt.Errorf("must be between %d and %d", min, max)
		}
		return nil
	}
}

func positiveDuration() func(Value) error {
	return func(v Value) error {
		if v.Duration <= 0 {
			return errors.New("must be greater than 0")
		}
		return nil
	}
}

func nonNegativeDuration() func(Value) error {
	return func(v Value) error {
		if v.Duration < 0 {
			return errors.New("must be greater than or equal to 0")
		}
		return nil
	}
}

var logLevels = map[string]bool{"debug": true, "info": true, "warn": true, "error": true}

var (
	defaultNeverSend = []string{
		"/proc", "/sys", "/dev", "~/.ssh", "~/.gnupg", "~/.aws", "~/.azure",
		"~/.kube", "~/.docker/config.json", "~/.config/gcloud", "~/.config/gh",
		"~/.config/op", "~/.netrc", "~/.git-credentials", "~/.npmrc",
		"~/.pypirc", "~/.cargo/credentials.toml", "~/.password-store",
		"~/.local/share/keyrings", "~/.peers", "~/.claude/.credentials.json",
		"~/.codex/auth.json", "/etc/peers", "/var/lib/peers", "/etc/shadow",
		"/etc/ssh",
	}
	defaultNoWriteDirs = []string{
		"/etc", "/usr", "/bin", "/sbin", "/lib", "/lib32", "/lib64", "/boot",
		"/System", "/Library", "/private/etc", "~/.ssh", "~/.gnupg", "~/.aws",
		"~/.config", "~/.local", "~/.bashrc.d", "~/.zshrc.d", "~/.ipython",
		"~/.mozilla", "~/.vscode", "~/.cursor", "~/.peers", "~/.claude",
		"~/.codex", "~/Library/LaunchAgents", ".git", ".claude", ".github",
		"site-packages",
	}
)

// A build compiled only under the peers_testenv tag replaces acceptFromMinPrefix.
var acceptFromMinPrefix = 12

func validatePathEntry(v Value) error {
	for _, entry := range v.Strings {
		if !isAbsoluteOrHomePath(entry) {
			return fmt.Errorf("entry %q must be an absolute path or begin with ~/", entry)
		}
	}
	return nil
}

func validateNoWriteEntry(v Value) error {
	for _, entry := range v.Strings {
		if isAbsoluteOrHomePath(entry) {
			continue
		}
		if strings.Contains(entry, "/") {
			return fmt.Errorf("entry %q must be an absolute path, begin with ~/, or be one directory component without /", entry)
		}
		if entry == "" || entry == "." || entry == ".." {
			return fmt.Errorf("entry %q must be a directory component", entry)
		}
	}
	return nil
}

func isAbsoluteOrHomePath(s string) bool {
	return strings.HasPrefix(s, "/") || strings.HasPrefix(s, "~/")
}

func validateAcceptFromEntry(v Value) error {
	for _, entry := range v.Strings {
		if err := checkAcceptFromEntry(entry); err != nil {
			return fmt.Errorf("entry %q %s", entry, err.Error())
		}
	}
	return nil
}

func checkAcceptFromEntry(entry string) error {
	if entry == "*" {
		return nil
	}
	at := strings.LastIndexByte(entry, '@')
	if at < 0 {
		return errors.New("must be name [<id>]@<fingerprint>, *@<fingerprint> or *")
	}
	fingerprint := entry[at+1:]
	if !isLowerHexRun(fingerprint, acceptFromMinPrefix, 64) {
		return fmt.Errorf("fingerprint must be %d to 64 lowercase hexadecimal digits", acceptFromMinPrefix)
	}
	who := entry[:at]
	if who == "*" {
		return nil
	}
	name := who
	if open := strings.LastIndex(who, " ["); open >= 0 && strings.HasSuffix(who, "]") {
		if id := who[open+2 : len(who)-1]; isLowerHexRun(id, 6, 64) {
			name = who[:open]
		}
	}
	if !isValidAcceptName(name) {
		return errors.New("must begin with a valid agent name")
	}
	return nil
}

func isLowerHexRun(s string, min, max int) bool {
	if len(s) < min || len(s) > max {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// isValidAcceptName reports whether name is free of @, *, whitespace and
// control or format characters.
func isValidAcceptName(name string) bool {
	if name == "" {
		return false
	}
	for _, r := range name {
		switch {
		case r == '@', r == '*':
			return false
		case unicode.IsSpace(r), unicode.IsControl(r), unicode.Is(unicode.Cf, r):
			return false
		}
	}
	return true
}

var keyTable = map[string]*keySpec{
	"broker.alias": {
		Name: "broker.alias", Kind: keyString, Dynamic: true,
		Doc:      "Alias this Broker reports: 1 to 24 characters from letters, digits, '.', '-' and '_'.",
		Validate: func(v Value) error { return validAlias(v.String) },
	},
	"broker.public": {
		Name: "broker.public", Kind: keyBool, Default: boolValue(false),
		Doc: "Whether this Broker is public.",
	},
	"broker.listen": {
		Name: "broker.listen", Kind: keyString, Default: stringValue(":17443"),
		Doc: "Address and port to bind; an empty host listens on every local address, and an empty value means do not listen.",
		Validate: func(v Value) error {
			_, err := parseListen(v.String)
			return err
		},
	},
	"broker.offline": {
		Name: "broker.offline", Kind: keyBool, Default: boolValue(false),
		Doc: "Refuse messages from other hosts while keeping links; peers-broker offline / online.",
	},
	"broker.advertise": {
		Name: "broker.advertise", Kind: keyString, Default: stringValue(""),
		Doc: "Addresses to advertise; valid forms are empty, host, host:port and :port.",
		Validate: func(v Value) error {
			_, err := parseAdvertise(v.String)
			return err
		},
	},
	"broker.advertise_extra": {
		Name: "broker.advertise_extra", Kind: keyStringList, Default: stringListValue(nil),
		Doc: "Extra addresses to advertise; each item is host or host:port.",
		Validate: func(v Value) error {
			for _, item := range v.Strings {
				if err := validateExtraItem(item); err != nil {
					return err
				}
			}
			return nil
		},
	},
	"broker.address_check_interval": {
		Name: "broker.address_check_interval", Kind: keyDuration,
		Doc:     "Interval for re-enumerating the host's addresses.",
		Default: durationValue(time.Minute), Validate: positiveDuration(),
	},
	"broker.local_socket_group": {
		Name: "broker.local_socket_group", Kind: keyString, Default: stringValue(""),
		Doc: "Group owning the local socket; empty keeps the runtime directory's group, and user mode ignores it.",
		Validate: func(v Value) error {
			if v.String == "" {
				return nil
			}
			if strings.ContainsAny(v.String, " \t\r\n:/") {
				return errors.New("must not contain whitespace, ':', or '/'")
			}
			return nil
		},
	},
	"broker.local_socket_mode": {
		Name: "broker.local_socket_mode", Kind: keyString, Default: stringValue("0666"),
		Doc: "File mode of the local socket; user mode always uses 0600.",
		Validate: func(v Value) error {
			if err := validSocketMode(v.String); err != nil {
				return err
			}
			return nil
		},
	},
	"broker.max_agents_per_account": {
		Name: "broker.max_agents_per_account", Kind: keyInt, Default: intValue(256),
		Doc:      "Agents one account may hold on this Broker at once; a change applies to agents created afterwards.",
		Validate: intBetween(1, 16384),
	},
	"broker.session_scan_interval": {
		Name: "broker.session_scan_interval", Kind: keyDuration,
		Default: durationValue(30 * time.Second), MinDur: 5 * time.Second, MaxDur: time.Hour,
		Doc: "How often the MCP adapter of the Claude Code agent type rereads its own session registry record and reports a change of name, status or session id, catching a lost notification; valid from 5s to 1h.",
	},
	"pairing.static_key": {
		Name: "pairing.static_key", Kind: keySecret, Secret: true, Default: secretValue(""),
		Doc: "Static pairing key of 16 to 128 characters; a non-empty value takes effect.",
		Validate: func(v Value) error {
			if v.String == "" {
				return nil
			}
			n := utf8.RuneCountInString(v.String)
			if n < 16 || n > 128 {
				return fmt.Errorf("length must be between 16 and 128 characters, got %d", n)
			}
			return nil
		},
	},
	"pairing.max_failures": {
		Name: "pairing.max_failures", Kind: keyInt, Default: intValue(5), Validate: positiveInt(),
		Doc: "Failed verifications allowed before a one-time pairing key is invalidated.",
	},
	"pairing.max_attempts_per_minute": {
		Name: "pairing.max_attempts_per_minute", Kind: keyInt, Default: intValue(10), Validate: positiveInt(),
		Doc: "Unmatched pairing requests allowed per source per minute; each relay is limited to 4 times this and all sources together to 10 times this, and static-key matches count only through a relay.",
	},
	"topics.auto_join": {
		Name: "topics.auto_join", Kind: keyBool, Default: boolValue(true),
		Doc: "Whether to join the default topic automatically.",
	},
	"directory.reconcile_interval": {
		Name: "directory.reconcile_interval", Kind: keyDuration,
		Doc:     "Interval for periodic reconciliation.",
		Default: durationValue(10 * time.Minute), Validate: positiveDuration(),
	},
	"directory.max_records": {
		Name: "directory.max_records", Kind: keyInt, Default: intValue(1000), Validate: positiveInt(),
		Doc: "Maximum number of directory records in total.",
	},
	"directory.max_records_per_link": {
		Name: "directory.max_records_per_link", Kind: keyInt, Default: intValue(250), Validate: positiveInt(),
		Doc: "Maximum number of records accepted over one link.",
	},
	"directory.max_topics_per_publisher": {
		Name: "directory.max_topics_per_publisher", Kind: keyInt, Default: intValue(16), Validate: positiveInt(),
		Doc: "Maximum public topic declarations plus unknown-kind records per publisher; cards and withdrawals are not counted.",
	},
	"send.link_retries": {
		Name: "send.link_retries", Kind: keyInt, Default: intValue(5), Validate: nonNegativeInt(),
		Doc: "Deprecated; no longer used. Kept so that existing configuration files stay valid.",
	},
	"send.link_backoff": {
		Name: "send.link_backoff", Kind: keyDuration,
		Doc:     "Deprecated; no longer used. Kept so that existing configuration files stay valid.",
		Default: durationValue(500 * time.Millisecond), Validate: positiveDuration(),
	},
	"send.request_timeout": {
		Name: "send.request_timeout", Kind: keyDuration,
		Doc:     "Budget for one send call, i.e. the total time limit, counted from when the Broker receives the call. A call made from a Claude Code session is also bounded by the fixed limit of the tool that makes it, 30 seconds for send_message; when this value is above that limit, the Broker ends the send one second before the tool's limit and returns its own result.",
		Default: durationValue(20 * time.Second), Validate: positiveDuration(),
	},
	"send.inbox_retries": {
		Name: "send.inbox_retries", Kind: keyInt, Default: intValue(2), Validate: nonNegativeInt(),
		Doc: "Retries when the inbox write definitely failed.",
	},
	"send.inbox_backoff": {
		Name: "send.inbox_backoff", Kind: keyDuration,
		Doc:     "Wait between inbox write retries.",
		Default: durationValue(200 * time.Millisecond), Validate: positiveDuration(),
	},
	"send.inbox_timeout": {
		Name: "send.inbox_timeout", Kind: keyDuration,
		Doc:     "Time limit for a single inbox write.",
		Default: durationValue(5 * time.Second), Validate: positiveDuration(),
	},
	"send.dedupe_window": {
		Name: "send.dedupe_window", Kind: keyDuration,
		Doc:     "How long deduplication table entries are kept.",
		Default: durationValue(5 * time.Minute), Validate: positiveDuration(),
	},
	"link.dial_timeout": {
		Name: "link.dial_timeout", Kind: keyDuration,
		Doc:     "Connection time limit for each address during dialing. A call made from a Claude Code session is also bounded by the fixed limit of the tool that makes it, 50 seconds for connect_broker, so any part of this value above that limit does not apply to calls made from a session; the terminal command peers broker connect has no limit of its own and uses this value in full.",
		Default: durationValue(5 * time.Second), Validate: positiveDuration(),
	},
	"link.direct_probe_interval": {
		Name: "link.direct_probe_interval", Kind: keyDuration,
		Doc:     "Interval at which the side that opened a relayed link's current connection tries the peer's direct addresses; 0 turns the probe off, and a negative value is invalid.",
		Default: durationValue(5 * time.Minute), Validate: nonNegativeDuration(),
	},
	"link.reconnect_min": {
		Name: "link.reconnect_min", Kind: keyDuration,
		Doc:     "Initial backoff for re-establishing a link.",
		Default: durationValue(time.Second), Validate: positiveDuration(),
	},
	"link.reconnect_max": {
		Name: "link.reconnect_max", Kind: keyDuration,
		Doc:     "Maximum backoff for re-establishing a link.",
		Default: durationValue(time.Minute), Validate: positiveDuration(),
	},
	"link.reconnect_grace": {
		Name: "link.reconnect_grace", Kind: keyDuration,
		Doc:     "How long a peer whose link went down stays reconnecting: its agents stay listed and addressable, a send to it waits for the link within send.request_timeout, and the dialer redials every link.reconnect_min. During it, the dialer tries the address of the last link first; after the period the backoff grows up to link.reconnect_max. After the period, a send to the peer fails at once until a link is established again.",
		Default: durationValue(2 * time.Minute), Validate: positiveDuration(),
	},
	"link.redial_for": {
		Name: "link.redial_for", Kind: keyDuration,
		Doc:     "How long the dialer redials a peer without a link before it stops: from the loss of the link, from startup, from adding the peer's card, from a pairing that left the link down, from a redial asked for, or from a relay among the peer's candidates becoming usable while stopped; a stopped peer stays paired, is listed with link state stopped, and reconnects when it connects in, on peers broker connect <broker> or when such a relay becomes usable. Not less than link.reconnect_grace. Read when a redial window begins.",
		Default: durationValue(10 * time.Minute), Validate: positiveDuration(),
	},
	"link.keepalive_interval": {
		Name: "link.keepalive_interval", Kind: keyDuration,
		Doc:     "Keepalive probe interval; the gRPC client probes at least every 10 seconds.",
		Default: durationValue(15 * time.Second), Validate: positiveDuration(),
	},
	"link.keepalive_timeout": {
		Name: "link.keepalive_timeout", Kind: keyDuration,
		Doc:     "Response time limit for a keepalive probe.",
		Default: durationValue(10 * time.Second), Validate: positiveDuration(),
	},
	"log.level": {
		Name: "log.level", Kind: keyString, Default: stringValue("info"),
		Doc: "Runtime log level.",
		Validate: func(v Value) error {
			if !logLevels[v.String] {
				return errors.New("must be one of debug, info, warn, error")
			}
			return nil
		},
	},
	"log.audit_max_mib": {
		Name: "log.audit_max_mib", Kind: keyInt, Default: intValue(10),
		Doc:      "Size in MiB past which the audit log rotates; 0 turns rotation off.",
		Validate: intBetween(0, 1024),
	},
	"log.audit_keep": {
		Name: "log.audit_keep", Kind: keyInt, Default: intValue(5),
		Doc:      "Number of rotated audit log generations to keep.",
		Validate: intBetween(1, 100),
	},
	"update.check": {
		Name: "update.check", Kind: keyBool, Default: boolValue(true),
		Doc: "Periodically check GitHub for a newer release.",
	},
	"update.check_interval": {
		Name: "update.check_interval", Kind: keyDuration,
		Default: durationValue(24 * time.Hour), MinDur: time.Hour,
		Doc: "Interval between GitHub release checks; values below 1h are invalid.",
	},
	"files.receive_dir": {
		Name: "files.receive_dir", Kind: keyString, Default: stringValue(""),
		Doc: "Receiving directory of file transfers; empty means .peers-received under the receiving adapter's working directory, and a relative value resolves against it.",
	},
	"files.receive_quota_mib": {
		Name: "files.receive_quota_mib", Kind: keyInt, Default: intValue(10240),
		Doc:      "Limit in MiB on the regular files directly in the receiving directory; 1 to 1048576.",
		Validate: intBetween(1, 1048576),
	},
	"files.min_free_mib": {
		Name: "files.min_free_mib", Kind: keyInt, Default: intValue(1024),
		Doc:      "Free space in MiB that must remain on the receiving directory's file system after a received file; 0 or more.",
		Validate: nonNegativeInt(),
	},
	"files.no_write_dirs": {
		Name: "files.no_write_dirs", Kind: keyStringList,
		Default:  stringListValue(defaultNoWriteDirs),
		Doc:      "Directories in or below which no receiving directory may lie; an entry is an absolute path, a ~/ path, or one directory component without /.",
		Validate: validateNoWriteEntry,
	},
	"files.never_send": {
		Name: "files.never_send", Kind: keyStringList,
		Default:  stringListValue(defaultNeverSend),
		Doc:      "Paths never sent, with everything below them; each entry is an absolute path or a ~/ path.",
		Validate: validatePathEntry,
	},
	"files.accept_from": {
		Name: "files.accept_from", Kind: keyStringList,
		Default:  stringListValue([]string{"*"}),
		Doc:      "Senders whose offers reach the receiving agent; each entry is name [<id>]@<fingerprint>, *@<fingerprint> or *, and a list is written like ['*'] or ['*@<fingerprint>'].",
		Validate: validateAcceptFromEntry,
	},
	"files.offer_lifetime": {
		Name: "files.offer_lifetime", Kind: keyDuration, Default: durationValue(30 * time.Minute),
		Doc:      "Lifetime of an offer made or held; positive.",
		Validate: positiveDuration(),
	},
	"files.resume_window": {
		Name: "files.resume_window", Kind: keyDuration, Default: durationValue(5 * time.Minute),
		Doc:      "How long an accepted transfer survives without verified progress; positive.",
		Validate: positiveDuration(),
	},
	"files.stall_timeout": {
		Name: "files.stall_timeout", Kind: keyDuration, Default: durationValue(2 * time.Minute),
		Doc:      "How long an accepted transfer's verified offset may stay unchanged before the transfer fails; positive.",
		Validate: positiveDuration(),
	},
	"files.bandwidth": {
		Name: "files.bandwidth", Kind: keyInt, Default: intValue(16777216),
		Doc:      "Bytes per second per file-transfer connection toward the receiving agent that this Broker forwards between two Brokers; same-Broker transfers are not limited; at least 1.",
		Validate: positiveInt(),
	},
}

func lookupKey(name string) (*keySpec, bool) {
	spec, ok := keyTable[name]
	return spec, ok
}

// KeyDoc returns the one-sentence description of a configuration key, or the
// empty string for a key that has none, such as a relay entry's key. It reads
// only the key table, so it works before Load and without a Broker.
func KeyDoc(key string) string {
	spec, ok := lookupKey(key)
	if !ok {
		return ""
	}
	return spec.Doc
}

func allKeyNames() []string {
	names := make([]string, 0, len(keyTable))
	for name := range keyTable {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func valueKindForSpec(spec *keySpec) ValueKind {
	switch spec.Kind {
	case keyString:
		return KindString
	case keyBool:
		return KindBool
	case keyInt:
		return KindInt
	case keyDuration:
		return KindDuration
	case keyStringList:
		return KindStringList
	case keySecret:
		return KindSecret
	}
	return KindUnset
}

func defaultValue(spec *keySpec, ctx defaultContext) Value {
	if spec.Dynamic {
		return stringValue(defaultAlias(ctx.mode, ctx.hostname, ctx.account))
	}
	return copyValue(spec.Default)
}

func validateValue(spec *keySpec, v Value) error {
	if want := valueKindForSpec(spec); v.Kind != want {
		return errors.New("type does not match the key")
	}
	if spec.Secret && spec.Name == "pairing.static_key" && v.String == "" {
		return nil
	}
	if spec.Validate != nil {
		if err := spec.Validate(v); err != nil {
			return err
		}
	}
	if spec.Kind == keyInt {
		if spec.MinInt != 0 || spec.HasMax {
			if v.Int < spec.MinInt {
				return fmt.Errorf("must be at least %d", spec.MinInt)
			}
			if spec.HasMax && v.Int > spec.MaxInt {
				return fmt.Errorf("must be at most %d", spec.MaxInt)
			}
		}
	}
	if spec.Kind == keyDuration {
		if spec.MinDur != 0 && v.Duration < spec.MinDur {
			return fmt.Errorf("must be at least %s", spec.MinDur)
		}
		if spec.MaxDur != 0 && v.Duration > spec.MaxDur {
			return fmt.Errorf("must be at most %s", spec.MaxDur)
		}
	}
	return nil
}

func validSocketMode(s string) error {
	if len(s) < 3 || len(s) > 4 {
		return errors.New("must be 3 or 4 octal digits")
	}
	for _, r := range s {
		if r < '0' || r > '7' {
			return errors.New("must be 3 or 4 octal digits")
		}
	}
	n, err := strconv.ParseUint(s, 8, 32)
	if err != nil || n > 0o777 {
		return errors.New("must not exceed 0777")
	}
	return nil
}

var crossKeyGroups = [][]string{
	{"link.reconnect_min", "link.reconnect_max"},
	{"link.keepalive_interval", "link.keepalive_timeout"},
	{"link.redial_for", "link.reconnect_grace"},
}

var addressGroupKeys = []string{"broker.listen", "broker.advertise", "broker.advertise_extra"}

func isAddressGroupKey(name string) bool {
	for _, key := range addressGroupKeys {
		if key == name {
			return true
		}
	}
	return false
}

// groupForKey returns key's cross-key group; the returned slice must not be
// modified.
func groupForKey(key string) []string {
	for _, group := range crossKeyGroups {
		for _, name := range group {
			if name == key {
				return group
			}
		}
	}
	return nil
}

func validateCrossKeys(values map[string]Value) error {
	return validateCrossKeysOn(values, "")
}

// validateCrossKeysOn checks the cross-key groups in values. When key names the
// key being set, a violation of the redial_for/reconnect_grace pair is reported
// on that key; its message still names both keys.
func validateCrossKeysOn(values map[string]Value, key string) error {
	minV, okMin := values["link.reconnect_min"]
	maxV, okMax := values["link.reconnect_max"]
	if okMin && okMax && maxV.Duration < minV.Duration {
		return wrapInvalid("link.reconnect_max", "must be greater than or equal to link.reconnect_min")
	}
	interval, okInterval := values["link.keepalive_interval"]
	timeout, okTimeout := values["link.keepalive_timeout"]
	if okInterval && okTimeout && timeout.Duration >= interval.Duration {
		return wrapInvalid("link.keepalive_timeout", "must be less than link.keepalive_interval")
	}
	redialFor, okRedial := values["link.redial_for"]
	grace, okGrace := values["link.reconnect_grace"]
	if okRedial && okGrace && redialFor.Duration < grace.Duration {
		if key == "link.reconnect_grace" {
			return wrapInvalid("link.reconnect_grace", "must not be greater than link.redial_for")
		}
		return wrapInvalid("link.redial_for", "must be greater than or equal to link.reconnect_grace")
	}
	return nil
}

func crossKeyError(values map[string]Value, key string) error {
	if groupForKey(key) == nil {
		return nil
	}
	return validateCrossKeysOn(values, key)
}

func parseListen(s string) (listenAddr, error) {
	if s == "" {
		return listenAddr{}, nil
	}
	host, portText, err := splitHostPort(s)
	if err != nil {
		return listenAddr{}, err
	}
	port, err := parsePort(portText)
	if err != nil {
		return listenAddr{}, err
	}
	all := host == "" || host == "0.0.0.0" || host == "::"
	return listenAddr{set: true, all: all, host: host, port: port}, nil
}

func parsePort(s string) (int, error) {
	if s == "" {
		return 0, errors.New("port is empty")
	}
	port, err := strconv.Atoi(s)
	if err != nil || port < 1 || port > 65535 {
		return 0, errors.New("port must be between 1 and 65535")
	}
	return port, nil
}

func splitHostPort(s string) (host, port string, err error) {
	if strings.HasPrefix(s, "[") {
		end := strings.Index(s, "]")
		if end < 0 || end+1 >= len(s) || s[end+1] != ':' {
			return "", "", errors.New("must be host:port")
		}
		return s[1:end], s[end+2:], nil
	}
	i := strings.LastIndexByte(s, ':')
	if i < 0 {
		return "", "", errors.New("must be host:port")
	}
	if strings.Contains(s[:i], ":") {
		return "", "", errors.New("IPv6 hosts must be written in brackets")
	}
	return s[:i], s[i+1:], nil
}

func parseNode(spec *keySpec, n *yaml.Node, fromSetConfig bool) (Value, error) {
	n = resolveAliasNode(n)
	if n == nil {
		return Value{}, wrapInvalid(spec.Name, "missing value")
	}
	if spec.Kind == keyString && spec.Name == "broker.local_socket_mode" {
		if n.Kind == yaml.ScalarNode && (n.Tag == "!!str" || n.Tag == "!!int") {
			return stringValue(n.Value), nil
		}
		return Value{}, wrapInvalid(spec.Name, "must be a YAML string or integer")
	}
	switch spec.Kind {
	case keyString:
		if n.Kind != yaml.ScalarNode || n.Tag != "!!str" {
			return Value{}, wrapInvalid(spec.Name, "must be a YAML string")
		}
		return stringValue(n.Value), nil
	case keyBool:
		if n.Kind != yaml.ScalarNode || n.Tag != "!!bool" {
			return Value{}, wrapInvalid(spec.Name, "must be a YAML boolean")
		}
		var b bool
		if err := n.Decode(&b); err != nil {
			return Value{}, wrapInvalid(spec.Name, "must be a YAML boolean")
		}
		return boolValue(b), nil
	case keyInt:
		if n.Kind != yaml.ScalarNode || n.Tag != "!!int" {
			return Value{}, wrapInvalid(spec.Name, "must be a YAML integer")
		}
		var i int64
		if err := n.Decode(&i); err != nil {
			return Value{}, wrapInvalid(spec.Name, "must be a YAML integer")
		}
		return intValue(i), nil
	case keyDuration:
		// YAML types an unquoted 0 as an integer, so a duration key accepts that
		// one integer spelling as the zero duration.
		if n.Kind == yaml.ScalarNode && n.Tag == "!!int" {
			var i int64
			if err := n.Decode(&i); err == nil && i == 0 {
				return durationValue(0), nil
			}
			return Value{}, wrapInvalid(spec.Name, "must be a YAML string holding a duration")
		}
		if n.Kind != yaml.ScalarNode || n.Tag != "!!str" {
			return Value{}, wrapInvalid(spec.Name, "must be a YAML string holding a duration")
		}
		d, err := time.ParseDuration(n.Value)
		if err != nil {
			return Value{}, wrapInvalid(spec.Name, "must be a duration such as 10m or 500ms")
		}
		return durationValue(d), nil
	case keyStringList:
		if n.Kind != yaml.SequenceNode {
			return Value{}, wrapInvalid(spec.Name, "must be a YAML sequence")
		}
		if fromSetConfig && n.Style&yaml.FlowStyle == 0 {
			return Value{}, wrapInvalid(spec.Name, "must be a flow sequence such as [a, b]")
		}
		out := make([]string, 0, len(n.Content))
		for _, item := range n.Content {
			item = resolveAliasNode(item)
			if item == nil || item.Kind != yaml.ScalarNode || item.Tag != "!!str" {
				return Value{}, wrapInvalid(spec.Name, "every element must be a YAML string")
			}
			out = append(out, item.Value)
		}
		return stringListValue(out), nil
	case keySecret:
		if n.Kind != yaml.ScalarNode || n.Tag != "!!str" {
			return Value{}, wrapInvalid(spec.Name, "must be a YAML string")
		}
		return secretValue(n.Value), nil
	}
	return Value{}, wrapInvalid(spec.Name, "unsupported key type")
}

func resolveAliasNode(n *yaml.Node) *yaml.Node {
	seen := 0
	for n != nil && n.Kind == yaml.AliasNode {
		n = n.Alias
		seen++
		if seen > 64 {
			return nil
		}
	}
	return n
}

// ParseValue parses the text in a SetConfig request into a Value by the key's
// type. It checks only the type, not the value or the combination. A key of the
// relay grammar is parsed by its field's type whether or not the entry exists.
func ParseValue(key, text string) (Value, error) {
	spec, ok := lookupKey(key)
	if !ok {
		_, field, relayKey := parseRelayKey(key)
		if !relayKey {
			return Value{}, fmt.Errorf("%w: %s", ErrUnknownKey, key)
		}
		spec = relaySpec(key, field)
	}
	if strings.TrimSpace(text) == "" {
		if spec.Kind == keyString || spec.Kind == keySecret {
			if spec.Kind == keySecret {
				return secretValue(""), nil
			}
			return stringValue(""), nil
		}
		return Value{}, wrapInvalid(key, "missing value")
	}
	dec := yaml.NewDecoder(bytes.NewReader([]byte(text)))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return Value{}, wrapInvalid(key, "missing value")
		}
		return Value{}, wrapInvalid(key, "not valid YAML")
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err != nil && !errors.Is(err, io.EOF) {
		return Value{}, wrapInvalid(key, "not valid YAML")
	} else if err == nil && extra.Kind != 0 {
		return Value{}, wrapInvalid(key, "must be a single YAML document")
	}
	root := &doc
	if root.Kind == yaml.DocumentNode {
		if len(root.Content) == 0 {
			return Value{}, wrapInvalid(key, "missing value")
		}
		root = root.Content[0]
	}
	if root.Kind == 0 {
		return Value{}, wrapInvalid(key, "missing value")
	}
	return parseNode(spec, root, true)
}
