package config

import (
	"encoding/hex"
	"fmt"
	"strings"
)

// AliasMaxLen is the maximum length of a Broker alias, in bytes; every package
// measures aliases against this one limit.
const AliasMaxLen = 24

func sanitizeHostname(name string) string {
	out := make([]rune, 0, len(name))
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '.', r == '-', r == '_':
		default:
			r = '-'
		}
		out = append(out, r)
	}
	return string(out)
}

func validAlias(s string) error {
	n := len(s)
	if n < 1 {
		return fmt.Errorf("length must be between 1 and %d characters, got %d", AliasMaxLen, n)
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '.', r == '-', r == '_':
		default:
			return fmt.Errorf("character %q is not allowed", r)
		}
	}
	if n > AliasMaxLen {
		return fmt.Errorf("length is longer than %d characters, got %d", AliasMaxLen, n)
	}
	return nil
}

const fallbackAlias = "broker"

// embeddedUserFormMax is the number of characters an embedded Broker's default
// alias keeps for the user form before the fingerprint suffix.
const embeddedUserFormMax = 17

// fingerprintSuffixLen is the number of lowercase hexadecimal digits of the
// fingerprint an embedded Broker's default alias carries.
const fingerprintSuffixLen = 6

func defaultAlias(mode Mode, hostname, account string) string {
	return defaultAliasWithin(mode, hostname, account, AliasMaxLen)
}

// defaultAliasWithin derives the default alias of mode no longer than maxLen
// characters. The owner and the embedded form take the user form, shortening
// the hostname part first and then the account part; every other mode takes the
// system form and never looks at the account.
func defaultAliasWithin(mode Mode, hostname, account string, maxLen int) string {
	host := firstLabel(sanitizeHostname(hostname))
	if host == "" {
		host = fallbackAlias
	}
	if mode != ModeUser && mode != ModeEmbedded {
		if got := truncateAliasPart(host, maxLen); got != "" {
			return got
		}
		return fallbackAlias
	}

	acct := sanitizeHostname(account)
	if acct == "" {
		if got := truncateAliasPart(host, maxLen); got != "" {
			return got
		}
		return fallbackAlias
	}
	if len([]rune(host))+1+len([]rune(acct)) <= maxLen {
		return host + "." + acct
	}

	maxHost := maxLen - 1 - len([]rune(acct))
	if maxHost < 1 {
		maxHost = 1
	}
	host = truncateAliasPart(host, maxHost)
	if host == "" {
		host = fallbackAlias
	}
	maxAcct := maxLen - 1 - len([]rune(host))
	acct = truncateAliasPart(acct, maxAcct)
	if acct == "" {
		return host
	}
	return host + "." + acct
}

// embeddedDefaultAlias derives an embedded Broker's default alias: the user
// form for hostname and account within embeddedUserFormMax characters, then "-"
// and the first fingerprintSuffixLen lowercase hexadecimal digits of fp. The
// suffix is never shortened.
func embeddedDefaultAlias(hostname, account string, fp [32]byte) string {
	form := defaultAliasWithin(ModeEmbedded, hostname, account, embeddedUserFormMax)
	return form + "-" + fingerprintSuffix(fp)
}

// fingerprintSuffix returns the first fingerprintSuffixLen lowercase hexadecimal
// digits of fp.
func fingerprintSuffix(fp [32]byte) string {
	return hex.EncodeToString(fp[:fingerprintSuffixLen/2])
}

func firstLabel(host string) string {
	if i := strings.IndexByte(host, '.'); i >= 0 {
		return host[:i]
	}
	return host
}

func truncateAliasPart(s string, max int) string {
	if max <= 0 {
		return ""
	}
	if len([]rune(s)) <= max {
		return s
	}
	return strings.TrimRight(truncateRunes(s, max), ".-")
}

func truncateRunes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	i := 0
	for pos := range s {
		if i == n {
			return s[:pos]
		}
		i++
	}
	return s
}
