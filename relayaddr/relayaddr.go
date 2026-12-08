// Package relayaddr defines the canonical spellings of a relay's host:port,
// the rendezvous id a Broker derives at that relay, and the relay address
// relay://<host:port>/<rendezvous id>.
package relayaddr

import (
	"crypto/sha256"
	"encoding/base32"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
)

// Scheme is the prefix of every relay address.
const Scheme = "relay://"

// IDLength is the length of a rendezvous id in characters.
const IDLength = 32

// ErrInvalidAddress is reported by Parse for a string that is not a valid
// relay address.
var ErrInvalidAddress = errors.New("relayaddr: not a valid relay address")

// DefaultPort is the port of a relay whose address a person writes without one.
const DefaultPort = 443

const (
	rendezvousPrefix = "peers relay rendezvous v1"
	idAlphabet       = "0123456789abcdefghjkmnpqrstvwxyz"
)

var idEncoding = base32.NewEncoding(idAlphabet).WithPadding(base32.NoPadding)

// Canonical returns the canonical form of a relay's host:port, or an error
// naming what is wrong with it.
func Canonical(hostport string) (string, error) {
	if strings.HasPrefix(hostport, "[") {
		end := strings.IndexByte(hostport, ']')
		if end < 0 {
			return "", fmt.Errorf("host %q is missing the closing bracket", hostport)
		}
		rawHost := hostport[1:end]
		rest := hostport[end+1:]
		if rest == "" {
			return "", errors.New("missing port")
		}
		if rest[0] != ':' {
			return "", fmt.Errorf("unexpected %q after the bracketed host", rest)
		}
		port, err := parsePort(rest[1:])
		if err != nil {
			return "", err
		}
		host, err := canonicalBracketedHost(rawHost)
		if err != nil {
			return "", err
		}
		return net.JoinHostPort(host, strconv.Itoa(port)), nil
	}

	sep := strings.LastIndexByte(hostport, ':')
	if sep < 0 {
		return "", errors.New("missing port")
	}
	rawHost := hostport[:sep]
	if strings.Contains(rawHost, ":") {
		return "", errors.New("IPv6 addresses must be written in brackets")
	}
	port, err := parsePort(hostport[sep+1:])
	if err != nil {
		return "", err
	}
	host, err := canonicalPlainHost(rawHost)
	if err != nil {
		return "", err
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}

// CanonicalInput returns the canonical form of a relay's host or host:port as
// a person writes it, a missing port meaning DefaultPort; otherwise it is Canonical.
func CanonicalInput(hostport string) (string, error) {
	if hostport == "" {
		return "", errors.New("host must not be empty")
	}
	if strings.HasPrefix(hostport, "[") {
		end := strings.IndexByte(hostport, ']')
		if end >= 0 && hostport[end+1:] == "" {
			return Canonical(hostport + ":" + strconv.Itoa(DefaultPort))
		}
		return Canonical(hostport)
	}
	if !strings.Contains(hostport, ":") {
		return Canonical(hostport + ":" + strconv.Itoa(DefaultPort))
	}
	return Canonical(hostport)
}

// Display returns hostport without its port when hostport is a canonical
// host:port on DefaultPort, and hostport unchanged otherwise.
func Display(hostport string) string {
	suffix := ":" + strconv.Itoa(DefaultPort)
	if !strings.HasSuffix(hostport, suffix) {
		return hostport
	}
	if canonical, err := Canonical(hostport); err != nil || canonical != hostport {
		return hostport
	}
	return strings.TrimSuffix(hostport, suffix)
}

func canonicalBracketedHost(raw string) (string, error) {
	addr, err := netip.ParseAddr(raw)
	if err != nil || !addr.Is6() {
		return "", fmt.Errorf("bracketed host %q must be an IPv6 address", raw)
	}
	if addr.Zone() != "" {
		return "", fmt.Errorf("IPv6 address %q must not carry a zone", raw)
	}
	return addr.Unmap().String(), nil
}

func canonicalPlainHost(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("host must not be empty")
	}
	if addr, err := netip.ParseAddr(raw); err == nil {
		return addr.Unmap().String(), nil
	}
	host := strings.ToLower(raw)
	if !ValidHost(host) {
		return "", fmt.Errorf("host %q is not a valid host name", raw)
	}
	return strings.TrimSuffix(host, "."), nil
}

func parsePort(raw string) (int, error) {
	if raw == "" {
		return 0, errors.New("port must not be empty")
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, fmt.Errorf("port %q must be a decimal number", raw)
		}
	}
	port, err := strconv.Atoi(raw)
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("port %q must be between 1 and 65535", raw)
	}
	return port, nil
}

// ValidHost reports whether host, written without brackets, is an IP address
// or a host name the canonical form accepts: labels of 1 to 63 characters from
// letters, digits, '-' and '_' that do not begin or end with '-', at most 253
// characters plus at most one trailing dot.
func ValidHost(host string) bool {
	if net.ParseIP(host) != nil {
		return true
	}
	host = strings.TrimSuffix(host, ".")
	if len(host) == 0 || len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 {
			return false
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			switch {
			case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_':
			default:
				return false
			}
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
	}
	return true
}

// ID returns the rendezvous id of the Broker with fingerprint fp at the relay
// hostport, canonicalizing hostport first.
func ID(hostport string, fp [32]byte) (string, error) {
	relay, err := Canonical(hostport)
	if err != nil {
		return "", err
	}
	return idAt(relay, fp), nil
}

func idAt(canonicalRelay string, fp [32]byte) string {
	h := sha256.New()
	h.Write([]byte(rendezvousPrefix))
	h.Write([]byte{0})
	h.Write([]byte(canonicalRelay))
	h.Write([]byte{0})
	h.Write(fp[:])
	digest := h.Sum(nil)
	return idEncoding.EncodeToString(digest[:20])
}

// Format returns relay://<canonical relay>/<id>; relay must already be
// canonical and id a valid rendezvous id.
func Format(relay, id string) string {
	return Scheme + relay + "/" + id
}

// Parse splits a relay address into its canonical relay host:port and its
// rendezvous id in lowercase, or returns ErrInvalidAddress.
func Parse(address string) (relay, id string, err error) {
	if len(address) < len(Scheme) || !strings.EqualFold(address[:len(Scheme)], Scheme) {
		return "", "", fmt.Errorf("%w: scheme must be %q", ErrInvalidAddress, Scheme)
	}
	rest := address[len(Scheme):]
	if strings.Count(rest, "/") != 1 {
		return "", "", fmt.Errorf("%w: exactly one %q must separate the relay and the rendezvous id", ErrInvalidAddress, "/")
	}
	relayPart, idPart, _ := strings.Cut(rest, "/")
	canonicalRelay, err := Canonical(relayPart)
	if err != nil {
		return "", "", fmt.Errorf("%w: %s", ErrInvalidAddress, err)
	}
	lowerID, ok := normalizeID(idPart)
	if !ok {
		return "", "", fmt.Errorf("%w: the rendezvous id must be %d characters of %q", ErrInvalidAddress, IDLength, idAlphabet)
	}
	return canonicalRelay, lowerID, nil
}

func normalizeID(id string) (string, bool) {
	if len(id) != IDLength {
		return "", false
	}
	b := make([]byte, IDLength)
	for i := 0; i < IDLength; i++ {
		c := id[i]
		switch {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'z':
			b[i] = c
		case c >= 'A' && c <= 'Z':
			b[i] = c + ('a' - 'A')
		default:
			return "", false
		}
		if !strings.ContainsRune(idAlphabet, rune(b[i])) {
			return "", false
		}
	}
	return string(b), true
}

// Matches reports whether address is a valid relay address whose rendezvous id
// is the one ID derives for its relay and fp.
func Matches(address string, fp [32]byte) bool {
	relay, id, err := Parse(address)
	if err != nil {
		return false
	}
	return id == idAt(relay, fp)
}
