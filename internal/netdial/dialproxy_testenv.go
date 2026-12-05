//go:build peers_testenv

package netdial

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

const (
	// dialProxyEnv names the unix socket of the test dial proxy.
	dialProxyEnv = "PEERS_TEST_DIAL_PROXY"
	// maxReplyLine bounds a proxy reply, so a broken proxy cannot make the
	// dial buffer an unbounded line.
	maxReplyLine = 64 << 10
)

// init installs the dial proxy from PEERS_TEST_DIAL_PROXY. It exists only
// under the peers_testenv build tag, so a release build never reads it.
func init() {
	installDialProxy(os.Getenv(dialProxyEnv))
}

// installDialProxy points the package dial at the proxy listening on socket.
// An empty socket keeps the release dial in place, so a test build without the
// variable dials as a release build does. A relative path panics, because the
// proxy socket is resolved before any dial and a relative one would depend on
// the working directory.
func installDialProxy(socket string) {
	if socket == "" {
		return
	}
	if !filepath.IsAbs(socket) {
		panic(dialProxyEnv + " must be absolute")
	}
	dial = func(ctx context.Context, network, address string) (net.Conn, error) {
		return dialProxy(ctx, socket, network, address)
	}
}

// purposeOf returns the purpose ctx carries, or "" when it carries none.
func purposeOf(ctx context.Context) Purpose {
	purpose, _ := ctx.Value(purposeKey{}).(Purpose)
	return purpose
}

// validPurpose reports whether purpose has the wire form: 1 to 32 characters
// of a to z, 0 to 9 and '-'.
func validPurpose(purpose Purpose) bool {
	text := string(purpose)
	if len(text) == 0 || len(text) > 32 {
		return false
	}
	for i := 0; i < len(text); i++ {
		c := text[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' {
			continue
		}
		return false
	}
	return true
}

// dialProxy asks the proxy at socket to dial network and address and returns a
// connection carrying the bytes. A missing proxy is an error: the dial never
// falls back to connecting directly, so a test that takes the proxy away sees
// the failure instead of an incidental real dial.
func dialProxy(ctx context.Context, socket, network, address string) (net.Conn, error) {
	purpose := purposeOf(ctx)
	if purpose != "" && !validPurpose(purpose) {
		return nil, fmt.Errorf("netdial: purpose %q is not valid", purpose)
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", socket)
	if err != nil {
		return nil, fmt.Errorf("netdial: connecting to the test dial proxy: %w", err)
	}
	// A held dial ends when ctx ends: closing the proxy connection makes the
	// read return, and the error reported below is then ctx's own.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	fail := func(err error) (net.Conn, error) {
		stop()
		_ = conn.Close()
		return nil, err
	}

	request := "DIAL " + network + " " + address
	if purpose != "" {
		request += " " + string(purpose)
	}
	if _, err := fmt.Fprintf(conn, "%s\n", request); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fail(ctxErr)
		}
		return fail(fmt.Errorf("netdial: writing to the test dial proxy: %w", err))
	}
	line, err := readReply(conn)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fail(ctxErr)
		}
		return fail(fmt.Errorf("netdial: reading the test dial proxy's reply: %w", err))
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fail(ctxErr)
	}
	local, remote, err := parseReply(line, network, address)
	if err != nil {
		return fail(err)
	}
	// ctx can end between the check above and here, after which the AfterFunc
	// has closed conn; stop then reports that it ran, and the dial ends with
	// ctx's error instead of handing back a connection that is about to close.
	conn, err = finishProxy(ctx, conn, stop)
	if err != nil {
		return nil, err
	}
	return &proxyConn{Conn: conn, local: local, remote: remote}, nil
}

// finishProxy returns conn unless ctx ended after the last check, in which case
// the AfterFunc may already have closed it and stop reports that it ran.
func finishProxy(ctx context.Context, conn net.Conn, stop func() bool) (net.Conn, error) {
	if !stop() {
		_ = conn.Close()
		return nil, ctx.Err()
	}
	return conn, nil
}

// proxyConn is the connection returned after an OK reply. Reads and writes go
// to the proxy; the addresses report the upstream endpoints the proxy named.
type proxyConn struct {
	net.Conn
	local  *net.TCPAddr
	remote *net.TCPAddr
}

// LocalAddr reports the proxy's local address on the upstream connection.
func (c *proxyConn) LocalAddr() net.Addr { return c.local }

// RemoteAddr reports the upstream endpoint the proxy connected to.
func (c *proxyConn) RemoteAddr() net.Addr { return c.remote }

// readReply reads one newline-terminated reply line. It reads a byte at a time
// so that no byte of the connection's later payload is consumed into a buffer.
func readReply(conn net.Conn) (string, error) {
	var b strings.Builder
	buf := make([]byte, 1)
	for {
		n, err := conn.Read(buf)
		if n > 0 {
			if buf[0] == '\n' {
				return b.String(), nil
			}
			if b.Len() >= maxReplyLine {
				return "", errors.New("the reply line is too long")
			}
			b.WriteByte(buf[0])
		}
		if err != nil {
			return "", err
		}
	}
}

// parseReply turns one reply line into the upstream addresses, or the error the
// proxy reported.
func parseReply(line, network, address string) (*net.TCPAddr, *net.TCPAddr, error) {
	fields := strings.SplitN(line, " ", 3)
	switch {
	case len(fields) >= 1 && fields[0] == "OK":
		if len(fields) != 3 {
			return nil, nil, fmt.Errorf("netdial: malformed OK reply %q", line)
		}
		local, err := tcpAddr(fields[1])
		if err != nil {
			return nil, nil, fmt.Errorf("netdial: proxy local address %q: %w", fields[1], err)
		}
		remote, err := tcpAddr(fields[2])
		if err != nil {
			return nil, nil, fmt.Errorf("netdial: proxy remote address %q: %w", fields[2], err)
		}
		return local, remote, nil
	case len(fields) >= 2 && fields[0] == "ERR":
		return nil, nil, proxyError(fields[1], address, network)
	default:
		return nil, nil, fmt.Errorf("netdial: malformed proxy reply %q", line)
	}
}

// proxyError maps an ERR code to the error the direct dial would have returned.
// The proxy resolves names, so the errors carry an address only when the dial
// target is an IP literal; a host name is never looked up in this process.
func proxyError(code, address, network string) error {
	if code == "lookup" {
		host, _, _ := net.SplitHostPort(address)
		return &net.OpError{Op: "dial", Net: network, Addr: literalAddr(address), Err: &net.DNSError{
			Err:        "the test dial proxy could not resolve the name",
			Name:       host,
			IsNotFound: true,
		}}
	}
	var err error
	switch code {
	case "refused":
		err = syscall.ECONNREFUSED
	case "unreachable":
		err = syscall.EHOSTUNREACH
	case "timeout":
		err = context.DeadlineExceeded
	default:
		return fmt.Errorf("netdial: the test dial proxy reported %q", code)
	}
	return &net.OpError{Op: "dial", Net: network, Addr: literalAddr(address), Err: err}
}

// tcpAddr parses the IP:port literal in an OK reply. A host name is a malformed
// reply: the proxy resolves names, and this process must not perform a lookup.
func tcpAddr(value string) (*net.TCPAddr, error) {
	addrPort, err := netip.ParseAddrPort(value)
	if err != nil {
		return nil, err
	}
	return tcpAddrFrom(addrPort), nil
}

// literalAddr returns the address an error reports for an IP:port target, or
// nil for a host name, which only the proxy resolves.
func literalAddr(address string) net.Addr {
	addrPort, err := netip.ParseAddrPort(address)
	if err != nil {
		return nil
	}
	return tcpAddrFrom(addrPort)
}

// tcpAddrFrom converts a parsed address into the *net.TCPAddr a connection or
// error reports.
func tcpAddrFrom(addrPort netip.AddrPort) *net.TCPAddr {
	addr := addrPort.Addr()
	return &net.TCPAddr{
		IP:   addr.AsSlice(),
		Port: int(addrPort.Port()),
		Zone: addr.Zone(),
	}
}
