package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"
)

// DialProxyEnv names the unix socket of the dial proxy an e2e-node process
// dials through. The product reads the same variable in a peers_testenv build.
const DialProxyEnv = "PEERS_TEST_DIAL_PROXY"

// DialFromEnv dials network/addr through the proxy named by PEERS_TEST_DIAL_PROXY,
// or directly when the variable is unset. A socket that does not answer is an
// error; it never falls back to a direct dial.
func DialFromEnv(ctx context.Context, network, addr string) (net.Conn, error) {
	socket := os.Getenv(DialProxyEnv)
	if socket == "" {
		return directDial(ctx, network, addr)
	}
	return dialThroughProxy(ctx, socket, network, addr)
}

// dialThroughProxy connects to the proxy on socket and asks it for network/addr,
// speaking the wire protocol internal/netdial implements. It is the one wire
// client: (*DialProxy).Dial and the agent's own probes both use it.
func dialThroughProxy(ctx context.Context, socket, network, addr string) (net.Conn, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", socket)
	if err != nil {
		return nil, fmt.Errorf("node: dial proxy: connect to %s: %w", socket, err)
	}
	// Wake the reply read on cancellation even without a deadline, so a held
	// dial does not block forever.
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })
	if _, err := io.WriteString(conn, "DIAL "+network+" "+addr+"\n"); err != nil {
		stop()
		_ = conn.Close()
		return nil, fmt.Errorf("node: dial proxy: sending the request: %w", err)
	}
	line, err := readLine(conn)
	if !stop() {
		_ = conn.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, errors.New("node: dial proxy: dial canceled")
	}
	_ = conn.SetDeadline(time.Time{})
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("node: dial proxy: reading the reply: %w", err)
	}
	fields := strings.Fields(line)
	if len(fields) == 3 && fields[0] == "OK" {
		return &dialClientConn{Conn: conn, local: parseTCPAddr(fields[1]), remote: parseTCPAddr(fields[2])}, nil
	}
	_ = conn.Close()
	if len(fields) >= 2 && fields[0] == "ERR" {
		return nil, dialErrCodeName(fields[1], strings.Join(fields[2:], " "))
	}
	return nil, fmt.Errorf("node: dial proxy: unexpected reply %q", line)
}

// directDial is the proxy-free path, kept for the exported package functions.
func directDial(ctx context.Context, network, addr string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, network, addr)
}
