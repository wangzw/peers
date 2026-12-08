// Package relaydatatest opens data connections to a running relay for the
// program-level tests of the relay. It imports neither internal/relay nor
// relayserver, so those tests can use it without adding an edge to the module
// dependency graph.
package relaydatatest

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// readTimeout bounds how long ReadBinary waits for the binary message.
const readTimeout = 5 * time.Second

// Conn is one open data connection to a relay.
type Conn struct {
	conn *relayws.Conn
}

// Open dials listen and answers the relay's upgrade with token.
func Open(ctx context.Context, listen, token string) (*Conn, error) {
	raw, err := net.Dial("tcp", listen)
	if err != nil {
		return nil, err
	}
	req := relayws.ClientRequest{
		URL:         &url.URL{Scheme: "http", Host: listen, Path: relayproto.PathConnect},
		Subprotocol: relayproto.Subprotocol,
		Header:      http.Header{},
	}
	req.Header.Set("Authorization", "Bearer "+token)
	conn, resp, err := relayws.Client(ctx, raw, req)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		_ = raw.Close()
		return nil, err
	}
	return &Conn{conn: conn}, nil
}

// WriteBinary sends payload as one binary message.
func (c *Conn) WriteBinary(payload []byte) error {
	return c.conn.WriteBinary(payload)
}

// ReadBinary reads frames until a binary message of want bytes arrives,
// answering pings, and reports the bytes it saw when another message arrives
// or readTimeout passes first.
func (c *Conn) ReadBinary(want int) error {
	buf := make([]byte, relayws.MaxMessage)
	deadline := time.Now().Add(readTimeout)
	for {
		_ = c.conn.SetReadDeadline(deadline)
		frame, err := c.conn.NextFrame(buf)
		if err != nil {
			return fmt.Errorf("relaydatatest: read a frame: %w", err)
		}
		switch frame.Kind {
		case relayws.FrameBinary:
			if frame.N != want {
				return fmt.Errorf("relaydatatest: forwarded %d bytes, want %d", frame.N, want)
			}
			return nil
		case relayws.FramePing:
			if err := c.conn.WritePong(buf[:frame.N]); err != nil {
				return fmt.Errorf("relaydatatest: answer a ping: %w", err)
			}
		}
	}
}

// Close closes the connection.
func (c *Conn) Close() error {
	return c.conn.Close()
}
