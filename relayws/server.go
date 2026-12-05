package relayws

import (
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// websocketGUID is the key-derivation suffix of RFC 6455 section 4.2.2.
const websocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

var errRefuseStatus = errors.New("relayws: refusal status out of range")

// ServerOptions configures Accept.
type ServerOptions struct {
	// Subprotocol is the subprotocol the client must offer and Complete
	// echoes.
	Subprotocol string
}

func handshakeError(check string) error {
	return fmt.Errorf("relayws: %s: %w", check, ErrHandshake)
}

func headerHasToken(h http.Header, name, token string) bool {
	for _, value := range h.Values(name) {
		for _, part := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

func subprotocolOffered(h http.Header, subprotocol string) bool {
	if subprotocol == "" {
		return false
	}
	for _, value := range h.Values("Sec-WebSocket-Protocol") {
		for _, part := range strings.Split(value, ",") {
			if strings.TrimSpace(part) == subprotocol {
				return true
			}
		}
	}
	return false
}

func websocketKey(h http.Header) (string, bool) {
	key := strings.TrimSpace(h.Get("Sec-WebSocket-Key"))
	raw, err := base64.StdEncoding.DecodeString(key)
	if err != nil || len(raw) != 16 {
		return "", false
	}
	return key, true
}

func websocketAccept(key string) string {
	sum := sha1.Sum([]byte(key + websocketGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

// Accept checks an upgrade request and takes over its connection.
//
// It returns an error wrapping ErrHandshake, without taking over the
// connection, when the request is not an acceptable upgrade or the response
// writer cannot be hijacked; the caller may still answer through w. After
// Accept returns a Conn, the caller answers with Complete or Refuse.
func Accept(w http.ResponseWriter, r *http.Request, o ServerOptions) (*Conn, error) {
	if r.Method != http.MethodGet {
		return nil, handshakeError("method")
	}
	if r.ProtoMajor != 1 || r.ProtoMinor < 1 {
		return nil, handshakeError("HTTP version")
	}
	if !headerHasToken(r.Header, "Upgrade", "websocket") {
		return nil, handshakeError("Upgrade header")
	}
	if !headerHasToken(r.Header, "Connection", "upgrade") {
		return nil, handshakeError("Connection header")
	}
	if strings.TrimSpace(r.Header.Get("Sec-WebSocket-Version")) != "13" {
		return nil, handshakeError("Sec-WebSocket-Version header")
	}
	key, ok := websocketKey(r.Header)
	if !ok {
		return nil, handshakeError("Sec-WebSocket-Key header")
	}
	if !subprotocolOffered(r.Header, o.Subprotocol) {
		return nil, handshakeError("Sec-WebSocket-Protocol header")
	}
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		return nil, handshakeError("hijack")
	}
	nc, rw, err := hijacker.Hijack()
	if err != nil {
		return nil, handshakeError("hijack")
	}
	_ = nc.SetDeadline(time.Time{})
	c := newConn(nc, rw.Reader, rw.Writer, false)
	c.acceptKey = key
	c.subprotocol = o.Subprotocol
	return c, nil
}

// Complete answers the accepted upgrade with 101 Switching Protocols.
//
// It returns ErrState when the connection was not accepted or was already
// answered.
func (c *Conn) Complete() error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.mu.Lock()
	if c.writeBroken {
		c.mu.Unlock()
		return errWriteBroken
	}
	if c.state != stateAccepted {
		c.mu.Unlock()
		return ErrState
	}
	key, subprotocol := c.acceptKey, c.subprotocol
	c.mu.Unlock()

	_, err := fmt.Fprintf(c.bw,
		"HTTP/1.1 101 Switching Protocols\r\n"+
			"Upgrade: websocket\r\n"+
			"Connection: Upgrade\r\n"+
			"Sec-WebSocket-Accept: %s\r\n"+
			"Sec-WebSocket-Protocol: %s\r\n\r\n",
		websocketAccept(key), subprotocol)
	if err == nil {
		err = c.bw.Flush()
	}
	if err != nil {
		c.mu.Lock()
		c.writeBroken = true
		c.mu.Unlock()
		return err
	}
	c.mu.Lock()
	if c.state != stateClosed {
		c.state = stateOpen
	}
	c.mu.Unlock()
	return nil
}

// Refuse answers the accepted upgrade with an HTTP error and closes the
// connection.
//
// It accepts a status from 200 to 599 other than 101; any other status returns
// an error and writes nothing. It returns ErrState when the connection was not
// accepted or was already answered.
func (c *Conn) Refuse(status int, header http.Header, body []byte) error {
	if status < 200 || status > 599 || status == http.StatusSwitchingProtocols {
		return errRefuseStatus
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.mu.Lock()
	if c.writeBroken {
		c.mu.Unlock()
		return errWriteBroken
	}
	if c.state != stateAccepted {
		c.mu.Unlock()
		return ErrState
	}
	c.state = stateRefused
	c.readBroken = true
	c.writeBroken = true
	c.mu.Unlock()

	err := c.writeRefusal(status, header, body)
	if cerr := c.nc.Close(); err == nil {
		err = cerr
	}
	c.mu.Lock()
	c.state = stateClosed
	c.mu.Unlock()
	return err
}

func (c *Conn) writeRefusal(status int, header http.Header, body []byte) error {
	if _, err := fmt.Fprintf(c.bw, "HTTP/1.1 %d %s\r\n", status, http.StatusText(status)); err != nil {
		return err
	}
	for name, values := range header {
		if strings.EqualFold(name, "Content-Length") || strings.EqualFold(name, "Connection") {
			continue
		}
		for _, value := range values {
			if _, err := fmt.Fprintf(c.bw, "%s: %s\r\n", name, value); err != nil {
				return err
			}
		}
	}
	if _, err := fmt.Fprintf(c.bw, "Content-Length: %d\r\nConnection: close\r\n\r\n", len(body)); err != nil {
		return err
	}
	if _, err := c.bw.Write(body); err != nil {
		return err
	}
	return c.bw.Flush()
}
