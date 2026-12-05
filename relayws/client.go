package relayws

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ClientRequest describes a client opening handshake.
type ClientRequest struct {
	// URL gives the request target and the Host header.
	URL *url.URL
	// Subprotocol is the single subprotocol the handshake offers and requires.
	Subprotocol string
	// Header carries request headers such as Authorization. It must not name
	// Host, Upgrade, Connection or a Sec-WebSocket-* header.
	Header http.Header
	// MaxResponseHeaderBytes bounds the response's status line and headers; 0
	// means 8 KiB.
	MaxResponseHeaderBytes int
}

var (
	errResponseHead     = errors.New("relayws: malformed response head")
	errResponseHeadSize = errors.New("relayws: response head too large")
)

// Client performs the opening handshake over c, a connection the caller dialed
// and, when needed, secured.
//
// On a non-101 answer it returns the parsed response, whose Body holds at most
// the first 4 KiB of the answer's body, and an error wrapping ErrHandshake. On
// a 101 it accepts only the expected accept value, the offered subprotocol and
// no extension, and otherwise returns the parsed response with an error
// wrapping ErrHandshake. ctx bounds the handshake. Client never closes c.
func Client(ctx context.Context, c net.Conn, req ClientRequest) (*Conn, *http.Response, error) {
	if req.URL == nil || req.URL.Host == "" {
		return nil, nil, errors.New("relayws: client request needs a URL with a host")
	}
	if req.Subprotocol == "" {
		return nil, nil, errors.New("relayws: client request needs a subprotocol")
	}
	if badRequestHeader(req.Header) {
		return nil, nil, errors.New("relayws: client request header names a handshake header")
	}
	maxHead := req.MaxResponseHeaderBytes
	if maxHead <= 0 {
		maxHead = 8 << 10
	}

	if deadline, ok := ctx.Deadline(); ok {
		_ = c.SetDeadline(deadline)
	}
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = c.SetDeadline(time.Now())
		close(interrupted)
	})
	defer func() {
		if !stop() {
			<-interrupted
		}
		_ = c.SetDeadline(time.Time{})
	}()

	rawKey := make([]byte, 16)
	if _, err := rand.Read(rawKey); err != nil {
		return nil, nil, clientIOError(ctx, err)
	}
	key := base64.StdEncoding.EncodeToString(rawKey)

	var request strings.Builder
	fmt.Fprintf(&request, "GET %s HTTP/1.1\r\n", req.URL.RequestURI())
	fmt.Fprintf(&request, "Host: %s\r\n", req.URL.Host)
	request.WriteString("Upgrade: websocket\r\n")
	request.WriteString("Connection: Upgrade\r\n")
	request.WriteString("Sec-WebSocket-Version: 13\r\n")
	fmt.Fprintf(&request, "Sec-WebSocket-Key: %s\r\n", key)
	fmt.Fprintf(&request, "Sec-WebSocket-Protocol: %s\r\n", req.Subprotocol)
	for name, values := range req.Header {
		for _, value := range values {
			fmt.Fprintf(&request, "%s: %s\r\n", name, value)
		}
	}
	request.WriteString("\r\n")
	if _, err := c.Write([]byte(request.String())); err != nil {
		return nil, nil, clientIOError(ctx, err)
	}

	br := bufio.NewReaderSize(c, 4<<10)
	head, err := readResponseHead(br, maxHead)
	if err != nil {
		return nil, nil, clientIOError(ctx, fmt.Errorf("%w: %w", ErrHandshake, err))
	}
	resp := &http.Response{
		Status:        head.reason,
		StatusCode:    head.code,
		Proto:         head.proto,
		ProtoMajor:    head.major,
		ProtoMinor:    head.minor,
		Header:        head.header,
		Body:          http.NoBody,
		ContentLength: -1,
	}
	if head.code != http.StatusSwitchingProtocols {
		body, berr := readRefusalBody(br, head)
		resp.Body = io.NopCloser(bytes.NewReader(body))
		if berr != nil {
			return nil, resp, clientIOError(ctx, fmt.Errorf("relayws: non-101 answer: %w: %w", ErrHandshake, berr))
		}
		return nil, resp, fmt.Errorf("relayws: non-101 answer: %w", ErrHandshake)
	}
	if !headerHasToken(resp.Header, "Upgrade", "websocket") ||
		!headerHasToken(resp.Header, "Connection", "upgrade") ||
		resp.Header.Get("Sec-WebSocket-Accept") != websocketAccept(key) ||
		resp.Header.Get("Sec-WebSocket-Protocol") != req.Subprotocol ||
		len(resp.Header.Values("Sec-WebSocket-Extensions")) != 0 {
		return nil, resp, clientIOError(ctx, handshakeError("response"))
	}
	return newConn(c, br, nil, true), resp, nil
}

func clientIOError(ctx context.Context, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		return fmt.Errorf("%w: %w", ErrHandshake, cerr)
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			return fmt.Errorf("%w: %w", ErrHandshake, context.DeadlineExceeded)
		}
	}
	return err
}

func badRequestHeader(h http.Header) bool {
	for name := range h {
		lower := strings.ToLower(name)
		if lower == "host" || lower == "upgrade" || lower == "connection" ||
			strings.HasPrefix(lower, "sec-websocket-") {
			return true
		}
	}
	return false
}

type responseHead struct {
	proto  string
	major  int
	minor  int
	reason string
	code   int
	header http.Header
}

func readResponseHead(br *bufio.Reader, max int) (*responseHead, error) {
	n := 0
	line, err := readHeadLine(br, &n, max)
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	parts := strings.SplitN(line, " ", 3)
	if len(parts) < 2 || !strings.HasPrefix(parts[0], "HTTP/") {
		return nil, errResponseHead
	}
	code, err := strconv.Atoi(parts[1])
	if err != nil || code < 100 || code > 999 {
		return nil, errResponseHead
	}
	var major, minor int
	if _, err := fmt.Sscanf(parts[0], "HTTP/%d.%d", &major, &minor); err != nil {
		return nil, errResponseHead
	}
	reason := http.StatusText(code)
	if len(parts) == 3 && parts[2] != "" {
		reason = parts[2]
	}
	head := &responseHead{
		proto:  parts[0],
		major:  major,
		minor:  minor,
		reason: reason,
		code:   code,
		header: make(http.Header),
	}
	var lastKey string
	for {
		line, err := readHeadLine(br, &n, max)
		if err != nil {
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			return head, nil
		}
		if line[0] == ' ' || line[0] == '\t' {
			if lastKey == "" {
				return nil, errResponseHead
			}
			values := head.header[lastKey]
			values[len(values)-1] += " " + strings.TrimSpace(line)
			head.header[lastKey] = values
			continue
		}
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			return nil, errResponseHead
		}
		key := textproto.CanonicalMIMEHeaderKey(strings.TrimSpace(name))
		if key == "" {
			return nil, errResponseHead
		}
		head.header.Add(key, strings.TrimSpace(value))
		lastKey = key
	}
}

func readHeadLine(br *bufio.Reader, n *int, max int) (string, error) {
	var line []byte
	for {
		part, err := br.ReadSlice('\n')
		*n += len(part)
		if *n > max {
			return "", errResponseHeadSize
		}
		line = append(line, part...)
		if err == nil {
			return string(line), nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return "", err
	}
}

func readRefusalBody(br *bufio.Reader, head *responseHead) ([]byte, error) {
	const limit = 4 << 10
	if head.code >= 100 && head.code <= 199 ||
		head.code == http.StatusNoContent || head.code == http.StatusNotModified {
		return nil, nil
	}
	var r io.Reader = br
	if headerHasToken(head.header, "Transfer-Encoding", "chunked") {
		r = httputil.NewChunkedReader(br)
	}
	buf := make([]byte, limit)
	if value := head.header.Get("Content-Length"); value != "" {
		if length, err := strconv.Atoi(value); err == nil && length >= 0 && length < limit {
			buf = buf[:length]
		}
	}
	n, err := io.ReadFull(r, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return buf[:n], err
	}
	return buf[:n], nil
}
