//go:build peers_testenv

package link

import (
	"net"
	"os"
	"sync"
)

// recordFileEnv names the file to which a peers_testenv build appends every
// byte each link and file-transfer TLS connection reads and writes inside its
// TLS session, so a test can check what a Broker's peer connection carries in
// plaintext.
const recordFileEnv = "PEERS_TEST_LINK_RECORD_FILE"

var (
	recordMu    sync.Mutex
	recordFiles = map[string]*os.File{}
)

// recordConnection wraps c so every byte read from and written to it is
// appended to the file recordFileEnv names. With the variable unset, empty or
// not openable it returns c unchanged.
func recordConnection(c net.Conn) net.Conn {
	path := os.Getenv(recordFileEnv)
	if c == nil || path == "" {
		return c
	}
	recordMu.Lock()
	f := recordFiles[path]
	if f == nil {
		opened, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err == nil {
			f = opened
			recordFiles[path] = f
		}
	}
	recordMu.Unlock()
	if f == nil {
		return c
	}
	return &recordingConn{Conn: c, file: f}
}

type recordingConn struct {
	net.Conn
	file *os.File
}

func (c *recordingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.append(p[:n])
	}
	return n, err
}

func (c *recordingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.append(p[:n])
	}
	return n, err
}

func (c *recordingConn) append(p []byte) {
	recordMu.Lock()
	_, _ = c.file.Write(p)
	recordMu.Unlock()
}
