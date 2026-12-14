//go:build peers_testenv

package link

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"testing"
)

// TestRecordConnectionAppendsBothDirections checks that the test hook appends
// the bytes a wrapped connection reads and writes to the named file, and that
// an empty setting leaves a connection unwrapped.
func TestRecordConnectionAppendsBothDirections(t *testing.T) {
	path := filepath.Join(t.TempDir(), "record.bin")
	t.Setenv(recordFileEnv, path)
	client, server := net.Pipe()
	defer func() {
		_ = client.Close()
		_ = server.Close()
	}()
	wrapped := recordConnection(client)
	if wrapped == client {
		t.Fatal("recordConnection returned the connection unwrapped with the hook set")
	}
	go func() {
		_, _ = server.Write([]byte("from-peer"))
		buf := make([]byte, len("from-client"))
		_, _ = server.Read(buf)
	}()
	got := make([]byte, len("from-peer"))
	if _, err := wrapped.Read(got); err != nil {
		t.Fatalf("reading the wrapped connection: %v", err)
	}
	if _, err := wrapped.Write([]byte("from-client")); err != nil {
		t.Fatalf("writing the wrapped connection: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the record file: %v", err)
	}
	if !bytes.Contains(data, []byte("from-peer")) {
		t.Fatalf("the record %q does not hold the bytes read", data)
	}
	if !bytes.Contains(data, []byte("from-client")) {
		t.Fatalf("the record %q does not hold the bytes written", data)
	}

	t.Setenv(recordFileEnv, "")
	plain := recordConnection(client)
	if plain != client {
		t.Fatal("recordConnection wrapped the connection with the hook unset")
	}
}
