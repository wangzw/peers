//go:build !peers_testenv

package link

import (
	"net"
	"testing"
)

// TestRecordConnectionIgnoredInReleaseBuild checks that a release build
// records nothing and returns the connection unchanged.
func TestRecordConnectionIgnoredInReleaseBuild(t *testing.T) {
	t.Setenv(recordFileEnv, t.TempDir()+"/record.bin")
	client, server := net.Pipe()
	defer func() {
		_ = client.Close()
		_ = server.Close()
	}()
	if got := recordConnection(client); got != client {
		t.Fatal("recordConnection wrapped the connection in a release build")
	}
}
