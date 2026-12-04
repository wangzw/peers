package harness

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sync"
	"testing"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// fakeCtlRequest is one request a stand-in node agent received.
type fakeCtlRequest struct {
	Path string
	Body []byte
}

// newFakeCtlServer listens for a control client on a Unix socket and returns the
// requests it received. Only the trust-directory and file-write routes are
// answered; any other route is recorded and refused, so a test sees a call it
// did not expect.
func newFakeCtlServer(t *testing.T) (string, func() []fakeCtlRequest) {
	t.Helper()
	socket := filepath.Join(newSocketTempDir(t, "ctl.sock"), "ctl.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("harness: listening for a fake control endpoint: %v", err)
	}
	var (
		mu   sync.Mutex
		seen []fakeCtlRequest
	)
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		seen = append(seen, fakeCtlRequest{Path: r.URL.Path, Body: body})
		mu.Unlock()
		switch r.URL.Path {
		case "/v1/file/write", "/v1/trustdir/ensure":
		default:
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})
	return socket, func() []fakeCtlRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]fakeCtlRequest(nil), seen...)
	}
}

// TestTrustCAWritesToTrustDir checks that TrustCA asks the agent to prepare the
// trust directory and to write the PEM once into a file named from its digest
// inside it, with mode 0644, that the same PEM writes the same path again, and
// that no command runs.
func TestTrustCAWritesToTrustDir(t *testing.T) {
	socket, requests := newFakeCtlServer(t)

	dockerDir := t.TempDir()
	dockerCalls := filepath.Join(dockerDir, "calls")
	script := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$FAKE_DOCKER_RECORD\"\nexit 1\n"
	if err := os.WriteFile(filepath.Join(dockerDir, "docker"), []byte(script), 0o755); err != nil {
		t.Fatalf("harness: writing the stand-in docker: %v", err)
	}
	t.Setenv("PATH", dockerDir)
	t.Setenv("FAKE_DOCKER_RECORD", dockerCalls)

	client := ctl.Dial(socket)
	t.Cleanup(client.Close)
	c := &Cluster{t: t, project: "ape2e-trustca", clients: map[string]*ctl.Client{"hostA": client}}

	ca, err := node.NewTestCA()
	if err != nil {
		t.Fatalf("harness: creating a test authority: %v", err)
	}
	caPEM := ca.CertPEM()
	sum := sha256.Sum256(caPEM)
	want := ctl.FileWriteRequest{
		Path: path.Join(node.TrustDir, "peers-test-ca-"+hex.EncodeToString(sum[:])+".crt"),
		Data: caPEM,
		Mode: 0o644,
	}

	c.TrustCA(t, "hostA", caPEM)
	assertTrustCARequests(t, requests(), 1, want)

	c.TrustCA(t, "hostA", caPEM)
	assertTrustCARequests(t, requests(), 2, want)

	if data, err := os.ReadFile(dockerCalls); err == nil && len(data) > 0 {
		t.Fatalf("TrustCA ran docker: %s", data)
	}
}

// assertTrustCARequests checks that each of calls TrustCA calls sent one
// trust-directory request and one write, in that order.
func assertTrustCARequests(t *testing.T, got []fakeCtlRequest, calls int, want ctl.FileWriteRequest) {
	t.Helper()
	if len(got) != 2*calls {
		t.Fatalf("%d TrustCA calls sent %d requests, want %d: %+v", calls, len(got), 2*calls, got)
	}
	for i := 0; i < calls; i++ {
		if path := got[2*i].Path; path != "/v1/trustdir/ensure" {
			t.Errorf("call %d prepared %q, want /v1/trustdir/ensure", i, path)
		}
		assertTrustCAWrite(t, got[2*i+1], want)
	}
}

func assertTrustCAWrite(t *testing.T, got fakeCtlRequest, want ctl.FileWriteRequest) {
	t.Helper()
	if got.Path != "/v1/file/write" {
		t.Fatalf("TrustCA sent a request to %q, want /v1/file/write", got.Path)
	}
	var req ctl.FileWriteRequest
	if err := json.Unmarshal(got.Body, &req); err != nil {
		t.Fatalf("decoding the write request: %v", err)
	}
	if req.Path != want.Path {
		t.Errorf("write path = %q, want %q", req.Path, want.Path)
	}
	if !bytes.Equal(req.Data, want.Data) {
		t.Errorf("write data = %q, want the certificate PEM", req.Data)
	}
	if req.Mode != want.Mode {
		t.Errorf("write mode = %o, want %o", req.Mode, want.Mode)
	}
}
