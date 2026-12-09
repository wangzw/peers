//go:build peers_testenv

package relayclient

import (
	"bufio"
	"context"
	"crypto/x509"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

const (
	// purposeChildEnv marks the child process the purpose test starts, because
	// netdial reads PEERS_TEST_DIAL_PROXY once at package init.
	purposeChildEnv = "PEERS_RELAYCLIENT_PURPOSE_CHILD"
	// purposeAddrEnv names the relay address the child uses.
	purposeAddrEnv = "PEERS_RELAYCLIENT_PURPOSE_ADDR"
	// purposeCAEnv carries the relay test authority's PEM, base64 encoded.
	purposeCAEnv = "PEERS_RELAYCLIENT_PURPOSE_CA"
	// dialProxyEnv names the dial proxy socket, the variable netdial reads.
	dialProxyEnv = "PEERS_TEST_DIAL_PROXY"
)

// TestDialsCarryPurpose checks that every connection the client opens reaches
// the test dial proxy with its purpose. netdial installs the proxy at package
// init from the environment, so the dials run in a child process.
func TestDialsCarryPurpose(t *testing.T) {
	if os.Getenv(purposeChildEnv) == "1" {
		runPurposeChild(t)
		return
	}
	purposes := make(chan string, 8)
	srv := startPurposeServer(t)
	socket := startPurposeProxy(t, purposes)
	address := srv.addr

	cmd := exec.Command(os.Args[0], "-test.run=^TestDialsCarryPurpose$", "-test.v")
	cmd.Env = purposeChildEnvWith(
		purposeChildEnv+"=1",
		dialProxyEnv+"="+socket,
		purposeAddrEnv+"="+address,
		purposeCAEnv+"="+base64.StdEncoding.EncodeToString(srv.caPEM),
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("the child process failed: %v\n%s", err, out)
	}

	want := map[string]bool{"relay-request": false, "relay-stream": false, "relay-data": false}
	deadline := time.After(5 * time.Second)
	seen := 0
	for seen < len(want) {
		select {
		case purpose := <-purposes:
			if _, ok := want[purpose]; !ok {
				t.Fatalf("the child dialed with unexpected purpose %q", purpose)
			}
			if !want[purpose] {
				want[purpose] = true
				seen++
			}
		case <-deadline:
			t.Fatalf("the child dialed with purposes seen %v; missing %v", want, missingPurposes(want))
		}
	}
	if missing := missingPurposes(want); len(missing) != 0 {
		t.Fatalf("the child never dialed with %v", missing)
	}
}

// missingPurposes returns the purposes not yet seen.
func missingPurposes(want map[string]bool) []string {
	var missing []string
	for purpose, ok := range want {
		if !ok {
			missing = append(missing, purpose)
		}
	}
	return missing
}

// runPurposeChild performs one dial of each kind against the relay the parent
// names. It runs only in the child process.
func runPurposeChild(t *testing.T) {
	address := os.Getenv(purposeAddrEnv)
	caPEM, err := base64.StdEncoding.DecodeString(os.Getenv(purposeCAEnv))
	if err != nil {
		t.Fatalf("decoding the test authority: %v", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("the test authority PEM holds no certificate")
	}
	entry := config.RelayEntry{Name: "relay", Address: address}
	clients := newHTTPClients(entry, proxyRoute{}, roots, "purpose-test", 5*time.Second, EntryFromConfigFile)

	req, err := http.NewRequest(http.MethodGet, "https://"+address+relayproto.PathMe, nil)
	if err != nil {
		t.Fatalf("building the request: %v", err)
	}
	if _, err := doRequest(context.Background(), clients.request, entry, nil, req); err != nil {
		t.Fatalf("request dial: %v", err)
	}

	sreq, err := http.NewRequest(http.MethodPost, "https://"+address+relayproto.PathRegistrations, strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("building the stream request: %v", err)
	}
	body, err := openStream(context.Background(), clients.stream, entry, nil, sreq)
	if err != nil {
		t.Fatalf("stream dial: %v", err)
	}
	_, _ = io.Copy(io.Discard, body)
	_ = body.Close()

	conn, err := dialDataConn(context.Background(), entry, proxyRoute{}, "prt_test", "", roots, EntryFromConfigFile, "purpose-test", 5*time.Second, nil)
	if err != nil {
		t.Fatalf("data dial: %v", err)
	}
	_ = conn.Close()
}

// startPurposeServer starts the relay the child's three dials reach.
func startPurposeServer(t *testing.T) *relayTestServer {
	t.Helper()
	return startRelayServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case relayproto.PathMe:
			_, _ = io.WriteString(w, `{}`)
		case relayproto.PathRegistrations:
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "event: registered\ndata: {}\n\n")
		case relayproto.PathConnect:
			conn, err := relayws.Accept(w, r, relayws.ServerOptions{Subprotocol: relayproto.Subprotocol})
			if err != nil {
				http.Error(w, "not an upgrade", http.StatusBadRequest)
				return
			}
			_ = conn.Complete()
			_ = conn.Close()
		default:
			http.NotFound(w, r)
		}
	}))
}

// startPurposeProxy listens on a short unix socket and records the purpose of
// every DIAL line, relaying bytes to the upstream the line names.
func startPurposeProxy(t *testing.T, purposes chan<- string) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "relayclient-purpose-")
	if err != nil {
		t.Fatalf("creating the proxy directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "proxy.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listening on %s: %v", socket, err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go relayPurposeConn(conn, purposes)
		}
	}()
	return socket
}

// relayPurposeConn records one DIAL line's purpose and relays bytes between the
// client and the upstream the line names.
func relayPurposeConn(conn net.Conn, purposes chan<- string) {
	defer func() { _ = conn.Close() }()
	line, err := readProxyLine(conn)
	if err != nil {
		return
	}
	fields := strings.Fields(line)
	if len(fields) < 3 || fields[0] != "DIAL" {
		return
	}
	purpose := ""
	if len(fields) >= 4 {
		purpose = fields[3]
	}
	purposes <- purpose
	upstream, err := net.Dial("tcp", fields[2])
	if err != nil {
		_, _ = fmt.Fprintf(conn, "ERR refused\n")
		return
	}
	defer func() { _ = upstream.Close() }()
	_, _ = fmt.Fprintf(conn, "OK %s %s\n", upstream.LocalAddr(), upstream.RemoteAddr())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(upstream, conn)
		_ = upstream.Close()
	}()
	_, _ = io.Copy(conn, upstream)
	<-done
}

// readProxyLine reads one newline-terminated line without reading past it.
func readProxyLine(conn net.Conn) (string, error) {
	var line strings.Builder
	reader := bufio.NewReader(conn)
	for {
		c, err := reader.ReadByte()
		if err != nil {
			return "", err
		}
		if c == '\n' {
			return line.String(), nil
		}
		line.WriteByte(c)
	}
}

// purposeChildEnvWith returns the environment with the given entries replaced,
// so a value the parent already carries cannot shadow the child's.
func purposeChildEnvWith(overrides ...string) []string {
	blocked := make(map[string]bool, len(overrides))
	for _, kv := range overrides {
		blocked[strings.SplitN(kv, "=", 2)[0]] = true
	}
	env := make([]string, 0, len(os.Environ())+len(overrides))
	for _, kv := range os.Environ() {
		if !blocked[strings.SplitN(kv, "=", 2)[0]] {
			env = append(env, kv)
		}
	}
	return append(env, overrides...)
}
