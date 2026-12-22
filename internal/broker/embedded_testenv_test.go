//go:build peers_testenv

package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// testenvTree is the private filesystem an embedded real-package test runs in:
// the configuration's home directory, $HOME, $TMPDIR and the working directory.
// The four are separate so an accidental write to any of them is visible.
type testenvTree struct {
	base       string
	homeSource string
	home       string
	tmp        string
	work       string
}

// newTestenvTree creates the four directories, points the process at them and
// restores the environment when the test ends. The configuration's home source
// is set through config.SetHomeDirSourceForTest because PEERS_TEST_HOME only
// takes effect at package init.
func newTestenvTree(t *testing.T) testenvTree {
	t.Helper()
	base := t.TempDir()
	tree := testenvTree{
		base:       base,
		homeSource: filepath.Join(base, "home-source"),
		home:       filepath.Join(base, "home"),
		tmp:        filepath.Join(base, "tmp"),
		work:       filepath.Join(base, "work"),
	}
	for _, dir := range []string{tree.homeSource, tree.home, tree.tmp, tree.work} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
	}
	t.Cleanup(config.SetHomeDirSourceForTest(func() (string, error) { return tree.homeSource, nil }))
	t.Setenv("PEERS_TEST_HOME", tree.homeSource)
	t.Setenv("HOME", tree.home)
	t.Setenv("TMPDIR", tree.tmp)
	t.Chdir(tree.work)
	return tree
}

// treeSnapshot records the entries of each of the four directories.
type treeSnapshot map[string][]string

func listNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names
}

func snapshotTree(t *testing.T, tree testenvTree) treeSnapshot {
	t.Helper()
	return treeSnapshot{
		"PEERS_TEST_HOME":   listNames(t, tree.homeSource),
		"HOME":              listNames(t, tree.home),
		"TMPDIR":            listNames(t, tree.tmp),
		"working directory": listNames(t, tree.work),
	}
}

func assertTreeUnchanged(t *testing.T, before treeSnapshot, tree testenvTree) {
	t.Helper()
	after := snapshotTree(t, tree)
	for label, names := range before {
		if !equalStrings(after[label], names) {
			t.Errorf("%s changed during the run: before %v, after %v", label, names, after[label])
		}
	}
}

// startEmbeddedReal starts an embedded Broker with the default assemblers and
// the real config package. When relay is set, the relay client trusts the fake
// relay's certificate, as relayassemble_test.go does.
func startEmbeddedReal(t *testing.T, o EmbeddedOptions, relay *relaytest.Relay, extra ...Assembler) *Embedded {
	t.Helper()
	assemblers := DefaultAssemblers()
	if relay != nil {
		for _, a := range assemblers {
			ra, ok := a.(*relayAssembler)
			if !ok {
				continue
			}
			ra.newClient = func(opts relayclient.Options) (*relayclient.Client, error) {
				opts.RootCAs = relay.RootCAs()
				return relayclient.New(opts)
			}
		}
	}
	assemblers = append(assemblers, extra...)
	e := startEmbedded(context.Background(), o, embeddedSeams{Assemblers: assemblers})
	t.Cleanup(e.Stop)
	return e
}

// componentAssembler injects one extra component without touching the
// dependencies the real assemblers fill.
type componentAssembler struct{ comp Component }

func (componentAssembler) Name() string { return "extra component" }

func (a componentAssembler) Assemble(context.Context, ConfigSource, *Deps, *Assembly) ([]Component, error) {
	return []Component{a.comp}, nil
}

// eventOrderWriter records each run-log line's event name in an order log as it
// is written, then passes the line to w. It orders a logged event against the
// component calls a test records in the same log.
type eventOrderWriter struct {
	w     io.Writer
	order *orderLog
}

func (o eventOrderWriter) Write(p []byte) (int, error) {
	var rec struct {
		Event string `json:"event"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(p), &rec); err == nil && rec.Event != "" {
		o.order.add(rec.Event)
	}
	return o.w.Write(p)
}

// relayProbeComponent records, when its Stop runs, whether the relay client still
// holds registrations. It is started after the relay component and stopped after
// the relay component closed the client, so an empty list shows the registration
// ended before shutdown finished.
type relayProbeComponent struct {
	order  *orderLog
	relays RelayStates
}

func (c *relayProbeComponent) Name() string                         { return "relay probe" }
func (c *relayProbeComponent) Start(context.Context, *Broker) error { return nil }

func (c *relayProbeComponent) Stop() {
	if c.relays != nil && len(c.relays.States()) == 0 {
		c.order.add("relay registrations ended")
		return
	}
	c.order.add("relay registrations live")
}

// relayProbeAssembler returns a component that observes the relay client's
// registrations when it stops; it runs after the relay assembler set Deps.Relays.
type relayProbeAssembler struct{ order *orderLog }

func (relayProbeAssembler) Name() string { return "relay probe" }

func (a relayProbeAssembler) Assemble(_ context.Context, _ ConfigSource, deps *Deps, _ *Assembly) ([]Component, error) {
	return []Component{&relayProbeComponent{order: a.order, relays: deps.Relays}}, nil
}

// dialLocalClient waits for the startup to succeed and returns a local client
// over DialLocal.
func dialLocalClient(t *testing.T, e *Embedded) localpb.LocalClient {
	t.Helper()
	conn := waitEmbeddedDial(t, e)
	_ = conn.Close()
	cc, err := grpc.NewClient("passthrough:///embedded",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return e.DialLocal(ctx)
		}))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return localpb.NewLocalClient(cc)
}

// dialLocalError waits for a startup failure and returns it.
func dialLocalError(t *testing.T, e *Embedded) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), embeddedWait)
	defer cancel()
	conn, err := e.DialLocal(ctx)
	if err == nil {
		_ = conn.Close()
		t.Fatal("DialLocal succeeded, want a startup failure")
	}
	return err
}

// runLogRecord is one line of the embedded Broker's JSON run log. An audit
// record has event "audit" and the audit kind under audit_event.
type runLogRecord struct {
	Event      string `json:"event"`
	AuditEvent string `json:"audit_event"`
	Key        string `json:"key"`
	Count      uint64 `json:"count"`
}

func runLogRecords(buf *syncBuffer) []runLogRecord {
	var out []runLogRecord
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec runLogRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		out = append(out, rec)
	}
	return out
}

// findAuditRecord returns the first audit run-log event of kind; a non-empty key
// must match too.
func findAuditRecord(buf *syncBuffer, kind, key string) (runLogRecord, bool) {
	for _, rec := range runLogRecords(buf) {
		if rec.Event != "audit" || rec.AuditEvent != kind {
			continue
		}
		if key != "" && rec.Key != key {
			continue
		}
		return rec, true
	}
	return runLogRecord{}, false
}

// auditFileRecord is one record of P/state/audit.log.
type auditFileRecord struct {
	Event string `json:"event"`
	Key   string `json:"key"`
	Count uint64 `json:"count"`
}

func readAuditFile(t *testing.T, path string) []auditFileRecord {
	t.Helper()
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	var out []auditFileRecord
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var rec auditFileRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("parsing %s line %q: %v", path, line, err)
		}
		out = append(out, rec)
	}
	return out
}

// findAuditFile returns the first record of kind.
func findAuditFile(recs []auditFileRecord, kind string) (auditFileRecord, bool) {
	for _, rec := range recs {
		if rec.Event == kind {
			return rec, true
		}
	}
	return auditFileRecord{}, false
}

// waitRegistrationID waits for the relay to receive a registration and returns
// its rendezvous id.
func waitRegistrationID(t *testing.T, relay *relaytest.Relay) string {
	t.Helper()
	var id string
	eventually(t, "the relay registration request", func() bool {
		for _, req := range relay.Requests() {
			if req.Method != "POST" || req.Path != "/v2/registrations" {
				continue
			}
			var body struct {
				RendezvousID string `json:"rendezvous_id"`
			}
			if json.Unmarshal(req.Body, &body) == nil && body.RendezvousID != "" {
				id = body.RendezvousID
				return true
			}
		}
		return false
	})
	relay.WaitRegistered(t, id)
	return id
}

// assertPersistFiles0600 checks that every file in the persistence directory is
// mode 0600 and that the directory itself is 0700.
func assertPersistFiles0600(t *testing.T, dir string) {
	t.Helper()
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat %s: %v", dir, err)
	}
	if got := info.Mode().Perm(); got != 0o700 {
		t.Errorf("persistence directory %s mode = %#o, want 0700", dir, got)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	for _, entry := range entries {
		path := filepath.Join(dir, entry.Name())
		fi, err := entry.Info()
		if err != nil {
			t.Fatalf("stat %s: %v", path, err)
		}
		if entry.IsDir() {
			if entry.Name() != "state" {
				t.Errorf("unexpected directory %s in the persistence directory", entry.Name())
				continue
			}
			if got := fi.Mode().Perm(); got != 0o700 {
				t.Errorf("%s mode = %#o, want 0700", path, got)
			}
			stateEntries, err := os.ReadDir(path)
			if err != nil {
				t.Fatalf("reading %s: %v", path, err)
			}
			for _, stateEntry := range stateEntries {
				statePath := filepath.Join(path, stateEntry.Name())
				if stateEntry.IsDir() {
					t.Errorf("unexpected directory %s in the state directory", statePath)
					continue
				}
				stateInfo, err := stateEntry.Info()
				if err != nil {
					t.Fatalf("stat %s: %v", statePath, err)
				}
				if got := stateInfo.Mode().Perm(); got != 0o600 {
					t.Errorf("%s mode = %#o, want 0600", statePath, got)
				}
			}
			continue
		}
		if got := fi.Mode().Perm(); got != 0o600 {
			t.Errorf("%s mode = %#o, want 0600", path, got)
		}
	}
}

// TestEmbeddedRealPackagesInMemory runs an embedded Broker without a
// persistence directory through the real configuration, pairing, directory and
// relay assemblies: Hello, a relay registration and a pairing key, the fixed
// keys, an audit record written while log.level is error, a merged record
// written by Stop, Stop's order against the relay registration, and the four
// directories left untouched.
func TestEmbeddedRealPackagesInMemory(t *testing.T) {
	tree := newTestenvTree(t)
	before := snapshotTree(t, tree)

	relay := relaytest.New(t, relaytest.Options{})
	logs := &syncBuffer{}
	// A component that blocks Stop in its beforeLinkClose lets the test read
	// the flushed window while config.Close, which also writes open windows,
	// has not run. The guard releases the block on every exit path, so the
	// test's cleanup Stop cannot wait on it forever.
	order := &orderLog{}
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	blocking := componentAssembler{comp: &blockingCloseComponent{order: order, release: release}}
	homeKey := "prk_" + strings.Repeat("0", 52)
	e := startEmbeddedReal(t, EmbeddedOptions{
		Version:   "dev",
		LogOutput: eventOrderWriter{w: logs, order: order},
		Relays: []config.RelayEntry{{
			Name:      "home",
			Address:   relay.Addr(),
			APIKeyEnv: config.RelayKeyVariable("home"),
			Register:  true,
		}},
		LookupEnv: func(name string) (string, bool) {
			if name == config.RelayKeyVariable("home") {
				return homeKey, true
			}
			return "", false
		},
	}, relay, blocking, relayProbeAssembler{order: order})

	client := dialLocalClient(t, e)
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()

	hello, err := client.Hello(ctx, &localpb.HelloRequest{ProtocolVersion: localpb.ProtocolVersion})
	if err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if hello.GetLevel() != localpb.ServiceLevel_SERVICE_LEVEL_EMBEDDED {
		t.Fatalf("Hello level = %v, want SERVICE_LEVEL_EMBEDDED", hello.GetLevel())
	}

	id := waitRegistrationID(t, relay)
	// The relay reports the registration before the client has processed the
	// event that moves it to the registered state, so CreatePairingKey may
	// refuse for a moment.
	var keyResp *localpb.CreatePairingKeyResponse
	keyDeadline := time.Now().Add(embeddedWait)
	for {
		resp, err := client.CreatePairingKey(ctx, &localpb.CreatePairingKeyRequest{})
		if err == nil {
			keyResp = resp
			break
		}
		if time.Now().After(keyDeadline) {
			t.Fatalf("CreatePairingKey did not see the relay registration: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if keyResp.GetKey() == "" {
		t.Fatal("CreatePairingKey returned no key")
	}
	wantAddr := "relay://" + relay.Addr() + "/" + id
	found := false
	for _, shown := range keyResp.GetShownAddresses() {
		if strings.Contains(shown, wantAddr) {
			found = true
		}
	}
	if !found {
		t.Fatalf("CreatePairingKey shown addresses %v do not contain %q", keyResp.GetShownAddresses(), wantAddr)
	}

	// A fixed key is refused with the embedded text.
	_, err = client.SetConfig(ctx, &localpb.SetConfigRequest{Key: "broker.listen", Value: ""})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("SetConfig broker.listen code = %v, want InvalidArgument (%v)", status.Code(err), err)
	}
	const fixedText = "an embedded Broker listens on no address and has no local socket; broker.listen cannot be set"
	if msg := status.Convert(err).Message(); msg != fixedText {
		t.Fatalf("SetConfig broker.listen message = %q, want %q", msg, fixedText)
	}

	// An audit record is written while log.level is error: it bypasses the
	// level check, so the level never filters it.
	if _, err := client.SetConfig(ctx, &localpb.SetConfigRequest{Key: "log.level", Value: "error"}); err != nil {
		t.Fatalf("SetConfig log.level=error: %v", err)
	}
	if _, err := client.SetConfig(ctx, &localpb.SetConfigRequest{Key: "broker.alias", Value: "audited-alias"}); err != nil {
		t.Fatalf("SetConfig broker.alias: %v", err)
	}
	if _, ok := findAuditRecord(logs, string(config.EventConfigSet), "broker.alias"); !ok {
		t.Fatalf("no config_set audit record for broker.alias while log.level=error:\n%s", logs.String())
	}

	// Restore the level so the stop event is logged.
	if _, err := client.SetConfig(ctx, &localpb.SetConfigRequest{Key: "log.level", Value: "info"}); err != nil {
		t.Fatalf("SetConfig log.level=info: %v", err)
	}

	// Two connection_rejected events of one source merge into a window that
	// Stop writes; nothing is written before Stop.
	config.Audit(config.Event{Event: config.EventConnectionRejected, MergeKey: "203.0.113.9"})
	config.Audit(config.Event{Event: config.EventConnectionRejected, MergeKey: "203.0.113.9"})
	if _, ok := findAuditRecord(logs, string(config.EventConnectionRejected), ""); ok {
		t.Fatalf("a merged connection_rejected audit record was written before Stop:\n%s", logs.String())
	}

	done := make(chan struct{})
	go func() { e.Stop(); close(done) }()

	// Stop's first step writes the open window; it then blocks in the test
	// component's beforeLinkClose, before config.Close, the relay client and
	// any link close. The record being present here proves the first step
	// wrote it, because config.Close, which writes open windows too, has not
	// run yet.
	eventually(t, "Stop to reach the blocking close", func() bool {
		return countString(order.list(), "blocking.beforeLinkClose") > 0
	})
	if _, ok := findAuditRecord(logs, string(config.EventConnectionRejected), ""); !ok {
		t.Fatalf("the merged connection_rejected audit record is absent while Stop is blocked before config.Close:\n%s", logs.String())
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case <-done:
	case <-time.After(eventTimeout):
		t.Fatal("Stop did not return")
	}
	eventually(t, "the relay registration to end", func() bool { return !relay.Registered(id) })

	// embedded_broker_stopped follows the shutdown: the relay client's
	// registrations are gone and a component has stopped before it is logged.
	got := order.list()
	stoppedAt := slices.Index(got, EvEmbeddedBrokerStopped)
	if stoppedAt < 0 {
		t.Fatalf("order = %v, want the %s event", got, EvEmbeddedBrokerStopped)
	}
	for _, before := range []string{"relay registrations ended", "blocking.Stop"} {
		at := slices.Index(got, before)
		if at < 0 || at > stoppedAt {
			t.Fatalf("order = %v, want %q before %q", got, before, EvEmbeddedBrokerStopped)
		}
	}

	records := runLogRecords(logs)
	if len(records) == 0 || records[len(records)-1].Event != EvEmbeddedBrokerStopped {
		t.Fatalf("the run log's last event is not embedded_broker_stopped: %+v", records)
	}
	if n := countEvent(embeddedLogEvents(logs), EvEmbeddedBrokerStopped); n != 1 {
		t.Errorf("embedded_broker_stopped events = %d, want 1", n)
	}
	merged, ok := findAuditRecord(logs, string(config.EventConnectionRejected), "")
	if !ok || merged.Count != 2 {
		t.Fatalf("the merged connection_rejected audit record count = %d, want 2", merged.Count)
	}
	if relay.Registered(id) {
		t.Fatal("the relay still reports the registration after Stop")
	}

	assertTreeUnchanged(t, before, tree)
}

// TestEmbeddedRealPackagesWithoutRelay checks that a pairing key is refused with
// the embedded description when the Broker holds no relay registration.
func TestEmbeddedRealPackagesWithoutRelay(t *testing.T) {
	newTestenvTree(t)
	logs := &syncBuffer{}
	e := startEmbeddedReal(t, EmbeddedOptions{Version: "dev", LogOutput: logs}, nil)
	client := dialLocalClient(t, e)
	ctx, cancel := context.WithTimeout(context.Background(), embeddedWait)
	defer cancel()

	_, err := client.CreatePairingKey(ctx, &localpb.CreatePairingKeyRequest{})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreatePairingKey code = %v, want InvalidArgument (%v)", status.Code(err), err)
	}
	const want = "this embedded Broker holds no relay registration, so the other Broker cannot reach it"
	if msg := status.Convert(err).Message(); msg != want {
		t.Fatalf("CreatePairingKey message = %q, want %q", msg, want)
	}
}

// TestEmbeddedRealPackagesPersistDir runs an embedded Broker with a persistence
// directory: 0700 directory and 0600 files, a config_set written as it is made,
// a merged connection_rejected record written by Stop, and a restart that keeps
// the identity and adopts the changed alias.
func TestEmbeddedRealPackagesPersistDir(t *testing.T) {
	tree := newTestenvTree(t)
	persist := filepath.Join(tree.base, "persist")
	e := startEmbeddedReal(t, EmbeddedOptions{Version: "dev", PersistDir: persist, LogOutput: &syncBuffer{}}, nil)
	client := dialLocalClient(t, e)
	ctx, cancel := context.WithTimeout(context.Background(), embeddedWait)
	defer cancel()

	assertPersistFiles0600(t, persist)
	auditPath := filepath.Join(persist, "state", "audit.log")

	first, err := client.Status(ctx, &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if len(first.GetFingerprint()) == 0 {
		t.Fatal("Status returned no fingerprint")
	}
	fp := append([]byte(nil), first.GetFingerprint()...)

	changedAlias := "changed-alias"
	if _, err := client.SetConfig(ctx, &localpb.SetConfigRequest{Key: "broker.alias", Value: changedAlias}); err != nil {
		t.Fatalf("SetConfig broker.alias: %v", err)
	}
	if _, ok := findAuditFile(readAuditFile(t, auditPath), string(config.EventConfigSet)); !ok {
		t.Fatalf("the config_set of SetConfig is not yet a line of %s", auditPath)
	}
	if _, err := os.Stat(filepath.Join(persist, "config.yaml")); err != nil {
		t.Fatalf("config.yaml is absent after SetConfig: %v", err)
	}
	assertPersistFiles0600(t, persist)

	config.Audit(config.Event{Event: config.EventConnectionRejected, MergeKey: "203.0.113.9"})
	config.Audit(config.Event{Event: config.EventConnectionRejected, MergeKey: "203.0.113.9"})
	if _, ok := findAuditFile(readAuditFile(t, auditPath), string(config.EventConnectionRejected)); ok {
		t.Fatalf("a merged connection_rejected record is a line of %s before Stop", auditPath)
	}

	e.Stop()
	assertPersistFiles0600(t, persist)

	merged, ok := findAuditFile(readAuditFile(t, auditPath), string(config.EventConnectionRejected))
	if !ok || merged.Count != 2 {
		t.Fatalf("the merged connection_rejected record count = %d, want 2", merged.Count)
	}

	// The lock is free and a second start keeps the identity and adopts the
	// alias written to the persistence directory.
	second := startEmbeddedReal(t, EmbeddedOptions{Version: "dev", PersistDir: persist, LogOutput: &syncBuffer{}}, nil)
	sclient := dialLocalClient(t, second)
	after, err := sclient.Status(ctx, &localpb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status on the second start: %v", err)
	}
	if !bytes.Equal(after.GetFingerprint(), fp) {
		t.Fatalf("fingerprint changed across a restart: before %x, after %x", fp, after.GetFingerprint())
	}
	if after.GetAlias() != changedAlias {
		t.Fatalf("alias after restart = %q, want the changed alias %q", after.GetAlias(), changedAlias)
	}
	second.Stop()
}

// TestEmbeddedRealPackagesPersistDirLock checks that a persistence directory
// whose lock another open file description holds is refused, naming this pid.
func TestEmbeddedRealPackagesPersistDirLock(t *testing.T) {
	tree := newTestenvTree(t)
	persist := filepath.Join(tree.base, "persist")
	if err := os.Mkdir(persist, 0o700); err != nil {
		t.Fatalf("creating %s: %v", persist, err)
	}
	stateDir := filepath.Join(persist, "state")
	if err := os.Mkdir(stateDir, 0o700); err != nil {
		t.Fatalf("creating %s: %v", stateDir, err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "lock"), []byte("mcp "+strconv.Itoa(os.Getpid())+"\n"), 0o600); err != nil {
		t.Fatalf("writing the holder record: %v", err)
	}
	held, err := os.Open(persist)
	if err != nil {
		t.Fatalf("opening %s: %v", persist, err)
	}
	if err := unix.Flock(int(held.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = held.Close()
		t.Fatalf("taking the lock: %v", err)
	}

	e := startEmbeddedReal(t, EmbeddedOptions{Version: "dev", PersistDir: persist, LogOutput: &syncBuffer{}}, nil)
	startErr := dialLocalError(t, e)
	if !errors.Is(startErr, ErrPersistDirInUse) {
		t.Fatalf("startup error = %v, want ErrPersistDirInUse", startErr)
	}
	wantPid := "the embedded Broker of MCP server process " + strconv.Itoa(os.Getpid())
	if !strings.Contains(startErr.Error(), wantPid) {
		t.Fatalf("startup error = %q, want it to name %q", startErr.Error(), wantPid)
	}

	// Releasing the other open file description frees the lock.
	if err := held.Close(); err != nil {
		t.Fatalf("releasing the lock: %v", err)
	}
	second := startEmbeddedReal(t, EmbeddedOptions{Version: "dev", PersistDir: persist, LogOutput: &syncBuffer{}}, nil)
	conn := waitEmbeddedDial(t, second)
	_ = conn.Close()
	second.Stop()
}

// TestEmbeddedRealPackagesUserDataDir checks that a persistence directory that
// resolves to the user Broker's data directory under the test home is refused.
func TestEmbeddedRealPackagesUserDataDir(t *testing.T) {
	tree := newTestenvTree(t)
	userData := filepath.Join(tree.homeSource, ".peers")
	if err := os.Mkdir(userData, 0o700); err != nil {
		t.Fatalf("creating %s: %v", userData, err)
	}

	e := startEmbeddedReal(t, EmbeddedOptions{Version: "dev", PersistDir: userData, LogOutput: &syncBuffer{}}, nil)
	startErr := dialLocalError(t, e)
	if !errors.Is(startErr, ErrPersistDirUnusable) {
		t.Fatalf("startup error = %v, want ErrPersistDirUnusable", startErr)
	}
	if !strings.Contains(startErr.Error(), "user Broker's data directory") {
		t.Fatalf("startup error = %q, want it to name the user Broker's data directory", startErr.Error())
	}
}

// TestEmbeddedRealPackagesSecondStart checks that a second StartEmbedded in a
// process whose configuration is loaded fails with config.ErrAlreadyLoaded.
func TestEmbeddedRealPackagesSecondStart(t *testing.T) {
	newTestenvTree(t)
	first := startEmbeddedReal(t, EmbeddedOptions{Version: "dev", LogOutput: &syncBuffer{}}, nil)
	conn := waitEmbeddedDial(t, first)
	_ = conn.Close()

	second := startEmbeddedReal(t, EmbeddedOptions{Version: "dev", LogOutput: &syncBuffer{}}, nil)
	if err := dialLocalError(t, second); !errors.Is(err, config.ErrAlreadyLoaded) {
		t.Fatalf("second startup error = %v, want config.ErrAlreadyLoaded", err)
	}
	first.Stop()
}
