package termcmd

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestNewInProcessDialerBuildsLazyClient checks that NewInProcessDialer returns
// a dialer without calling dial until the returned Dialer makes a call.
func TestNewInProcessDialerBuildsLazyClient(t *testing.T) {
	called := make(chan struct{}, 1)
	open := NewInProcessDialer(func(context.Context) (net.Conn, error) {
		called <- struct{}{}
		return nil, errors.New("no socket")
	})
	cc, client, err := open()
	if err != nil {
		t.Fatalf("NewInProcessDialer dial: %v", err)
	}
	if cc == nil || client == nil {
		t.Fatalf("NewInProcessDialer returned cc=%v client=%v", cc, client)
	}
	if err := cc.Close(); err != nil {
		t.Fatalf("closing the client: %v", err)
	}
	select {
	case <-called:
		t.Fatal("NewInProcessDialer dialed before a call")
	default:
	}
}

func fixedSelector(path string) Selector {
	return func(context.Context) (string, Dialer, error) {
		return path, func() (*grpc.ClientConn, localpb.LocalClient, error) {
			cc, err := grpc.NewClient("unix://"+path, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return nil, nil, err
			}
			return cc, localpb.NewLocalClient(cc), nil
		}, nil
	}
}

func helloWithLevel(level localpb.ServiceLevel) func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
	return func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
		return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion, Level: level}, nil
	}
}

// withLevel adds a Hello handler answering level, except for an unspecified
// level, which is left to the fake Broker's default answer.
func withLevel(level localpb.ServiceLevel, h peerstest.Handlers) peerstest.Handlers {
	if level != localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED {
		h.Hello = helloWithLevel(level)
	}
	return h
}

func boolValue(v bool) *localpb.ConfigValue {
	return &localpb.ConfigValue{Value: &localpb.ConfigValue_BoolValue{BoolValue: v}}
}

// TestDialHelloKeepsTheUnaryTimeout checks that dial answers Hello under the
// unary timeout rather than a Connector's shorter bound, so the Broker sees more
// than 3 seconds left.
func TestDialHelloKeepsTheUnaryTimeout(t *testing.T) {
	path := peerstest.SocketPath(t)
	remaining := make(chan time.Duration, 1)
	peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(ctx context.Context, _ *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			deadline, ok := ctx.Deadline()
			if !ok {
				remaining <- -1
			} else {
				remaining <- time.Until(deadline)
			}
			return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion}, nil
		},
	})

	_, _, closeConn, err := dial(t.Context(), fixedSelector(path))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer closeConn()

	if got := <-remaining; got <= 3*time.Second {
		t.Errorf("Hello reached the Broker with %s left, want more than 3s", got)
	}
}

func methodCalls(srv *peerstest.Server, method string) int {
	n := 0
	for _, c := range srv.Calls() {
		if c.Method == method {
			n++
		}
	}
	return n
}

func within(t *testing.T, d time.Duration, fn func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
		t.Fatalf("the call did not return within %s", d)
		return nil
	}
}

// TestRunStatusUsesSelectedSocket checks that RunStatus connects through the
// selected socket, performs the version handshake and writes the status.
func TestRunStatusUsesSelectedSocket(t *testing.T) {
	path := peerstest.SocketPath(t)
	resp := &localpb.StatusResponse{
		Agents: []*localpb.AgentStatusEntry{{
			Address: "alice@host-a",
			Account: "wangzw",
			Status:  localpb.AgentStatus_AGENT_STATUS_IDLE,
			Topics:  []string{"team-a"},
		}},
	}
	srv := peerstest.Start(t, path, peerstest.Handlers{
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return resp, nil
		},
	})

	var got bytes.Buffer
	if err := RunStatus(t.Context(), fixedSelector(path), &got, false); err != nil {
		t.Fatalf("RunStatus: %v", err)
	}

	var want bytes.Buffer
	if err := WriteStatus(&want, localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED, resp); err != nil {
		t.Fatalf("WriteStatus: %v", err)
	}
	if got.String() != want.String() {
		t.Errorf("RunStatus output = %q, want %q", got.String(), want.String())
	}
	if n := methodCalls(srv, "Hello"); n != 1 {
		t.Errorf("Hello calls = %d, want 1", n)
	}
	if n := methodCalls(srv, "Status"); n != 1 {
		t.Errorf("Status calls = %d, want 1", n)
	}
}

// TestRunStatusDiagnosticsOnly checks that a diagnostics-only Broker's status
// lines are written and ErrDiagnosticsOnly is returned.
func TestRunStatusDiagnosticsOnly(t *testing.T) {
	path := peerstest.SocketPath(t)
	const reason = "config parse failed"
	const fix = "fix the config"
	srv := peerstest.Start(t, path, peerstest.Handlers{
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return &localpb.StatusResponse{
				CurrentVersion: "0.2.0",
				Degraded: &localpb.DegradedState{
					Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
					Reason: reason,
					Fix:    fix,
				},
			}, nil
		},
	})

	var got bytes.Buffer
	err := RunStatus(t.Context(), fixedSelector(path), &got, false)
	if !errors.Is(err, ErrDiagnosticsOnly) {
		t.Fatalf("RunStatus error = %v, want ErrDiagnosticsOnly", err)
	}
	want := "Broker service\n" +
		"  version:      peers 0.2.0\n" +
		"  alias:        -\n" +
		"  fingerprint:  -\n" +
		"  addresses:    -\n" +
		"Broker: degraded (diagnostics only): " + reason + "\nFix: " + fix + "\n"
	if got.String() != want {
		t.Errorf("RunStatus output = %q, want %q", got.String(), want)
	}
	if n := methodCalls(srv, "Status"); n != 1 {
		t.Errorf("Status calls = %d, want 1", n)
	}
}

// TestRunStatusSelectorError checks that a selector failure is returned as
// cannot reach the Broker and nothing is written.
func TestRunStatusSelectorError(t *testing.T) {
	const noBroker = "no Broker is available for this account; if a system Broker is installed on this host, ask the administrator to start it. Otherwise start a user Broker with `peers-broker install`, or run `peers-broker run` in a terminal outside the Claude Code session (a Broker started inside the session exits with code 6)"
	want := "cannot reach the Broker: " + noBroker
	var got bytes.Buffer
	err := RunStatus(t.Context(), func(context.Context) (string, Dialer, error) {
		return "", nil, errors.New(noBroker)
	}, &got, false)
	if err == nil || err.Error() != want {
		t.Fatalf("RunStatus error = %v, want %q", err, want)
	}
	if got.Len() != 0 {
		t.Errorf("RunStatus wrote %q, want nothing", got.String())
	}
}

// TestRunPeerListNoPermissionText checks that a socket this account may not
// connect to reads as one denial, naming the path and the permission and saying
// "cannot reach" once, and that nothing is written.
func TestRunPeerListNoPermissionText(t *testing.T) {
	const socket = "/run/peers/broker.sock"
	var got bytes.Buffer
	err := RunPeerList(t.Context(), func(context.Context) (string, Dialer, error) {
		return "", nil, &localclient.NoPermissionError{Path: socket, Kind: localclient.KindSystem}
	}, &got, false)
	if err == nil {
		t.Fatal("RunPeerList returned nil, want an error")
	}
	want := "cannot reach the system Broker at " + socket + ": permission denied"
	if err.Error() != want {
		t.Errorf("RunPeerList error = %q, want %q", err, want)
	}
	if n := strings.Count(err.Error(), "cannot reach"); n != 1 {
		t.Errorf("RunPeerList error %q contains %q %d times, want once", err, "cannot reach", n)
	}
	if got.Len() != 0 {
		t.Errorf("RunPeerList wrote %q, want nothing", got.String())
	}
}

// TestRunStatusUnreachable checks that an unreachable socket is reported with
// its path and nothing is written.
func TestRunStatusUnreachable(t *testing.T) {
	path := socktest.Path(t, "missing.sock")
	var got bytes.Buffer
	err := within(t, eventTimeout, func() error {
		return RunStatus(t.Context(), fixedSelector(path), &got, false)
	})
	if err == nil {
		t.Fatal("RunStatus returned nil, want an error")
	}
	if prefix := "cannot reach the Broker at " + path; !strings.HasPrefix(err.Error(), prefix) {
		t.Errorf("RunStatus error = %q, want it to start with %q", err, prefix)
	}
	if got.Len() != 0 {
		t.Errorf("RunStatus wrote %q, want nothing", got.String())
	}
}

// TestRunStatusHelloUnavailableNeutralizesMessage checks that text from a failed
// Hello handshake is escaped before it reaches the terminal.
func TestRunStatusHelloUnavailableNeutralizesMessage(t *testing.T) {
	path := peerstest.SocketPath(t)
	const raw = "starting up\x1b[31m"
	peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return nil, status.Error(codes.Unavailable, raw)
		},
	})

	var got bytes.Buffer
	err := RunStatus(t.Context(), fixedSelector(path), &got, false)
	if err == nil {
		t.Fatal("RunStatus returned nil, want an error")
	}
	if strings.ContainsRune(err.Error(), '\x1b') {
		t.Errorf("RunStatus error carries a raw ESC: %q", err.Error())
	}
	if want := "starting up" + `\x1b` + "[31m"; !strings.Contains(err.Error(), want) {
		t.Errorf("RunStatus error = %q, want it to contain %q", err.Error(), want)
	}
	if got.Len() != 0 {
		t.Errorf("RunStatus wrote %q, want nothing", got.String())
	}
}

// TestRunStatusVersionMismatch checks that a Broker speaking another protocol
// version yields a VersionMismatchError and no Status call.
func TestRunStatusVersionMismatch(t *testing.T) {
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return &localpb.HelloResponse{ProtocolVersion: 2}, nil
		},
	})

	var got bytes.Buffer
	err := RunStatus(t.Context(), fixedSelector(path), &got, false)
	var vm *VersionMismatchError
	if !errors.As(err, &vm) {
		t.Fatalf("RunStatus error = %v, want *VersionMismatchError", err)
	}
	if vm.Broker != 2 || vm.Client != localpb.ProtocolVersion {
		t.Errorf("VersionMismatchError = %+v, want Broker 2 and Client %d", vm, localpb.ProtocolVersion)
	}
	if n := methodCalls(srv, "Status"); n != 0 {
		t.Errorf("Status calls = %d, want 0", n)
	}
}

// TestRunStatusHelloVersionMismatchError checks that a version_mismatch error
// from Hello names the mismatch and advises restarting with this binary.
func TestRunStatusHelloVersionMismatchError(t *testing.T) {
	path := peerstest.SocketPath(t)
	srv := peerstest.Start(t, path, peerstest.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
				Message: "local protocol version 1 is not supported by this Broker (version 2); restart the Broker",
			})
		},
	})

	var got bytes.Buffer
	err := RunStatus(t.Context(), fixedSelector(path), &got, false)
	if err == nil {
		t.Fatal("RunStatus returned nil, want an error")
	}
	want := "version_mismatch: local protocol version 1 is not supported by this Broker (version 2); restart the Broker with this binary"
	if err.Error() != want {
		t.Errorf("RunStatus error = %q, want %q", err, want)
	}
	if n := methodCalls(srv, "Status"); n != 0 {
		t.Errorf("Status calls = %d, want 0", n)
	}
}

// TestRunStatusPermissionDenied checks that a permission failure is described
// with its error code.
func TestRunStatusPermissionDenied(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return nil, peerstest.ErrorStatus(codes.PermissionDenied, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
				Message: "read permission on the audit log is required",
			})
		},
	})

	var got bytes.Buffer
	err := RunStatus(t.Context(), fixedSelector(path), &got, false)
	if err == nil {
		t.Fatal("RunStatus returned nil, want an error")
	}
	if !strings.HasPrefix(err.Error(), "permission_denied: ") {
		t.Errorf("RunStatus error = %q, want it to start with %q", err, "permission_denied: ")
	}
}

func sampleAuditEvents() []*localpb.AuditEvent {
	const base = "2026-11-18T10:00:00Z"
	start, err := time.Parse(time.RFC3339, base)
	if err != nil {
		panic(err)
	}
	events := make([]*localpb.AuditEvent, 5)
	for i := range events {
		events[i] = &localpb.AuditEvent{
			Time:  timestamppb.New(start.Add(time.Duration(i) * time.Minute)),
			Event: localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_SET,
			Actor: fmt.Sprintf("actor%d", i),
		}
	}
	return events
}

type auditRecorder struct {
	mu   sync.Mutex
	reqs []uint32
}

func (r *auditRecorder) record(limit uint32) {
	r.mu.Lock()
	r.reqs = append(r.reqs, limit)
	r.mu.Unlock()
}

func (r *auditRecorder) limits() []uint32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint32(nil), r.reqs...)
}

// TestRunAuditStreamsWithLimit checks that RunAudit passes the limit to the
// server and writes one line per returned event.
func TestRunAuditStreamsWithLimit(t *testing.T) {
	events := sampleAuditEvents()

	tests := []struct {
		name  string
		limit uint32
		want  []*localpb.AuditEvent
	}{
		{name: "limit", limit: 2, want: events[len(events)-2:]},
		{name: "no limit", limit: 0, want: events},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			rec := &auditRecorder{}
			peerstest.Start(t, path, peerstest.Handlers{
				Audit: func(req *localpb.AuditRequest, stream localpb.Local_AuditServer) error {
					rec.record(req.GetLimit())
					evs := events
					if n := int(req.GetLimit()); n > 0 && n < len(evs) {
						evs = evs[len(evs)-n:]
					}
					for _, ev := range evs {
						if err := stream.Send(ev); err != nil {
							return err
						}
					}
					return nil
				},
			})

			var got bytes.Buffer
			if err := RunAudit(t.Context(), fixedSelector(path), tt.limit, &got, false); err != nil {
				t.Fatalf("RunAudit: %v", err)
			}

			var want bytes.Buffer
			for _, ev := range tt.want {
				if err := WriteAuditEvent(&want, ev); err != nil {
					t.Fatalf("WriteAuditEvent: %v", err)
				}
			}
			if got.String() != want.String() {
				t.Errorf("RunAudit output = %q, want %q", got.String(), want.String())
			}
			if lines := strings.Count(got.String(), "\n"); lines != len(tt.want) {
				t.Errorf("RunAudit wrote %d lines, want %d", lines, len(tt.want))
			}
			if got := rec.limits(); len(got) != 1 || got[0] != tt.limit {
				t.Errorf("Audit request limits = %v, want [%d]", got, tt.limit)
			}
		})
	}
}

// TestRunAuditPermissionDenied checks that an Audit stream permission failure is
// described and nothing is written.
func TestRunAuditPermissionDenied(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Audit: func(*localpb.AuditRequest, localpb.Local_AuditServer) error {
			return peerstest.ErrorStatus(codes.PermissionDenied, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
				Message: "read permission on the audit log is required",
			})
		},
	})

	var got bytes.Buffer
	err := RunAudit(t.Context(), fixedSelector(path), 0, &got, false)
	if err == nil {
		t.Fatal("RunAudit returned nil, want an error")
	}
	if !strings.HasPrefix(err.Error(), "permission_denied: ") {
		t.Errorf("RunAudit error = %q, want it to start with %q", err, "permission_denied: ")
	}
	if got.Len() != 0 {
		t.Errorf("RunAudit wrote %q, want nothing", got.String())
	}
}

// TestRunAuditErrorAfterEvents checks that events written before a stream error
// stay in the output.
func TestRunAuditErrorAfterEvents(t *testing.T) {
	path := peerstest.SocketPath(t)
	events := sampleAuditEvents()[:2]
	peerstest.Start(t, path, peerstest.Handlers{
		Audit: func(_ *localpb.AuditRequest, stream localpb.Local_AuditServer) error {
			for _, ev := range events {
				if err := stream.Send(ev); err != nil {
					return err
				}
			}
			return status.Error(codes.Internal, "x")
		},
	})

	var got bytes.Buffer
	err := RunAudit(t.Context(), fixedSelector(path), 0, &got, false)
	if err == nil {
		t.Fatal("RunAudit returned nil, want an error")
	}

	var want bytes.Buffer
	for _, ev := range events {
		if err := WriteAuditEvent(&want, ev); err != nil {
			t.Fatalf("WriteAuditEvent: %v", err)
		}
	}
	if got.String() != want.String() {
		t.Errorf("RunAudit output = %q, want the two lines written before the error %q", got.String(), want.String())
	}
}

func requestOf[T any](t *testing.T, srv *peerstest.Server, method string) T {
	t.Helper()
	for _, c := range srv.Calls() {
		if c.Method != method {
			continue
		}
		if req, ok := c.Request.(T); ok {
			return req
		}
	}
	t.Fatalf("no %s call was recorded", method)
	var zero T
	return zero
}

// TestRunConfigGetAll checks that an empty key fetches every entry and a secret
// entry shows only that it is set.
func TestRunConfigGetAll(t *testing.T) {
	path := peerstest.SocketPath(t)
	resp := &localpb.GetConfigResponse{Entries: []*localpb.ConfigEntry{
		{Key: "topics.auto_join", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_BoolValue{BoolValue: true}}},
		{Key: "pairing.static_key", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_SecretIsSet{SecretIsSet: true}}},
		{Key: "broker.alias", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_StringValue{StringValue: "hostA"}}},
	}}
	srv := peerstest.Start(t, path, peerstest.Handlers{
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			return resp, nil
		},
	})

	doc := func(key string) string {
		if key == "broker.alias" {
			return "Alias this Broker reports."
		}
		return ""
	}
	var got bytes.Buffer
	if err := RunConfigGet(t.Context(), fixedSelector(path), "", &got, false, doc); err != nil {
		t.Fatalf("RunConfigGet: %v", err)
	}

	want := "broker.alias = hostA\n" +
		"    Alias this Broker reports.\n" +
		"pairing.static_key = set\n" +
		"topics.auto_join = true\n"
	if got.String() != want {
		t.Errorf("RunConfigGet output = %q, want %q", got.String(), want)
	}
	if !strings.Contains(got.String(), "pairing.static_key = set") {
		t.Errorf("RunConfigGet output = %q, want the secret entry marked set", got.String())
	}
	if req := requestOf[*localpb.GetConfigRequest](t, srv, "GetConfig"); req.GetKey() != "" {
		t.Errorf("GetConfig key = %q, want empty for every entry", req.GetKey())
	}
}

// TestRunConfigGetOneKey checks that a key fetches that entry and passes the key
// to the Broker.
func TestRunConfigGetOneKey(t *testing.T) {
	path := peerstest.SocketPath(t)
	resp := &localpb.GetConfigResponse{Entries: []*localpb.ConfigEntry{
		{Key: "broker.alias", Value: &localpb.ConfigValue{Value: &localpb.ConfigValue_StringValue{StringValue: "hostA"}}},
	}}
	srv := peerstest.Start(t, path, peerstest.Handlers{
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			return resp, nil
		},
	})

	doc := func(string) string { return "Alias this Broker reports." }
	var got bytes.Buffer
	if err := RunConfigGet(t.Context(), fixedSelector(path), "broker.alias", &got, false, doc); err != nil {
		t.Fatalf("RunConfigGet: %v", err)
	}
	if want := "broker.alias = hostA\n    Alias this Broker reports.\n"; got.String() != want {
		t.Errorf("RunConfigGet output = %q, want %q", got.String(), want)
	}
	if req := requestOf[*localpb.GetConfigRequest](t, srv, "GetConfig"); req.GetKey() != "broker.alias" {
		t.Errorf("GetConfig key = %q, want %q", req.GetKey(), "broker.alias")
	}
}

// TestRunConfigGetEmpty checks that an empty reply writes nothing.
func TestRunConfigGetEmpty(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			return &localpb.GetConfigResponse{}, nil
		},
	})

	var got bytes.Buffer
	if err := RunConfigGet(t.Context(), fixedSelector(path), "", &got, false, func(string) string { return "description" }); err != nil {
		t.Fatalf("RunConfigGet: %v", err)
	}
	if got.Len() != 0 {
		t.Errorf("RunConfigGet wrote %q, want nothing", got.String())
	}
}

// TestRunConfigGetJSON checks that the JSON path writes one document of the
// entries sorted by key.
func TestRunConfigGetJSON(t *testing.T) {
	path := peerstest.SocketPath(t)
	resp := &localpb.GetConfigResponse{Entries: []*localpb.ConfigEntry{
		{Key: "pairing.static_key", Value: secretValue(true)},
		{Key: "broker.alias", Value: stringValue("hostA")},
	}}
	peerstest.Start(t, path, peerstest.Handlers{
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			return resp, nil
		},
	})

	var got bytes.Buffer
	doc := func(string) string { return "ignored by the JSON path" }
	if err := RunConfigGet(t.Context(), fixedSelector(path), "", &got, true, doc); err != nil {
		t.Fatalf("RunConfigGet: %v", err)
	}
	want := `{"format":1,"entries":[` +
		`{"key":"broker.alias","type":"string","value":"hostA"},` +
		`{"key":"pairing.static_key","type":"secret","set":true}` +
		`]}` + "\n"
	if got.String() != want {
		t.Errorf("RunConfigGet output = %q, want %q", got.String(), want)
	}
}

// TestRunConfigGetJSONOneKey checks that a key asked with --json gives the
// document with that one entry and passes the key to the Broker.
func TestRunConfigGetJSONOneKey(t *testing.T) {
	path := peerstest.SocketPath(t)
	resp := &localpb.GetConfigResponse{Entries: []*localpb.ConfigEntry{
		{Key: "broker.alias", Value: stringValue("hostA")},
	}}
	srv := peerstest.Start(t, path, peerstest.Handlers{
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			return resp, nil
		},
	})

	var got bytes.Buffer
	doc := func(string) string { return "ignored by the JSON path" }
	if err := RunConfigGet(t.Context(), fixedSelector(path), "broker.alias", &got, true, doc); err != nil {
		t.Fatalf("RunConfigGet: %v", err)
	}
	want := `{"format":1,"entries":[{"key":"broker.alias","type":"string","value":"hostA"}]}` + "\n"
	if got.String() != want {
		t.Errorf("RunConfigGet output = %q, want %q", got.String(), want)
	}
	if req := requestOf[*localpb.GetConfigRequest](t, srv, "GetConfig"); req.GetKey() != "broker.alias" {
		t.Errorf("GetConfig key = %q, want broker.alias", req.GetKey())
	}
}

// TestRunConfigGetJSONEmptyReply checks that an empty reply is an empty entries
// array.
func TestRunConfigGetJSONEmptyReply(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			return &localpb.GetConfigResponse{}, nil
		},
	})

	var got bytes.Buffer
	doc := func(string) string { return "ignored by the JSON path" }
	if err := RunConfigGet(t.Context(), fixedSelector(path), "", &got, true, doc); err != nil {
		t.Fatalf("RunConfigGet: %v", err)
	}
	if want := `{"format":1,"entries":[]}` + "\n"; got.String() != want {
		t.Errorf("RunConfigGet output = %q, want %q", got.String(), want)
	}
}

// TestRunConfigGetJSONErrorWritesNothing checks that a Broker error on the JSON
// path writes no document.
func TestRunConfigGetJSONErrorWritesNothing(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
			return nil, peerstest.ErrorStatus(codes.NotFound, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
				Message: "unknown configuration key",
			})
		},
	})

	var got bytes.Buffer
	err := RunConfigGet(t.Context(), fixedSelector(path), "unknown.key", &got, true, func(string) string { return "ignored by the JSON path" })
	if err == nil {
		t.Fatal("RunConfigGet returned nil, want an error")
	}
	if got.Len() != 0 {
		t.Errorf("RunConfigGet wrote %q, want nothing", got.String())
	}
}

// TestRunConfigSet checks that the change line names the Broker's level, the old
// and new values are written, and the key and value are sent to the Broker.
func TestRunConfigSet(t *testing.T) {
	levels := []struct {
		name  string
		level localpb.ServiceLevel
		want  string
	}{
		{"user", localpb.ServiceLevel_SERVICE_LEVEL_USER, "Changed topics.auto_join on the user-level Broker: false -> true\n"},
		{"system", localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM, "Changed topics.auto_join on the system-level Broker: false -> true\n"},
		{"no level", localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED, "Changed topics.auto_join on the Broker: false -> true\n"},
	}
	for _, tc := range levels {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			h := withLevel(tc.level, peerstest.Handlers{
				SetConfig: func(context.Context, *localpb.SetConfigRequest) (*localpb.SetConfigResponse, error) {
					return &localpb.SetConfigResponse{
						OldValue: boolValue(false),
						NewValue: boolValue(true),
					}, nil
				},
			})
			srv := peerstest.Start(t, path, h)

			var got bytes.Buffer
			if err := RunConfigSet(t.Context(), fixedSelector(path), "topics.auto_join", "true", &got); err != nil {
				t.Fatalf("RunConfigSet: %v", err)
			}
			if got.String() != tc.want {
				t.Errorf("RunConfigSet output = %q, want %q", got.String(), tc.want)
			}
			req := requestOf[*localpb.SetConfigRequest](t, srv, "SetConfig")
			if req.GetKey() != "topics.auto_join" || req.GetValue() != "true" {
				t.Errorf("SetConfig request = (%q, %q), want (%q, %q)", req.GetKey(), req.GetValue(), "topics.auto_join", "true")
			}
		})
	}
}

// TestRunConfigSetEmbeddedBrokerPhrase checks that the change line names the
// persistence directory of an embedded Broker by the socket path that reached it.
func TestRunConfigSetEmbeddedBrokerPhrase(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, withLevel(localpb.ServiceLevel_SERVICE_LEVEL_EMBEDDED, peerstest.Handlers{
		SetConfig: func(context.Context, *localpb.SetConfigRequest) (*localpb.SetConfigResponse, error) {
			return &localpb.SetConfigResponse{
				OldValue: boolValue(false),
				NewValue: boolValue(true),
			}, nil
		},
	}))

	var got bytes.Buffer
	if err := RunConfigSet(t.Context(), fixedSelector(path), "topics.auto_join", "true", &got); err != nil {
		t.Fatalf("RunConfigSet: %v", err)
	}
	want := fmt.Sprintf("Changed topics.auto_join on the Broker of persistence directory %s: false -> true\n", path)
	if got.String() != want {
		t.Errorf("RunConfigSet output = %q, want %q", got.String(), want)
	}
}

// TestRunConfigSetPermissionDeniedIncludesPath checks that a denied write keeps
// the described text, including the configuration file path, and writes nothing.
func TestRunConfigSetPermissionDeniedIncludesPath(t *testing.T) {
	const configFile = "/etc/peers/config.yaml"
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		SetConfig: func(context.Context, *localpb.SetConfigRequest) (*localpb.SetConfigResponse, error) {
			return nil, fakelocal.PermissionDenied("changing the configuration requires write permission on " + configFile)
		},
	})

	var got bytes.Buffer
	err := RunConfigSet(t.Context(), fixedSelector(path), "topics.auto_join", "true", &got)
	if err == nil {
		t.Fatal("RunConfigSet returned nil, want an error")
	}
	if !strings.HasPrefix(err.Error(), "permission_denied: ") {
		t.Errorf("RunConfigSet error = %q, want it to start with %q", err, "permission_denied: ")
	}
	if !strings.Contains(err.Error(), configFile) {
		t.Errorf("RunConfigSet error = %q, want it to name the configuration file %q", err, configFile)
	}
	if got.Len() != 0 {
		t.Errorf("RunConfigSet wrote %q, want nothing", got.String())
	}
}

// TestRunSetOnline checks that the stored broker.offline value is the opposite of
// the requested state and that the line names the level and says whether the
// state changed, decided from the old and new values.
func TestRunSetOnline(t *testing.T) {
	levels := []struct {
		name   string
		level  localpb.ServiceLevel
		broker string
	}{
		{"user", localpb.ServiceLevel_SERVICE_LEVEL_USER, "user-level Broker"},
		{"system", localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM, "system-level Broker"},
		{"no level", localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED, "Broker"},
	}
	states := []struct {
		name      string
		online    bool
		oldValue  bool
		newValue  bool
		oldAbsent bool
		changed   bool
	}{
		{"offline changed", false, false, true, false, true},
		{"offline unchanged", false, true, true, false, false},
		{"online changed", true, true, false, false, true},
		{"online unchanged", true, false, false, false, false},
		{"offline with no old value", false, false, true, true, true},
	}
	for _, lv := range levels {
		for _, st := range states {
			t.Run(lv.name+"/"+st.name, func(t *testing.T) {
				path := peerstest.SocketPath(t)
				h := withLevel(lv.level, peerstest.Handlers{
					SetConfig: func(context.Context, *localpb.SetConfigRequest) (*localpb.SetConfigResponse, error) {
						resp := &localpb.SetConfigResponse{NewValue: boolValue(st.newValue)}
						if !st.oldAbsent {
							resp.OldValue = boolValue(st.oldValue)
						}
						return resp, nil
					},
				})
				srv := peerstest.Start(t, path, h)

				var got bytes.Buffer
				if err := RunSetOnline(t.Context(), fixedSelector(path), st.online, &got); err != nil {
					t.Fatalf("RunSetOnline: %v", err)
				}
				state := "offline"
				if st.online {
					state = "online"
				}
				want := fmt.Sprintf("The %s is now %s.\n", lv.broker, state)
				if !st.changed {
					want = fmt.Sprintf("The %s was already %s; nothing changed.\n", lv.broker, state)
				}
				if got.String() != want {
					t.Errorf("RunSetOnline output = %q, want %q", got.String(), want)
				}
				req := requestOf[*localpb.SetConfigRequest](t, srv, "SetConfig")
				wantVal := "true"
				if st.online {
					wantVal = "false"
				}
				if req.GetKey() != "broker.offline" || req.GetValue() != wantVal {
					t.Errorf("SetConfig request = (%q, %q), want (%q, %q)", req.GetKey(), req.GetValue(), "broker.offline", wantVal)
				}
			})
		}
	}
}

// TestRunSetOnlineEmbeddedBrokerPhrase checks that the broker state line names
// the persistence directory of an embedded Broker by the socket path.
func TestRunSetOnlineEmbeddedBrokerPhrase(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, withLevel(localpb.ServiceLevel_SERVICE_LEVEL_EMBEDDED, peerstest.Handlers{
		SetConfig: func(context.Context, *localpb.SetConfigRequest) (*localpb.SetConfigResponse, error) {
			return &localpb.SetConfigResponse{
				OldValue: boolValue(false),
				NewValue: boolValue(true),
			}, nil
		},
	}))

	var got bytes.Buffer
	if err := RunSetOnline(t.Context(), fixedSelector(path), false, &got); err != nil {
		t.Fatalf("RunSetOnline: %v", err)
	}
	want := fmt.Sprintf("The Broker of persistence directory %s is now offline.\n", path)
	if got.String() != want {
		t.Errorf("RunSetOnline output = %q, want %q", got.String(), want)
	}
}

// TestRunSetOnlinePermissionDenied checks that a denied write is returned as a
// permission error and nothing is printed.
func TestRunSetOnlinePermissionDenied(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		SetConfig: func(context.Context, *localpb.SetConfigRequest) (*localpb.SetConfigResponse, error) {
			return nil, fakelocal.PermissionDenied("changing the configuration requires write permission on /etc/peers/config.yaml")
		},
	})

	var got bytes.Buffer
	err := RunSetOnline(t.Context(), fixedSelector(path), false, &got)
	if err == nil {
		t.Fatal("RunSetOnline returned nil, want an error")
	}
	if !strings.HasPrefix(err.Error(), "permission_denied: ") {
		t.Errorf("RunSetOnline error = %q, want it to start with %q", err, "permission_denied: ")
	}
	if got.Len() != 0 {
		t.Errorf("RunSetOnline wrote %q, want nothing", got.String())
	}
}

// TestRunPairingKeyCreate checks that a created key is written as the pairing key
// output, the first line naming the Broker's level.
func TestRunPairingKeyCreate(t *testing.T) {
	levels := []struct {
		name  string
		level localpb.ServiceLevel
		first string
	}{
		{"user", localpb.ServiceLevel_SERVICE_LEVEL_USER, "One-time pairing key of the user-level Broker:\n"},
		{"system", localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM, "One-time pairing key of the system-level Broker:\n"},
		{"no level", localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED, "One-time pairing key of the Broker:\n"},
	}
	resp := &localpb.CreatePairingKeyResponse{
		Key:            "one-time-key",
		ExpiresAt:      timestamppb.New(time.Date(2026, 11, 18, 10, 15, 0, 0, time.UTC)),
		ShownAddresses: []string{"hostA:17443"},
	}
	for _, tc := range levels {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			h := withLevel(tc.level, peerstest.Handlers{
				CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
					return resp, nil
				},
			})
			srv := peerstest.Start(t, path, h)

			var got bytes.Buffer
			if err := RunPairingKeyCreate(t.Context(), fixedSelector(path), 0, &got, false); err != nil {
				t.Fatalf("RunPairingKeyCreate: %v", err)
			}
			if !strings.HasPrefix(got.String(), tc.first) {
				t.Errorf("RunPairingKeyCreate output = %q, want it to start with %q", got.String(), tc.first)
			}
			var want bytes.Buffer
			if err := writePairingKey(&want, brokerLabel{level: tc.level}, resp); err != nil {
				t.Fatalf("WritePairingKey: %v", err)
			}
			if got.String() != want.String() {
				t.Errorf("RunPairingKeyCreate output = %q, want %q", got.String(), want.String())
			}
			if n := methodCalls(srv, "CreatePairingKey"); n != 1 {
				t.Errorf("CreatePairingKey calls = %d, want 1", n)
			}
		})
	}
}

// TestRunPairingKeyCreateEmbeddedBrokerPhrase checks that the pairing key
// output names the persistence directory of an embedded Broker by the socket
// path, while its JSON document leaves the level member out.
func TestRunPairingKeyCreateEmbeddedBrokerPhrase(t *testing.T) {
	path := peerstest.SocketPath(t)
	resp := &localpb.CreatePairingKeyResponse{
		Key:            "one-time-key",
		ExpiresAt:      timestamppb.New(time.Date(2026, 11, 18, 10, 15, 0, 0, time.UTC)),
		ShownAddresses: []string{"hostA:17443"},
	}
	peerstest.Start(t, path, withLevel(localpb.ServiceLevel_SERVICE_LEVEL_EMBEDDED, peerstest.Handlers{
		CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
			return resp, nil
		},
	}))

	var got bytes.Buffer
	if err := RunPairingKeyCreate(t.Context(), fixedSelector(path), 0, &got, false); err != nil {
		t.Fatalf("RunPairingKeyCreate: %v", err)
	}
	first := "One-time pairing key of the Broker of persistence directory " + path + ":\n"
	if !strings.HasPrefix(got.String(), first) {
		t.Errorf("RunPairingKeyCreate output = %q, want it to start with %q", got.String(), first)
	}

	var jsonOut bytes.Buffer
	if err := RunPairingKeyCreate(t.Context(), fixedSelector(path), 0, &jsonOut, true); err != nil {
		t.Fatalf("RunPairingKeyCreate --json: %v", err)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(jsonOut.Bytes(), &doc); err != nil {
		t.Fatalf("RunPairingKeyCreate --json output is not JSON: %v", err)
	}
	if _, ok := doc["level"]; ok {
		t.Errorf("RunPairingKeyCreate --json has level %s, want it left out for an embedded Broker", doc["level"])
	}
}

// TestRunPairingKeyCreateNotListening checks that a Broker that cannot listen
// gets the terminal pairing command in the error and nothing is written.
func TestRunPairingKeyCreateNotListening(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
			return nil, peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
				Message: "this Broker is not listening (broker.listen is empty), so the other Broker cannot dial it",
			})
		},
	})

	var got bytes.Buffer
	err := RunPairingKeyCreate(t.Context(), fixedSelector(path), 0, &got, false)
	if err == nil {
		t.Fatal("RunPairingKeyCreate returned nil, want an error")
	}
	if !strings.Contains(err.Error(), "`peers broker connect`") {
		t.Errorf("error = %q, want the pairing command", err)
	}
	if got.Len() != 0 {
		t.Errorf("RunPairingKeyCreate wrote %q, want nothing", got.String())
	}
}

// TestParsePairingKeyLifetime checks that the command line reaches the local
// interface's lifetime bounds through this package and sees the same text.
func TestParsePairingKeyLifetime(t *testing.T) {
	got, err := ParsePairingKeyLifetime("30m")
	if err != nil || got != 30*time.Minute {
		t.Fatalf("ParsePairingKeyLifetime(30m) = (%v, %v), want (30m, nil)", got, err)
	}
	want := "want " + localpb.PairingKeyLifetimeRule
	for _, in := range []string{"0s", "-1m", "24h1s", "abc", ""} {
		got, err := ParsePairingKeyLifetime(in)
		if err == nil {
			t.Errorf("ParsePairingKeyLifetime(%q) = %v, want a refusal", in, got)
			continue
		}
		if err.Error() != want {
			t.Errorf("ParsePairingKeyLifetime(%q) error = %q, want %q", in, err.Error(), want)
		}
	}
}

// TestRunPairingKeyCreateLifetime checks that a chosen lifetime reaches the
// Broker, that zero leaves the request field unset, and that an older Broker's
// reply without a lifetime is reported after the key is written, except at the
// default lifetime.
func TestRunPairingKeyCreateLifetime(t *testing.T) {
	expires := time.Date(2026, 11, 18, 10, 15, 0, 0, time.UTC)
	olderBroker := "the Broker runs an earlier release and ignored --expires-in, so the key expires at " +
		expires.UTC().Format(time.RFC3339) +
		"; restart the Broker with this peers version to choose how long a key stays valid"

	cases := []struct {
		name         string
		lifetime     time.Duration
		respLifetime *durationpb.Duration
		wantSent     *durationpb.Duration // nil means the request field is unset
		wantErr      string
	}{
		{"zero leaves the field unset", 0, durationpb.New(localpb.DefaultPairingKeyLifetime), nil, ""},
		{"zero is not an older Broker", 0, nil, nil, ""},
		{"a chosen lifetime an older Broker ignores", 2 * time.Hour, nil, durationpb.New(2 * time.Hour), olderBroker},
		{"the default lifetime", localpb.DefaultPairingKeyLifetime, nil, durationpb.New(localpb.DefaultPairingKeyLifetime), ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			var got *localpb.CreatePairingKeyRequest
			peerstest.Start(t, path, peerstest.Handlers{
				CreatePairingKey: func(_ context.Context, req *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
					got = req
					return &localpb.CreatePairingKeyResponse{
						Key:            "one-time-key",
						ExpiresAt:      timestamppb.New(expires),
						ShownAddresses: []string{"hostA:17443"},
						Lifetime:       tc.respLifetime,
					}, nil
				},
			})

			var out bytes.Buffer
			err := RunPairingKeyCreate(t.Context(), fixedSelector(path), tc.lifetime, &out, false)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("RunPairingKeyCreate: %v", err)
				}
			} else if err == nil || err.Error() != tc.wantErr {
				t.Fatalf("RunPairingKeyCreate error = %v, want %q", err, tc.wantErr)
			}
			if got == nil {
				t.Fatal("the Broker received no CreatePairingKey request")
			}
			if tc.wantSent == nil {
				if got.GetLifetime() != nil {
					t.Errorf("request lifetime = %v, want unset", got.GetLifetime())
				}
			} else if got.GetLifetime() == nil || got.GetLifetime().AsDuration() != tc.wantSent.AsDuration() {
				t.Errorf("request lifetime = %v, want %v", got.GetLifetime(), tc.wantSent.AsDuration())
			}
			if !strings.Contains(out.String(), "one-time-key") {
				t.Errorf("output = %q, want the key written", out.String())
			}
		})
	}
}

// TestRunPairingKeyCreateJSON checks that with asJSON RunPairingKeyCreate
// writes one document whose members other than format and level are the
// create_pairing_key result without its note, for one address, several and none.
func TestRunPairingKeyCreateJSON(t *testing.T) {
	expires := time.Date(2026, 11, 18, 10, 15, 0, 0, time.UTC)
	cases := []struct {
		name      string
		addresses []string
	}{
		{"one address", []string{"hostA:17443"}},
		{"several addresses keep the relay port", []string{"hostA:17443", "relay.example:443:17444"}},
		{"no address", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			resp := &localpb.CreatePairingKeyResponse{
				Key:            "one-time-key",
				ExpiresAt:      timestamppb.New(expires),
				ShownAddresses: tc.addresses,
			}
			peerstest.Start(t, path, withLevel(localpb.ServiceLevel_SERVICE_LEVEL_USER, peerstest.Handlers{
				CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
					return resp, nil
				},
			}))

			var got bytes.Buffer
			if err := RunPairingKeyCreate(t.Context(), fixedSelector(path), 0, &got, true); err != nil {
				t.Fatalf("RunPairingKeyCreate: %v", err)
			}
			if n := strings.Count(got.String(), "\n"); n != 1 {
				t.Fatalf("the document has %d newlines, want one: %q", n, got.String())
			}
			body := strings.TrimSuffix(got.String(), "\n")
			if !strings.HasPrefix(body, `{"format":1,"level":"user"`) {
				t.Errorf("the document does not start with format 1 and level: %q", body)
			}
			var doc map[string]json.RawMessage
			if err := json.Unmarshal([]byte(body), &doc); err != nil {
				t.Fatalf("the document does not parse: %v\n%s", err, body)
			}
			if string(doc["format"]) != "1" {
				t.Errorf("format = %s, want 1", doc["format"])
			}
			if string(doc["level"]) != `"user"` {
				t.Errorf("level = %s, want user", doc["level"])
			}
			if _, ok := doc["note"]; ok {
				t.Errorf("the document carries a note: %s", body)
			}
			want := mcpserver.PairingKeyOutOf(resp)
			if want.Note != "" {
				t.Fatalf("PairingKeyOutOf note = %q, want empty", want.Note)
			}
			wantJSON, err := json.Marshal(want)
			if err != nil {
				t.Fatalf("marshal the tool result: %v", err)
			}
			var wantMap map[string]json.RawMessage
			if err := json.Unmarshal(wantJSON, &wantMap); err != nil {
				t.Fatalf("unmarshal the tool result: %v", err)
			}
			for k, v := range wantMap {
				if string(doc[k]) != string(v) {
					t.Errorf("member %q = %s, want %s", k, doc[k], v)
				}
			}
			if len(doc) != len(wantMap)+2 {
				t.Errorf("the document has %d members, want %d", len(doc), len(wantMap)+2)
			}
			if tc.addresses == nil {
				if _, ok := doc["connect_prompt"]; ok {
					t.Errorf("the document carries a connect_prompt without an address: %s", body)
				}
			}
		})
	}
}

// TestRunPairingKeyCreateJSONEarlierRelease checks that a Broker that ignored
// --expires-in still gets its document written before the error is returned.
func TestRunPairingKeyCreateJSONEarlierRelease(t *testing.T) {
	expires := time.Date(2026, 11, 18, 10, 15, 0, 0, time.UTC)
	wantText := "the Broker runs an earlier release and ignored --expires-in, so the key expires at " +
		expires.UTC().Format(time.RFC3339) +
		"; restart the Broker with this peers version to choose how long a key stays valid"
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
			return &localpb.CreatePairingKeyResponse{
				Key:            "one-time-key",
				ExpiresAt:      timestamppb.New(expires),
				ShownAddresses: []string{"hostA:17443"},
			}, nil
		},
	})

	var got bytes.Buffer
	err := RunPairingKeyCreate(t.Context(), fixedSelector(path), 2*time.Hour, &got, true)
	if err == nil || err.Error() != wantText {
		t.Fatalf("RunPairingKeyCreate error = %v, want %q", err, wantText)
	}
	if !strings.Contains(got.String(), `"key":"one-time-key"`) {
		t.Errorf("the document was not written before the error: %q", got.String())
	}
}

// TestRunPairingKeyCreateJSONNotListening checks that a Broker that rejects the
// request leaves standard output empty.
func TestRunPairingKeyCreateJSONNotListening(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
			return nil, peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
				Message: "this Broker is not listening (broker.listen is empty), so the other Broker cannot dial it",
			})
		},
	})

	var got bytes.Buffer
	err := RunPairingKeyCreate(t.Context(), fixedSelector(path), 0, &got, true)
	if err == nil {
		t.Fatal("RunPairingKeyCreate returned nil, want an error")
	}
	if got.Len() != 0 {
		t.Errorf("RunPairingKeyCreate wrote %q, want nothing", got.String())
	}
}

// TestRunPeerList checks that RunPeerList writes the listed Brokers through the
// selected socket.
func TestRunPeerList(t *testing.T) {
	path := peerstest.SocketPath(t)
	resp := &localpb.ListBrokersResponse{Local: &localpb.LocalBrokerState{}, Brokers: []*localpb.BrokerInfo{
		{
			Alias:       "hostB",
			Fingerprint: bytes.Repeat([]byte{0xcd}, 32),
			IsPeer:      true,
			Status:      localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
			Role:        localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			LinkState:   localpb.LinkState_LINK_STATE_ESTABLISHED,
			AdvertisedAddresses: []*localpb.AdvertisedAddress{
				{Kind: "direct", Addr: "hostb.example:17443"},
			},
			StatusDetail: "link reset",
		},
		{
			Alias:       "hostA",
			Fingerprint: bytes.Repeat([]byte{0xab}, 32),
			IsPeer:      true,
			Status:      localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
			Role:        localpb.PeerRole_PEER_ROLE_DIALER,
			LinkState:   localpb.LinkState_LINK_STATE_BACKOFF,
		},
	}}
	srv := peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return resp, nil
		},
	})

	var got bytes.Buffer
	if err := RunPeerList(t.Context(), fixedSelector(path), &got, false); err != nil {
		t.Fatalf("RunPeerList: %v", err)
	}
	var want bytes.Buffer
	if err := WriteBrokerList(&want, resp.GetBrokers()); err != nil {
		t.Fatalf("WriteBrokerList: %v", err)
	}
	if got.String() != want.String() {
		t.Errorf("RunPeerList output = %q, want %q", got.String(), want.String())
	}
	if n := methodCalls(srv, "ListBrokers"); n != 1 {
		t.Errorf("ListBrokers calls = %d, want 1", n)
	}
}

// TestRunPeerListEmpty checks that an empty Broker list writes "Brokers: none".
func TestRunPeerListEmpty(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{Local: &localpb.LocalBrokerState{}}, nil
		},
	})

	var got bytes.Buffer
	if err := RunPeerList(t.Context(), fixedSelector(path), &got, false); err != nil {
		t.Fatalf("RunPeerList: %v", err)
	}
	if want := "Brokers: none\n"; got.String() != want {
		t.Errorf("RunPeerList output = %q, want %q", got.String(), want)
	}
}

// TestRunPeerListIgnoresLocalState checks that broker list prints neither a
// degraded nor an offline line whatever local state the Broker reports.
func TestRunPeerListIgnoresLocalState(t *testing.T) {
	path := peerstest.SocketPath(t)
	brokers := []*localpb.BrokerInfo{{Alias: "peer1", IsPeer: true}}
	srv := peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{
				Local: &localpb.LocalBrokerState{
					Offline: true,
					Degraded: &localpb.DegradedState{
						Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
						Reason: "listen address :17443 is unavailable",
						Fix:    "peers-broker config set broker.listen <free address>",
					},
				},
				Brokers: brokers,
			}, nil
		},
	})

	var got bytes.Buffer
	if err := RunPeerList(t.Context(), fixedSelector(path), &got, false); err != nil {
		t.Fatalf("RunPeerList: %v", err)
	}
	var want bytes.Buffer
	if err := WriteBrokerList(&want, brokers); err != nil {
		t.Fatalf("WriteBrokerList: %v", err)
	}
	if got.String() != want.String() {
		t.Errorf("RunPeerList output = %q, want %q", got.String(), want.String())
	}
	for _, line := range []string{"degraded", "offline", "Fix:"} {
		if strings.Contains(got.String(), line) {
			t.Errorf("RunPeerList output = %q, want no %q line", got.String(), line)
		}
	}
	if n := methodCalls(srv, "Status"); n != 0 {
		t.Errorf("Status calls = %d, want 0", n)
	}
}

// peerListJSONDoc is the decoded `peers broker list --json` document.
type peerListJSONDoc struct {
	Format  int               `json:"format"`
	Brokers []json.RawMessage `json:"brokers"`
}

func decodePeerListJSON(t *testing.T, out string) peerListJSONDoc {
	t.Helper()
	if n := strings.Count(out, "\n"); n != 1 {
		t.Fatalf("the document has %d newlines, want one line: %q", n, out)
	}
	body := strings.TrimSuffix(out, "\n")
	if !strings.HasPrefix(body, `{"format":1,"brokers":`) {
		t.Fatalf("the document does not start with format 1 and brokers: %q", body)
	}
	var doc peerListJSONDoc
	if err := json.Unmarshal([]byte(body), &doc); err != nil {
		t.Fatalf("the document does not parse: %v\n%s", err, body)
	}
	return doc
}

// TestRunPeerListJSON checks that RunPeerList with asJSON writes one document
// whose entries are the list_brokers entries, in the Broker's order, for a
// direct peer, a relayed peer keeping its relay port, an ephemeral peer
// reconnecting and a non-peer.
func TestRunPeerListJSON(t *testing.T) {
	path := peerstest.SocketPath(t)
	since := time.Date(2026, 11, 18, 10, 15, 0, 0, time.UTC)
	brokers := []*localpb.BrokerInfo{
		{
			Alias:               "direct",
			Fingerprint:         bytes.Repeat([]byte{0x01}, 32),
			IsPeer:              true,
			Status:              localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
			Role:                localpb.PeerRole_PEER_ROLE_DIALER,
			LinkState:           localpb.LinkState_LINK_STATE_ESTABLISHED,
			LinkPath:            localpb.LinkPath_LINK_PATH_DIRECT,
			Reachability:        localpb.PeerReachability_PEER_REACHABILITY_CONNECTED,
			AdvertisedAddresses: []*localpb.AdvertisedAddress{{Kind: "direct", Addr: "direct.example:17443"}},
		},
		{
			Alias:        "relayed",
			Fingerprint:  bytes.Repeat([]byte{0x02}, 32),
			IsPeer:       true,
			Status:       localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
			Role:         localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			LinkState:    localpb.LinkState_LINK_STATE_ESTABLISHED,
			LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
			RelayAddress: "relay.example:443",
		},
		{
			Alias:             "eph",
			Fingerprint:       bytes.Repeat([]byte{0x03}, 32),
			IsPeer:            true,
			Ephemeral:         true,
			Status:            localpb.BrokerStatus_BROKER_STATUS_CONNECTED,
			Reachability:      localpb.PeerReachability_PEER_REACHABILITY_RECONNECTING,
			ReachabilitySince: timestamppb.New(since),
		},
		{
			Alias:       "card",
			Fingerprint: bytes.Repeat([]byte{0x04}, 32),
			IsPeer:      false,
			Status:      localpb.BrokerStatus_BROKER_STATUS_CONNECTABLE,
		},
	}
	peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{Local: &localpb.LocalBrokerState{}, Brokers: brokers}, nil
		},
	})

	var got bytes.Buffer
	if err := RunPeerList(t.Context(), fixedSelector(path), &got, true); err != nil {
		t.Fatalf("RunPeerList: %v", err)
	}
	doc := decodePeerListJSON(t, got.String())
	if doc.Format != 1 {
		t.Fatalf("format = %d, want 1", doc.Format)
	}
	if len(doc.Brokers) != len(brokers) {
		t.Fatalf("got %d entries, want %d", len(doc.Brokers), len(brokers))
	}
	for i, b := range brokers {
		want, err := json.Marshal(mcpserver.BrokerOutOf(b))
		if err != nil {
			t.Fatalf("marshal entry %d: %v", i, err)
		}
		if string(doc.Brokers[i]) != string(want) {
			t.Errorf("entry %d = %s, want %s", i, doc.Brokers[i], want)
		}
	}
	if !strings.Contains(got.String(), `"relay_address":"relay.example:443"`) {
		t.Errorf("the relayed entry does not keep its relay port: %s", got.String())
	}
	if !strings.Contains(got.String(), `"ephemeral":true`) {
		t.Errorf("the ephemeral entry is not marked: %s", got.String())
	}
}

// TestRunPeerListJSONEmpty checks that no known Broker gives "brokers": [].
func TestRunPeerListJSONEmpty(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{Local: &localpb.LocalBrokerState{}}, nil
		},
	})

	var got bytes.Buffer
	if err := RunPeerList(t.Context(), fixedSelector(path), &got, true); err != nil {
		t.Fatalf("RunPeerList: %v", err)
	}
	if want := `{"format":1,"brokers":[]}` + "\n"; got.String() != want {
		t.Errorf("RunPeerList output = %q, want %q", got.String(), want)
	}
}

// TestRunPeerListJSONIgnoresLocalState checks that the document carries no
// member about this Broker, whatever its offline or degraded state.
func TestRunPeerListJSONIgnoresLocalState(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{
				Local: &localpb.LocalBrokerState{
					Offline: true,
					Degraded: &localpb.DegradedState{
						Level:  localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY,
						Reason: "listen address :17443 is unavailable",
						Fix:    "peers-broker config set broker.listen <free address>",
					},
				},
				Brokers: []*localpb.BrokerInfo{{Alias: "peer1", IsPeer: true}},
			}, nil
		},
	})

	var got bytes.Buffer
	if err := RunPeerList(t.Context(), fixedSelector(path), &got, true); err != nil {
		t.Fatalf("RunPeerList: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(strings.TrimSuffix(got.String(), "\n")), &fields); err != nil {
		t.Fatalf("the document does not parse: %v", err)
	}
	for _, key := range []string{"local", "offline", "degraded"} {
		if _, ok := fields[key]; ok {
			t.Errorf("the document carries %q: %s", key, got.String())
		}
	}
}

// TestRunPeerListJSONEscapesStatusDetail checks that a status detail with a
// newline and U+202E is carried exactly and written escaped on one line.
func TestRunPeerListJSONEscapesStatusDetail(t *testing.T) {
	path := peerstest.SocketPath(t)
	detail := "line one\nline two" + string(rune(0x202E)) + " tail"
	peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{
				Local:   &localpb.LocalBrokerState{},
				Brokers: []*localpb.BrokerInfo{{Alias: "peer1", IsPeer: true, StatusDetail: detail}},
			}, nil
		},
	})

	var got bytes.Buffer
	if err := RunPeerList(t.Context(), fixedSelector(path), &got, true); err != nil {
		t.Fatalf("RunPeerList: %v", err)
	}
	if strings.ContainsRune(got.String(), 0x202E) {
		t.Errorf("the document carries a raw U+202E: %q", got.String())
	}
	backslash := string(rune('\\'))
	for _, esc := range []string{backslash + "n", backslash + "u202e"} {
		if !strings.Contains(got.String(), esc) {
			t.Errorf("the document does not carry %q: %q", esc, got.String())
		}
	}
	var doc struct {
		Brokers []struct {
			StatusDetail string `json:"status_detail"`
		} `json:"brokers"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSuffix(got.String(), "\n")), &doc); err != nil {
		t.Fatalf("the document does not parse: %v", err)
	}
	if len(doc.Brokers) != 1 || doc.Brokers[0].StatusDetail != detail {
		t.Errorf("status_detail = %q, want %q", doc.Brokers[0].StatusDetail, detail)
	}
}

// TestRunPeerListJSONDiagnosticsOnly checks that a diagnostics-only Broker
// writes nothing to standard output and keeps the text error.
func TestRunPeerListJSONDiagnosticsOnly(t *testing.T) {
	path := peerstest.SocketPath(t)
	fail, err := status.New(codes.FailedPrecondition, "config parse failed").WithDetails(&localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED,
		Message: "config parse failed",
	})
	if err != nil {
		t.Fatalf("building the error detail: %v", err)
	}
	peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return nil, fail.Err()
		},
	})

	var got bytes.Buffer
	err = RunPeerList(t.Context(), fixedSelector(path), &got, true)
	want := "the Broker cannot list other Brokers while it runs degraded (diagnostics only); run peers-broker status for the reason and the fix"
	if err == nil || err.Error() != want {
		t.Fatalf("RunPeerList error = %v, want %q", err, want)
	}
	if got.Len() != 0 {
		t.Errorf("RunPeerList wrote %q, want nothing", got.String())
	}
}

// TestPeerNamesCollectsAliasesAndFingerprints checks that PeerNames returns the
// alias and fingerprint of each paired Broker and nothing for a non-peer.
func TestPeerNamesCollectsAliasesAndFingerprints(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{Brokers: []*localpb.BrokerInfo{
				{Alias: "web", Fingerprint: []byte{0xab, 0xcd}, IsPeer: true},
				{Fingerprint: []byte{0x01, 0x02}, IsPeer: true},
				{Alias: "card", Fingerprint: []byte{0x03, 0x04}, IsPeer: false},
			}}, nil
		},
	})

	got, err := PeerNames(t.Context(), fixedSelector(path))
	if err != nil {
		t.Fatalf("PeerNames: %v", err)
	}
	want := []string{"web", "abcd", "0102"}
	if !slices.Equal(got, want) {
		t.Fatalf("PeerNames = %q, want %q", got, want)
	}
}

// TestPeerNamesOmitsSharedAlias checks that an alias two peers report is left
// out while both fingerprints remain.
func TestPeerNamesOmitsSharedAlias(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return &localpb.ListBrokersResponse{Brokers: []*localpb.BrokerInfo{
				{Alias: "dup", Fingerprint: []byte{0xaa, 0x01}, IsPeer: true},
				{Alias: "dup", Fingerprint: []byte{0xaa, 0x02}, IsPeer: true},
				{Alias: "solo", Fingerprint: []byte{0xaa, 0x03}, IsPeer: true},
			}}, nil
		},
	})

	got, err := PeerNames(t.Context(), fixedSelector(path))
	if err != nil {
		t.Fatalf("PeerNames: %v", err)
	}
	want := []string{"aa01", "aa02", "solo", "aa03"}
	if !slices.Equal(got, want) {
		t.Fatalf("PeerNames = %q, want %q", got, want)
	}
}

// TestRunPeerListBrokerDegraded checks that RunPeerList points a diagnostics-only
// refusal at peers-broker status and writes nothing.
func TestRunPeerListBrokerDegraded(t *testing.T) {
	path := peerstest.SocketPath(t)
	fail, err := status.New(codes.FailedPrecondition, "config parse failed").WithDetails(&localpb.ErrorDetail{
		Code:    localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED,
		Message: "config parse failed",
	})
	if err != nil {
		t.Fatalf("building the error detail: %v", err)
	}
	peerstest.Start(t, path, peerstest.Handlers{
		ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
			return nil, fail.Err()
		},
	})

	var got bytes.Buffer
	err = RunPeerList(t.Context(), fixedSelector(path), &got, false)
	want := "the Broker cannot list other Brokers while it runs degraded (diagnostics only); run peers-broker status for the reason and the fix"
	if err == nil || err.Error() != want {
		t.Fatalf("RunPeerList error = %v, want %q", err, want)
	}
	if got.Len() != 0 {
		t.Errorf("RunPeerList wrote %q, want nothing", got.String())
	}
}

// TestRunPeerConnect checks that the result line names the Broker's level and
// carries the alias and fingerprint, and that the request carries the address,
// key and alias.
func TestRunPeerConnect(t *testing.T) {
	levels := []struct {
		name  string
		level localpb.ServiceLevel
		first string
	}{
		{"user", localpb.ServiceLevel_SERVICE_LEVEL_USER, "Paired the user-level Broker with hostB ("},
		{"system", localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM, "Paired the system-level Broker with hostB ("},
		{"no level", localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED, "Paired the Broker with hostB ("},
	}
	fingerprint := bytes.Repeat([]byte{0xcd}, 32)
	for _, tc := range levels {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			h := withLevel(tc.level, peerstest.Handlers{
				Connect: func(context.Context, *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
					return &localpb.ConnectResponse{
						Alias:       "hostB",
						Fingerprint: fingerprint,
					}, nil
				},
			})
			srv := peerstest.Start(t, path, h)

			var got bytes.Buffer
			err := RunPeerConnect(t.Context(), fixedSelector(path), "hostb.example:17443", "one-time-key", &got, false)
			if err != nil {
				t.Fatalf("RunPeerConnect: %v", err)
			}

			wantLine := tc.first + strings.Repeat("cd", 32) + ").\n"
			if got.String() != wantLine {
				t.Errorf("RunPeerConnect output = %q, want %q", got.String(), wantLine)
			}

			req := requestOf[*localpb.ConnectRequest](t, srv, "Connect")
			if req.GetAddress() != "hostb.example:17443" || req.GetKey() != "one-time-key" {
				t.Errorf("Connect request = (%q, %q), want (%q, %q)",
					req.GetAddress(), req.GetKey(), "hostb.example:17443", "one-time-key")
			}
		})
	}
}

// TestRunPeerConnectEmbeddedBrokerPhrase checks that the pairing result line
// names the persistence directory of an embedded Broker by the socket path.
func TestRunPeerConnectEmbeddedBrokerPhrase(t *testing.T) {
	path := peerstest.SocketPath(t)
	fingerprint := bytes.Repeat([]byte{0xcd}, 32)
	peerstest.Start(t, path, withLevel(localpb.ServiceLevel_SERVICE_LEVEL_EMBEDDED, peerstest.Handlers{
		Connect: func(context.Context, *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
			return &localpb.ConnectResponse{
				Alias:       "hostB",
				Fingerprint: fingerprint,
			}, nil
		},
	}))

	var got bytes.Buffer
	if err := RunPeerConnect(t.Context(), fixedSelector(path), "hostb.example:17443", "one-time-key", &got, false); err != nil {
		t.Fatalf("RunPeerConnect: %v", err)
	}
	want := "Paired the Broker of persistence directory " + path + " with hostB (" + strings.Repeat("cd", 32) + ").\n"
	if got.String() != want {
		t.Errorf("RunPeerConnect output = %q, want %q", got.String(), want)
	}
}

// TestRunPeerConnectLinkOutcome checks that RunPeerConnect reports a link that
// failed or is not up yet as ErrLinkNotEstablished after writing both lines,
// and leaves an established or unspecified link successful.
func TestRunPeerConnectLinkOutcome(t *testing.T) {
	fingerprint := bytes.Repeat([]byte{0xcd}, 32)
	cases := []struct {
		name       string
		outcome    localpb.ConnectLinkOutcome
		path       localpb.LinkPath
		relay      string
		detail     string
		wantErr    bool
		wantSecond string
	}{
		{
			name:       "established direct",
			outcome:    localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
			path:       localpb.LinkPath_LINK_PATH_DIRECT,
			wantSecond: "Link established, direct.\n",
		},
		{
			name:       "established through a relay",
			outcome:    localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
			path:       localpb.LinkPath_LINK_PATH_RELAYED,
			relay:      "relay.example.net:17444",
			wantSecond: "Link established through relay relay.example.net:17444.\n",
		},
		{
			name:       "failed",
			outcome:    localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
			detail:     "both Brokers consider themselves the dialer for this pair; pair again to fix the roles",
			wantErr:    true,
			wantSecond: "Link failed: both Brokers consider themselves the dialer for this pair; pair again to fix the roles.\n",
		},
		{
			name:       "not established yet",
			outcome:    localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
			detail:     "relay relay.example.net:17444 cannot join the connection at this time",
			wantErr:    true,
			wantSecond: "Link not established yet: relay relay.example.net:17444 cannot join the connection at this time; this Broker keeps trying, and peers broker list shows when it is up.\n",
		},
		{
			name:       "unspecified",
			wantSecond: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			resp := &localpb.ConnectResponse{
				Alias:        "hostB",
				Fingerprint:  fingerprint,
				LinkOutcome:  tc.outcome,
				LinkPath:     tc.path,
				RelayAddress: tc.relay,
				StatusDetail: tc.detail,
			}
			peerstest.Start(t, path, withLevel(localpb.ServiceLevel_SERVICE_LEVEL_USER, peerstest.Handlers{
				Connect: func(context.Context, *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
					return resp, nil
				},
			}))

			var got bytes.Buffer
			err := RunPeerConnect(t.Context(), fixedSelector(path), "hostb.example:17443", "one-time-key", &got, false)
			if tc.wantErr {
				if !errors.Is(err, ErrLinkNotEstablished) {
					t.Fatalf("RunPeerConnect error = %v, want ErrLinkNotEstablished", err)
				}
			} else if err != nil {
				t.Fatalf("RunPeerConnect: %v", err)
			}
			want := "Paired the user-level Broker with hostB (" + strings.Repeat("cd", 32) + ").\n" + tc.wantSecond
			if got.String() != want {
				t.Errorf("RunPeerConnect output = %q, want %q", got.String(), want)
			}
		})
	}
}

// TestRunPeerConnectRelayFailed checks that a pairing through a relay that
// failed at the relay reports the relay_failed code and the relay's own text.
func TestRunPeerConnectRelayFailed(t *testing.T) {
	path := peerstest.SocketPath(t)
	// The wording relayclient.Error gives for a relay that rejected the API key.
	const message = "relay rejected the API key: relay relay1 (relay.example:17444)"
	peerstest.Start(t, path, peerstest.Handlers{
		Connect: func(context.Context, *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
			return nil, peerstest.ErrorStatus(codes.Unavailable, &localpb.ErrorDetail{
				Code:        localpb.ErrorCode_ERROR_CODE_RELAY_FAILED,
				Message:     message,
				RelayReason: localpb.RelayFailureReason_RELAY_FAILURE_REASON_KEY_REJECTED,
			})
		},
	})

	var got bytes.Buffer
	err := RunPeerConnect(t.Context(), fixedSelector(path), "hostb.example:17443", "key", &got, false)
	if err == nil || err.Error() != "relay_failed: "+message {
		t.Fatalf("RunPeerConnect error = %v, want %q", err, "relay_failed: "+message)
	}
	if got.Len() != 0 {
		t.Errorf("RunPeerConnect wrote %q, want nothing", got.String())
	}
}

// TestRunPeerConnectJSON checks that with asJSON RunPeerConnect writes one
// document whose members other than format and level are the connect_broker
// result, for each link outcome, and returns ErrLinkNotEstablished after writing
// it when the link failed or is not up yet.
func TestRunPeerConnectJSON(t *testing.T) {
	fingerprint := bytes.Repeat([]byte{0xcd}, 32)
	level := localpb.ServiceLevel_SERVICE_LEVEL_USER
	cases := []struct {
		name        string
		outcome     localpb.ConnectLinkOutcome
		path        localpb.LinkPath
		relay       string
		detail      string
		wantOutcome string // overrides the tool result for an unknown enum
		wantPath    string
		wantErr     bool
	}{
		{
			name:    "established direct",
			outcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
			path:    localpb.LinkPath_LINK_PATH_DIRECT,
		},
		{
			name:    "established relayed",
			outcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
			path:    localpb.LinkPath_LINK_PATH_RELAYED,
			relay:   "relay.example:443",
		},
		{
			name:    "failed with a detail",
			outcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
			detail:  "both Brokers consider themselves the dialer for this pair; pair again to fix the roles",
			wantErr: true,
		},
		{
			name:    "not established without a detail",
			outcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
			wantErr: true,
		},
		{
			name:    "earlier release reports no outcome",
			outcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_UNSPECIFIED,
		},
		{
			name:        "unknown outcome and path are decimal strings",
			outcome:     localpb.ConnectLinkOutcome(99),
			path:        localpb.LinkPath(99),
			wantOutcome: "99",
			wantPath:    "99",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			resp := &localpb.ConnectResponse{
				Alias:        "hostB",
				Fingerprint:  fingerprint,
				ShownHost:    "hostb",
				LinkOutcome:  tc.outcome,
				LinkPath:     tc.path,
				RelayAddress: tc.relay,
				StatusDetail: tc.detail,
			}
			peerstest.Start(t, path, withLevel(level, peerstest.Handlers{
				Connect: func(context.Context, *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
					return resp, nil
				},
			}))

			var got bytes.Buffer
			err := RunPeerConnect(t.Context(), fixedSelector(path), "hostb.example:17443", "one-time-key", &got, true)
			if tc.wantErr {
				if !errors.Is(err, ErrLinkNotEstablished) {
					t.Fatalf("RunPeerConnect error = %v, want ErrLinkNotEstablished", err)
				}
			} else if err != nil {
				t.Fatalf("RunPeerConnect: %v", err)
			}

			if n := strings.Count(got.String(), "\n"); n != 1 {
				t.Fatalf("the document has %d newlines, want one: %q", n, got.String())
			}
			body := strings.TrimSuffix(got.String(), "\n")
			if !strings.HasPrefix(body, `{"format":1,`) {
				t.Errorf("the document does not start with format 1: %s", body)
			}
			var doc map[string]json.RawMessage
			if err := json.Unmarshal([]byte(body), &doc); err != nil {
				t.Fatalf("the document does not parse: %v\n%s", err, body)
			}
			if string(doc["format"]) != "1" {
				t.Errorf("format = %s, want 1", doc["format"])
			}
			if string(doc["level"]) != `"user"` {
				t.Errorf("level = %s, want user", doc["level"])
			}
			wantOut := mcpserver.ConnectBrokerOutOf(resp)
			if tc.wantOutcome != "" {
				wantOut.LinkOutcome = tc.wantOutcome
			}
			if tc.wantPath != "" {
				wantOut.LinkPath = tc.wantPath
			}
			want, err := json.Marshal(wantOut)
			if err != nil {
				t.Fatalf("marshal the tool result: %v", err)
			}
			var wantMap map[string]json.RawMessage
			if err := json.Unmarshal(want, &wantMap); err != nil {
				t.Fatalf("unmarshal the tool result: %v", err)
			}
			for k, v := range wantMap {
				if string(doc[k]) != string(v) {
					t.Errorf("member %q = %s, want %s", k, doc[k], v)
				}
			}
			if len(doc) != len(wantMap)+2 {
				t.Errorf("the document has %d members, want %d", len(doc), len(wantMap)+2)
			}
			if tc.wantOutcome != "" && string(doc["link_outcome"]) != fmt.Sprintf("%q", tc.wantOutcome) {
				t.Errorf("link_outcome = %s, want the decimal string %q", doc["link_outcome"], tc.wantOutcome)
			}
			if tc.wantPath != "" && string(doc["link_path"]) != fmt.Sprintf("%q", tc.wantPath) {
				t.Errorf("link_path = %s, want the decimal string %q", doc["link_path"], tc.wantPath)
			}
			if strings.Contains(got.String(), "one-time-key") {
				t.Errorf("the document carries the --key value: %q", got.String())
			}
			if tc.relay != "" && !strings.Contains(body, `"relay_address":"relay.example:443"`) {
				t.Errorf("the relayed document does not keep the relay port: %s", body)
			}
		})
	}
}

// TestRunPeerConnectJSONNoLevel checks that a Broker that reports no level gives
// a document without a level member.
func TestRunPeerConnectJSONNoLevel(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Connect: func(context.Context, *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
			return &localpb.ConnectResponse{Alias: "hostB"}, nil
		},
	})

	var got bytes.Buffer
	if err := RunPeerConnect(t.Context(), fixedSelector(path), "hostb.example:17443", "one-time-key", &got, true); err != nil {
		t.Fatalf("RunPeerConnect: %v", err)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal([]byte(strings.TrimSuffix(got.String(), "\n")), &doc); err != nil {
		t.Fatalf("the document does not parse: %v", err)
	}
	if _, ok := doc["level"]; ok {
		t.Errorf("the document carries a level: %q", got.String())
	}
}

// TestRunPeerConnectJSONRelayFailed checks that a pairing failure writes nothing
// to standard output with the unchanged error.
func TestRunPeerConnectJSONRelayFailed(t *testing.T) {
	path := peerstest.SocketPath(t)
	const message = "relay rejected the API key: relay relay1 (relay.example:17444)"
	peerstest.Start(t, path, peerstest.Handlers{
		Connect: func(context.Context, *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
			return nil, peerstest.ErrorStatus(codes.Unavailable, &localpb.ErrorDetail{
				Code:        localpb.ErrorCode_ERROR_CODE_RELAY_FAILED,
				Message:     message,
				RelayReason: localpb.RelayFailureReason_RELAY_FAILURE_REASON_KEY_REJECTED,
			})
		},
	})

	var got bytes.Buffer
	err := RunPeerConnect(t.Context(), fixedSelector(path), "hostb.example:17443", "key", &got, true)
	if err == nil || err.Error() != "relay_failed: "+message {
		t.Fatalf("RunPeerConnect error = %v, want %q", err, "relay_failed: "+message)
	}
	if got.Len() != 0 {
		t.Errorf("RunPeerConnect wrote %q, want nothing", got.String())
	}
}

// TestRunPeerDisconnect checks that the disconnect line names the Broker's level
// and the removed Broker, and the reference is sent to the Broker.
func TestRunPeerDisconnect(t *testing.T) {
	levels := []struct {
		name  string
		level localpb.ServiceLevel
		want  string
	}{
		{"user", localpb.ServiceLevel_SERVICE_LEVEL_USER, "Unpaired the user-level Broker from hostB.\n"},
		{"system", localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM, "Unpaired the system-level Broker from hostB.\n"},
		{"no level", localpb.ServiceLevel_SERVICE_LEVEL_UNSPECIFIED, "Unpaired the Broker from hostB.\n"},
	}
	for _, tc := range levels {
		t.Run(tc.name, func(t *testing.T) {
			path := peerstest.SocketPath(t)
			h := withLevel(tc.level, peerstest.Handlers{
				Disconnect: func(context.Context, *localpb.DisconnectRequest) (*localpb.DisconnectResponse, error) {
					return &localpb.DisconnectResponse{}, nil
				},
			})
			srv := peerstest.Start(t, path, h)

			var got bytes.Buffer
			if err := RunPeerDisconnect(t.Context(), fixedSelector(path), "hostB", &got); err != nil {
				t.Fatalf("RunPeerDisconnect: %v", err)
			}
			if got.String() != tc.want {
				t.Errorf("RunPeerDisconnect output = %q, want %q", got.String(), tc.want)
			}
			if req := requestOf[*localpb.DisconnectRequest](t, srv, "Disconnect"); req.GetBroker() != "hostB" {
				t.Errorf("Disconnect broker = %q, want %q", req.GetBroker(), "hostB")
			}
		})
	}
}

// TestRunPeerDisconnectEmbeddedBrokerPhrase checks that the disconnect line
// names the persistence directory of an embedded Broker by the socket path.
func TestRunPeerDisconnectEmbeddedBrokerPhrase(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, withLevel(localpb.ServiceLevel_SERVICE_LEVEL_EMBEDDED, peerstest.Handlers{
		Disconnect: func(context.Context, *localpb.DisconnectRequest) (*localpb.DisconnectResponse, error) {
			return &localpb.DisconnectResponse{}, nil
		},
	}))

	var got bytes.Buffer
	if err := RunPeerDisconnect(t.Context(), fixedSelector(path), "hostB", &got); err != nil {
		t.Fatalf("RunPeerDisconnect: %v", err)
	}
	want := fmt.Sprintf("Unpaired the Broker of persistence directory %s from hostB.\n", path)
	if got.String() != want {
		t.Errorf("RunPeerDisconnect output = %q, want %q", got.String(), want)
	}
}

// TestRunPeerDisconnectError checks that an unknown peer is described with its
// error code and the broker list command.
func TestRunPeerDisconnectError(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Disconnect: func(context.Context, *localpb.DisconnectRequest) (*localpb.DisconnectResponse, error) {
			return nil, peerstest.ErrorStatus(codes.NotFound, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
				Message: "no peer Broker has the alias or fingerprint \"hostZ\"",
			})
		},
	})

	var got bytes.Buffer
	err := RunPeerDisconnect(t.Context(), fixedSelector(path), "hostZ", &got)
	if err == nil {
		t.Fatal("RunPeerDisconnect returned nil, want an error")
	}
	if !strings.HasPrefix(err.Error(), "not_found: ") {
		t.Errorf("RunPeerDisconnect error = %q, want it to start with %q", err, "not_found: ")
	}
	if !strings.Contains(err.Error(), "`peers broker list`") {
		t.Errorf("RunPeerDisconnect error = %q, want the list command", err)
	}
	if got.Len() != 0 {
		t.Errorf("RunPeerDisconnect wrote %q, want nothing", got.String())
	}
}

// TestRunPeerDisconnectAmbiguous checks that an ambiguous reference surfaces
// every candidate label.
func TestRunPeerDisconnectAmbiguous(t *testing.T) {
	path := peerstest.SocketPath(t)
	const message = `"dup" names several Brokers: dup (` + "aaaa000000000000000000000000000000000000000000000000000000000001" + `), dup (` + "bbbb000000000000000000000000000000000000000000000000000000000002" + `)`
	peerstest.Start(t, path, peerstest.Handlers{
		Disconnect: func(context.Context, *localpb.DisconnectRequest) (*localpb.DisconnectResponse, error) {
			return nil, peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_AMBIGUOUS,
				Message: message,
			})
		},
	})

	var got bytes.Buffer
	err := RunPeerDisconnect(t.Context(), fixedSelector(path), "dup", &got)
	if err == nil {
		t.Fatal("RunPeerDisconnect returned nil, want an error")
	}
	for _, want := range []string{"ambiguous: ", "dup (aaaa", "dup (bbbb", "names several Brokers"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("RunPeerDisconnect error = %q, want it to contain %q", err, want)
		}
	}
	if got.Len() != 0 {
		t.Errorf("RunPeerDisconnect wrote %q, want nothing", got.String())
	}
}

// TestRunPeerListSelectorError checks that a selector failure is returned as
// cannot reach the Broker and nothing is written.
func TestRunPeerListSelectorError(t *testing.T) {
	const noBroker = "no Broker is available for this account"
	var got bytes.Buffer
	err := RunPeerList(t.Context(), func(context.Context) (string, Dialer, error) {
		return "", nil, errors.New(noBroker)
	}, &got, false)
	if want := "cannot reach the Broker: " + noBroker; err == nil || err.Error() != want {
		t.Fatalf("RunPeerList error = %v, want %q", err, want)
	}
	if got.Len() != 0 {
		t.Errorf("RunPeerList wrote %q, want nothing", got.String())
	}
}

// TestRunAuditCancel checks that RunAudit returns after its context is cancelled
// while the stream is still open.
func TestRunAuditCancel(t *testing.T) {
	path := peerstest.SocketPath(t)
	sent := make(chan struct{})
	events := sampleAuditEvents()[:1]
	peerstest.Start(t, path, peerstest.Handlers{
		Audit: func(_ *localpb.AuditRequest, stream localpb.Local_AuditServer) error {
			if err := stream.Send(events[0]); err != nil {
				return err
			}
			close(sent)
			<-stream.Context().Done()
			return nil
		},
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var got bytes.Buffer
	done := make(chan error, 1)
	go func() { done <- RunAudit(ctx, fixedSelector(path), 0, &got, false) }()

	select {
	case <-sent:
	case <-time.After(eventTimeout):
		t.Fatalf("the Audit handler did not send its event within %s", eventTimeout)
	}

	cancel()
	select {
	case err := <-done:
		_ = err
	case <-time.After(eventTimeout):
		t.Fatalf("RunAudit did not return within %s after the context was cancelled", eventTimeout)
	}
}

// TestRunCommandsReturnBrokerErrorsWithoutOutput checks that the config, pairing
// key, broker list, connect and disconnect commands report a permission or
// unavailable Broker error and write nothing.
func TestRunCommandsReturnBrokerErrorsWithoutOutput(t *testing.T) {
	kinds := []struct {
		name       string
		brokerErr  func() error
		wantPrefix string
	}{
		{
			name: "permission_denied",
			brokerErr: func() error {
				return peerstest.ErrorStatus(codes.PermissionDenied, &localpb.ErrorDetail{
					Code:    localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
					Message: "the test account may not perform this operation",
				})
			},
			wantPrefix: "permission_denied: ",
		},
		{
			name:       "unavailable",
			brokerErr:  func() error { return status.Error(codes.Unavailable, "the Broker is going away") },
			wantPrefix: "cannot reach the Broker: ",
		},
	}

	commands := []struct {
		name     string
		handlers func(err error) peerstest.Handlers
		run      func(ctx context.Context, sel Selector, w io.Writer) error
	}{
		{
			name: "config get",
			handlers: func(err error) peerstest.Handlers {
				return peerstest.Handlers{GetConfig: func(context.Context, *localpb.GetConfigRequest) (*localpb.GetConfigResponse, error) {
					return nil, err
				}}
			},
			run: func(ctx context.Context, sel Selector, w io.Writer) error {
				return RunConfigGet(ctx, sel, "directory.max_records", w, false, nil)
			},
		},
		{
			name: "config set",
			handlers: func(err error) peerstest.Handlers {
				return peerstest.Handlers{SetConfig: func(context.Context, *localpb.SetConfigRequest) (*localpb.SetConfigResponse, error) {
					return nil, err
				}}
			},
			run: func(ctx context.Context, sel Selector, w io.Writer) error {
				return RunConfigSet(ctx, sel, "directory.max_records", "900", w)
			},
		},
		{
			name: "key create",
			handlers: func(err error) peerstest.Handlers {
				return peerstest.Handlers{CreatePairingKey: func(context.Context, *localpb.CreatePairingKeyRequest) (*localpb.CreatePairingKeyResponse, error) {
					return nil, err
				}}
			},
			run: func(ctx context.Context, sel Selector, w io.Writer) error {
				return RunPairingKeyCreate(ctx, sel, 0, w, false)
			},
		},
		{
			name: "broker list",
			handlers: func(err error) peerstest.Handlers {
				return peerstest.Handlers{ListBrokers: func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
					return nil, err
				}}
			},
			run: func(ctx context.Context, sel Selector, w io.Writer) error {
				return RunPeerList(ctx, sel, w, false)
			},
		},
		{
			name: "broker connect",
			handlers: func(err error) peerstest.Handlers {
				return peerstest.Handlers{Connect: func(context.Context, *localpb.ConnectRequest) (*localpb.ConnectResponse, error) {
					return nil, err
				}}
			},
			run: func(ctx context.Context, sel Selector, w io.Writer) error {
				return RunPeerConnect(ctx, sel, "hostb.example:17443", "one-time-key", w, false)
			},
		},
		{
			name: "peer disconnect",
			handlers: func(err error) peerstest.Handlers {
				return peerstest.Handlers{Disconnect: func(context.Context, *localpb.DisconnectRequest) (*localpb.DisconnectResponse, error) {
					return nil, err
				}}
			},
			run: func(ctx context.Context, sel Selector, w io.Writer) error {
				return RunPeerDisconnect(ctx, sel, "hostB", w)
			},
		},
	}

	for _, cmd := range commands {
		for _, kind := range kinds {
			t.Run(cmd.name+"/"+kind.name, func(t *testing.T) {
				path := peerstest.SocketPath(t)
				peerstest.Start(t, path, cmd.handlers(kind.brokerErr()))

				var out bytes.Buffer
				err := cmd.run(t.Context(), fixedSelector(path), &out)
				if err == nil {
					t.Fatalf("%s returned nil for %s, want an error", cmd.name, kind.name)
				}
				if !strings.HasPrefix(err.Error(), kind.wantPrefix) {
					t.Errorf("%s error = %q, want it to start with %q", cmd.name, err, kind.wantPrefix)
				}
				if out.Len() != 0 {
					t.Errorf("%s wrote %q to the output writer, want nothing", cmd.name, out.String())
				}
			})
		}
	}
}

// stubLocalClient answers only the calls a case overrides. The embedded nil
// client makes an unexpected call panic instead of returning a zero answer.
type stubLocalClient struct {
	localpb.LocalClient
	level      localpb.ServiceLevel
	status     *localpb.StatusResponse
	statusErr  error
	auditErr   error
	list       *localpb.ListBrokersResponse
	listErr    error
	export     *localpb.ExportCardResponse
	exportErr  error
	add        *localpb.AddPeerResponse
	addErr     error
	exportCall int
	addCalls   int
	addReqs    []*localpb.AddPeerRequest
	redial     *localpb.RedialResponse
	redialErr  error
	redialFn   func(context.Context) (*localpb.RedialResponse, error)
	redialReqs []*localpb.RedialRequest
}

func (c *stubLocalClient) Hello(context.Context, *localpb.HelloRequest, ...grpc.CallOption) (*localpb.HelloResponse, error) {
	return &localpb.HelloResponse{ProtocolVersion: localpb.ProtocolVersion, Level: c.level}, nil
}

func (c *stubLocalClient) ExportCard(context.Context, *localpb.ExportCardRequest, ...grpc.CallOption) (*localpb.ExportCardResponse, error) {
	c.exportCall++
	return c.export, c.exportErr
}

func (c *stubLocalClient) AddPeer(_ context.Context, req *localpb.AddPeerRequest, _ ...grpc.CallOption) (*localpb.AddPeerResponse, error) {
	c.addCalls++
	c.addReqs = append(c.addReqs, req)
	return c.add, c.addErr
}

func (c *stubLocalClient) Redial(ctx context.Context, in *localpb.RedialRequest, _ ...grpc.CallOption) (*localpb.RedialResponse, error) {
	c.redialReqs = append(c.redialReqs, in)
	if c.redialFn != nil {
		return c.redialFn(ctx)
	}
	return c.redial, c.redialErr
}

func (c *stubLocalClient) Status(context.Context, *localpb.StatusRequest, ...grpc.CallOption) (*localpb.StatusResponse, error) {
	return c.status, c.statusErr
}

func (c *stubLocalClient) Audit(context.Context, *localpb.AuditRequest, ...grpc.CallOption) (grpc.ServerStreamingClient[localpb.AuditEvent], error) {
	return nil, c.auditErr
}

func (c *stubLocalClient) ListBrokers(context.Context, *localpb.ListBrokersRequest, ...grpc.CallOption) (*localpb.ListBrokersResponse, error) {
	return c.list, c.listErr
}

func stubSelector(t *testing.T, client localpb.LocalClient) Selector {
	t.Helper()
	return func(context.Context) (string, Dialer, error) {
		return "stub.sock", func() (*grpc.ClientConn, localpb.LocalClient, error) {
			cc, err := grpc.NewClient("unix://"+peerstest.SocketPath(t),
				grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return nil, nil, err
			}
			return cc, client, nil
		}, nil
	}
}

// TestRunCommandsSelectorError reports a selector failure with the shared prefix
// from every command and writes nothing.
func TestRunCommandsSelectorError(t *testing.T) {
	const noBroker = "no Broker is available for this account"
	sel := func(context.Context) (string, Dialer, error) {
		return "", nil, errors.New(noBroker)
	}
	want := "cannot reach the Broker: " + noBroker

	tests := []struct {
		name string
		run  func(w *bytes.Buffer) error
	}{
		{"RunStatus", func(w *bytes.Buffer) error { return RunStatus(t.Context(), sel, w, false) }},
		{"RunAudit", func(w *bytes.Buffer) error { return RunAudit(t.Context(), sel, 0, w, false) }},
		{"RunConfigGet", func(w *bytes.Buffer) error { return RunConfigGet(t.Context(), sel, "k", w, false, nil) }},
		{"RunConfigSet", func(w *bytes.Buffer) error { return RunConfigSet(t.Context(), sel, "k", "v", w) }},
		{"RunSetOnline", func(w *bytes.Buffer) error { return RunSetOnline(t.Context(), sel, true, w) }},
		{"RunPairingKeyCreate", func(w *bytes.Buffer) error { return RunPairingKeyCreate(t.Context(), sel, 0, w, false) }},
		{"RunPeerList", func(w *bytes.Buffer) error { return RunPeerList(t.Context(), sel, w, false) }},
		{"RunPeerConnect", func(w *bytes.Buffer) error {
			return RunPeerConnect(t.Context(), sel, "a", "k", w, false)
		}},
		{"RunPeerRedial", func(w *bytes.Buffer) error {
			return RunPeerRedial(t.Context(), sel, "b", w, false)
		}},
		{"RunPeerDisconnect", func(w *bytes.Buffer) error { return RunPeerDisconnect(t.Context(), sel, "b", w) }},
		{"PeerNames", func(*bytes.Buffer) error {
			_, err := PeerNames(t.Context(), sel)
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			err := tt.run(&out)
			if err == nil || err.Error() != want {
				t.Fatalf("%s error = %v, want %q", tt.name, err, want)
			}
			if out.Len() != 0 {
				t.Fatalf("%s wrote %q, want nothing", tt.name, out.String())
			}
		})
	}
}

// TestRunStatusReturnsWriteError returns the writer's error.
func TestRunStatusReturnsWriteError(t *testing.T) {
	client := &stubLocalClient{status: &localpb.StatusResponse{}}
	err := RunStatus(t.Context(), stubSelector(t, client), &failWriter{allow: 0}, false)
	if !errors.Is(err, errWriter) {
		t.Fatalf("RunStatus error = %v, want %v", err, errWriter)
	}
}

// TestRunAuditReturnsStreamStartError returns the Broker's error that refused the
// audit stream and writes nothing.
func TestRunAuditReturnsStreamStartError(t *testing.T) {
	client := &stubLocalClient{auditErr: status.Error(codes.Unavailable, "audit unavailable")}
	var out bytes.Buffer
	err := RunAudit(t.Context(), stubSelector(t, client), 0, &out, false)
	if err == nil || !strings.Contains(err.Error(), "audit unavailable") {
		t.Fatalf("RunAudit error = %v, want the Broker's message", err)
	}
	if out.Len() != 0 {
		t.Fatalf("RunAudit wrote %q, want nothing", out.String())
	}
}

// TestRunAuditReturnsWriteError returns the writer's error for an audit event.
func TestRunAuditReturnsWriteError(t *testing.T) {
	path := peerstest.SocketPath(t)
	event := sampleAuditEvents()[0]
	peerstest.Start(t, path, peerstest.Handlers{
		Audit: func(_ *localpb.AuditRequest, stream localpb.Local_AuditServer) error {
			return stream.Send(event)
		},
	})
	err := RunAudit(t.Context(), fixedSelector(path), 0, &failWriter{allow: 0}, false)
	if !errors.Is(err, errWriter) {
		t.Fatalf("RunAudit error = %v, want %v", err, errWriter)
	}
}

// TestRunPeerConnectReturnsWriteError returns the writer's error for the result
// line.
func TestRunPeerConnectReturnsWriteError(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.AdminHandlers())
	err := RunPeerConnect(t.Context(), fixedSelector(path), "peer", "key", &failWriter{allow: 0}, false)
	if !errors.Is(err, errWriter) {
		t.Fatalf("RunPeerConnect error = %v, want %v", err, errWriter)
	}
}

// TestPeerNamesReturnsListError returns the Broker's list failure and no names.
func TestPeerNamesReturnsListError(t *testing.T) {
	client := &stubLocalClient{listErr: status.Error(codes.Unavailable, "list unavailable")}
	names, err := PeerNames(t.Context(), stubSelector(t, client))
	if err == nil || !strings.Contains(err.Error(), "list unavailable") {
		t.Fatalf("PeerNames error = %v, want the Broker's message", err)
	}
	if names != nil {
		t.Fatalf("PeerNames = %v, want nil on error", names)
	}
}

// TestRunStatusReturnsDialerOpenError returns the dialer's error and writes
// nothing.
func TestRunStatusReturnsDialerOpenError(t *testing.T) {
	sel := func(context.Context) (string, Dialer, error) {
		return "stub.sock", func() (*grpc.ClientConn, localpb.LocalClient, error) {
			return nil, nil, errors.New("the dialer refused")
		}, nil
	}
	var out bytes.Buffer
	err := RunStatus(t.Context(), sel, &out, false)
	if err == nil || !strings.Contains(err.Error(), "the dialer refused") {
		t.Fatalf("RunStatus error = %v, want the dialer's error", err)
	}
	if out.Len() != 0 {
		t.Fatalf("RunStatus wrote %q, want nothing", out.String())
	}
}

// TestRunStatusJSONDiagnosticsOnly checks that the JSON run writes the document
// and still reports a diagnostics-only Broker.
func TestRunStatusJSONDiagnosticsOnly(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return &localpb.StatusResponse{
				CurrentVersion: "0.10.0",
				Degraded: &localpb.DegradedState{
					Level:  localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY,
					Reason: "broken",
					Fix:    "repair",
				},
			}, nil
		},
	})

	var got bytes.Buffer
	err := RunStatus(t.Context(), fixedSelector(path), &got, true)
	if !errors.Is(err, ErrDiagnosticsOnly) {
		t.Fatalf("RunStatus error = %v, want ErrDiagnosticsOnly", err)
	}
	const want = `{"format":1,"service":"broker","state":"running","version":"0.10.0","alias":"",` +
		`"advertised_addresses":[],` +
		`"degraded":{"level":"diagnostics_only","reason":"broken","fix":"repair"}}` + "\n"
	if got.String() != want {
		t.Errorf("document:\ngot  %s\nwant %s", got.String(), want)
	}
}

// TestRunStatusJSONWithoutDiagnosticsOnly checks the exit-0 JSON path: the
// document ends in one newline and RunStatus returns nil.
func TestRunStatusJSONWithoutDiagnosticsOnly(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, withLevel(localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM, peerstest.Handlers{
		Status: func(context.Context, *localpb.StatusRequest) (*localpb.StatusResponse, error) {
			return &localpb.StatusResponse{CurrentVersion: "0.10.0", Alias: "host-a"}, nil
		},
	}))

	var got bytes.Buffer
	if err := RunStatus(t.Context(), fixedSelector(path), &got, true); err != nil {
		t.Fatalf("RunStatus: %v", err)
	}
	if !strings.HasPrefix(got.String(), `{"format":1,"service":"broker","level":"system","state":"running"`) {
		t.Errorf("document = %s, want it to start with the format, service, level and state", got.String())
	}
	if n := strings.Count(got.String(), "\n"); n != 1 {
		t.Errorf("document holds %d newlines, want 1", n)
	}
}

// eventTimeout bounds a test's wait for an event that should arrive, so a wait
// that never completes fails instead of hanging.
const eventTimeout = 30 * time.Second

const cardTestFingerprint = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd"

// TestRunCardExportTextAndJSON checks that RunCardExport prints the card on one
// line by default and writes the card JSON document with asJSON.
func TestRunCardExportTextAndJSON(t *testing.T) {
	client := &stubLocalClient{
		level: localpb.ServiceLevel_SERVICE_LEVEL_USER,
		export: &localpb.ExportCardResponse{
			Card:        "pcard1.raw.sig",
			Fingerprint: cardTestFingerprint,
			Alias:       "hostA",
			Addresses: []*localpb.AdvertisedAddress{
				{Kind: "direct", Addr: "198.51.100.4:17443"},
			},
		},
	}
	sel := stubSelector(t, client)

	var got bytes.Buffer
	if err := RunCardExport(t.Context(), sel, &got, false); err != nil {
		t.Fatalf("RunCardExport: %v", err)
	}
	if want := "pcard1.raw.sig\n"; got.String() != want {
		t.Errorf("text output = %q, want %q", got.String(), want)
	}

	got.Reset()
	if err := RunCardExport(t.Context(), sel, &got, true); err != nil {
		t.Fatalf("RunCardExport --json: %v", err)
	}
	wantJSON := `{"format":1,"card":"pcard1.raw.sig","fingerprint":"` + cardTestFingerprint + `","alias":"hostA","addresses":[{"kind":"direct","addr":"198.51.100.4:17443"}]}` + "\n"
	if got.String() != wantJSON {
		t.Errorf("JSON output = %q, want %q", got.String(), wantJSON)
	}
	if client.exportCall != 2 {
		t.Errorf("ExportCard calls = %d, want 2", client.exportCall)
	}
}

// TestRunCardExportErrors checks the earlier-release text for Unimplemented and
// the described Broker error for any other failure, with nothing written.
func TestRunCardExportErrors(t *testing.T) {
	t.Run("unimplemented", func(t *testing.T) {
		client := &stubLocalClient{exportErr: status.Error(codes.Unimplemented, "method ExportCard not implemented")}
		var got bytes.Buffer
		err := RunCardExport(t.Context(), stubSelector(t, client), &got, false)
		if err == nil || err.Error() != earlierReleaseExportCard {
			t.Fatalf("RunCardExport error = %v, want %q", err, earlierReleaseExportCard)
		}
		if got.Len() != 0 {
			t.Errorf("RunCardExport wrote %q, want nothing", got.String())
		}
	})
	t.Run("refused", func(t *testing.T) {
		client := &stubLocalClient{exportErr: peerstest.ErrorStatus(codes.PermissionDenied, &localpb.ErrorDetail{
			Code:    localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
			Message: "permission denied: account alice cannot read the Broker configuration file /etc/peers/config.yaml",
		})}
		var got bytes.Buffer
		err := RunCardExport(t.Context(), stubSelector(t, client), &got, false)
		if err == nil || !strings.HasPrefix(err.Error(), "permission_denied: ") {
			t.Fatalf("RunCardExport error = %v, want a permission_denied error", err)
		}
		if got.Len() != 0 {
			t.Errorf("RunCardExport wrote %q, want nothing", got.String())
		}
	})
}

// TestRunPeerAddRequestAndText checks that RunPeerAdd sends the card and maps
// the role word to the local interface role, and prints the result lines.
func TestRunPeerAddRequestAndText(t *testing.T) {
	cases := []struct {
		role       string
		protoRole  localpb.PeerRole
		level      localpb.ServiceLevel
		wantHeader string
	}{
		{"dialer", localpb.PeerRole_PEER_ROLE_DIALER, localpb.ServiceLevel_SERVICE_LEVEL_USER, "Added hostB (" + cardTestFingerprint + ") as a peer of the user-level Broker; this side is the dialer.\n"},
		{"acceptor", localpb.PeerRole_PEER_ROLE_ACCEPTOR, localpb.ServiceLevel_SERVICE_LEVEL_SYSTEM, "Added hostB (" + cardTestFingerprint + ") as a peer of the system-level Broker; this side is the acceptor.\n"},
	}
	for _, tc := range cases {
		t.Run(tc.role, func(t *testing.T) {
			client := &stubLocalClient{
				level: tc.level,
				add: &localpb.AddPeerResponse{
					Fingerprint: cardTestFingerprint,
					Alias:       "hostB",
					Role:        tc.protoRole,
					Usable:      true,
				},
			}
			var got bytes.Buffer
			if err := RunPeerAdd(t.Context(), stubSelector(t, client), "pcard1.card.sig", tc.role, &got, false); err != nil {
				t.Fatalf("RunPeerAdd: %v", err)
			}
			if !strings.HasPrefix(got.String(), tc.wantHeader) {
				t.Errorf("output = %q, want it to start with %q", got.String(), tc.wantHeader)
			}
			if len(client.addReqs) != 1 {
				t.Fatalf("AddPeer requests = %d, want 1", len(client.addReqs))
			}
			if client.addReqs[0].GetCard() != "pcard1.card.sig" {
				t.Errorf("Card = %q, want pcard1.card.sig", client.addReqs[0].GetCard())
			}
			if client.addReqs[0].GetRole() != tc.protoRole {
				t.Errorf("Role = %v, want %v", client.addReqs[0].GetRole(), tc.protoRole)
			}
			if client.addReqs[0].GetAgentId() != "" {
				t.Errorf("AgentId = %q, want empty", client.addReqs[0].GetAgentId())
			}
		})
	}
}

// TestBrokerNameForAdd checks the dialer line's peer name: the alias when no
// other peer reports it, the 12-digit fingerprint prefix when another peer
// shares the alias, and the alias when ListBrokers fails.
func TestBrokerNameForAdd(t *testing.T) {
	otherFP := "abababababababababababababababababababababababababababababababab"
	cases := []struct {
		name    string
		resp    *localpb.AddPeerResponse
		list    *localpb.ListBrokersResponse
		listErr error
		want    string
	}{
		{
			name: "unique alias",
			resp: &localpb.AddPeerResponse{Fingerprint: cardTestFingerprint, Alias: "hostB"},
			list: &localpb.ListBrokersResponse{Brokers: []*localpb.BrokerInfo{
				{Alias: "hostB", Fingerprint: mustFPBytes(t), IsPeer: true},
				{Alias: "hostC", Fingerprint: []byte{0xab}, IsPeer: true},
			}},
			want: "hostB",
		},
		{
			name: "shared alias uses prefix",
			resp: &localpb.AddPeerResponse{Fingerprint: cardTestFingerprint, Alias: "hostB"},
			list: &localpb.ListBrokersResponse{Brokers: []*localpb.BrokerInfo{
				{Alias: "hostB", Fingerprint: mustFPBytes(t), IsPeer: true},
				{Alias: "hostB", Fingerprint: []byte(otherFP[:32]), IsPeer: true},
			}},
			want: "cdcdcdcdcdcd",
		},
		{
			name: "directory entry with same alias does not collide",
			resp: &localpb.AddPeerResponse{Fingerprint: cardTestFingerprint, Alias: "hostB"},
			list: &localpb.ListBrokersResponse{Brokers: []*localpb.BrokerInfo{
				{Alias: "hostB", Fingerprint: []byte{0xab}, IsPeer: false},
			}},
			want: "hostB",
		},
		{
			name: "empty alias yields prefix",
			resp: &localpb.AddPeerResponse{Fingerprint: cardTestFingerprint},
			want: "cdcdcdcdcdcd",
		},
		{
			name:    "list error falls back to alias",
			resp:    &localpb.AddPeerResponse{Fingerprint: cardTestFingerprint, Alias: "hostB"},
			listErr: errors.New("list failed"),
			want:    "hostB",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &stubLocalClient{list: tc.list, listErr: tc.listErr}
			if got := brokerNameForAdd(t.Context(), client, tc.resp); got != tc.want {
				t.Fatalf("brokerNameForAdd = %q, want %q", got, tc.want)
			}
		})
	}
}

// mustFPBytes returns the 32 fingerprint bytes of cardTestFingerprint.
func mustFPBytes(t *testing.T) []byte {
	t.Helper()
	b, err := hex.DecodeString(cardTestFingerprint)
	if err != nil {
		t.Fatalf("decode %s: %v", cardTestFingerprint, err)
	}
	return b
}

// TestRunPeerAddDialerLineSharedAlias checks that RunPeerAdd names the added
// peer by its fingerprint prefix in the dialer line when another peer reports
// the same alias.
func TestRunPeerAddDialerLineSharedAlias(t *testing.T) {
	client := &stubLocalClient{
		level: localpb.ServiceLevel_SERVICE_LEVEL_USER,
		add: &localpb.AddPeerResponse{
			Fingerprint: cardTestFingerprint,
			Alias:       "hostB",
			Role:        localpb.PeerRole_PEER_ROLE_DIALER,
			Usable:      true,
		},
		list: &localpb.ListBrokersResponse{Brokers: []*localpb.BrokerInfo{
			{Alias: "hostB", Fingerprint: []byte{0xab}, IsPeer: true},
		}},
	}
	var got bytes.Buffer
	if err := RunPeerAdd(t.Context(), stubSelector(t, client), "pcard1.card.sig", "dialer", &got, false); err != nil {
		t.Fatalf("RunPeerAdd: %v", err)
	}
	want := "peers broker connect cdcdcdcdcdcd dials it again."
	if !strings.Contains(got.String(), want) {
		t.Fatalf("RunPeerAdd output = %q, want it to contain %q", got.String(), want)
	}
}

// TestRunPeerAddJSON checks that RunPeerAdd with asJSON writes the document with
// the derived other_role.
func TestRunPeerAddJSON(t *testing.T) {
	client := &stubLocalClient{
		level: localpb.ServiceLevel_SERVICE_LEVEL_USER,
		add: &localpb.AddPeerResponse{
			Fingerprint: cardTestFingerprint,
			Alias:       "hostB",
			Role:        localpb.PeerRole_PEER_ROLE_DIALER,
			Replaced:    true,
			Usable:      false,
		},
	}
	var got bytes.Buffer
	if err := RunPeerAdd(t.Context(), stubSelector(t, client), "pcard1.card.sig", "dialer", &got, true); err != nil {
		t.Fatalf("RunPeerAdd --json: %v", err)
	}
	want := `{"format":1,"fingerprint":"` + cardTestFingerprint + `","alias":"hostB","role":"dialer","other_role":"acceptor","replaced":true,"usable":false}` + "\n"
	if got.String() != want {
		t.Errorf("JSON output = %q, want %q", got.String(), want)
	}
	if client.addCalls != 1 {
		t.Errorf("AddPeer calls = %d, want 1", client.addCalls)
	}
}

// TestRunPeerAddJSONAcceptorNoUsableAddress checks that RunPeerAdd with --json
// for an acceptor whose card holds no usable address writes usable false and no
// text line.
func TestRunPeerAddJSONAcceptorNoUsableAddress(t *testing.T) {
	client := &stubLocalClient{
		level: localpb.ServiceLevel_SERVICE_LEVEL_USER,
		add: &localpb.AddPeerResponse{
			Fingerprint: cardTestFingerprint,
			Alias:       "hostB",
			Role:        localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			Usable:      false,
		},
	}
	var got bytes.Buffer
	if err := RunPeerAdd(t.Context(), stubSelector(t, client), "pcard1.card.sig", "acceptor", &got, true); err != nil {
		t.Fatalf("RunPeerAdd --json: %v", err)
	}
	want := `{"format":1,"fingerprint":"` + cardTestFingerprint + `","alias":"hostB","role":"acceptor","other_role":"dialer","replaced":false,"usable":false}` + "\n"
	if got.String() != want {
		t.Errorf("JSON output = %q, want %q", got.String(), want)
	}
	if strings.Contains(got.String(), "No address in the card") {
		t.Errorf("JSON output = %q, want no text line", got.String())
	}
	if client.addCalls != 1 {
		t.Errorf("AddPeer calls = %d, want 1", client.addCalls)
	}
}

// TestRunPeerAddInvalidRole checks that a role word other than dialer or
// acceptor is an error naming it and reaches no Broker.
func TestRunPeerAddInvalidRole(t *testing.T) {
	client := &stubLocalClient{}
	selects := 0
	sel := func(context.Context) (string, Dialer, error) {
		selects++
		return "", nil, errors.New("the selector must not run")
	}
	var got bytes.Buffer
	err := RunPeerAdd(t.Context(), sel, "pcard1.card.sig", "bypass", &got, false)
	if err == nil || !strings.Contains(err.Error(), `"bypass"`) {
		t.Fatalf("RunPeerAdd error = %v, want it to name the role word", err)
	}
	if selects != 0 {
		t.Errorf("selector ran %d times, want 0", selects)
	}
	if client.addCalls != 0 {
		t.Errorf("AddPeer calls = %d, want 0", client.addCalls)
	}
	if got.Len() != 0 {
		t.Errorf("RunPeerAdd wrote %q, want nothing", got.String())
	}
}

// TestRunPeerAddErrors checks the Unimplemented, refused-card and permission
// errors: each leaves the standard output empty and names the reason.
func TestRunPeerAddErrors(t *testing.T) {
	t.Run("unimplemented", func(t *testing.T) {
		client := &stubLocalClient{addErr: status.Error(codes.Unimplemented, "method AddPeer not implemented")}
		var got bytes.Buffer
		err := RunPeerAdd(t.Context(), stubSelector(t, client), "pcard1.card.sig", "dialer", &got, false)
		if err == nil || err.Error() != earlierReleaseAddPeer {
			t.Fatalf("RunPeerAdd error = %v, want %q", err, earlierReleaseAddPeer)
		}
		if got.Len() != 0 {
			t.Errorf("RunPeerAdd wrote %q, want nothing", got.String())
		}
	})
	t.Run("refused card", func(t *testing.T) {
		client := &stubLocalClient{addErr: peerstest.ErrorStatus(codes.InvalidArgument, &localpb.ErrorDetail{
			Code:    localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			Message: "invalid card: signature does not verify",
		})}
		var got bytes.Buffer
		err := RunPeerAdd(t.Context(), stubSelector(t, client), "pcard1.bad.sig", "acceptor", &got, false)
		if err == nil || err.Error() != "invalid_argument: invalid card: signature does not verify" {
			t.Fatalf("RunPeerAdd error = %v, want the Broker's reason", err)
		}
		if got.Len() != 0 {
			t.Errorf("RunPeerAdd wrote %q, want nothing", got.String())
		}
	})
	t.Run("permission denied", func(t *testing.T) {
		client := &stubLocalClient{addErr: peerstest.ErrorStatus(codes.PermissionDenied, &localpb.ErrorDetail{
			Code:    localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
			Message: "permission denied: account alice cannot write the Broker configuration file /etc/peers/config.yaml",
		})}
		var got bytes.Buffer
		err := RunPeerAdd(t.Context(), stubSelector(t, client), "pcard1.card.sig", "dialer", &got, false)
		if err == nil || !strings.HasPrefix(err.Error(), "permission_denied: ") {
			t.Fatalf("RunPeerAdd error = %v, want a permission_denied error", err)
		}
		if got.Len() != 0 {
			t.Errorf("RunPeerAdd wrote %q, want nothing", got.String())
		}
	})
}

// TestRunPeerRedial checks that RunPeerRedial sends the peer name to the
// Broker and writes the one line for each outcome and role, returning
// ErrLinkNotEstablished when the link failed or is not up yet.
func TestRunPeerRedial(t *testing.T) {
	fingerprint := bytes.Repeat([]byte{0xcd}, 32)
	cases := []struct {
		name    string
		resp    *localpb.RedialResponse
		want    string
		wantErr bool
	}{
		{
			name: "established direct",
			resp: &localpb.RedialResponse{
				Alias:       "hostB",
				Fingerprint: fingerprint,
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:    localpb.LinkPath_LINK_PATH_DIRECT,
				Role:        localpb.PeerRole_PEER_ROLE_DIALER,
			},
			want: "Link established, direct.\n",
		},
		{
			name: "established through a relay",
			resp: &localpb.RedialResponse{
				Alias:        "hostB",
				Fingerprint:  fingerprint,
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
				RelayAddress: "relay.example.net:17444",
				Role:         localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			},
			want: "Link established through relay relay.example.net:17444.\n",
		},
		{
			name: "established through a relay on the default port",
			resp: &localpb.RedialResponse{
				Alias:        "hostB",
				Fingerprint:  fingerprint,
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
				RelayAddress: "relay.example.net:443",
			},
			want: "Link established through relay relay.example.net.\n",
		},
		{
			name: "failed with a detail",
			resp: &localpb.RedialResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
				StatusDetail: "both Brokers consider themselves the dialer for this pair; pair again to fix the roles",
			},
			want:    "Link failed: both Brokers consider themselves the dialer for this pair; pair again to fix the roles.\n",
			wantErr: true,
		},
		{
			name: "failed without a detail",
			resp: &localpb.RedialResponse{
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
			},
			want:    "Link failed.\n",
			wantErr: true,
		},
		{
			name: "not established dialer",
			resp: &localpb.RedialResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
				StatusDetail: "none of its addresses could be reached",
				Role:         localpb.PeerRole_PEER_ROLE_DIALER,
			},
			want:    "Link not established yet: none of its addresses could be reached; this Broker keeps trying, and peers broker list shows when it is up.\n",
			wantErr: true,
		},
		{
			name: "not established dialer without a detail",
			resp: &localpb.RedialResponse{
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
				Role:        localpb.PeerRole_PEER_ROLE_DIALER,
			},
			want:    "Link not established yet; this Broker keeps trying, and peers broker list shows when it is up.\n",
			wantErr: true,
		},
		{
			name: "not established acceptor",
			resp: &localpb.RedialResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
				StatusDetail: "none of its addresses could be reached",
				Role:         localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			},
			want:    "Link not established yet: none of its addresses could be reached; this Broker tries twice more within 2 minutes, and the link returns when the peer connects.\n",
			wantErr: true,
		},
		{
			name: "not established acceptor without a detail",
			resp: &localpb.RedialResponse{
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
				Role:        localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			},
			want:    "Link not established yet; this Broker tries twice more within 2 minutes, and the link returns when the peer connects.\n",
			wantErr: true,
		},
		{
			name: "not established unspecified role takes the dialer line",
			resp: &localpb.RedialResponse{
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
				StatusDetail: "none of its addresses could be reached",
			},
			want:    "Link not established yet: none of its addresses could be reached; this Broker keeps trying, and peers broker list shows when it is up.\n",
			wantErr: true,
		},
		{
			name: "unspecified outcome writes nothing",
			resp: &localpb.RedialResponse{},
			want: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &stubLocalClient{redial: tc.resp}
			var got bytes.Buffer
			err := RunPeerRedial(t.Context(), stubSelector(t, client), "hostB", &got, false)
			if tc.wantErr {
				if !errors.Is(err, ErrLinkNotEstablished) {
					t.Fatalf("RunPeerRedial error = %v, want ErrLinkNotEstablished", err)
				}
			} else if err != nil {
				t.Fatalf("RunPeerRedial: %v", err)
			}
			if got.String() != tc.want {
				t.Errorf("RunPeerRedial output = %q, want %q", got.String(), tc.want)
			}
			if len(client.redialReqs) != 1 {
				t.Fatalf("Redial called %d times, want 1", len(client.redialReqs))
			}
			if req := client.redialReqs[0]; req.GetBroker() != "hostB" {
				t.Errorf("Redial broker = %q, want hostB", req.GetBroker())
			}
		})
	}
}

// TestRunPeerRedialNoUnaryTimeout checks that RunPeerRedial calls the Broker
// without a deadline of its own.
func TestRunPeerRedialNoUnaryTimeout(t *testing.T) {
	hasDeadline := true
	client := &stubLocalClient{redialFn: func(ctx context.Context) (*localpb.RedialResponse, error) {
		_, hasDeadline = ctx.Deadline()
		return &localpb.RedialResponse{
			LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
			LinkPath:    localpb.LinkPath_LINK_PATH_DIRECT,
		}, nil
	}}
	var got bytes.Buffer
	if err := RunPeerRedial(t.Context(), stubSelector(t, client), "hostB", &got, false); err != nil {
		t.Fatalf("RunPeerRedial: %v", err)
	}
	if hasDeadline {
		t.Fatal("RunPeerRedial gave the Redial call a deadline, want none")
	}
}

// TestRunPeerRedialJSON checks that with asJSON RunPeerRedial writes the
// connect_broker document without shown_host or role, keeping a relay port, and
// returns ErrLinkNotEstablished after writing it when the link is not up.
func TestRunPeerRedialJSON(t *testing.T) {
	fingerprint := bytes.Repeat([]byte{0xcd}, 32)
	cases := []struct {
		name    string
		resp    *localpb.RedialResponse
		wantErr bool
	}{
		{
			name: "established direct",
			resp: &localpb.RedialResponse{
				Alias:       "hostB",
				Fingerprint: fingerprint,
				LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:    localpb.LinkPath_LINK_PATH_DIRECT,
				Role:        localpb.PeerRole_PEER_ROLE_DIALER,
			},
		},
		{
			name: "established relayed on 443",
			resp: &localpb.RedialResponse{
				Alias:        "hostB",
				Fingerprint:  fingerprint,
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
				LinkPath:     localpb.LinkPath_LINK_PATH_RELAYED,
				RelayAddress: "relay.example:443",
				Role:         localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			},
		},
		{
			name: "not established",
			resp: &localpb.RedialResponse{
				Alias:        "hostB",
				Fingerprint:  fingerprint,
				LinkOutcome:  localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED,
				StatusDetail: "none of its addresses could be reached",
				Role:         localpb.PeerRole_PEER_ROLE_ACCEPTOR,
			},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &stubLocalClient{level: localpb.ServiceLevel_SERVICE_LEVEL_USER, redial: tc.resp}
			var got bytes.Buffer
			err := RunPeerRedial(t.Context(), stubSelector(t, client), "hostB", &got, true)
			if tc.wantErr {
				if !errors.Is(err, ErrLinkNotEstablished) {
					t.Fatalf("RunPeerRedial error = %v, want ErrLinkNotEstablished", err)
				}
			} else if err != nil {
				t.Fatalf("RunPeerRedial: %v", err)
			}
			if n := strings.Count(got.String(), "\n"); n != 1 {
				t.Fatalf("the document has %d newlines, want one: %q", n, got.String())
			}
			body := strings.TrimSuffix(got.String(), "\n")
			var doc map[string]json.RawMessage
			if err := json.Unmarshal([]byte(body), &doc); err != nil {
				t.Fatalf("the document does not parse: %v\n%s", err, body)
			}
			if string(doc["format"]) != "1" {
				t.Errorf("format = %s, want 1", doc["format"])
			}
			if string(doc["level"]) != `"user"` {
				t.Errorf("level = %s, want user", doc["level"])
			}
			if _, ok := doc["shown_host"]; ok {
				t.Errorf("the document carries shown_host: %s", body)
			}
			if _, ok := doc["role"]; ok {
				t.Errorf("the document carries role: %s", body)
			}
			want := mcpserver.RedialBrokerOutOf(tc.resp)
			wantBytes, err := json.Marshal(want)
			if err != nil {
				t.Fatalf("marshal the tool result: %v", err)
			}
			var wantMap map[string]json.RawMessage
			if err := json.Unmarshal(wantBytes, &wantMap); err != nil {
				t.Fatalf("unmarshal the tool result: %v", err)
			}
			for k, v := range wantMap {
				if string(doc[k]) != string(v) {
					t.Errorf("member %q = %s, want %s", k, doc[k], v)
				}
			}
			if len(doc) != len(wantMap)+2 {
				t.Errorf("the document has %d members, want %d", len(doc), len(wantMap)+2)
			}
			if tc.resp.GetLinkPath() == localpb.LinkPath_LINK_PATH_RELAYED && !strings.Contains(body, `"relay_address":"relay.example:443"`) {
				t.Errorf("the relayed document does not keep the relay port: %s", body)
			}
		})
	}
}

// TestRunPeerRedialErrors checks that a Broker error is described with its code
// name and writes nothing, and that an unimplemented Redial names the earlier
// release.
func TestRunPeerRedialErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "not found",
			err: peerstest.ErrorStatus(codes.NotFound, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
				Message: `no peer Broker has the alias or fingerprint "nosuchpeer"`,
			}),
			want: `not_found: no peer Broker has the alias or fingerprint "nosuchpeer"`,
		},
		{
			name: "ambiguous",
			err: peerstest.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_AMBIGUOUS,
				Message: "dup names several Brokers: dup (0303), dup (0404)",
			}),
			want: "ambiguous: dup names several Brokers: dup (0303), dup (0404)",
		},
		{
			name: "peer unreachable",
			err: peerstest.ErrorStatus(codes.Unavailable, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE,
				Message: "no address of hostB is known to this Broker; the link returns when hostB connects to it",
			}),
			want: "peer_unreachable: no address of hostB is known to this Broker; the link returns when hostB connects to it",
		},
		{
			name: "permission denied",
			err: peerstest.ErrorStatus(codes.PermissionDenied, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
				Message: "permission denied: account alice cannot write the Broker configuration file /etc/peers/config.yaml",
			}),
			want: "permission_denied: permission denied: account alice cannot write the Broker configuration file /etc/peers/config.yaml",
		},
		{
			name: "unimplemented",
			err:  status.Error(codes.Unimplemented, "method Redial not implemented"),
			want: "the running Broker is of an earlier release and cannot redial; update it with peers update and run the command again",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &stubLocalClient{redialErr: tc.err}
			var got bytes.Buffer
			err := RunPeerRedial(t.Context(), stubSelector(t, client), "hostB", &got, false)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("RunPeerRedial error = %v, want %q", err, tc.want)
			}
			if got.Len() != 0 {
				t.Errorf("RunPeerRedial wrote %q, want nothing", got.String())
			}
		})
	}
}

// TestRunPeerRedialReturnsWriteError returns the writer's error for the result
// line.
func TestRunPeerRedialReturnsWriteError(t *testing.T) {
	client := &stubLocalClient{redial: &localpb.RedialResponse{
		LinkOutcome: localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED,
		LinkPath:    localpb.LinkPath_LINK_PATH_DIRECT,
	}}
	err := RunPeerRedial(t.Context(), stubSelector(t, client), "hostB", &failWriter{allow: 0}, false)
	if !errors.Is(err, errWriter) {
		t.Fatalf("RunPeerRedial error = %v, want %v", err, errWriter)
	}
}
