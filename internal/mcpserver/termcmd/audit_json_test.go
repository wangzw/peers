package termcmd

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/peers/peerstest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// specialDetail holds a Unicode line separator and a control character, so the
// golden document checks that they round-trip through a decoder and stay escaped
// in the raw bytes.
var specialDetail = "line" + string(rune(0x2028)) + "sep" + string(rune(0x01)) + "end"

// goldenAuditEvents returns the events of the golden audit document: a full
// event with a merged count and a secret old value, and a minimal event with
// time and event only.
func goldenAuditEvents(t *testing.T) []*localpb.AuditEvent {
	t.Helper()
	start, err := time.Parse(time.RFC3339, "2026-11-18T10:00:00Z")
	if err != nil {
		t.Fatalf("parse time: %v", err)
	}
	return []*localpb.AuditEvent{
		{
			Time:     timestamppb.New(start),
			Event:    localpb.AuditEventKind_AUDIT_EVENT_KIND_CONFIG_SET,
			Actor:    "root",
			Account:  "alice",
			Peer:     &localpb.PeerRef{Alias: "peerA", Fingerprint: []byte{0xab, 0xcd}},
			Target:   &localpb.TargetRef{Address: "hostA.bob/bob-1", Account: "bob"},
			Key:      "broker.alias",
			OldValue: secretValue(true),
			NewValue: stringValue("hostB"),
			Count:    3,
			Detail:   specialDetail,
		},
		{
			Time:  timestamppb.New(start.Add(time.Minute)),
			Event: localpb.AuditEventKind_AUDIT_EVENT_KIND_LINK_UP,
		},
	}
}

// TestRunAuditJSONGolden checks the streamed document's members, the merged
// count, the secret old value and that a control character and U+2028 in the
// detail round-trip through a decoder and stay escaped in the raw bytes.
func TestRunAuditJSONGolden(t *testing.T) {
	path := peerstest.SocketPath(t)
	events := goldenAuditEvents(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Audit: func(_ *localpb.AuditRequest, stream localpb.Local_AuditServer) error {
			for _, ev := range events {
				if err := stream.Send(ev); err != nil {
					return err
				}
			}
			return nil
		},
	})

	var got bytes.Buffer
	if err := RunAudit(t.Context(), fixedSelector(path), 0, &got, true); err != nil {
		t.Fatalf("RunAudit: %v", err)
	}
	raw := got.String()
	if !strings.HasPrefix(raw, `{"format":1,"events":[`) {
		t.Fatalf("output = %q, want the opening document prefix", raw)
	}
	if !strings.HasSuffix(raw, "]}\n") {
		t.Fatalf("output = %q, want the closing brackets and newline", raw)
	}
	if strings.Count(raw, "\n") != 1 {
		t.Errorf("output has %d newlines, want one", strings.Count(raw, "\n"))
	}
	for _, escaped := range []string{"\\u0001", "\\u2028"} {
		if !strings.Contains(raw, escaped) {
			t.Errorf("output = %q, want it to contain %q", raw, escaped)
		}
	}

	var doc struct {
		Format int              `json:"format"`
		Events []map[string]any `json:"events"`
	}
	if err := json.Unmarshal(got.Bytes(), &doc); err != nil {
		t.Fatalf("decode document: %v", err)
	}
	if doc.Format != 1 {
		t.Errorf("format = %d, want 1", doc.Format)
	}
	if len(doc.Events) != 2 {
		t.Fatalf("events = %d, want 2", len(doc.Events))
	}

	first := doc.Events[0]
	wantScalars := map[string]any{
		"time":    "2026-11-18T10:00:00Z",
		"event":   "config_set",
		"actor":   "root",
		"account": "alice",
		"key":     "broker.alias",
		"count":   float64(3),
		"detail":  specialDetail,
	}
	for name, want := range wantScalars {
		if first[name] != want {
			t.Errorf("event[0].%s = %#v, want %#v", name, first[name], want)
		}
	}
	peer, ok := first["peer"].(map[string]any)
	if !ok {
		t.Fatalf("event[0].peer = %#v, want an object", first["peer"])
	}
	if peer["alias"] != "peerA" || peer["fingerprint"] != "abcd" {
		t.Errorf("event[0].peer = %#v, want alias peerA and fingerprint abcd", peer)
	}
	target, ok := first["target"].(map[string]any)
	if !ok || target["address"] != "hostA.bob/bob-1" || target["account"] != "bob" {
		t.Errorf("event[0].target = %#v, want the local agent and its account", first["target"])
	}
	oldValue, ok := first["old_value"].(map[string]any)
	if !ok {
		t.Fatalf("event[0].old_value = %#v, want an object", first["old_value"])
	}
	if oldValue["type"] != "secret" || oldValue["set"] != true {
		t.Errorf("event[0].old_value = %#v, want a secret that is set", oldValue)
	}
	if _, hasValue := oldValue["value"]; hasValue {
		t.Errorf("event[0].old_value = %#v, want no value member", oldValue)
	}
	newValue, ok := first["new_value"].(map[string]any)
	if !ok {
		t.Fatalf("event[0].new_value = %#v, want an object", first["new_value"])
	}
	if newValue["type"] != "string" || newValue["value"] != "hostB" {
		t.Errorf("event[0].new_value = %#v, want the string hostB", newValue)
	}

	second := doc.Events[1]
	if len(second) != 2 || second["time"] != "2026-11-18T10:01:00Z" || second["event"] != "link_up" {
		t.Errorf("event[1] = %#v, want only time and event link_up", second)
	}
}

// TestRunAuditJSONEmptyStream checks that the end of an empty stream writes an
// empty events array.
func TestRunAuditJSONEmptyStream(t *testing.T) {
	path := peerstest.SocketPath(t)
	peerstest.Start(t, path, peerstest.Handlers{
		Audit: func(*localpb.AuditRequest, localpb.Local_AuditServer) error { return nil },
	})

	var got bytes.Buffer
	if err := RunAudit(t.Context(), fixedSelector(path), 0, &got, true); err != nil {
		t.Fatalf("RunAudit: %v", err)
	}
	if want := `{"format":1,"events":[]}` + "\n"; got.String() != want {
		t.Errorf("output = %q, want %q", got.String(), want)
	}
}

// TestRunAuditJSONPermissionDenied checks that a denial before the first event
// writes nothing.
func TestRunAuditJSONPermissionDenied(t *testing.T) {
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
	err := RunAudit(t.Context(), fixedSelector(path), 0, &got, true)
	if err == nil || !strings.HasPrefix(err.Error(), "permission_denied: ") {
		t.Fatalf("RunAudit error = %v, want a permission_denied error", err)
	}
	if got.Len() != 0 {
		t.Errorf("RunAudit wrote %q, want nothing", got.String())
	}
}

// TestRunAuditJSONErrorAfterEvents checks that a stream error after events
// leaves a truncated document and returns the error.
func TestRunAuditJSONErrorAfterEvents(t *testing.T) {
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
	err := RunAudit(t.Context(), fixedSelector(path), 0, &got, true)
	if err == nil {
		t.Fatal("RunAudit returned nil, want an error")
	}
	raw := got.String()
	if !strings.HasPrefix(raw, `{"format":1,"events":[{"time":`) {
		t.Errorf("output = %q, want the opening and the first event", raw)
	}
	if strings.HasSuffix(raw, "]}\n") {
		t.Errorf("output = %q, want a truncated document with no closing brackets", raw)
	}
}

// TestRunAuditJSONLimit checks that --limit still gives the newest n events,
// oldest first, in the JSON document.
func TestRunAuditJSONLimit(t *testing.T) {
	path := peerstest.SocketPath(t)
	events := sampleAuditEvents()
	const limit = 2
	peerstest.Start(t, path, peerstest.Handlers{
		Audit: func(req *localpb.AuditRequest, stream localpb.Local_AuditServer) error {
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
	if err := RunAudit(t.Context(), fixedSelector(path), limit, &got, true); err != nil {
		t.Fatalf("RunAudit: %v", err)
	}
	var doc struct {
		Events []map[string]any `json:"events"`
	}
	if err := json.Unmarshal(got.Bytes(), &doc); err != nil {
		t.Fatalf("decode document: %v", err)
	}
	if len(doc.Events) != limit {
		t.Fatalf("events = %d, want %d", len(doc.Events), limit)
	}
	if doc.Events[0]["actor"] != "actor3" || doc.Events[1]["actor"] != "actor4" {
		t.Errorf("events = %v, want the newest two in oldest-first order", doc.Events)
	}
}

// TestRunAuditJSONStreamsAsEventsArrive checks that an event reaches the writer
// before the stream ends, so the writer holds no event list.
func TestRunAuditJSONStreamsAsEventsArrive(t *testing.T) {
	path := peerstest.SocketPath(t)
	events := sampleAuditEvents()[:2]
	firstWritten := make(chan struct{})
	release := make(chan struct{})
	peerstest.Start(t, path, peerstest.Handlers{
		Audit: func(_ *localpb.AuditRequest, stream localpb.Local_AuditServer) error {
			if err := stream.Send(events[0]); err != nil {
				return err
			}
			<-release
			return stream.Send(events[1])
		},
	})

	w := &notifyWriter{
		needle: []byte(`"event":"config_set"`),
		notify: firstWritten,
	}
	done := make(chan error, 1)
	go func() { done <- RunAudit(t.Context(), fixedSelector(path), 0, w, true) }()

	select {
	case <-firstWritten:
	case <-time.After(eventTimeout):
		t.Fatal("the first event was not written before the stream ended")
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RunAudit: %v", err)
		}
	case <-time.After(eventTimeout):
		t.Fatal("RunAudit did not return after the stream ended")
	}
	if !strings.HasSuffix(w.String(), "]}\n") {
		t.Errorf("output = %q, want the closing brackets", w.String())
	}
}

// notifyWriter records writes and signals once it has seen needle, so a test can
// observe an event before the stream ends.
type notifyWriter struct {
	mu     sync.Mutex
	buf    bytes.Buffer
	needle []byte
	notify chan struct{}
	once   sync.Once
}

func (w *notifyWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	n, err := w.buf.Write(p)
	seen := bytes.Contains(w.buf.Bytes(), w.needle)
	w.mu.Unlock()
	if seen {
		w.once.Do(func() { close(w.notify) })
	}
	return n, err
}

func (w *notifyWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}
