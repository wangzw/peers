package peers

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	sessionTestBaseMs    = int64(1_700_000_000_000)
	sessionTestValidPID  = 4242
	sessionTestSessionID = "session-1"
)

func sessionTestBaseTime() time.Time { return time.UnixMilli(sessionTestBaseMs).UTC() }

func sessionTestValidReport() SessionReport {
	return SessionReport{
		PID:       sessionTestValidPID,
		StartedAt: sessionTestBaseTime(),
		SessionID: sessionTestSessionID,
	}
}

func sessionTestWith(f func(*SessionReport)) SessionReport {
	r := sessionTestValidReport()
	f(&r)
	return r
}

func sessionTestMemory() *SessionValue {
	return &SessionValue{
		SessionID: sessionTestSessionID,
		Name:      "bot",
		Topics:    []Topic{{Name: "t1", Public: true, Description: "first"}},
		UpdatedAt: sessionTestBaseTime(),
	}
}

func sessionTestMemoryWith(f func(*SessionValue)) *SessionValue {
	v := sessionTestMemory()
	f(v)
	return v
}

func assertSessionLocalError(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("error = nil, want %q", want)
	}
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("error %v is not an *Error", err)
	}
	if e.Code != CodeInvalidArgument {
		t.Fatalf("error code = %v, want invalid_argument", e.Code)
	}
	if e.Message != want {
		t.Fatalf("error message = %q, want %q", e.Message, want)
	}
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("error %v does not match ErrInvalidArgument", err)
	}
}

type sessionReportCheck struct {
	name    string
	report  SessionReport
	memory  *SessionValue
	proc    *sessionProcess
	wantErr string
}

func runSessionReportChecks(t *testing.T, cases []sessionReportCheck) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkSessionReport(tc.report, tc.memory, tc.proc)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("checkSessionReport() = %v, want nil", err)
				}
				return
			}
			assertSessionLocalError(t, err, tc.wantErr)
		})
	}
}

type sessionMemoryCase struct {
	name    string
	memory  *SessionValue
	wantErr string
}

func sessionMemoryTestCases() []sessionMemoryCase {
	return []sessionMemoryCase{
		{"nil", nil, ""},
		{"valid", sessionTestMemory(), ""},
		{"minimum session id", sessionTestMemoryWith(func(v *SessionValue) { v.SessionID = "s" }), ""},
		{"256 bytes", sessionTestMemoryWith(func(v *SessionValue) { v.SessionID = strings.Repeat("m", 256) }), ""},
		{"empty session id", sessionTestMemoryWith(func(v *SessionValue) { v.SessionID = "" }), rememberedSessionIDText},
		{"257 bytes", sessionTestMemoryWith(func(v *SessionValue) { v.SessionID = strings.Repeat("m", 257) }), rememberedSessionIDText},
		{"invalid UTF-8", sessionTestMemoryWith(func(v *SessionValue) { v.SessionID = "m\xff" }), rememberedSessionIDText},
		{"control character", sessionTestMemoryWith(func(v *SessionValue) { v.SessionID = "m\x00" }), rememberedSessionIDText},
		{"delete control character", sessionTestMemoryWith(func(v *SessionValue) { v.SessionID = "m\x7f" }), rememberedSessionIDText},
		{"C1 control character", sessionTestMemoryWith(func(v *SessionValue) { v.SessionID = "m\u0085" }), rememberedSessionIDText},
		{"format character", sessionTestMemoryWith(func(v *SessionValue) { v.SessionID = "m" + string(rune(0x200b)) }), rememberedSessionIDText},
	}
}

// TestSessionTexts checks that every session text constant matches the contract
// byte for byte.
func TestSessionTexts(t *testing.T) {
	cases := []struct {
		name string
		got  string
		want string
	}{
		{"session id", sessionIDText, "the session id must be 1 to 256 bytes of UTF-8 without control or format characters"},
		{"earlier session id", earlierSessionIDText, "the earlier session id must be 1 to 256 bytes of UTF-8 without control or format characters"},
		{"remembered session id", rememberedSessionIDText, "the remembered session id must be 1 to 256 bytes of UTF-8 without control or format characters"},
		{"process id and start time", sessionProcessText, "the session report must give a positive process id and start time"},
		{"same process", sessionSameProcessText, "every registration of this agent must report the same process"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Fatalf("text = %q, want %q", tc.got, tc.want)
			}
		})
	}
}

// TestSessionErrorConstructors checks that the session error constructors carry
// the SDK's texts and are invalid_argument errors.
func TestSessionErrorConstructors(t *testing.T) {
	cases := []struct {
		name string
		err  *Error
		want string
	}{
		{"session with topics", errSessionWithTopics(), "an agent registered with its session takes its topics from the Broker; give it no topics to join"},
		{"memory without session", errMemoryWithoutSession(), "an agent registered without its session takes no session memory"},
		{"not session bound", errNotSessionBound(), "this agent was registered without its session"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.err.Code != CodeInvalidArgument {
				t.Fatalf("code = %v, want invalid_argument", tc.err.Code)
			}
			if !errors.Is(tc.err, ErrInvalidArgument) {
				t.Fatalf("error %v does not match ErrInvalidArgument", tc.err)
			}
			if got, want := tc.err.Error(), "invalid_argument: "+tc.want; got != want {
				t.Fatalf("error = %q, want %q", got, want)
			}
		})
	}

	t.Run("session failed", func(t *testing.T) {
		for _, cause := range []any{"boom", errors.New("boom")} {
			err := errSessionFailed(cause)
			if err.Code != CodeInvalidArgument {
				t.Fatalf("cause %v: code = %v, want invalid_argument", cause, err.Code)
			}
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("cause %v: error %v does not match ErrInvalidArgument", cause, err)
			}
			if got, want := err.Message, "the session report could not be made: boom"; got != want {
				t.Fatalf("cause %v: message = %q, want %q", cause, got, want)
			}
		}
	})
}

// TestCheckSessionReportSessionID checks the session id's boundaries.
func TestCheckSessionReportSessionID(t *testing.T) {
	cases := []struct {
		name    string
		id      string
		wantErr string
	}{
		{"minimum", "s", ""},
		{"256 ASCII bytes", strings.Repeat("s", 256), ""},
		{"256 UTF-8 bytes", strings.Repeat("é", 128), ""},
		{"valid unicode", "会话-1", ""},
		{"empty", "", sessionIDText},
		{"257 ASCII bytes", strings.Repeat("s", 257), sessionIDText},
		{"258 UTF-8 bytes", strings.Repeat("é", 129), sessionIDText},
		{"invalid UTF-8", "s\xff1", sessionIDText},
		{"truncated UTF-8", "s\xc3", sessionIDText},
		{"control character", "s\x001", sessionIDText},
		{"delete control character", "s\x7f1", sessionIDText},
		{"C1 control character", "s\u0085" + "1", sessionIDText},
		{"newline", "s\n1", sessionIDText},
		{"format character", "s" + string(rune(0x200b)) + "1", sessionIDText},
		{"soft hyphen", "s" + string(rune(0x00ad)) + "1", sessionIDText},
	}
	checks := make([]sessionReportCheck, 0, len(cases))
	for _, tc := range cases {
		checks = append(checks, sessionReportCheck{
			name:    tc.name,
			report:  sessionTestWith(func(r *SessionReport) { r.SessionID = tc.id }),
			wantErr: tc.wantErr,
		})
	}
	runSessionReportChecks(t, checks)
}

// TestCheckSessionReportContinuedFrom checks the earlier session id's
// boundaries.
func TestCheckSessionReportContinuedFrom(t *testing.T) {
	cases := []struct {
		name          string
		continuedFrom string
		wantErr       string
	}{
		{"empty", "", ""},
		{"set", "earlier-1", ""},
		{"equal to session id", sessionTestSessionID, ""},
		{"256 bytes", strings.Repeat("c", 256), ""},
		{"valid unicode", "前一会话", ""},
		{"257 bytes", strings.Repeat("c", 257), earlierSessionIDText},
		{"invalid UTF-8", "c\xffd", earlierSessionIDText},
		{"control character", "c\x01d", earlierSessionIDText},
		{"delete control character", "c\x7fd", earlierSessionIDText},
		{"C1 control character", "c\u0085" + "d", earlierSessionIDText},
		{"format character", "c" + string(rune(0x200b)) + "d", earlierSessionIDText},
	}
	checks := make([]sessionReportCheck, 0, len(cases))
	for _, tc := range cases {
		checks = append(checks, sessionReportCheck{
			name:    tc.name,
			report:  sessionTestWith(func(r *SessionReport) { r.ContinuedFrom = tc.continuedFrom }),
			wantErr: tc.wantErr,
		})
	}
	runSessionReportChecks(t, checks)
}

// TestCheckSessionReportProcess checks the process id and start time
// boundaries.
func TestCheckSessionReportProcess(t *testing.T) {
	t.Run("pid", func(t *testing.T) {
		aboveUint32Int64 := int64(maxSessionPID) + 1
		cases := []struct {
			name    string
			pid     int
			wantErr string
		}{
			{"positive", 1, ""},
			{"maximum uint32", maxSessionPID, ""},
			{"zero", 0, sessionProcessText},
			{"negative", -1, sessionProcessText},
			{"above uint32", int(aboveUint32Int64), sessionProcessText},
		}
		checks := make([]sessionReportCheck, 0, len(cases))
		for _, tc := range cases {
			checks = append(checks, sessionReportCheck{
				name:    tc.name,
				report:  sessionTestWith(func(r *SessionReport) { r.PID = tc.pid }),
				wantErr: tc.wantErr,
			})
		}
		runSessionReportChecks(t, checks)
	})

	t.Run("started at", func(t *testing.T) {
		cases := []struct {
			name      string
			startedAt time.Time
			wantErr   string
		}{
			{"base", sessionTestBaseTime(), ""},
			{"epoch plus one millisecond", time.Unix(0, 1_000_000), ""},
			{"epoch plus 1.5 milliseconds", time.Unix(0, 1_500_000), ""},
			{"zero time", time.Time{}, sessionProcessText},
			{"unix epoch", time.Unix(0, 0), sessionProcessText},
			{"epoch plus 999 microseconds", time.Unix(0, 999_000), sessionProcessText},
			{"before epoch", time.Unix(-1, 0), sessionProcessText},
		}
		checks := make([]sessionReportCheck, 0, len(cases))
		for _, tc := range cases {
			checks = append(checks, sessionReportCheck{
				name:    tc.name,
				report:  sessionTestWith(func(r *SessionReport) { r.StartedAt = tc.startedAt }),
				wantErr: tc.wantErr,
			})
		}
		runSessionReportChecks(t, checks)
	})
}

// TestCheckSessionMemory checks check 5 alone.
func TestCheckSessionMemory(t *testing.T) {
	for _, tc := range sessionMemoryTestCases() {
		t.Run(tc.name, func(t *testing.T) {
			err := checkSessionMemory(tc.memory)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("checkSessionMemory() = %v, want nil", err)
				}
				return
			}
			assertSessionLocalError(t, err, tc.wantErr)
		})
	}
}

// TestCheckSessionReportMemory checks that a report runs check 5 on the memory
// it carries.
func TestCheckSessionReportMemory(t *testing.T) {
	for _, tc := range sessionMemoryTestCases() {
		t.Run(tc.name, func(t *testing.T) {
			err := checkSessionReport(sessionTestValidReport(), tc.memory, nil)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("checkSessionReport() = %v, want nil", err)
				}
				return
			}
			assertSessionLocalError(t, err, tc.wantErr)
		})
	}
}

// TestCheckSessionReportProcessCheck checks the process check on milliseconds.
func TestCheckSessionReportProcessCheck(t *testing.T) {
	base := sessionTestBaseTime()
	proc := sessionProcessOf(sessionTestValidReport())
	otherPID := sessionProcess{pid: proc.pid + 1, startedAtMs: proc.startedAtMs}
	otherStart := sessionProcess{pid: proc.pid, startedAtMs: proc.startedAtMs + 1}
	cases := []sessionReportCheck{
		{"no process", sessionTestValidReport(), nil, nil, ""},
		{"same process", sessionTestValidReport(), nil, &proc, ""},
		{"same millisecond", sessionTestWith(func(r *SessionReport) { r.StartedAt = base.Add(999 * time.Microsecond) }), nil, &proc, ""},
		{"next millisecond", sessionTestWith(func(r *SessionReport) { r.StartedAt = base.Add(time.Millisecond) }), nil, &proc, sessionSameProcessText},
		{"different pid", sessionTestValidReport(), nil, &otherPID, sessionSameProcessText},
		{"different process start time", sessionTestValidReport(), nil, &otherStart, sessionSameProcessText},
	}
	runSessionReportChecks(t, cases)
}

// TestCheckSessionReportOrder checks that the first failed check's text wins.
func TestCheckSessionReportOrder(t *testing.T) {
	validProc := sessionProcessOf(sessionTestValidReport())
	otherProc := sessionProcess{pid: validProc.pid + 1, startedAtMs: validProc.startedAtMs}
	badMemory := &SessionValue{SessionID: ""}
	cases := []sessionReportCheck{
		{
			name: "session id before earlier session id, process and memory",
			report: sessionTestWith(func(r *SessionReport) {
				r.SessionID = ""
				r.ContinuedFrom = "bad\x00"
				r.PID = 0
				r.StartedAt = time.Time{}
			}),
			memory:  badMemory,
			proc:    &otherProc,
			wantErr: sessionIDText,
		},
		{
			name: "earlier session id before process and memory",
			report: sessionTestWith(func(r *SessionReport) {
				r.ContinuedFrom = strings.Repeat("c", 257)
				r.PID = 0
				r.StartedAt = time.Time{}
			}),
			memory:  badMemory,
			proc:    &otherProc,
			wantErr: earlierSessionIDText,
		},
		{
			name: "pid before start time and memory",
			report: sessionTestWith(func(r *SessionReport) {
				r.PID = 0
				r.StartedAt = time.Time{}
			}),
			memory:  badMemory,
			proc:    &otherProc,
			wantErr: sessionProcessText,
		},
		{
			name: "start time before memory",
			report: sessionTestWith(func(r *SessionReport) {
				r.StartedAt = time.Unix(0, 999_000)
			}),
			memory:  badMemory,
			proc:    &otherProc,
			wantErr: sessionProcessText,
		},
		{
			name:    "memory before process check",
			report:  sessionTestValidReport(),
			memory:  badMemory,
			proc:    &otherProc,
			wantErr: rememberedSessionIDText,
		},
		{
			name:    "process check last",
			report:  sessionTestValidReport(),
			memory:  sessionTestMemory(),
			proc:    &otherProc,
			wantErr: sessionSameProcessText,
		},
	}
	runSessionReportChecks(t, cases)
}

// TestSessionReportProto checks SessionReport conversion to its wire message.
func TestSessionReportProto(t *testing.T) {
	t.Run("full", func(t *testing.T) {
		memory := &SessionValue{
			SessionID: "S0",
			Name:      "bot",
			Topics: []Topic{
				{Name: "t1", Public: true, Description: "first"},
				{Name: "t2", Public: false, Description: "kept verbatim"},
			},
			UpdatedAt: time.UnixMilli(sessionTestBaseMs - 5000).UTC(),
		}
		report := SessionReport{
			PID:           sessionTestValidPID,
			StartedAt:     sessionTestBaseTime(),
			SessionID:     "S1",
			ContinuedFrom: "S0",
			DefaultTopics: []string{"a", "b", "a", ""},
		}
		got := sessionReportProto(report, memory)
		want := &localpb.SessionReport{
			Pid:           sessionTestValidPID,
			StartedAtMs:   sessionTestBaseMs,
			SessionId:     "S1",
			ContinuedFrom: "S0",
			DefaultTopics: []string{"a", "b", "a", ""},
			Memory: &localpb.SessionValue{
				SessionId: "S0",
				Name:      "bot",
				Topics: []*localpb.SessionTopic{
					{Name: "t1", IsPublic: true, Description: "first"},
					{Name: "t2", IsPublic: false, Description: "kept verbatim"},
				},
				UpdatedAtMs: sessionTestBaseMs - 5000,
			},
		}
		if !proto.Equal(got, want) {
			t.Fatalf("sessionReportProto() = %v, want %v", got, want)
		}
	})

	t.Run("continued from equal to session id", func(t *testing.T) {
		report := sessionTestValidReport()
		report.ContinuedFrom = report.SessionID
		got := sessionReportProto(report, nil)
		if got.GetContinuedFrom() != "" {
			t.Fatalf("continued_from = %q, want empty", got.GetContinuedFrom())
		}
	})

	t.Run("no memory", func(t *testing.T) {
		got := sessionReportProto(sessionTestValidReport(), nil)
		if got.GetMemory() != nil {
			t.Fatalf("memory = %v, want absent", got.GetMemory())
		}
	})

	t.Run("empty default topics", func(t *testing.T) {
		got := sessionReportProto(sessionTestValidReport(), nil)
		if len(got.GetDefaultTopics()) != 0 {
			t.Fatalf("default_topics = %v, want empty", got.GetDefaultTopics())
		}
	})

	t.Run("started at truncated to milliseconds", func(t *testing.T) {
		report := sessionTestValidReport()
		report.StartedAt = time.Unix(0, 1_999_999)
		got := sessionReportProto(report, nil)
		if got.GetStartedAtMs() != 1 {
			t.Fatalf("started_at_ms = %d, want 1", got.GetStartedAtMs())
		}
	})

	t.Run("pid upper uint32", func(t *testing.T) {
		report := sessionTestValidReport()
		report.PID = maxSessionPID
		got := sessionReportProto(report, nil)
		if got.GetPid() != maxSessionPID {
			t.Fatalf("pid = %d, want %d", got.GetPid(), uint32(maxSessionPID))
		}
	})
}

// TestSessionValueProto checks SessionValue conversion to its wire message.
func TestSessionValueProto(t *testing.T) {
	t.Run("zero updated at", func(t *testing.T) {
		got := sessionValueProto(&SessionValue{SessionID: "S0", Name: "bot"})
		want := &localpb.SessionValue{SessionId: "S0", Name: "bot"}
		if !proto.Equal(got, want) {
			t.Fatalf("sessionValueProto() = %v, want %v", got, want)
		}
		if got.GetUpdatedAtMs() != 0 {
			t.Fatalf("updated_at_ms = %d, want 0", got.GetUpdatedAtMs())
		}
	})

	t.Run("full", func(t *testing.T) {
		updated := time.UnixMilli(sessionTestBaseMs + 321).In(time.FixedZone("other", 3600))
		v := &SessionValue{
			SessionID: "S0",
			Name:      "bot",
			Topics: []Topic{
				{Name: "t1", Public: true, Description: "public description"},
				{Name: "t2", Public: false, Description: "kept verbatim"},
			},
			UpdatedAt: updated,
		}
		got := sessionValueProto(v)
		want := &localpb.SessionValue{
			SessionId: "S0",
			Name:      "bot",
			Topics: []*localpb.SessionTopic{
				{Name: "t1", IsPublic: true, Description: "public description"},
				{Name: "t2", IsPublic: false, Description: "kept verbatim"},
			},
			UpdatedAtMs: sessionTestBaseMs + 321,
		}
		if !proto.Equal(got, want) {
			t.Fatalf("sessionValueProto() = %v, want %v", got, want)
		}
	})

	t.Run("nil", func(t *testing.T) {
		if got := sessionValueProto(nil); got != nil {
			t.Fatalf("sessionValueProto(nil) = %v, want nil", got)
		}
	})
}

// TestSessionValueFromProto checks SessionValue conversion from its wire
// message.
func TestSessionValueFromProto(t *testing.T) {
	ms := sessionTestBaseMs + 456
	m := &localpb.SessionValue{
		SessionId: "S0",
		Name:      "bot",
		Topics: []*localpb.SessionTopic{
			{Name: "t1", IsPublic: true, Description: "public description"},
			{Name: "t2", IsPublic: false},
		},
		UpdatedAtMs: ms,
	}
	got := sessionValueFromProto(m)
	want := SessionValue{
		SessionID: "S0",
		Name:      "bot",
		Topics: []Topic{
			{Name: "t1", Public: true, Description: "public description"},
			{Name: "t2", Public: false},
		},
		UpdatedAt: time.UnixMilli(ms).UTC(),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sessionValueFromProto() = %+v, want %+v", got, want)
	}
	if got.UpdatedAt.Location() != time.UTC {
		t.Fatalf("UpdatedAt location = %v, want UTC", got.UpdatedAt.Location())
	}

	t.Run("updated at zero", func(t *testing.T) {
		got := sessionValueFromProto(&localpb.SessionValue{UpdatedAtMs: 0})
		if want := time.UnixMilli(0).UTC(); !got.UpdatedAt.Equal(want) || got.UpdatedAt.Location() != time.UTC {
			t.Fatalf("UpdatedAt = %v, want %v in UTC", got.UpdatedAt, want)
		}
		if got.UpdatedAt.IsZero() {
			t.Fatal("UpdatedAt = zero time, want the Unix epoch")
		}
	})

	t.Run("empty topics", func(t *testing.T) {
		got := sessionValueFromProto(&localpb.SessionValue{SessionId: "S0"})
		if len(got.Topics) != 0 {
			t.Fatalf("Topics = %v, want empty", got.Topics)
		}
	})

	t.Run("nil message", func(t *testing.T) {
		if got := sessionValueFromProto(nil); !reflect.DeepEqual(got, SessionValue{}) {
			t.Fatalf("sessionValueFromProto(nil) = %+v, want zero value", got)
		}
	})

	t.Run("round trip", func(t *testing.T) {
		v := SessionValue{
			SessionID: "S0",
			Name:      "bot",
			Topics: []Topic{
				{Name: "t1", Public: true, Description: "public description"},
				{Name: "t2", Public: false},
			},
			UpdatedAt: time.UnixMilli(ms).UTC(),
		}
		if got := sessionValueFromProto(sessionValueProto(&v)); !reflect.DeepEqual(got, v) {
			t.Fatalf("round trip = %+v, want %+v", got, v)
		}
	})
}

// TestSessionCarriedIDs checks the continued-from normalization.
func TestSessionCarriedIDs(t *testing.T) {
	cases := []struct {
		name                      string
		sessionID, continuedFrom  string
		wantID, wantContinuedFrom string
	}{
		{"none", "S1", "", "S1", ""},
		{"different", "S1", "S0", "S1", "S0"},
		{"equal", "S1", "S1", "S1", ""},
		{"both empty", "", "", "", ""},
		{"empty session id", "", "S0", "", "S0"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id, continued := sessionCarriedIDs(SessionReport{SessionID: tc.sessionID, ContinuedFrom: tc.continuedFrom})
			if id != tc.wantID || continued != tc.wantContinuedFrom {
				t.Fatalf("sessionCarriedIDs() = (%q, %q), want (%q, %q)", id, continued, tc.wantID, tc.wantContinuedFrom)
			}
		})
	}
}

// TestSessionProcessOf checks that an agent's process keeps the start time in
// Unix milliseconds.
func TestSessionProcessOf(t *testing.T) {
	started := time.Unix(1_700_000_000, 123_999_999)
	got := sessionProcessOf(SessionReport{PID: 42, StartedAt: started})
	want := sessionProcess{pid: 42, startedAtMs: 1_700_000_000_123}
	if got != want {
		t.Fatalf("sessionProcessOf() = %+v, want %+v", got, want)
	}
}

// TestCloneSessionValue checks that cloning a session value copies its topic
// slice.
func TestCloneSessionValue(t *testing.T) {
	orig := SessionValue{
		SessionID: "S0",
		Name:      "bot",
		Topics: []Topic{
			{Name: "t1", Public: true, Description: "first"},
			{Name: "t2"},
		},
		UpdatedAt: time.UnixMilli(sessionTestBaseMs).UTC(),
	}
	clone := cloneSessionValue(orig)
	if !reflect.DeepEqual(clone, orig) {
		t.Fatalf("clone = %+v, want %+v", clone, orig)
	}
	clone.Topics[0].Name = "changed clone"
	if orig.Topics[0].Name != "t1" {
		t.Fatal("mutating the clone's topics changed the original")
	}
	orig.Topics[1].Name = "changed original"
	if clone.Topics[1].Name != "t2" {
		t.Fatal("mutating the original's topics changed the clone")
	}

	t.Run("nil topics", func(t *testing.T) {
		v := SessionValue{SessionID: "S0"}
		got := cloneSessionValue(v)
		if got.Topics != nil {
			t.Fatalf("Topics = %v, want nil", got.Topics)
		}
		if !reflect.DeepEqual(got, v) {
			t.Fatalf("clone = %+v, want %+v", got, v)
		}
	})
}

// TestSessionScanIntervalFromProto checks the scan interval conversion for nil,
// invalid, zero, negative and positive durations.
func TestSessionScanIntervalFromProto(t *testing.T) {
	cases := []struct {
		name string
		d    *durationpb.Duration
		want time.Duration
	}{
		{"nil", nil, 0},
		{"invalid sign", &durationpb.Duration{Seconds: 1, Nanos: -1}, 0},
		{"invalid nanos", &durationpb.Duration{Nanos: 1_000_000_000}, 0},
		{"invalid seconds", &durationpb.Duration{Seconds: 315576000001}, 0},
		{"empty message", &durationpb.Duration{}, 0},
		{"zero", durationpb.New(0), 0},
		{"negative", durationpb.New(-1500 * time.Millisecond), 0},
		{"negative one nanosecond", durationpb.New(-time.Nanosecond), 0},
		{"positive", durationpb.New(30 * time.Second), 30 * time.Second},
		{"positive fractional", durationpb.New(1500 * time.Millisecond), 1500 * time.Millisecond},
		{"positive one nanosecond", durationpb.New(time.Nanosecond), time.Nanosecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := scanIntervalFromProto(tc.d); got != tc.want {
				t.Fatalf("scanIntervalFromProto(%v) = %v, want %v", tc.d, got, tc.want)
			}
		})
	}
}
