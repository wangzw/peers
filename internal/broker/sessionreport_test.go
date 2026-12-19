package broker

import (
	"fmt"
	"strings"
	"testing"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// TestSessionReportTexts checks every Broker refusal text byte for byte against
// the interface table.
func TestSessionReportTexts(t *testing.T) {
	cases := []struct {
		name string
		got  string
		want string
	}{
		{
			name: "session id",
			got:  sessionReportInvalidSessionIDText,
			want: "the session id must be 1 to 256 bytes of UTF-8 without control or format characters",
		},
		{
			name: "earlier session id",
			got:  sessionReportInvalidContinuedFromText,
			want: "the earlier session id must be 1 to 256 bytes of UTF-8 without control or format characters",
		},
		{
			name: "remembered session id",
			got:  sessionReportInvalidMemorySessionIDText,
			want: "the remembered session id must be 1 to 256 bytes of UTF-8 without control or format characters",
		},
		{
			name: "process and start time",
			got:  sessionReportInvalidProcessText,
			want: "the session report must give a positive process id and start time",
		},
		{
			name: "report presence",
			got:  sessionReportPresenceText,
			want: "every registration of this agent must carry a session report, or none",
		},
		{
			name: "same process",
			got:  sessionReportSameProcessText,
			want: "every registration of this agent must report the same process",
		},
		{
			name: "key live under another agent",
			got:  sessionReportKeyLiveText,
			want: "another agent of this user id runs this process and session id",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Fatalf("text = %q, want %q", tc.got, tc.want)
			}
		})
	}
}

func validSessionReport() *localpb.SessionReport {
	return &localpb.SessionReport{
		Pid:         42,
		StartedAtMs: 1234,
		SessionId:   "S1",
	}
}

// TestSessionReportRefusals checks each refused report condition with its exact
// text and code.
func TestSessionReportRefusals(t *testing.T) {
	tb := newTestBroker(t)
	long := strings.Repeat("a", 257)
	badUTF8 := string([]byte{0xff})

	cases := []struct {
		name   string
		mutate func(*localpb.SessionReport)
		text   string
	}{
		{
			name:   "empty session id",
			mutate: func(r *localpb.SessionReport) { r.SessionId = "" },
			text:   sessionReportInvalidSessionIDText,
		},
		{
			name:   "long session id",
			mutate: func(r *localpb.SessionReport) { r.SessionId = long },
			text:   sessionReportInvalidSessionIDText,
		},
		{
			name:   "session id with a control character",
			mutate: func(r *localpb.SessionReport) { r.SessionId = "a\x01b" },
			text:   sessionReportInvalidSessionIDText,
		},
		{
			name:   "session id with a format character",
			mutate: func(r *localpb.SessionReport) { r.SessionId = "a" + string(rune(0x200b)) + "b" },
			text:   sessionReportInvalidSessionIDText,
		},
		{
			name:   "session id with invalid UTF-8",
			mutate: func(r *localpb.SessionReport) { r.SessionId = badUTF8 },
			text:   sessionReportInvalidSessionIDText,
		},
		{
			name:   "long earlier session id",
			mutate: func(r *localpb.SessionReport) { r.ContinuedFrom = long },
			text:   sessionReportInvalidContinuedFromText,
		},
		{
			name:   "earlier session id with a control character",
			mutate: func(r *localpb.SessionReport) { r.ContinuedFrom = "a\x01b" },
			text:   sessionReportInvalidContinuedFromText,
		},
		{
			name:   "earlier session id with a format character",
			mutate: func(r *localpb.SessionReport) { r.ContinuedFrom = "a" + string(rune(0x200b)) + "b" },
			text:   sessionReportInvalidContinuedFromText,
		},
		{
			name:   "earlier session id with invalid UTF-8",
			mutate: func(r *localpb.SessionReport) { r.ContinuedFrom = badUTF8 },
			text:   sessionReportInvalidContinuedFromText,
		},
		{
			name: "empty remembered session id",
			mutate: func(r *localpb.SessionReport) {
				r.Memory = &localpb.SessionValue{Name: "memory"}
			},
			text: sessionReportInvalidMemorySessionIDText,
		},
		{
			name: "long remembered session id",
			mutate: func(r *localpb.SessionReport) {
				r.Memory = &localpb.SessionValue{SessionId: long}
			},
			text: sessionReportInvalidMemorySessionIDText,
		},
		{
			name: "remembered session id with a control character",
			mutate: func(r *localpb.SessionReport) {
				r.Memory = &localpb.SessionValue{SessionId: "a\x01b"}
			},
			text: sessionReportInvalidMemorySessionIDText,
		},
		{
			name: "remembered session id with a format character",
			mutate: func(r *localpb.SessionReport) {
				r.Memory = &localpb.SessionValue{SessionId: "a" + string(rune(0x200b)) + "b"}
			},
			text: sessionReportInvalidMemorySessionIDText,
		},
		{
			name:   "zero pid",
			mutate: func(r *localpb.SessionReport) { r.Pid = 0 },
			text:   sessionReportInvalidProcessText,
		},
		{
			name:   "zero start time",
			mutate: func(r *localpb.SessionReport) { r.StartedAtMs = 0 },
			text:   sessionReportInvalidProcessText,
		},
		{
			name:   "negative start time",
			mutate: func(r *localpb.SessionReport) { r.StartedAtMs = -1 },
			text:   sessionReportInvalidProcessText,
		},
		{
			name: "session id is reported before process",
			mutate: func(r *localpb.SessionReport) {
				r.SessionId = ""
				r.Pid = 0
			},
			text: sessionReportInvalidSessionIDText,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := validSessionReport()
			tc.mutate(r)
			rep, err := tb.b.checkSessionReport(7, r)
			if err == nil {
				t.Fatalf("checkSessionReport = %+v, nil; want refusal %q", rep, tc.text)
			}
			if err.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
				t.Errorf("error code = %v, want invalid_argument", err.Code)
			}
			if err.Message != tc.text {
				t.Errorf("error message = %q, want %q", err.Message, tc.text)
			}
			if rep.key != (sessionKey{}) || rep.memory != nil || rep.continuedFrom != "" || len(rep.defaultTopics) != 0 {
				t.Errorf("refused report returned partial result %+v", rep)
			}
		})
	}
}

// TestSessionReportValidBoundaries checks the inclusive boundaries of a valid
// report and the normalization of continued_from equal to the session id.
func TestSessionReportValidBoundaries(t *testing.T) {
	tb := newTestBroker(t)
	maxID := strings.Repeat("s", 256)
	r := &localpb.SessionReport{
		Pid:           1,
		StartedAtMs:   1,
		SessionId:     maxID,
		ContinuedFrom: maxID,
		Memory:        &localpb.SessionValue{SessionId: maxID, Name: "mem", Topics: []*localpb.SessionTopic{{Name: "t"}}},
	}
	rep, err := tb.b.checkSessionReport(7, r)
	if err != nil {
		t.Fatalf("checkSessionReport for valid boundaries = %v, want nil", err)
	}
	if rep.key != (sessionKey{pid: 1, startedAtMs: 1, sessionID: maxID}) {
		t.Fatalf("report key = %+v, want max-length session id", rep.key)
	}
	if rep.continuedFrom != "" {
		t.Fatalf("continuedFrom equal to the session id = %q, want empty", rep.continuedFrom)
	}
	if rep.memory == nil || rep.memory.sessionID != maxID || len(rep.memory.topics) != 1 {
		t.Fatalf("memory = %+v, want remembered session id and one topic", rep.memory)
	}
}

// TestSessionReportDropsDefaultTopics checks that unusable default topics are
// dropped, the first name of a repeat is kept, and the kept order is the
// report's order.
func TestSessionReportDropsDefaultTopics(t *testing.T) {
	tb := newTestBroker(t)
	r := validSessionReport()
	r.DefaultTopics = []string{"", strings.Repeat("a", 257), "a\x01b", "good", "good", "second", "a b"}
	rep, err := tb.b.checkSessionReport(7, r)
	if err != nil {
		t.Fatalf("checkSessionReport = %v, want nil", err)
	}
	want := []string{"good", "second", "a b"}
	if len(rep.defaultTopics) != len(want) {
		t.Fatalf("default topics = %v, want %v", rep.defaultTopics, want)
	}
	for i := range want {
		if rep.defaultTopics[i] != want[i] {
			t.Fatalf("default topics = %v, want %v", rep.defaultTopics, want)
		}
	}
}

// TestSessionReportCapsDefaultTopics checks that only the first 512 usable
// default topics are kept.
func TestSessionReportCapsDefaultTopics(t *testing.T) {
	tb := newTestBroker(t)
	r := validSessionReport()
	for i := 0; i < maxSessionReportTopics+1; i++ {
		r.DefaultTopics = append(r.DefaultTopics, fmt.Sprintf("topic-%03d", i))
	}
	rep, err := tb.b.checkSessionReport(7, r)
	if err != nil {
		t.Fatalf("checkSessionReport = %v, want nil", err)
	}
	if got := len(rep.defaultTopics); got != maxSessionReportTopics {
		t.Fatalf("kept default topics = %d, want %d", got, maxSessionReportTopics)
	}
	if first, last := rep.defaultTopics[0], rep.defaultTopics[len(rep.defaultTopics)-1]; first != "topic-000" || last != "topic-511" {
		t.Fatalf("kept default topics span %q..%q, want topic-000..topic-511", first, last)
	}
	warn := findSessionTopicDropLog(t, tb)
	if warn == nil {
		t.Fatal("no session_topic_dropped Warn for the 513th default topic")
	}
	if got := warn["topic"]; got != "topic-512" {
		t.Fatalf("Warn topic = %v, want topic-512", got)
	}
	if got := warn["reason"]; got != sessionTopicTooManyReason {
		t.Fatalf("Warn reason = %v, want %q", got, sessionTopicTooManyReason)
	}
}

// TestSessionReportDropsMemoryTopics checks the memory topic drop rules: bad
// names, repeats, the 512 cap, dropped descriptions on non-public topics and a
// public topic with an invalid description kept as non-public.
func TestSessionReportDropsMemoryTopics(t *testing.T) {
	tb := newTestBroker(t)
	r := validSessionReport()
	r.Memory = &localpb.SessionValue{
		SessionId:   "M1",
		Name:        "remembered",
		UpdatedAtMs: 7777,
		Topics: []*localpb.SessionTopic{
			{Name: "private", IsPublic: false, Description: "dropped description"},
			{Name: "public", IsPublic: true, Description: "public description"},
			{Name: "too-long-desc", IsPublic: true, Description: strings.Repeat("d", 257)},
			{Name: "control-desc", IsPublic: true, Description: "a\x01b"},
			{Name: "bad-utf8-desc", IsPublic: true, Description: string([]byte{0xff})},
			{Name: "bad\x01name", IsPublic: true, Description: "x"},
			{Name: "public", IsPublic: false, Description: "repeat"},
			{Name: "", IsPublic: true},
		},
	}
	rep, err := tb.b.checkSessionReport(7, r)
	if err != nil {
		t.Fatalf("checkSessionReport = %v, want nil", err)
	}
	if rep.memory == nil {
		t.Fatal("checked report has no memory")
	}
	if rep.memory.sessionID != "M1" || rep.memory.name != "remembered" || rep.memory.updatedAtMs != 7777 {
		t.Fatalf("memory = %+v, want session id M1, name remembered and updatedAtMs 7777", rep.memory)
	}
	want := []sessionTopic{
		{name: "private", public: false, description: ""},
		{name: "public", public: true, description: "public description"},
		{name: "too-long-desc", public: false, description: ""},
		{name: "control-desc", public: false, description: ""},
		{name: "bad-utf8-desc", public: false, description: ""},
	}
	if len(rep.memory.topics) != len(want) {
		t.Fatalf("memory topics = %+v, want %+v", rep.memory.topics, want)
	}
	for i := range want {
		if rep.memory.topics[i] != want[i] {
			t.Fatalf("memory topics[%d] = %+v, want %+v", i, rep.memory.topics[i], want[i])
		}
	}
	warn := findSessionTopicDropLog(t, tb)
	if warn == nil {
		t.Fatal("no session_topic_dropped Warn for the dropped memory topics")
	}
	if got := warn["topic"]; got != "bad\x01name" {
		t.Fatalf("Warn topic = %v, want the first dropped entry bad\\x01name", got)
	}
	if got := warn["reason"]; got != sessionTopicInvalidNameReason {
		t.Fatalf("Warn reason = %v, want %q", got, sessionTopicInvalidNameReason)
	}
}

// TestSessionReportCapsMemoryTopics checks that only the first 512 usable
// memory topics are kept.
func TestSessionReportCapsMemoryTopics(t *testing.T) {
	tb := newTestBroker(t)
	r := validSessionReport()
	mem := &localpb.SessionValue{SessionId: "M1", Name: "mem"}
	for i := 0; i < maxSessionReportTopics+1; i++ {
		mem.Topics = append(mem.Topics, &localpb.SessionTopic{Name: fmt.Sprintf("topic-%03d", i)})
	}
	r.Memory = mem
	rep, err := tb.b.checkSessionReport(7, r)
	if err != nil {
		t.Fatalf("checkSessionReport = %v, want nil", err)
	}
	if got := len(rep.memory.topics); got != maxSessionReportTopics {
		t.Fatalf("kept memory topics = %d, want %d", got, maxSessionReportTopics)
	}
	warn := findSessionTopicDropLog(t, tb)
	if warn == nil {
		t.Fatal("no session_topic_dropped Warn for the 513th memory topic")
	}
	if got := warn["topic"]; got != "topic-512" {
		t.Fatalf("Warn topic = %v, want topic-512", got)
	}
	if got := warn["reason"]; got != sessionTopicTooManyReason {
		t.Fatalf("Warn reason = %v, want %q", got, sessionTopicTooManyReason)
	}
}

// TestSessionReportLogsOneWarnPerReport checks that several dropped entries,
// across default topics and the memory, produce one Warn naming the first.
func TestSessionReportLogsOneWarnPerReport(t *testing.T) {
	tb := newTestBroker(t)
	r := validSessionReport()
	r.DefaultTopics = []string{"good", "good", "", "later"}
	r.Memory = &localpb.SessionValue{
		SessionId: "M1",
		Topics:    []*localpb.SessionTopic{{Name: "dup"}, {Name: "dup"}, {Name: ""}},
	}
	if _, err := tb.b.checkSessionReport(7, r); err != nil {
		t.Fatalf("checkSessionReport = %v, want nil", err)
	}
	var warns []map[string]any
	for _, rec := range tb.logLines(t) {
		if rec["event"] == EvSessionTopicDropped {
			warns = append(warns, rec)
		}
	}
	if len(warns) != 1 {
		t.Fatalf("session_topic_dropped records = %d, want 1: %v", len(warns), warns)
	}
	rec := warns[0]
	if rec["level"] != "WARN" {
		t.Errorf("Warn level = %v, want WARN", rec["level"])
	}
	if got := rec["uid"]; got != float64(7) {
		t.Errorf("Warn uid = %v, want 7", got)
	}
	if got := rec["topic"]; got != "good" {
		t.Errorf("Warn topic = %v, want the first dropped entry good", got)
	}
	if got := rec["reason"]; got != sessionTopicDuplicateReason {
		t.Errorf("Warn reason = %v, want %q", got, sessionTopicDuplicateReason)
	}
}

// TestSessionReportCleanLogsNoWarn checks that a report with no dropped entry
// logs no session_topic_dropped Warn.
func TestSessionReportCleanLogsNoWarn(t *testing.T) {
	tb := newTestBroker(t)
	r := validSessionReport()
	r.DefaultTopics = []string{"repo"}
	r.Memory = &localpb.SessionValue{
		SessionId: "M1",
		Topics:    []*localpb.SessionTopic{{Name: "repo", IsPublic: true, Description: "project"}},
	}
	if _, err := tb.b.checkSessionReport(7, r); err != nil {
		t.Fatalf("checkSessionReport = %v, want nil", err)
	}
	if warn := findSessionTopicDropLog(t, tb); warn != nil {
		t.Fatalf("clean report logged session_topic_dropped: %v", warn)
	}
}

func findSessionTopicDropLog(t *testing.T, tb *testBroker) map[string]any {
	t.Helper()
	for _, rec := range tb.logLines(t) {
		if rec["event"] == EvSessionTopicDropped {
			return rec
		}
	}
	return nil
}
