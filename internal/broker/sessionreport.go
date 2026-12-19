package broker

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/wangzw/peers/internal/topic"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	sessionReportInvalidSessionIDText       = "the session id must be 1 to 256 bytes of UTF-8 without control or format characters"
	sessionReportInvalidContinuedFromText   = "the earlier session id must be 1 to 256 bytes of UTF-8 without control or format characters"
	sessionReportInvalidMemorySessionIDText = "the remembered session id must be 1 to 256 bytes of UTF-8 without control or format characters"
	sessionReportInvalidProcessText         = "the session report must give a positive process id and start time"
	sessionReportPresenceText               = "every registration of this agent must carry a session report, or none"
	sessionReportSameProcessText            = "every registration of this agent must report the same process"
	sessionReportKeyLiveText                = "another agent of this user id runs this process and session id"
	sessionReportMaxBytes                   = 256
	sessionTopicInvalidNameReason           = "invalid_topic_name"
	sessionTopicDuplicateReason             = "duplicate_topic"
	sessionTopicTooManyReason               = "too_many_topics"
)

// sessionReport is a checked session report. continuedFrom is empty when the
// report gave none or repeated the session id, and the default topics and the
// memory's topics hold only usable entries.
type sessionReport struct {
	key           sessionKey
	continuedFrom string
	defaultTopics []string
	memory        *sessionMemory
}

// sessionMemory is the memory of a checked session report.
type sessionMemory struct {
	sessionID   string
	name        string
	topics      []sessionTopic
	updatedAtMs int64
}

type sessionTopicDrop struct {
	topic  string
	reason string
}

// checkSessionReport checks one report and returns its normalized form. A
// refused report returns an *Error with no report; unusable topic entries are
// dropped and logged as one Warn per report. The report itself is not applied
// to the session table.
func (b *Broker) checkSessionReport(uid uint32, r *localpb.SessionReport) (sessionReport, *Error) {
	if r == nil {
		return sessionReport{}, nil
	}
	if !validSessionReportID(r.GetSessionId()) {
		return sessionReport{}, Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", sessionReportInvalidSessionIDText)
	}
	continuedFrom := r.GetContinuedFrom()
	if continuedFrom != "" && !validSessionReportID(continuedFrom) {
		return sessionReport{}, Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", sessionReportInvalidContinuedFromText)
	}
	mem := r.GetMemory()
	if mem != nil && !validSessionReportID(mem.GetSessionId()) {
		return sessionReport{}, Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", sessionReportInvalidMemorySessionIDText)
	}
	if r.GetPid() == 0 || r.GetStartedAtMs() <= 0 {
		return sessionReport{}, Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", sessionReportInvalidProcessText)
	}
	if continuedFrom == r.GetSessionId() {
		continuedFrom = ""
	}

	var firstDrop *sessionTopicDrop
	drop := func(name, reason string) {
		if firstDrop == nil {
			firstDrop = &sessionTopicDrop{topic: name, reason: reason}
		}
	}
	defaultTopics := filterSessionDefaultTopics(r.GetDefaultTopics(), drop)
	var memory *sessionMemory
	if mem != nil {
		memory = &sessionMemory{
			sessionID:   mem.GetSessionId(),
			name:        mem.GetName(),
			topics:      filterSessionMemoryTopics(mem.GetTopics(), drop),
			updatedAtMs: mem.GetUpdatedAtMs(),
		}
	}
	if firstDrop != nil && b.log != nil {
		b.log.Warn(EvSessionTopicDropped, "uid", uid, "topic", firstDrop.topic, "reason", firstDrop.reason)
	}
	return sessionReport{
		key: sessionKey{
			pid:         r.GetPid(),
			startedAtMs: r.GetStartedAtMs(),
			sessionID:   r.GetSessionId(),
		},
		continuedFrom: continuedFrom,
		defaultTopics: defaultTopics,
		memory:        memory,
	}, nil
}

// validSessionReportID reports whether s is 1 to 256 bytes of valid UTF-8
// without control or format characters.
func validSessionReportID(s string) bool {
	return len(s) >= 1 && len(s) <= sessionReportMaxBytes &&
		utf8.ValidString(s) && !hasControlOrFormatRune(s)
}

// validSessionTopicDescription reports whether s is a description a public
// declaration accepts: at most 256 bytes of valid UTF-8 without control
// characters.
func validSessionTopicDescription(s string) bool {
	if len(s) > sessionReportMaxBytes || !utf8.ValidString(s) {
		return false
	}
	return strings.IndexFunc(s, unicode.IsControl) < 0
}

func filterSessionDefaultTopics(raw []string, drop func(string, string)) []string {
	kept := make([]string, 0, min(len(raw), maxSessionReportTopics))
	seen := make(map[string]struct{}, len(raw))
	for _, name := range raw {
		if topic.ValidateName(name) != nil {
			drop(name, sessionTopicInvalidNameReason)
			continue
		}
		if _, ok := seen[name]; ok {
			drop(name, sessionTopicDuplicateReason)
			continue
		}
		if len(kept) >= maxSessionReportTopics {
			drop(name, sessionTopicTooManyReason)
			continue
		}
		seen[name] = struct{}{}
		kept = append(kept, name)
	}
	return kept
}

func filterSessionMemoryTopics(raw []*localpb.SessionTopic, drop func(string, string)) []sessionTopic {
	kept := make([]sessionTopic, 0, min(len(raw), maxSessionReportTopics))
	seen := make(map[string]struct{}, len(raw))
	for _, st := range raw {
		name := st.GetName()
		if topic.ValidateName(name) != nil {
			drop(name, sessionTopicInvalidNameReason)
			continue
		}
		if _, ok := seen[name]; ok {
			drop(name, sessionTopicDuplicateReason)
			continue
		}
		if len(kept) >= maxSessionReportTopics {
			drop(name, sessionTopicTooManyReason)
			continue
		}
		seen[name] = struct{}{}
		t := sessionTopic{name: name}
		if st.GetIsPublic() {
			if desc := st.GetDescription(); validSessionTopicDescription(desc) {
				t.public = true
				t.description = desc
			}
		}
		kept = append(kept, t)
	}
	return kept
}
