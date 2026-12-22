//go:build e2e

package main

import (
	"bytes"
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/directory/directorypb"
)

type recordSet struct {
	mu     sync.Mutex
	recs   []*directorypb.Record
	metas  []*directorypb.RecordBody
	once   bool
	served map[string]bool
}

// servedRecord is one record version an answer returned.
type servedRecord struct {
	publisher []byte
	kind      directorypb.RecordKind
	object    string
	version   uint64
}

// setAnswerOnce makes answer return each record version at most once while
// once is true.
func (s *recordSet) setAnswerOnce(once bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.once = once
}

func (s *recordSet) set(recs []*directorypb.Record) {
	s.setWithMeta(recs, nil)
}

func (s *recordSet) setWithMeta(recs []*directorypb.Record, metas []*directorypb.RecordBody) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recs = append([]*directorypb.Record(nil), recs...)
	s.metas = append([]*directorypb.RecordBody(nil), metas...)
}

func (s *recordSet) all() []*directorypb.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*directorypb.Record(nil), s.recs...)
}

// list skips a record whose raw body does not parse, unless it carries list
// metadata.
func (s *recordSet) list() *directorypb.RecordList {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &directorypb.RecordList{Records: make([]*directorypb.RecordVersion, 0, len(s.recs))}
	for i := range s.recs {
		body := s.bodyAtLocked(i)
		if body == nil {
			continue
		}
		out.Records = append(out.Records, &directorypb.RecordVersion{
			Id: &directorypb.RecordId{
				Publisher: append([]byte(nil), body.GetPublisher()...),
				Kind:      body.GetKind(),
				Object:    body.GetObject(),
			},
			Version: body.GetVersion(),
		})
	}
	return out
}

func (s *recordSet) bodyAtLocked(i int) *directorypb.RecordBody {
	if body := parseBody(s.recs[i]); body != nil {
		return body
	}
	if i < len(s.metas) {
		return s.metas[i]
	}
	return nil
}

// answer returns every requested record and the versions it returned. With
// answer-once set it returns at most one unserved version per requested
// identifier and marks the version served.
func (s *recordSet) answer(req *directorypb.RecordRequest) (*directorypb.Records, []servedRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &directorypb.Records{}
	served := []servedRecord{}
	if !s.once {
		for i, rec := range s.recs {
			body := s.bodyAtLocked(i)
			if body == nil || !matchesAny(req, body) {
				continue
			}
			out.Records = append(out.Records, rec)
			served = append(served, servedOf(body))
		}
		return out, served
	}
	for _, id := range req.GetRecords() {
		for i, rec := range s.recs {
			body := s.bodyAtLocked(i)
			if body == nil || !matches(id, body) {
				continue
			}
			key := versionKey(body)
			if s.served[key] {
				continue
			}
			if s.served == nil {
				s.served = make(map[string]bool)
			}
			s.served[key] = true
			out.Records = append(out.Records, rec)
			served = append(served, servedOf(body))
			break
		}
	}
	return out, served
}

func parseBody(rec *directorypb.Record) *directorypb.RecordBody {
	body := new(directorypb.RecordBody)
	if err := proto.Unmarshal(rec.GetRaw(), body); err != nil {
		return nil
	}
	return body
}

func matchesAny(req *directorypb.RecordRequest, body *directorypb.RecordBody) bool {
	for _, id := range req.GetRecords() {
		if matches(id, body) {
			return true
		}
	}
	return false
}

func matches(id *directorypb.RecordId, body *directorypb.RecordBody) bool {
	if id.GetKind() != body.GetKind() || id.GetObject() != body.GetObject() {
		return false
	}
	return bytes.Equal(id.GetPublisher(), body.GetPublisher())
}

func versionKey(body *directorypb.RecordBody) string {
	return fmt.Sprintf("%x/%d/%s/%d", body.GetPublisher(), body.GetKind(), body.GetObject(), body.GetVersion())
}

func servedOf(body *directorypb.RecordBody) servedRecord {
	return servedRecord{
		publisher: append([]byte(nil), body.GetPublisher()...),
		kind:      body.GetKind(),
		object:    body.GetObject(),
		version:   body.GetVersion(),
	}
}

// marshal panics on an encoding failure, which is a programming mistake here.
func marshal(m proto.Message) []byte {
	b, err := proto.Marshal(m)
	if err != nil {
		panic(fmt.Sprintf("fakepeer: marshal %T: %v", m, err))
	}
	return b
}
