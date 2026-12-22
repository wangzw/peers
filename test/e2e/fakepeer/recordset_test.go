//go:build e2e

package main

import (
	"bytes"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/directory/directorypb"
	"github.com/wangzw/peers/test/e2e/fakepeer/fakerec"
)

var testNow = time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)

func buildRecord(t *testing.T, spec fakerec.Spec) *directorypb.Record {
	t.Helper()
	rec, err := fakerec.Build(spec, testNow)
	if err != nil {
		t.Fatalf("build record: %v", err)
	}
	return rec
}

func recordBody(t *testing.T, rec *directorypb.Record) *directorypb.RecordBody {
	t.Helper()
	body := new(directorypb.RecordBody)
	if err := proto.Unmarshal(rec.GetRaw(), body); err != nil {
		t.Fatalf("unmarshal record body: %v", err)
	}
	return body
}

// TestRecordSetList checks that list reports every parsable record's identifier
// and version.
func TestRecordSetList(t *testing.T) {
	card := buildRecord(t, fakerec.Spec{
		Seed:      "card-seed",
		Kind:      "card",
		Alias:     "peer",
		Addresses: []fakerec.Addr{{Kind: "direct", Addr: "127.0.0.1:17443"}},
		Version:   3,
		ExpiresIn: 24 * time.Hour,
	})
	topic := buildRecord(t, fakerec.Spec{
		Seed:        "topic-seed",
		Kind:        "topic",
		Topic:       "infra-help",
		Description: "ask infra",
		Version:     7,
		ExpiresIn:   24 * time.Hour,
	})
	broken := &directorypb.Record{Raw: []byte{0xff, 0x00}}

	set := &recordSet{}
	set.set([]*directorypb.Record{card, broken, topic})

	list := set.list()
	if got := len(list.GetRecords()); got != 2 {
		t.Fatalf("list has %d records, want 2", got)
	}

	cardFP := fakerec.PublisherOf("card-seed")
	topicFP := fakerec.PublisherOf("topic-seed")
	want := []struct {
		publisher []byte
		kind      directorypb.RecordKind
		object    string
		version   uint64
	}{
		{cardFP[:], directorypb.RecordKind_RECORD_KIND_BROKER_CARD, "", 3},
		{topicFP[:], directorypb.RecordKind_RECORD_KIND_TOPIC_ANNOUNCEMENT, "infra-help", 7},
	}
	for i, w := range want {
		got := list.GetRecords()[i]
		if !bytes.Equal(got.GetId().GetPublisher(), w.publisher) {
			t.Errorf("record %d publisher = %x, want %x", i, got.GetId().GetPublisher(), w.publisher)
		}
		if got.GetId().GetKind() != w.kind {
			t.Errorf("record %d kind = %v, want %v", i, got.GetId().GetKind(), w.kind)
		}
		if got.GetId().GetObject() != w.object {
			t.Errorf("record %d object = %q, want %q", i, got.GetId().GetObject(), w.object)
		}
		if got.GetVersion() != w.version {
			t.Errorf("record %d version = %d, want %d", i, got.GetVersion(), w.version)
		}
	}
}

// TestRecordSetListMetadata checks that list omits an undecodable record unless
// it carries list metadata, and that answer serves it under that identifier.
func TestRecordSetListMetadata(t *testing.T) {
	record := &directorypb.Record{Raw: []byte{0x00, 0x01}, Signature: []byte{1, 2}}
	publisher := bytes.Repeat([]byte{0xab}, 32)
	meta := &directorypb.RecordBody{
		Publisher: publisher,
		Kind:      directorypb.RecordKind_RECORD_KIND_BROKER_CARD,
		Version:   9,
	}
	set := &recordSet{}
	set.setWithMeta([]*directorypb.Record{record}, []*directorypb.RecordBody{meta})

	list := set.list()
	if got := len(list.GetRecords()); got != 1 {
		t.Fatalf("list has %d records, want 1", got)
	}
	entry := list.GetRecords()[0]
	if !bytes.Equal(entry.GetId().GetPublisher(), publisher) ||
		entry.GetId().GetKind() != directorypb.RecordKind_RECORD_KIND_BROKER_CARD ||
		entry.GetId().GetObject() != "" || entry.GetVersion() != 9 {
		t.Fatalf("list entry = %+v, want publisher %x, card kind, empty object, version 9", entry, publisher)
	}

	req := &directorypb.RecordRequest{Records: []*directorypb.RecordId{{
		Publisher: publisher,
		Kind:      directorypb.RecordKind_RECORD_KIND_BROKER_CARD,
		Object:    "",
	}}}
	got, served := set.answer(req)
	if len(served) != 1 || served[0].version != 9 {
		t.Errorf("answer served %+v, want version 9", served)
	}
	if len(got.GetRecords()) != 1 {
		t.Fatalf("answer has %d records, want 1", len(got.GetRecords()))
	}
	if !bytes.Equal(got.GetRecords()[0].GetRaw(), record.GetRaw()) ||
		!bytes.Equal(got.GetRecords()[0].GetSignature(), record.GetSignature()) {
		t.Errorf("answer changed the record or its signature")
	}
}

// TestRecordSetAnswer checks that answer returns the requested record with its
// raw bytes and signature unchanged.
func TestRecordSetAnswer(t *testing.T) {
	card := buildRecord(t, fakerec.Spec{
		Seed:      "card-seed",
		Kind:      "card",
		Alias:     "peer",
		Addresses: []fakerec.Addr{{Kind: "direct", Addr: "127.0.0.1:17443"}},
		Version:   1,
		ExpiresIn: 24 * time.Hour,
	})
	body := recordBody(t, card)

	set := &recordSet{}
	set.set([]*directorypb.Record{card})

	req := &directorypb.RecordRequest{Records: []*directorypb.RecordId{
		{
			Publisher: append([]byte(nil), body.GetPublisher()...),
			Kind:      body.GetKind(),
			Object:    body.GetObject(),
		},
		{
			Publisher: []byte("no-such-publisher"),
			Kind:      directorypb.RecordKind_RECORD_KIND_BROKER_CARD,
			Object:    "",
		},
	}}

	got, served := set.answer(req)
	if len(served) != 1 || served[0].version != 1 {
		t.Errorf("answer served %+v, want version 1", served)
	}
	if n := len(got.GetRecords()); n != 1 {
		t.Fatalf("answer has %d records, want 1", n)
	}
	rec := got.GetRecords()[0]
	if !bytes.Equal(rec.GetRaw(), card.GetRaw()) {
		t.Errorf("answer changed the raw bytes")
	}
	if !bytes.Equal(rec.GetSignature(), card.GetSignature()) {
		t.Errorf("answer changed the signature")
	}
}

// TestRecordSetAnswerOnce checks that answer-once serves each record version
// once and answers a new version.
func TestRecordSetAnswerOnce(t *testing.T) {
	version := func(v uint64) *directorypb.Record {
		return buildRecord(t, fakerec.Spec{
			Seed:      "card-seed",
			Kind:      "card",
			Alias:     "peer",
			Addresses: []fakerec.Addr{{Kind: "direct", Addr: "127.0.0.1:17443"}},
			Version:   v,
			ExpiresIn: 24 * time.Hour,
		})
	}
	body := recordBody(t, version(1))
	req := &directorypb.RecordRequest{Records: []*directorypb.RecordId{{
		Publisher: append([]byte(nil), body.GetPublisher()...),
		Kind:      body.GetKind(),
		Object:    body.GetObject(),
	}}}

	set := &recordSet{}
	set.setAnswerOnce(true)
	set.set([]*directorypb.Record{version(1)})

	first, served := set.answer(req)
	if n := len(first.GetRecords()); n != 1 {
		t.Fatalf("first answer has %d records, want 1", n)
	}
	if len(served) != 1 || served[0].version != 1 {
		t.Fatalf("first answer served %+v, want version 1", served)
	}

	second, served := set.answer(req)
	if n := len(second.GetRecords()); n != 0 {
		t.Fatalf("second answer for the same version has %d records, want 0", n)
	}
	if len(served) != 0 {
		t.Fatalf("second answer served %+v, want nothing", served)
	}

	set.set([]*directorypb.Record{version(2)})
	third, served := set.answer(req)
	if n := len(third.GetRecords()); n != 1 {
		t.Fatalf("answer for the new version has %d records, want 1", n)
	}
	if len(served) != 1 || served[0].version != 2 {
		t.Fatalf("answer for the new version served %+v, want version 2", served)
	}
}

// TestRecordSetAnswerRepeatsWithoutOnce checks that answer returns a matching
// record on every request when answer-once is off.
func TestRecordSetAnswerRepeatsWithoutOnce(t *testing.T) {
	card := buildRecord(t, fakerec.Spec{
		Seed:      "card-seed",
		Kind:      "card",
		Alias:     "peer",
		Addresses: []fakerec.Addr{{Kind: "direct", Addr: "127.0.0.1:17443"}},
		Version:   1,
		ExpiresIn: 24 * time.Hour,
	})
	body := recordBody(t, card)
	req := &directorypb.RecordRequest{Records: []*directorypb.RecordId{{
		Publisher: append([]byte(nil), body.GetPublisher()...),
		Kind:      body.GetKind(),
		Object:    body.GetObject(),
	}}}

	set := &recordSet{}
	set.set([]*directorypb.Record{card})
	for i := 0; i < 2; i++ {
		got, _ := set.answer(req)
		if n := len(got.GetRecords()); n != 1 {
			t.Fatalf("answer %d has %d records, want 1", i+1, n)
		}
	}
}
