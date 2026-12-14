package transfertest

import (
	"bytes"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

func TestClearRecords(t *testing.T) {
	offerID := "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47"
	token := bytes.Repeat([]byte{0x11}, 32)
	nonce := bytes.Repeat([]byte{0x22}, 16)

	rec, err := Decode(Start(offerID, token, nonce))
	if err != nil {
		t.Fatalf("Decode(Start): %v", err)
	}
	start := rec.GetStart()
	if start == nil {
		t.Fatalf("Decode(Start) = %v, want a Start record", rec)
	}
	if start.GetOfferId() != offerID || !bytes.Equal(start.GetToken(), token) || !bytes.Equal(start.GetNonce(), nonce) {
		t.Errorf("Start record = %+v, want offer %q, the token and the nonce", start, offerID)
	}

	rec, err = Decode(Abort("token_rejected", "no such token"))
	if err != nil {
		t.Fatalf("Decode(Abort): %v", err)
	}
	abort := rec.GetAbort()
	if abort == nil {
		t.Fatalf("Decode(Abort) = %v, want an Abort record", rec)
	}
	if abort.GetReason() != "token_rejected" || abort.GetDetail() != "no such token" {
		t.Errorf("Abort record = %+v, want token_rejected with its detail", abort)
	}
}

func TestReadyRecord(t *testing.T) {
	senderKeys, err := NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	receiverKeys, err := NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	offerID := "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47"
	startNonce := bytes.Repeat([]byte{0x41}, connectionNonceBytes)
	readyNonce := bytes.Repeat([]byte{0x51}, connectionNonceBytes)
	sender, err := NewSession(senderKeys, receiverKeys.Public, offerID, startNonce, readyNonce, true)
	if err != nil {
		t.Fatalf("NewSession sender: %v", err)
	}
	receiver, err := NewSession(receiverKeys, senderKeys.Public, offerID, startNonce, readyNonce, false)
	if err != nil {
		t.Fatalf("NewSession receiver: %v", err)
	}

	rec, err := Decode(Ready(receiver, readyNonce, 131_072))
	if err != nil {
		t.Fatalf("Decode(Ready): %v", err)
	}
	ready := rec.GetReady()
	if ready == nil {
		t.Fatalf("Decode(Ready) = %v, want a Ready record", rec)
	}
	if !bytes.Equal(ready.GetNonce(), readyNonce) {
		t.Errorf("Ready nonce = %x, want %x", ready.GetNonce(), readyNonce)
	}
	resume, err := sender.openSealed(ready.GetResume())
	if err != nil {
		t.Fatalf("opening the Ready resume: %v", err)
	}
	if got := resume.GetResume().GetOffset(); got != 131_072 {
		t.Errorf("Ready resume offset = %d, want 131072", got)
	}

	// Ready was the receiver's counter 0, so its next sealed body uses counter 1.
	ack, err := receiver.Seal(&localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: 131_072}}})
	if err != nil {
		t.Fatalf("Seal(Ack): %v", err)
	}
	body, err := sender.Open(ack)
	if err != nil {
		t.Fatalf("Open(Ack): %v", err)
	}
	if body.GetAck().GetOffset() != 131_072 {
		t.Errorf("Ack offset = %d, want 131072", body.GetAck().GetOffset())
	}

	// The Ack cannot open against a fresh receiver direction that has not opened Ready.
	fresh, err := NewSession(senderKeys, receiverKeys.Public, offerID, startNonce, readyNonce, true)
	if err != nil {
		t.Fatalf("NewSession fresh sender: %v", err)
	}
	if _, err := fresh.Open(ack); !errors.Is(err, errSealedAuthentication) {
		t.Errorf("opening the Ack at counter 0 = %v, want errSealedAuthentication", err)
	}
}

func TestSealRefusesAnEmptyBody(t *testing.T) {
	own, err := NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	other, err := NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	session, err := NewSession(own, other.Public, "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47", make([]byte, 16), make([]byte, 16), true)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	if _, err := session.Seal(nil); !errors.Is(err, errEmptyBody) {
		t.Errorf("Seal(nil) = %v, want errEmptyBody", err)
	}
	if _, err := session.Seal(&localpb.SealedBody{}); !errors.Is(err, errEmptyBody) {
		t.Errorf("Seal(empty) = %v, want errEmptyBody", err)
	}
}

func TestDecodeRejectsOversizedAndMalformed(t *testing.T) {
	if _, err := Decode(make([]byte, maxRecordBytes+1)); !errors.Is(err, errRecordTooLarge) {
		t.Errorf("Decode of an oversized record = %v, want errRecordTooLarge", err)
	}
	if _, err := Decode([]byte{0xff, 0xff, 0xff}); err == nil {
		t.Error("Decode accepted malformed bytes")
	}
}

func TestSealRefusesAnOversizedRecord(t *testing.T) {
	own, err := NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	other, err := NewKeys()
	if err != nil {
		t.Fatalf("NewKeys: %v", err)
	}
	session, err := NewSession(own, other.Public, "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47", make([]byte, 16), make([]byte, 16), true)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0, Data: bytes.Repeat([]byte{1}, maxRecordBytes)}}}
	if _, err := session.Seal(body); !errors.Is(err, errRecordTooLarge) {
		t.Errorf("Seal of an oversized body = %v, want errRecordTooLarge", err)
	}
	// A body at the size bound seals and opens; the counter follows the failed seal above.
	rec, err := session.Seal(&localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}})
	if err != nil {
		t.Fatalf("Seal(End): %v", err)
	}
	peer, err := NewSession(other, own.Public, "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47", make([]byte, 16), make([]byte, 16), false)
	if err != nil {
		t.Fatalf("NewSession peer: %v", err)
	}
	peer.recvCount = session.sendCount - 1
	got, err := peer.Open(rec)
	if err != nil {
		t.Fatalf("Open(End): %v", err)
	}
	if !proto.Equal(got, &localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}}) {
		t.Errorf("opened body = %v, want End", got)
	}
}
