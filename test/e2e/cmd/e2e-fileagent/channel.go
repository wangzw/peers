package main

import (
	"context"
	"crypto/rand"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/testkit/transfertest"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// channelConn is one opened and authenticated file-transfer connection.
type channelConn struct {
	stream     *transfertest.Stream
	session    *transfertest.Session
	path       localpb.TransferPath
	startNonce []byte
	readyNonce []byte
	resume     uint64
}

// abortError carries a clear Abort the other side sent before the keys existed.
type abortError struct {
	reason string
	detail string
}

func (e *abortError) Error() string {
	return fmt.Sprintf("the other side aborted with %s", e.reason)
}

func pathName(p localpb.TransferPath) string {
	switch p {
	case localpb.TransferPath_TRANSFER_PATH_DIRECT:
		return "direct"
	case localpb.TransferPath_TRANSFER_PATH_RELAYED:
		return "relayed"
	case localpb.TransferPath_TRANSFER_PATH_LOCAL:
		return "local"
	}
	return "unspecified"
}

func randomNonce() ([]byte, error) {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return nonce, nil
}

// wrapSealed wraps ciphertext as a serialized TransferRecord{sealed}, the shape
// Session.Open reads.
func wrapSealed(session *transfertest.Session, ciphertext []byte) ([]byte, error) {
	raw, err := proto.Marshal(&localpb.TransferRecord{Record: &localpb.TransferRecord_Sealed{Sealed: ciphertext}})
	if err != nil {
		return nil, err
	}
	_ = session
	return raw, nil
}

// openConn opens one Transfer stream for offerID to peer.
func openConn(ctx context.Context, a *agent, offerID, peer string) (*transfertest.Stream, localpb.TransferPath, error) {
	agentID, _, _ := a.info()
	stream, path, err := transfertest.Open(ctx, a.client, agentID, offerID, peer)
	if err != nil {
		return nil, localpb.TransferPath_TRANSFER_PATH_UNSPECIFIED, err
	}
	return stream, path, nil
}

// readStart reads the first record of a connection and returns its Start, or
// the clear Abort the receiver sent.
func readStart(stream *transfertest.Stream) (*localpb.TransferStart, *localpb.TransferAbort, error) {
	raw, err := stream.Recv()
	if err != nil {
		return nil, nil, err
	}
	rec, err := transfertest.Decode(raw)
	if err != nil {
		return nil, nil, err
	}
	if ab := rec.GetAbort(); ab != nil {
		return nil, ab, nil
	}
	start := rec.GetStart()
	if start == nil {
		return nil, nil, fmt.Errorf("the first record is not a Start")
	}
	return start, nil, nil
}

// receiverReady builds the receiver's sealing session and Ready record.
func receiverReady(keys transfertest.Keys, senderKey []byte, offerID string, start *localpb.TransferStart, readyNonce []byte, resume uint64) (*transfertest.Session, []byte, error) {
	session, err := transfertest.NewSession(keys, senderKey, offerID, start.GetNonce(), readyNonce, false)
	if err != nil {
		return nil, nil, err
	}
	return session, transfertest.Ready(session, readyNonce, resume), nil
}

// senderSession builds the sender's sealing session and opens the Ready's
// sealed resume offset.
func senderSession(keys transfertest.Keys, receiverKey []byte, offerID string, startNonce []byte, ready *localpb.TransferReady) (*transfertest.Session, uint64, error) {
	session, err := transfertest.NewSession(keys, receiverKey, offerID, startNonce, ready.GetNonce(), true)
	if err != nil {
		return nil, 0, err
	}
	wrapped, err := wrapSealed(session, ready.GetResume())
	if err != nil {
		return nil, 0, err
	}
	body, err := session.Open(wrapped)
	if err != nil {
		return nil, 0, err
	}
	resume := body.GetResume()
	if resume == nil {
		return nil, 0, fmt.Errorf("the Ready resume is not a Resume body")
	}
	return session, resume.GetOffset(), nil
}

// senderConnect opens a sender stream, sends Start and waits for Ready.
func senderConnect(ctx context.Context, a *agent, o *outgoingOffer, token, startNonce []byte) (*channelConn, error) {
	offerID := o.offerID
	o.mu.Lock()
	peer := o.peerAddr
	receiverKey := append([]byte(nil), o.recvKey...)
	keys := o.keys
	o.mu.Unlock()
	if peer == "" {
		peer = o.to
	}
	stream, path, err := openConn(ctx, a, offerID, peer)
	if err != nil {
		return nil, err
	}
	a.emit(event{Event: "stream_opened", OfferID: offerID, StreamPath: pathName(path), OK: true, AtMs: atMs()})
	if err := stream.Send(transfertest.Start(offerID, token, startNonce)); err != nil {
		_ = stream.Close()
		return nil, err
	}
	for {
		raw, err := stream.Recv()
		if err != nil {
			_ = stream.Close()
			return nil, err
		}
		rec, err := transfertest.Decode(raw)
		if err != nil {
			_ = stream.Close()
			return nil, err
		}
		if ab := rec.GetAbort(); ab != nil {
			_ = stream.Close()
			return nil, &abortError{reason: ab.GetReason(), detail: ab.GetDetail()}
		}
		ready := rec.GetReady()
		if ready == nil {
			_ = stream.Close()
			return nil, fmt.Errorf("expected Ready, got %v", rec)
		}
		session, resume, err := senderSession(keys, receiverKey, offerID, startNonce, ready)
		if err != nil {
			_ = stream.Close()
			return nil, err
		}
		a.emit(event{Event: "ready", OfferID: offerID, Resume: resume, StreamPath: pathName(path), OK: true, AtMs: atMs()})
		return &channelConn{
			stream: stream, session: session, path: path,
			startNonce: startNonce, readyNonce: ready.GetNonce(), resume: resume,
		}, nil
	}
}

// receiverConnect opens a receiver stream, reads Start and sends Ready.
func receiverConnect(ctx context.Context, a *agent, in *incomingOffer, resume uint64) (*channelConn, *localpb.TransferStart, error) {
	in.mu.Lock()
	keys := in.keys
	token := append([]byte(nil), in.token...)
	in.mu.Unlock()
	offerID := in.offerID
	stream, path, err := openConn(ctx, a, offerID, in.senderUnique)
	if err != nil {
		return nil, nil, err
	}
	a.emit(event{Event: "stream_opened", OfferID: offerID, StreamPath: pathName(path), OK: true, AtMs: atMs()})
	start, abort, err := readStart(stream)
	if err != nil {
		_ = stream.Close()
		return nil, nil, err
	}
	if abort != nil {
		_ = stream.Close()
		return nil, nil, &abortError{reason: abort.GetReason(), detail: abort.GetDetail()}
	}
	_ = token
	readyNonce, err := randomNonce()
	if err != nil {
		_ = stream.Close()
		return nil, nil, err
	}
	session, ready, err := receiverReady(keys, in.senderKey, offerID, start, readyNonce, resume)
	if err != nil {
		_ = stream.Close()
		return nil, nil, err
	}
	if err := stream.Send(ready); err != nil {
		_ = stream.Close()
		return nil, nil, err
	}
	a.emit(event{Event: "ready", OfferID: offerID, Resume: resume, StreamPath: pathName(path), OK: true, AtMs: atMs()})
	return &channelConn{
		stream: stream, session: session, path: path,
		startNonce: start.GetNonce(), readyNonce: readyNonce, resume: resume,
	}, start, nil
}

// sendBody seals and sends one sealed body on a connection.
func sendBody(conn *channelConn, body *localpb.SealedBody) error {
	record, err := conn.session.Seal(body)
	if err != nil {
		return err
	}
	return conn.stream.Send(record)
}

// recvBody reads one sealed body from a connection.
func recvBody(conn *channelConn) (*localpb.SealedBody, error) {
	raw, err := conn.stream.Recv()
	if err != nil {
		return nil, err
	}
	return conn.session.Open(raw)
}

// streamErrorText names a stream's ending.
func streamErrorText(err error) string {
	if err == nil {
		return ""
	}
	code, message := rpcError(err)
	if code != "" {
		if message != "" {
			return code + ": " + message
		}
		return code
	}
	if message != "" {
		return message
	}
	return "stream ended"
}
