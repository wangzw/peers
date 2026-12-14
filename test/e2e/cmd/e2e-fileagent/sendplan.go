package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wangzw/peers/internal/testkit/transfertest"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// planSummary collects the measurements a plan reports in plan_done.
type planSummary struct {
	ReceivedBytes  uint64
	ReceivedSHA256 string
	ArrivalsPerSec []int64
	Connections    int
	Acks           int
	Pieces         int
	LastAck        uint64
	Bytes          uint64
	StreamError    string
	Evidence       string
}

func (sm *planSummary) addAck(off uint64) {
	sm.Acks++
	if off > sm.LastAck {
		sm.LastAck = off
	}
}

func (sm *planSummary) addPiece(n int) {
	sm.Pieces++
	sm.Bytes += uint64(n)
}

type senderReaderEvent struct {
	raw         []byte
	ack         uint64
	done        bool
	abortReason string
	err         error
}

// startSenderReader reads records from conn and opens their sealed bodies until
// the stream ends.
func startSenderReader(conn *channelConn) chan senderReaderEvent {
	ch := make(chan senderReaderEvent, 256)
	go func() {
		defer close(ch)
		for {
			raw, err := conn.stream.Recv()
			if err != nil {
				ch <- senderReaderEvent{err: err}
				return
			}
			body, err := conn.session.Open(raw)
			if err != nil {
				ch <- senderReaderEvent{err: err}
				return
			}
			switch {
			case body.GetAck() != nil:
				ch <- senderReaderEvent{ack: body.GetAck().GetOffset()}
			case body.GetDone() != nil:
				ch <- senderReaderEvent{done: true}
			case body.GetAbort() != nil:
				ch <- senderReaderEvent{abortReason: body.GetAbort().GetReason()}
			default:
				ch <- senderReaderEvent{raw: raw}
			}
		}
	}()
	return ch
}

// handleSenderEvent processes one reader event. It returns stop when the event
// ends the connection, with the outcome and reason it implies.
func (a *agent) handleSenderEvent(o *outgoingOffer, plan string, sm *planSummary, ev senderReaderEvent) (stop bool, outcome, reason string) {
	switch {
	case ev.err != nil:
		text := streamErrorText(ev.err)
		sm.StreamError = text
		a.emit(event{Event: "stream_ended", OfferID: o.offerID, Plan: plan, StreamError: text, AtMs: atMs()})
		return true, "failed", streamFailureReason(ev.err)
	case ev.abortReason != "":
		sm.StreamError = ev.abortReason
		a.emit(event{Event: "stream_ended", OfferID: o.offerID, Plan: plan, StreamError: ev.abortReason, AtMs: atMs()})
		return true, "failed", ev.abortReason
	case ev.ack > 0:
		sm.addAck(ev.ack)
		a.emit(event{Event: "ack", OfferID: o.offerID, Plan: plan, Offset: ev.ack, Bytes: ev.ack, AtMs: atMs()})
		return false, "", ""
	}
	return false, "", ""
}

func streamFailureReason(err error) string {
	if d := errorDetail(err); d != nil {
		switch errorCodeWord(d.GetCode()) {
		case "connection_lost", "refused", "busy", "peer_unreachable", "invalid_argument":
			return errorCodeWord(d.GetCode())
		}
	}
	return "connection_lost"
}

// runSendPlan runs one sending plan and emits plan_done.
func (a *agent) runSendPlan(o *outgoingOffer, plan string) {
	ctx, cancel := context.WithCancel(a.ctx)
	o.mu.Lock()
	o.cancel = cancel
	o.mu.Unlock()
	defer cancel()
	started := atMs()
	sm := &planSummary{}
	outcome, reason := a.execSendPlan(ctx, o, plan, sm)
	o.mu.Lock()
	res := o.result
	o.mu.Unlock()
	if res != nil {
		outcome = res.Outcome
		reason = res.Reason
	}
	a.emit(event{
		Event:          "plan_done",
		OfferID:        o.offerID,
		Plan:           plan,
		Outcome:        outcome,
		Reason:         reason,
		OK:             outcome == "completed",
		StreamError:    sm.StreamError,
		ReceivedBytes:  sm.ReceivedBytes,
		ReceivedSHA256: sm.ReceivedSHA256,
		ArrivalsPerSec: sm.ArrivalsPerSec,
		Connections:    sm.Connections,
		Acks:           sm.Acks,
		Pieces:         sm.Pieces,
		LastAck:        sm.LastAck,
		Bytes:          sm.Bytes,
		Evidence:       sm.Evidence,
		ElapsedMs:      atMs() - started,
		AtMs:           atMs(),
	})
}

func (a *agent) execSendPlan(ctx context.Context, o *outgoingOffer, plan string, sm *planSummary) (string, string) {
	switch plan {
	case "inline_honest", "wrong_token_inline", "inline_plus_one", "inline_minus_one", "inline_bad_digest":
		return a.sendInlinePlan(ctx, o, plan, sm)
	case "nothing_after_accept":
		return a.waitResumeWindow(ctx, o)
	case "connection_every_20s_no_token":
		return a.sendNoTokenConnections(ctx, o, sm)
	case "channel_honest":
		return a.sendChannelHonest(ctx, o, sm)
	case "corrupt_sealed_data":
		return a.sendCorruptSealedData(ctx, o, sm)
	case "wrong_token_connection":
		return a.sendWrongTokenConnection(ctx, o, sm)
	case "start_other_offer":
		return a.sendStartOtherOffer(ctx, o, sm)
	case "pieces_of_one", "empty_piece":
		return a.sendBadPiece(ctx, o, plan, sm)
	case "one_past_size":
		return a.sendOnePastSize(ctx, o, sm)
	case "one_byte_more", "one_byte_fewer", "another_digest":
		return a.sendContentSizePlan(ctx, o, plan, sm)
	case "stall_1mib":
		return a.sendStall(ctx, o, sm)
	case "rate_8kib", "pieces_64k_every_8s":
		return a.sendPaced(ctx, o, plan, sm, 8*time.Second)
	case "drop_reopen_20s":
		return a.sendDropReopen(ctx, o, sm)
	case "idle_after_start":
		return a.sendIdleAfterStart(ctx, o, sm)
	case "record_incoming":
		return a.sendRecordIncoming(ctx, o, sm)
	}
	return "failed", "invalid_argument"
}

// policyResumeWindow reads files.resume_window from the Broker's file policy.
func (a *agent) policyResumeWindow(ctx context.Context) time.Duration {
	agentID, _, _ := a.info()
	callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	policy, err := a.client.GetFilePolicy(callCtx, &localpb.FilePolicyRequest{AgentId: agentID})
	if err != nil || policy.GetResumeWindow() == nil || policy.GetResumeWindow().AsDuration() <= 0 {
		return 5 * time.Minute
	}
	return policy.GetResumeWindow().AsDuration()
}

// waitResumeWindow waits files.resume_window from the accept and reports the
// sending adapter's own expiry, as a real adapter's timer does.
func (a *agent) waitResumeWindow(ctx context.Context, o *outgoingOffer) (string, string) {
	window := a.policyResumeWindow(ctx)
	a.emit(event{Event: "plan_waiting", OfferID: o.offerID, Plan: "nothing_after_accept", AtMs: atMs()})
	timer := time.NewTimer(window)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		o.mu.Lock()
		res := o.result
		o.mu.Unlock()
		if res != nil {
			return "", ""
		}
		return "failed", "connection_lost"
	case <-timer.C:
		return "expired", "expired"
	}
}

// sendNoTokenConnections opens a file-transfer connection every 20 seconds
// without presenting a token on any of them, and expires at resume_window.
func (a *agent) sendNoTokenConnections(ctx context.Context, o *outgoingOffer, sm *planSummary) (string, string) {
	o.mu.Lock()
	peer := o.peerAddr
	o.mu.Unlock()
	if peer == "" {
		peer = o.to
	}
	interval := time.Duration(optInt(o.options, "interval_ms", 20000)) * time.Millisecond
	deadline := time.Now().Add(a.policyResumeWindow(ctx))
	for {
		if ctx.Err() != nil {
			o.mu.Lock()
			res := o.result
			o.mu.Unlock()
			if res != nil {
				return "", ""
			}
			return "failed", "connection_lost"
		}
		if !time.Now().Before(deadline) {
			return "expired", "expired"
		}
		openCtx, cancelOpen := context.WithDeadline(ctx, deadline)
		stream, path, err := openConn(openCtx, a, o.offerID, peer)
		cancelOpen()
		if err != nil {
			if ctx.Err() != nil {
				continue
			}
			if !time.Now().Before(deadline) {
				return "expired", "expired"
			}
			sm.StreamError = streamErrorText(err)
			a.emit(event{Event: "stream_ended", OfferID: o.offerID, Plan: "connection_every_20s_no_token", StreamError: sm.StreamError, AtMs: atMs()})
			awaitResultAfterStream(ctx, o, 2*time.Second)
			return "failed", streamFailureReason(err)
		}
		sm.Connections++
		a.emit(event{Event: "stream_opened", OfferID: o.offerID, Plan: "connection_every_20s_no_token", StreamPath: pathName(path), OK: true, AtMs: atMs()})
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			_ = stream.Close()
			continue
		case <-timer.C:
		}
		_ = stream.Close()
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func (a *agent) sendInlinePlan(ctx context.Context, o *outgoingOffer, plan string, sm *planSummary) (string, string) {
	raw, err := o.allContent()
	if err != nil {
		a.emit(event{Event: "error", OfferID: o.offerID, Message: err.Error(), AtMs: atMs()})
		return "failed", "connection_lost"
	}
	o.mu.Lock()
	token := append([]byte(nil), o.token...)
	peer := o.peerAddr
	o.mu.Unlock()
	if peer == "" {
		peer = o.to
	}
	switch plan {
	case "wrong_token_inline":
		if len(token) == 0 {
			token = make([]byte, 32)
		}
		token[0] ^= 0xff
	case "inline_plus_one":
		raw = append(raw, 0x78)
	case "inline_minus_one":
		if len(raw) > 0 {
			raw = raw[:len(raw)-1]
		}
	case "inline_bad_digest":
		if len(raw) > 0 {
			raw[0] ^= 0xff
		}
	}
	sm.addPiece(len(raw))
	fm := &localpb.FileMessage{
		OfferId: o.offerID,
		Kind: &localpb.FileMessage_Content{Content: &localpb.FileContent{
			Token: token, Raw: raw, Name: o.fileName, MediaType: o.mediaType,
		}},
	}
	if err := a.sendFile(ctx, peer, fm, newUUID()); err != nil {
		code, message := rpcError(err)
		a.emit(event{Event: "content_sent", OfferID: o.offerID, Plan: plan, OK: false, Code: code, Message: message, Bytes: uint64(len(raw)), AtMs: atMs()})
		a.reportSenderFailure(o, "connection_lost")
		return "failed", firstNonEmpty(code, "invalid_argument")
	}
	a.emit(event{Event: "content_sent", OfferID: o.offerID, Plan: plan, OK: true, Bytes: uint64(len(raw)), AtMs: atMs()})
	select {
	case <-ctx.Done():
	case <-time.After(31 * time.Minute):
		return "failed", "connection_lost"
	}
	o.mu.Lock()
	res := o.result
	o.mu.Unlock()
	if res == nil {
		return "failed", "connection_lost"
	}
	return "", ""
}

func randomStartNonce() []byte {
	n, err := randomNonce()
	if err != nil {
		return make([]byte, 16)
	}
	return n
}

// awaitResultAfterStream waits briefly for the result delivery after a stream
// ended, so plan_done reports the result's reason when one arrives.
// reportSenderFailure tells the receiving side the transfer failed when the
// sender's connection ended before any result arrived.
func (a *agent) reportSenderFailure(o *outgoingOffer, reason string) {
	o.mu.Lock()
	res := o.result
	peer := o.peerAddr
	if peer == "" {
		peer = o.to
	}
	o.mu.Unlock()
	if res != nil {
		return
	}
	_ = a.sendResult(a.ctx, peer, o.offerID, "failed", reason, 0, false)
}

func awaitResultAfterStream(ctx context.Context, o *outgoingOffer, wait time.Duration) {
	o.mu.Lock()
	has := o.result != nil
	o.mu.Unlock()
	if has {
		return
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (a *agent) sendChannelHonest(ctx context.Context, o *outgoingOffer, sm *planSummary) (string, string) {
	if !o.hasKeys {
		return "failed", "protocol_error"
	}
	token := make([]byte, 32)
	o.mu.Lock()
	if len(o.token) == 32 {
		copy(token, o.token)
	} else {
		token = nil
	}
	o.mu.Unlock()
	if len(token) != 32 {
		return "failed", "protocol_error"
	}
	conn, err := senderConnect(ctx, a, o, token, randomStartNonce())
	if err != nil {
		sm.StreamError = streamErrorText(err)
		a.emit(event{Event: "stream_ended", OfferID: o.offerID, Plan: "channel_honest", StreamError: sm.StreamError, AtMs: atMs()})
		var ab *abortError
		if errors.As(err, &ab) {
			awaitResultAfterStream(ctx, o, 2*time.Second)
			return "failed", ab.reason
		}
		awaitResultAfterStream(ctx, o, 2*time.Second)
		a.reportSenderFailure(o, "connection_lost")
		return "failed", "connection_lost"
	}
	defer func() { _ = conn.stream.Close() }()
	sm.Connections++
	events := startSenderReader(conn)
	offset := conn.resume
	for offset < o.size {
		n := int(o.size - offset)
		if n > 65536 {
			n = 65536
		}
		data, err := o.contentAt(offset, n)
		if err != nil {
			return "failed", "source_changed"
		}
		body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: offset, Data: data}}}
		if err := sendBody(conn, body); err != nil {
			awaitResultAfterStream(ctx, o, 2*time.Second)
			a.reportSenderFailure(o, "connection_lost")
			return "failed", "connection_lost"
		}
		sm.addPiece(n)
		a.emit(event{Event: "piece_sent", OfferID: o.offerID, Plan: "channel_honest", Offset: offset, Bytes: uint64(n), AtMs: atMs()})
		offset += uint64(n)
		select {
		case ev, ok := <-events:
			if ok {
				if stop, out, reason := a.handleSenderEvent(o, "channel_honest", sm, ev); stop {
					return out, reason
				}
			}
		default:
		}
	}
	if err := sendBody(conn, &localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}}); err != nil {
		awaitResultAfterStream(ctx, o, 2*time.Second)
		a.reportSenderFailure(o, "connection_lost")
		return "failed", "connection_lost"
	}
	deadline := time.NewTimer(60 * time.Second)
	defer deadline.Stop()
	gotDone := false
	for {
		select {
		case <-ctx.Done():
			o.mu.Lock()
			res := o.result
			o.mu.Unlock()
			if res != nil {
				return "", ""
			}
			return "failed", "connection_lost"
		case <-deadline.C:
			return "failed", "connection_lost"
		case ev, ok := <-events:
			if !ok {
				awaitResultAfterStream(ctx, o, 3*time.Second)
				o.mu.Lock()
				res := o.result
				o.mu.Unlock()
				if res != nil {
					return "", ""
				}
				return "failed", "connection_lost"
			}
			if ev.done {
				gotDone = true
				awaitResultAfterStream(ctx, o, 10*time.Second)
				o.mu.Lock()
				res := o.result
				o.mu.Unlock()
				if res != nil || gotDone {
					return "", ""
				}
			}
			if stop, out, reason := a.handleSenderEvent(o, "channel_honest", sm, ev); stop {
				awaitResultAfterStream(ctx, o, 2*time.Second)
				o.mu.Lock()
				res := o.result
				o.mu.Unlock()
				if res != nil {
					return "", ""
				}
				return out, reason
			}
		}
	}
}

func (a *agent) sendWrongTokenConnection(ctx context.Context, o *outgoingOffer, sm *planSummary) (string, string) {
	if !o.hasKeys {
		return "failed", "protocol_error"
	}
	o.mu.Lock()
	token := append([]byte(nil), o.token...)
	o.mu.Unlock()
	if len(token) == 0 {
		token = make([]byte, 32)
	}
	token[0] ^= 0xff
	_, err := senderConnect(ctx, a, o, token, randomStartNonce())
	if err != nil {
		sm.StreamError = streamErrorText(err)
		a.emit(event{Event: "stream_ended", OfferID: o.offerID, Plan: "wrong_token_connection", StreamError: sm.StreamError, AtMs: atMs()})
		var ab *abortError
		if errors.As(err, &ab) {
			awaitResultAfterStream(ctx, o, 3*time.Second)
			return "failed", ab.reason
		}
		awaitResultAfterStream(ctx, o, 3*time.Second)
		return "failed", streamFailureReason(err)
	}
	awaitResultAfterStream(ctx, o, 5*time.Second)
	return "failed", "token_rejected"
}

func senderConnectNamed(ctx context.Context, a *agent, o *outgoingOffer, token, startNonce []byte, startOfferID string) (*channelConn, error) {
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
	if err := stream.Send(transfertest.Start(startOfferID, token, startNonce)); err != nil {
		_ = stream.Close()
		return nil, err
	}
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
		return nil, fmt.Errorf("expected Ready")
	}
	session, resume, err := senderSession(keys, receiverKey, offerID, startNonce, ready)
	if err != nil {
		_ = stream.Close()
		return nil, err
	}
	a.emit(event{Event: "ready", OfferID: offerID, Resume: resume, StreamPath: pathName(path), OK: true, AtMs: atMs()})
	return &channelConn{stream: stream, session: session, path: path, startNonce: startNonce, readyNonce: ready.GetNonce(), resume: resume}, nil
}

func (a *agent) sendStartOtherOffer(ctx context.Context, o *outgoingOffer, sm *planSummary) (string, string) {
	other := optString(o.options, "other_offer_id")
	if other == "" {
		return "failed", "invalid_argument"
	}
	if !o.hasKeys {
		return "failed", "protocol_error"
	}
	o.mu.Lock()
	token := append([]byte(nil), o.token...)
	o.mu.Unlock()
	if len(token) < 32 {
		token = make([]byte, 32)
	}
	token[0] ^= 0xff
	conn, err := senderConnectNamed(ctx, a, o, token, randomStartNonce(), other)
	if err != nil {
		sm.StreamError = streamErrorText(err)
		a.emit(event{Event: "stream_ended", OfferID: o.offerID, Plan: "start_other_offer", StreamError: sm.StreamError, AtMs: atMs()})
		var ab *abortError
		if errors.As(err, &ab) {
			awaitResultAfterStream(ctx, o, 3*time.Second)
			return "failed", ab.reason
		}
		awaitResultAfterStream(ctx, o, 3*time.Second)
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	sm.Connections++
	events := startSenderReader(conn)
	return a.waitResultEvents(ctx, o, "start_other_offer", sm, events, 10*time.Second)
}

// sendCorruptSealedData opens a channel connection and sends one Data record
// whose sealed ciphertext has one byte flipped.
func (a *agent) sendCorruptSealedData(ctx context.Context, o *outgoingOffer, sm *planSummary) (string, string) {
	o.mu.Lock()
	token := append([]byte(nil), o.token...)
	o.mu.Unlock()
	if len(token) != 32 {
		return "failed", "protocol_error"
	}
	conn, err := senderConnect(ctx, a, o, token, randomStartNonce())
	if err != nil {
		sm.StreamError = streamErrorText(err)
		awaitResultAfterStream(ctx, o, 2*time.Second)
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	sm.Connections++
	events := startSenderReader(conn)
	n := uint64(65536)
	if o.size < n {
		n = o.size
	}
	if n == 0 {
		n = 1
	}
	data, err := o.contentAt(0, int(n))
	if err != nil {
		return "failed", "source_changed"
	}
	body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0, Data: data}}}
	record, err := conn.session.Seal(body)
	if err != nil {
		return "failed", "protocol_error"
	}
	var rec localpb.TransferRecord
	if err := proto.Unmarshal(record, &rec); err != nil {
		return "failed", "protocol_error"
	}
	sealed := rec.GetSealed()
	if len(sealed) == 0 {
		return "failed", "protocol_error"
	}
	sealed[len(sealed)-1] ^= 0x01
	record, err = proto.Marshal(&rec)
	if err != nil {
		return "failed", "protocol_error"
	}
	if err := conn.stream.Send(record); err != nil {
		awaitResultAfterStream(ctx, o, 2*time.Second)
		return "failed", streamFailureReason(err)
	}
	sm.addPiece(len(data))
	a.emit(event{Event: "piece_sent", OfferID: o.offerID, Plan: "corrupt_sealed_data", Offset: 0, Bytes: uint64(len(data)), AtMs: atMs()})
	return a.waitResultEvents(ctx, o, "corrupt_sealed_data", sm, events, 60*time.Second)
}

func (a *agent) sendBadPiece(ctx context.Context, o *outgoingOffer, plan string, sm *planSummary) (string, string) {
	o.mu.Lock()
	token := append([]byte(nil), o.token...)
	o.mu.Unlock()
	if len(token) != 32 {
		return "failed", "protocol_error"
	}
	conn, err := senderConnect(ctx, a, o, token, randomStartNonce())
	if err != nil {
		sm.StreamError = streamErrorText(err)
		awaitResultAfterStream(ctx, o, 2*time.Second)
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	sm.Connections++
	events := startSenderReader(conn)
	var data []byte
	if plan == "pieces_of_one" {
		data = []byte{0x41}
	} else {
		data = []byte{}
	}
	body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0, Data: data}}}
	if err := sendBody(conn, body); err != nil {
		awaitResultAfterStream(ctx, o, 2*time.Second)
		return "failed", streamFailureReason(err)
	}
	sm.addPiece(len(data))
	a.emit(event{Event: "piece_sent", OfferID: o.offerID, Plan: plan, Offset: 0, Bytes: uint64(len(data)), AtMs: atMs()})
	return a.waitResultEvents(ctx, o, plan, sm, events, 60*time.Second)
}

// waitResultEvents waits for the transfer result after a terminal action; it
// handles acknowledgements and stream endings.
func (a *agent) waitResultEvents(ctx context.Context, o *outgoingOffer, plan string, sm *planSummary, events <-chan senderReaderEvent, bound time.Duration) (string, string) {
	timer := time.NewTimer(bound)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			o.mu.Lock()
			res := o.result
			o.mu.Unlock()
			if res != nil {
				a.drainSenderAcks(o, plan, sm, events)
				return "", ""
			}
			return "failed", "connection_lost"
		case <-timer.C:
			return "failed", "connection_lost"
		case ev, ok := <-events:
			if !ok {
				awaitResultAfterStream(ctx, o, 3*time.Second)
				o.mu.Lock()
				res := o.result
				o.mu.Unlock()
				if res != nil {
					return "", ""
				}
				if sm.StreamError != "" {
					return "failed", sm.StreamError
				}
				return "failed", "connection_lost"
			}
			if stop, out, reason := a.handleSenderEvent(o, plan, sm, ev); stop {
				awaitResultAfterStream(ctx, o, 2*time.Second)
				o.mu.Lock()
				res := o.result
				o.mu.Unlock()
				if res != nil {
					return "", ""
				}
				return out, reason
			}
		}
	}
}

// drainSenderAcks waits for the sender reader to stop after the result
// cancels the plan context and handles every acknowledgement it queued before
// exiting, so a final Ack already read from the stream is not lost.
func (a *agent) drainSenderAcks(o *outgoingOffer, plan string, sm *planSummary, events <-chan senderReaderEvent) {
	for ev := range events {
		if ev.ack > 0 {
			a.handleSenderEvent(o, plan, sm, ev)
		}
	}
}

func (a *agent) sendOnePastSize(ctx context.Context, o *outgoingOffer, sm *planSummary) (string, string) {
	o.mu.Lock()
	token := append([]byte(nil), o.token...)
	o.mu.Unlock()
	if len(token) != 32 {
		return "failed", "protocol_error"
	}
	conn, err := senderConnect(ctx, a, o, token, randomStartNonce())
	if err != nil {
		sm.StreamError = streamErrorText(err)
		awaitResultAfterStream(ctx, o, 2*time.Second)
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	sm.Connections++
	events := startSenderReader(conn)
	offset := conn.resume
	for offset < o.size {
		n := int(o.size - offset)
		if n > 65536 {
			n = 65536
		}
		data, err := o.contentAt(offset, n)
		if err != nil {
			return "failed", "source_changed"
		}
		body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: offset, Data: data}}}
		if err := sendBody(conn, body); err != nil {
			awaitResultAfterStream(ctx, o, 2*time.Second)
			return "failed", streamFailureReason(err)
		}
		sm.addPiece(n)
		offset += uint64(n)
	}
	if optBool(o.options, "pause_before_extra") {
		deadline := time.NewTimer(30 * time.Second)
		for sm.LastAck < o.size {
			select {
			case <-ctx.Done():
				deadline.Stop()
				o.mu.Lock()
				res := o.result
				o.mu.Unlock()
				if res != nil {
					return "", ""
				}
				return "failed", "connection_lost"
			case <-deadline.C:
				return "failed", "connection_lost"
			case ev, ok := <-events:
				if !ok {
					deadline.Stop()
					awaitResultAfterStream(ctx, o, 2*time.Second)
					o.mu.Lock()
					res := o.result
					o.mu.Unlock()
					if res != nil {
						return "", ""
					}
					return "failed", "connection_lost"
				}
				if stop, out, reason := a.handleSenderEvent(o, "one_past_size", sm, ev); stop {
					deadline.Stop()
					awaitResultAfterStream(ctx, o, 2*time.Second)
					o.mu.Lock()
					res := o.result
					o.mu.Unlock()
					if res != nil {
						return "", ""
					}
					return out, reason
				}
			}
		}
		deadline.Stop()
		a.emit(event{Event: "plan_paused", OfferID: o.offerID, Plan: "one_past_size", AtMs: atMs()})
		select {
		case <-ctx.Done():
			o.mu.Lock()
			res := o.result
			o.mu.Unlock()
			if res != nil {
				return "", ""
			}
			return "failed", "connection_lost"
		case <-o.release:
		}
	}
	extra := make([]byte, 65536)
	body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: o.size, Data: extra}}}
	if err := sendBody(conn, body); err != nil {
		awaitResultAfterStream(ctx, o, 2*time.Second)
		return "failed", streamFailureReason(err)
	}
	sm.addPiece(len(extra))
	a.emit(event{Event: "piece_sent", OfferID: o.offerID, Plan: "one_past_size", Offset: o.size, Bytes: uint64(len(extra)), AtMs: atMs()})
	return a.waitResultEvents(ctx, o, "one_past_size", sm, events, 60*time.Second)
}

// sendContentSizePlan sends channel content of one byte more than offered
// (one_byte_more), one byte fewer (one_byte_fewer), or the offered size with
// another digest (another_digest).
func (a *agent) sendContentSizePlan(ctx context.Context, o *outgoingOffer, plan string, sm *planSummary) (string, string) {
	o.mu.Lock()
	token := append([]byte(nil), o.token...)
	o.mu.Unlock()
	if len(token) != 32 {
		return "failed", "protocol_error"
	}
	conn, err := senderConnect(ctx, a, o, token, randomStartNonce())
	if err != nil {
		sm.StreamError = streamErrorText(err)
		awaitResultAfterStream(ctx, o, 2*time.Second)
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	sm.Connections++
	events := startSenderReader(conn)
	total := o.size
	switch plan {
	case "one_byte_more":
		total = o.size + 1
	case "one_byte_fewer":
		if o.size > 0 {
			total = o.size - 1
		}
	}
	offset := conn.resume
	for offset < total {
		n := int(total - offset)
		if n > 65536 {
			n = 65536
		}
		data, err := o.contentAt(offset, n)
		if err != nil {
			return "failed", "source_changed"
		}
		if plan == "another_digest" && offset == 0 && len(data) > 0 {
			data[0] ^= 0xff
		}
		body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: offset, Data: data}}}
		if err := sendBody(conn, body); err != nil {
			awaitResultAfterStream(ctx, o, 2*time.Second)
			return "failed", streamFailureReason(err)
		}
		sm.addPiece(n)
		offset += uint64(n)
	}
	if plan == "one_byte_more" {
		// The extra byte already breaks the size rule when the offered size is
		// one less than a whole block; otherwise send the remaining block-sized
		// piece to keep the record valid-length and end size_mismatch.
		if offset == o.size+1 {
			// Nothing more to send: wait for the failure result.
			return a.waitResultEvents(ctx, o, plan, sm, events, 60*time.Second)
		}
	}
	if err := sendBody(conn, &localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}}); err != nil {
		awaitResultAfterStream(ctx, o, 2*time.Second)
		return "failed", streamFailureReason(err)
	}
	return a.waitResultEvents(ctx, o, plan, sm, events, 60*time.Second)
}

func (a *agent) sendStall(ctx context.Context, o *outgoingOffer, sm *planSummary) (string, string) {
	o.mu.Lock()
	token := append([]byte(nil), o.token...)
	o.mu.Unlock()
	if len(token) != 32 {
		return "failed", "protocol_error"
	}
	conn, err := senderConnect(ctx, a, o, token, randomStartNonce())
	if err != nil {
		sm.StreamError = streamErrorText(err)
		awaitResultAfterStream(ctx, o, 2*time.Second)
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	sm.Connections++
	events := startSenderReader(conn)
	limit := uint64(1 << 20)
	if o.size < limit {
		limit = o.size
	}
	offset := conn.resume
	for offset < limit {
		n := int(limit - offset)
		if n > 65536 {
			n = 65536
		}
		data, err := o.contentAt(offset, n)
		if err != nil {
			return "failed", "source_changed"
		}
		body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: offset, Data: data}}}
		if err := sendBody(conn, body); err != nil {
			awaitResultAfterStream(ctx, o, 2*time.Second)
			return "failed", streamFailureReason(err)
		}
		sm.addPiece(n)
		offset += uint64(n)
	}
	return a.waitResultEvents(ctx, o, "stall_1mib", sm, events, 120*time.Second)
}

func (a *agent) sendPaced(ctx context.Context, o *outgoingOffer, plan string, sm *planSummary, interval time.Duration) (string, string) {
	o.mu.Lock()
	token := append([]byte(nil), o.token...)
	o.mu.Unlock()
	if len(token) != 32 {
		return "failed", "protocol_error"
	}
	if ms := optInt(o.options, "interval_ms", 0); ms > 0 {
		interval = time.Duration(ms) * time.Millisecond
	}
	conn, err := senderConnect(ctx, a, o, token, randomStartNonce())
	if err != nil {
		sm.StreamError = streamErrorText(err)
		awaitResultAfterStream(ctx, o, 2*time.Second)
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	sm.Connections++
	events := startSenderReader(conn)
	offset := conn.resume
	for offset < o.size {
		if ctx.Err() != nil {
			break
		}
		select {
		case ev, ok := <-events:
			if !ok {
				awaitResultAfterStream(ctx, o, 3*time.Second)
				return "", ""
			}
			if stop, out, reason := a.handleSenderEvent(o, plan, sm, ev); stop {
				awaitResultAfterStream(ctx, o, 3*time.Second)
				o.mu.Lock()
				res := o.result
				o.mu.Unlock()
				if res != nil {
					return "", ""
				}
				return out, reason
			}
			continue
		default:
		}
		n := int(o.size - offset)
		if n > 65536 {
			n = 65536
		}
		data, err := o.contentAt(offset, n)
		if err != nil {
			return "failed", "source_changed"
		}
		body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: offset, Data: data}}}
		if err := sendBody(conn, body); err != nil {
			awaitResultAfterStream(ctx, o, 3*time.Second)
			o.mu.Lock()
			res := o.result
			o.mu.Unlock()
			if res != nil {
				return "", ""
			}
			return "failed", streamFailureReason(err)
		}
		sm.addPiece(n)
		a.emit(event{Event: "piece_sent", OfferID: o.offerID, Plan: plan, Offset: offset, Bytes: uint64(n), AtMs: atMs()})
		offset += uint64(n)
		if offset < o.size {
			timer := time.NewTimer(interval)
			stopped := false
			for !stopped {
				select {
				case <-ctx.Done():
					stopped = true
				case <-timer.C:
					stopped = true
				case ev, ok := <-events:
					if !ok {
						stopped = true
						break
					}
					if stop, out, reason := a.handleSenderEvent(o, plan, sm, ev); stop {
						awaitResultAfterStream(ctx, o, 3*time.Second)
						o.mu.Lock()
						res := o.result
						o.mu.Unlock()
						if res != nil {
							return "", ""
						}
						return out, reason
					}
				}
			}
			timer.Stop()
		}
	}
	if ctx.Err() != nil {
		o.mu.Lock()
		res := o.result
		o.mu.Unlock()
		if res != nil {
			return "", ""
		}
		return "failed", "connection_lost"
	}
	if err := sendBody(conn, &localpb.SealedBody{Body: &localpb.SealedBody_End{End: &localpb.TransferEnd{}}}); err != nil {
		awaitResultAfterStream(ctx, o, 3*time.Second)
		o.mu.Lock()
		res := o.result
		o.mu.Unlock()
		if res != nil {
			return "", ""
		}
		return "failed", streamFailureReason(err)
	}
	return a.waitResultEvents(ctx, o, plan, sm, events, 120*time.Second)
}

func (a *agent) sendDropReopen(ctx context.Context, o *outgoingOffer, sm *planSummary) (string, string) {
	o.mu.Lock()
	token := append([]byte(nil), o.token...)
	o.mu.Unlock()
	if len(token) != 32 {
		return "failed", "protocol_error"
	}
	sentFirst := false
	var lastByteAnchorMs int64
	interval := time.Duration(optInt(o.options, "interval_ms", 20000)) * time.Millisecond
	ackWait := time.Duration(optInt(o.options, "ack_wait_ms", 15000)) * time.Millisecond
	for ctx.Err() == nil {
		conn, err := senderConnect(ctx, a, o, token, randomStartNonce())
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			sm.StreamError = streamErrorText(err)
			a.emit(event{Event: "stream_ended", OfferID: o.offerID, Plan: "drop_reopen_20s", StreamError: sm.StreamError, AtMs: atMs()})
			awaitResultAfterStream(ctx, o, 2*time.Second)
			return "failed", streamFailureReason(err)
		}
		sm.Connections++
		events := startSenderReader(conn)
		first := !sentFirst
		if first {
			limit := uint64(1 << 20)
			if o.size < limit {
				limit = o.size
			}
			offset := conn.resume
			for offset < limit {
				n := int(limit - offset)
				if n > 65536 {
					n = 65536
				}
				data, err := o.contentAt(offset, n)
				if err != nil {
					_ = conn.stream.Close()
					return "failed", "source_changed"
				}
				body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: offset, Data: data}}}
				if offset+uint64(n) == limit {
					lastByteAnchorMs = time.Now().UnixMilli()
				}
				if err := sendBody(conn, body); err != nil {
					break
				}
				sm.addPiece(n)
				offset += uint64(n)
			}
			a.emit(event{Event: "data_sent", OfferID: o.offerID, Plan: "drop_reopen_20s", Offset: limit, Bytes: limit, AtMs: atMs(), AtUnixMs: lastByteAnchorMs})
			// Give the receiver's acknowledgement timer time to report the
			// verified prefix before the connection drops.
			wait := time.NewTimer(ackWait)
			for waiting := true; waiting; {
				select {
				case <-ctx.Done():
					waiting = false
				case <-wait.C:
					waiting = false
				case ev, ok := <-events:
					if !ok {
						waiting = false
						break
					}
					if ev.ack >= limit {
						sm.addAck(ev.ack)
						a.emit(event{Event: "ack", OfferID: o.offerID, Plan: "drop_reopen_20s", Offset: ev.ack, Bytes: ev.ack, AtMs: atMs()})
						waiting = false
					} else if stop, out, reason := a.handleSenderEvent(o, "drop_reopen_20s", sm, ev); stop {
						_ = conn.stream.Close()
						awaitResultAfterStream(ctx, o, 2*time.Second)
						o.mu.Lock()
						res := o.result
						o.mu.Unlock()
						if res != nil {
							return "", ""
						}
						return out, reason
					}
				}
			}
			wait.Stop()
			sentFirst = true
		}
		if first {
			_ = conn.stream.Close()
			if ctx.Err() != nil {
				break
			}
			o.mu.Lock()
			res := o.result
			o.mu.Unlock()
			if res != nil {
				return "", ""
			}
			continue
		}
		// Hold the connection open for the interval before dropping and
		// reopening it.
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		_ = conn.stream.Close()
	}
	o.mu.Lock()
	res := o.result
	o.mu.Unlock()
	if res != nil {
		return "", ""
	}
	return "failed", "connection_lost"
}

func (a *agent) sendIdleAfterStart(ctx context.Context, o *outgoingOffer, sm *planSummary) (string, string) {
	o.mu.Lock()
	token := append([]byte(nil), o.token...)
	o.mu.Unlock()
	if len(token) != 32 {
		return "failed", "protocol_error"
	}
	conn, err := senderConnect(ctx, a, o, token, randomStartNonce())
	if err != nil {
		sm.StreamError = streamErrorText(err)
		a.emit(event{Event: "stream_ended", OfferID: o.offerID, Plan: "idle_after_start", StreamError: sm.StreamError, AtMs: atMs()})
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	sm.Connections++
	events := startSenderReader(conn)
	return a.waitResultEvents(ctx, o, "idle_after_start", sm, events, 10*time.Minute)
}

func (a *agent) sendRecordIncoming(ctx context.Context, o *outgoingOffer, sm *planSummary) (string, string) {
	o.mu.Lock()
	token := append([]byte(nil), o.token...)
	o.mu.Unlock()
	if len(token) != 32 {
		return "failed", "protocol_error"
	}
	conn, err := senderConnect(ctx, a, o, token, randomStartNonce())
	if err != nil {
		sm.StreamError = streamErrorText(err)
		a.emit(event{Event: "stream_ended", OfferID: o.offerID, Plan: "record_incoming", StreamError: sm.StreamError, AtMs: atMs()})
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	sm.Connections++
	duration := time.Duration(optInt(o.options, "duration_ms", 5000)) * time.Millisecond
	type arrival struct {
		n   int64
		err error
	}
	arrivals := make(chan arrival, 256)
	go func() {
		defer close(arrivals)
		for {
			raw, err := conn.stream.Recv()
			if err != nil {
				arrivals <- arrival{err: err}
				return
			}
			arrivals <- arrival{n: int64(len(raw))}
		}
	}()
	start := time.Now()
	deadline := start.Add(duration)
	buckets := []int64{}
	total := int64(0)
	var readErr error
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-timer.C:
			break loop
		case ev, ok := <-arrivals:
			if !ok {
				break loop
			}
			if ev.err != nil {
				readErr = ev.err
				sm.StreamError = streamErrorText(ev.err)
				a.emit(event{Event: "stream_ended", OfferID: o.offerID, Plan: "record_incoming", StreamError: sm.StreamError, AtMs: atMs()})
				break loop
			}
			sec := int(time.Since(start) / time.Second)
			for len(buckets) <= sec {
				buckets = append(buckets, 0)
			}
			buckets[sec] += ev.n
			total += ev.n
		}
	}
	sm.ReceivedBytes = uint64(total)
	sm.ArrivalsPerSec = buckets
	sm.Evidence = fmt.Sprintf("buckets=%v total=%d duration_ms=%d", buckets, total, duration.Milliseconds())
	// Hash the arrival schedule so tests can compare exact numbers too.
	sum := sha256.Sum256([]byte(fmt.Sprintf("%v/%d", buckets, total)))
	sm.ReceivedSHA256 = hex.EncodeToString(sum[:])
	if readErr != nil {
		awaitResultAfterStream(ctx, o, 2*time.Second)
		o.mu.Lock()
		res := o.result
		o.mu.Unlock()
		if res != nil {
			return "", ""
		}
		return "failed", streamFailureReason(readErr)
	}
	return "completed", ""
}
