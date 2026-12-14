package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"hash"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/testkit/transfertest"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// runReceivePlan runs one receiving plan and emits plan_done.
func (a *agent) runReceivePlan(ctx context.Context, in *incomingOffer, plan string) {
	started := atMs()
	sm := &planSummary{}
	outcome, reason := a.execReceivePlan(ctx, in, plan, sm)
	in.mu.Lock()
	res := in.result
	ch := in.resultCh
	in.mu.Unlock()
	if res == nil && outcome != "completed" {
		timer := time.NewTimer(1500 * time.Millisecond)
		select {
		case <-ch:
		case <-timer.C:
		}
		timer.Stop()
		in.mu.Lock()
		res = in.result
		in.mu.Unlock()
	}
	if res != nil {
		outcome = res.Outcome
		reason = res.Reason
	}
	a.emit(event{
		Event:          "plan_done",
		OfferID:        in.offerID,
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

func (a *agent) execReceivePlan(ctx context.Context, in *incomingOffer, plan string, sm *planSummary) (string, string) {
	switch plan {
	case "no_open":
		<-ctx.Done()
		return "failed", "connection_lost"
	case "no_start":
		return a.receiveNoStart(ctx, in, sm)
	case "honest", "record":
		return a.receiveHonest(ctx, in, plan, sm, plan == "record")
	case "stop_ack":
		return a.receiveStopAck(ctx, in, sm)
	case "slow_8kib":
		return a.receiveSlow(ctx, in, sm)
	case "ack_unsent":
		return a.receiveAckUnsent(ctx, in, sm)
	case "ack_regress":
		return a.receiveAckRegress(ctx, in, sm)
	case "ack_every_piece":
		return a.receiveAckEveryPiece(ctx, in, sm)
	case "ack_resume0_after_8mib":
		return a.receiveAckResume0(ctx, in, sm)
	case "drop_after_ack_1mib":
		return a.receiveDropAfterAck(ctx, in, sm)
	case "drop_after_unacked_30mib":
		return a.receiveDropUnacked(ctx, in, sm)
	case "drop_reopen_20s":
		return a.receiveDropReopen(ctx, in, sm)
	case "write_fast":
		return a.receiveWriteFast(ctx, in, sm)
	case "abort_token_text":
		return a.receiveAbortTokenText(ctx, in, sm)
	case "idle_after_start":
		return a.receiveIdle(ctx, in, sm)
	}
	return "failed", "invalid_argument"
}

// closeOnDone closes stream when ctx ends, waking a blocked Recv.
func closeOnDone(ctx context.Context, conn *channelConn) func() {
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.stream.Close()
		case <-done:
		}
	}()
	return func() { close(done) }
}

type recvMetrics struct {
	verified  uint64
	hashed    uint64
	hash      hash.Hash
	lastAck   uint64
	lastAckAt time.Time
	totalData uint64
}

func newRecvMetrics(resume uint64, hashIt bool) *recvMetrics {
	m := &recvMetrics{verified: resume, lastAck: resume, lastAckAt: time.Now()}
	if hashIt {
		m.hash = sha256.New()
	}
	return m
}

func (m *recvMetrics) fillRecordSummary(sm *planSummary) {
	if m.hash == nil {
		return
	}
	sm.ReceivedBytes = m.hashed
	sm.ReceivedSHA256 = hex.EncodeToString(m.hash.Sum(nil))
}

func sendAckBody(conn *channelConn, off uint64, sm *planSummary) error {
	body := &localpb.SealedBody{Body: &localpb.SealedBody_Ack{Ack: &localpb.TransferAck{Offset: off}}}
	if err := sendBody(conn, body); err != nil {
		return err
	}
	sm.Acks++
	if off > sm.LastAck {
		sm.LastAck = off
	}
	return nil
}

func (a *agent) startReceiverConn(ctx context.Context, in *incomingOffer, plan string, sm *planSummary, resume uint64) (*channelConn, error) {
	conn, _, err := receiverConnect(ctx, a, in, resume)
	if err != nil {
		return nil, err
	}
	sm.Connections++
	return conn, nil
}

func (a *agent) receiveHonest(ctx context.Context, in *incomingOffer, plan string, sm *planSummary, hashIt bool) (string, string) {
	conn, err := a.startReceiverConn(ctx, in, plan, sm, 0)
	if err != nil {
		sm.StreamError = streamErrorText(err)
		a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: plan, StreamError: sm.StreamError, AtMs: atMs()})
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	stopClose := closeOnDone(ctx, conn)
	defer stopClose()
	m := newRecvMetrics(0, hashIt)
	defer m.fillRecordSummary(sm)
	for {
		raw, err := conn.stream.Recv()
		if err != nil {
			sm.StreamError = streamErrorText(err)
			a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: plan, StreamError: sm.StreamError, AtMs: atMs()})
			return "failed", streamFailureReason(err)
		}
		body, err := conn.session.Open(raw)
		if err != nil {
			return "failed", "checksum_mismatch"
		}
		switch {
		case body.GetData() != nil:
			data := body.GetData()
			off := data.GetOffset()
			n := len(data.GetData())
			if off != m.verified {
				return "failed", "checksum_mismatch"
			}
			if n == 0 || n > 65536 || (n != 65536 && off+uint64(n) != in.size) {
				return "failed", "protocol_error"
			}
			if off > in.size || uint64(n) > in.size-off {
				return "failed", "size_mismatch"
			}
			if hashIt {
				_, _ = m.hash.Write(data.GetData())
				m.hashed += uint64(n)
			}
			m.verified = off + uint64(n)
			m.totalData += uint64(n)
			if m.verified-m.lastAck >= 4<<20 || time.Since(m.lastAckAt) >= 10*time.Second {
				if err := sendAckBody(conn, m.verified, sm); err != nil {
					return "failed", streamFailureReason(err)
				}
				m.lastAck = m.verified
				m.lastAckAt = time.Now()
			}
		case body.GetEnd() != nil:
			if m.verified != in.size {
				return "failed", "size_mismatch"
			}
			if m.verified > m.lastAck {
				if err := sendAckBody(conn, m.verified, sm); err != nil {
					return "failed", streamFailureReason(err)
				}
				m.lastAck = m.verified
			}
			done := &localpb.SealedBody{Body: &localpb.SealedBody_Done{Done: &localpb.TransferDone{}}}
			if err := sendBody(conn, done); err != nil {
				return "failed", streamFailureReason(err)
			}
			_ = a.sendResult(a.ctx, in.senderUnique, in.offerID, "completed", "", in.size, false)
			return "completed", ""
		case body.GetAbort() != nil:
			sm.StreamError = body.GetAbort().GetReason()
			return "failed", body.GetAbort().GetReason()
		default:
			return "failed", "protocol_error"
		}
	}
}

func (a *agent) receiveNoStart(ctx context.Context, in *incomingOffer, sm *planSummary) (string, string) {
	for {
		if ctx.Err() != nil {
			return "failed", "connection_lost"
		}
		a.emit(event{Event: "stream_requested", OfferID: in.offerID, Plan: "no_start", OK: true, AtMs: atMs()})
		stream, path, err := openConn(ctx, a, in.offerID, in.senderUnique)
		if err != nil {
			sm.StreamError = streamErrorText(err)
			a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: "no_start", StreamError: sm.StreamError, AtMs: atMs()})
			if ctx.Err() != nil {
				return "failed", "connection_lost"
			}
			if strings.Contains(sm.StreamError, "peer_unreachable") {
				continue
			}
			return "failed", streamFailureReason(err)
		}
		sm.Connections++
		a.emit(event{Event: "stream_opened", OfferID: in.offerID, Plan: "no_start", StreamPath: pathName(path), OK: true, AtMs: atMs()})
		start, abort, err := readStart(stream)
		if err != nil || abort != nil {
			_ = stream.Close()
			if abort != nil {
				sm.StreamError = abort.GetReason()
			} else {
				sm.StreamError = streamErrorText(err)
			}
			a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: "no_start", StreamError: sm.StreamError, AtMs: atMs()})
			if ctx.Err() != nil {
				return "failed", "connection_lost"
			}
			continue
		}
		_ = start
		a.emit(event{Event: "start_received", OfferID: in.offerID, Plan: "no_start", OK: true, AtMs: atMs()})
		conn := &channelConn{stream: stream, path: path}
		stop := closeOnDone(ctx, conn)
		_, err = stream.Recv()
		stop()
		_ = stream.Close()
		text := streamErrorText(err)
		sm.StreamError = text
		a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: "no_start", StreamError: text, AtMs: atMs()})
		if ctx.Err() != nil {
			return "failed", "connection_lost"
		}
	}
}

func (a *agent) receiveStopAck(ctx context.Context, in *incomingOffer, sm *planSummary) (string, string) {
	conn, err := a.startReceiverConn(ctx, in, "stop_ack", sm, 0)
	if err != nil {
		sm.StreamError = streamErrorText(err)
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	stop := closeOnDone(ctx, conn)
	defer stop()
	for {
		raw, err := conn.stream.Recv()
		if err != nil {
			sm.StreamError = streamErrorText(err)
			a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: "stop_ack", StreamError: sm.StreamError, AtMs: atMs()})
			return "failed", streamFailureReason(err)
		}
		body, err := conn.session.Open(raw)
		if err != nil {
			return "failed", "checksum_mismatch"
		}
		switch {
		case body.GetData() != nil:
			// Bytes are read but never acknowledged.
		case body.GetEnd() != nil:
			// Deliberately no Ack and no Done.
		case body.GetAbort() != nil:
			return "failed", body.GetAbort().GetReason()
		}
	}
}

func (a *agent) receiveSlow(ctx context.Context, in *incomingOffer, sm *planSummary) (string, string) {
	conn, err := a.startReceiverConn(ctx, in, "slow_8kib", sm, 0)
	if err != nil {
		sm.StreamError = streamErrorText(err)
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	stop := closeOnDone(ctx, conn)
	defer stop()
	m := newRecvMetrics(0, false)
	for {
		raw, err := conn.stream.Recv()
		if err != nil {
			sm.StreamError = streamErrorText(err)
			a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: "slow_8kib", StreamError: sm.StreamError, AtMs: atMs()})
			return "failed", streamFailureReason(err)
		}
		body, err := conn.session.Open(raw)
		if err != nil {
			return "failed", "checksum_mismatch"
		}
		switch {
		case body.GetData() != nil:
			data := body.GetData()
			off := data.GetOffset()
			n := len(data.GetData())
			if off != m.verified || n == 0 || n > 65536 || (n != 65536 && off+uint64(n) != in.size) {
				return "failed", "protocol_error"
			}
			if off > in.size || uint64(n) > in.size-off {
				return "failed", "size_mismatch"
			}
			m.verified = off + uint64(n)
			m.totalData += uint64(n)
			if m.verified > m.lastAck && time.Since(m.lastAckAt) >= 10*time.Second {
				if err := sendAckBody(conn, m.verified, sm); err != nil {
					return "failed", streamFailureReason(err)
				}
				m.lastAck = m.verified
				m.lastAckAt = time.Now()
			}
			timer := time.NewTimer(time.Duration(optInt(in.options, "pace_ms", 8000)) * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return "failed", "connection_lost"
			case <-timer.C:
			}
		case body.GetEnd() != nil:
			if m.verified != in.size {
				return "failed", "size_mismatch"
			}
			if err := sendAckBody(conn, m.verified, sm); err == nil {
				_ = sendBody(conn, &localpb.SealedBody{Body: &localpb.SealedBody_Done{Done: &localpb.TransferDone{}}})
				_ = a.sendResult(a.ctx, in.senderUnique, in.offerID, "completed", "", in.size, false)
				return "completed", ""
			}
			return "failed", "connection_lost"
		case body.GetAbort() != nil:
			return "failed", body.GetAbort().GetReason()
		}
	}
}

func (a *agent) receiveAckUnsent(ctx context.Context, in *incomingOffer, sm *planSummary) (string, string) {
	conn, err := a.startReceiverConn(ctx, in, "ack_unsent", sm, 0)
	if err != nil {
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	stop := closeOnDone(ctx, conn)
	defer stop()
	// Within the offered size, so only the not-yet-sent rule is broken.
	ackOffset := uint64(optInt(in.options, "ack_offset", 1))
	if ackOffset == 0 {
		ackOffset = 1
	}
	_ = sendAckBody(conn, ackOffset, sm)
	for {
		if _, err := conn.stream.Recv(); err != nil {
			sm.StreamError = streamErrorText(err)
			a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: "ack_unsent", StreamError: sm.StreamError, AtMs: atMs()})
			return "failed", "protocol_error"
		}
	}
}

func (a *agent) receiveAckRegress(ctx context.Context, in *incomingOffer, sm *planSummary) (string, string) {
	conn, err := a.startReceiverConn(ctx, in, "ack_regress", sm, 0)
	if err != nil {
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	stop := closeOnDone(ctx, conn)
	defer stop()
	var verified uint64
	target := uint64(131072)
	for {
		raw, err := conn.stream.Recv()
		if err != nil {
			sm.StreamError = streamErrorText(err)
			return "failed", "protocol_error"
		}
		body, err := conn.session.Open(raw)
		if err != nil {
			return "failed", "protocol_error"
		}
		if body.GetData() == nil {
			continue
		}
		verified = body.GetData().GetOffset() + uint64(len(body.GetData().GetData()))
		if verified >= target {
			break
		}
	}
	if err := sendAckBody(conn, verified, sm); err != nil {
		return "failed", streamFailureReason(err)
	}
	lower := verified / 2
	if lower == 0 {
		lower = 1
	}
	if err := sendAckBody(conn, lower, sm); err != nil {
		return "failed", streamFailureReason(err)
	}
	for {
		if _, err := conn.stream.Recv(); err != nil {
			sm.StreamError = streamErrorText(err)
			a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: "ack_regress", StreamError: sm.StreamError, AtMs: atMs()})
			return "failed", "protocol_error"
		}
	}
}

func (a *agent) receiveAckEveryPiece(ctx context.Context, in *incomingOffer, sm *planSummary) (string, string) {
	conn, err := a.startReceiverConn(ctx, in, "ack_every_piece", sm, 0)
	if err != nil {
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	stop := closeOnDone(ctx, conn)
	defer stop()
	var verified uint64
	for {
		raw, err := conn.stream.Recv()
		if err != nil {
			sm.StreamError = streamErrorText(err)
			a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: "ack_every_piece", StreamError: sm.StreamError, AtMs: atMs()})
			return "failed", "protocol_error"
		}
		body, err := conn.session.Open(raw)
		if err != nil {
			return "failed", "protocol_error"
		}
		if body.GetData() == nil {
			continue
		}
		data := body.GetData()
		verified = data.GetOffset() + uint64(len(data.GetData()))
		if err := sendAckBody(conn, verified, sm); err != nil {
			return "failed", streamFailureReason(err)
		}
	}
}

func (a *agent) receiveAckResume0(ctx context.Context, in *incomingOffer, sm *planSummary) (string, string) {
	conn, err := a.startReceiverConn(ctx, in, "ack_resume0_after_8mib", sm, 0)
	if err != nil {
		return "failed", streamFailureReason(err)
	}
	stop := closeOnDone(ctx, conn)
	var verified uint64
	target := uint64(optInt(in.options, "resume0_after_bytes", 8<<20))
	for verified < target {
		raw, err := conn.stream.Recv()
		if err != nil {
			stop()
			_ = conn.stream.Close()
			sm.StreamError = streamErrorText(err)
			return "failed", "protocol_error"
		}
		body, err := conn.session.Open(raw)
		if err != nil {
			stop()
			_ = conn.stream.Close()
			return "failed", "protocol_error"
		}
		if body.GetData() != nil {
			data := body.GetData()
			verified = data.GetOffset() + uint64(len(data.GetData()))
		}
	}
	if err := sendAckBody(conn, verified, sm); err != nil {
		stop()
		_ = conn.stream.Close()
		return "failed", "protocol_error"
	}
	timer := time.NewTimer(time.Duration(optInt(in.options, "drop_wait_ms", 1000)) * time.Millisecond)
	select {
	case <-ctx.Done():
		timer.Stop()
		stop()
		_ = conn.stream.Close()
		return "failed", "protocol_error"
	case <-timer.C:
	}
	stop()
	_ = conn.stream.Close()
	// The new connection answers Ready with offset 0 after the 8 MiB Ack.
	conn2, err := a.startReceiverConn(ctx, in, "ack_resume0_after_8mib", sm, 0)
	if err != nil {
		sm.StreamError = streamErrorText(err)
		return "failed", "protocol_error"
	}
	defer func() { _ = conn2.stream.Close() }()
	stop2 := closeOnDone(ctx, conn2)
	defer stop2()
	for {
		if _, err := conn2.stream.Recv(); err != nil {
			sm.StreamError = streamErrorText(err)
			a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: "ack_resume0_after_8mib", StreamError: sm.StreamError, AtMs: atMs()})
			return "failed", "protocol_error"
		}
	}
}

func (a *agent) receiveDropAfterAck(ctx context.Context, in *incomingOffer, sm *planSummary) (string, string) {
	var verified uint64
	limit := uint64(optInt(in.options, "limit_bytes", 1<<20))
	for ctx.Err() == nil {
		conn, _, err := receiverConnect(ctx, a, in, verified)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			// The sender's resend backoff can outlast one waiting Transfer
			// stream; open another until the sender gives the transfer up.
			sm.StreamError = streamErrorText(err)
			a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: "drop_after_ack_1mib", StreamError: sm.StreamError, AtMs: atMs()})
			timer := time.NewTimer(50 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
			continue
		}
		sm.Connections++
		startVerified := verified
		stopConn := false
		for !stopConn {
			raw, err := conn.stream.Recv()
			if err != nil {
				sm.StreamError = streamErrorText(err)
				_ = conn.stream.Close()
				stopConn = true
				break
			}
			body, err := conn.session.Open(raw)
			if err != nil {
				_ = conn.stream.Close()
				stopConn = true
				break
			}
			if body.GetData() == nil {
				continue
			}
			data := body.GetData()
			n := uint64(len(data.GetData()))
			verified = data.GetOffset() + n
			sm.Bytes += n
			if verified-startVerified >= limit {
				_ = sendAckBody(conn, verified, sm)
				timer := time.NewTimer(time.Duration(optInt(in.options, "drop_wait_ms", 300)) * time.Millisecond)
				select {
				case <-ctx.Done():
					timer.Stop()
				case <-timer.C:
				}
				_ = conn.stream.Close()
				stopConn = true
			}
		}
		if ctx.Err() != nil {
			break
		}
	}
	sm.ReceivedBytes = verified
	return "failed", "connection_lost"
}

func (a *agent) receiveDropUnacked(ctx context.Context, in *incomingOffer, sm *planSummary) (string, string) {
	var total uint64
	limit := uint64(optInt(in.options, "limit_bytes", 30<<20))
	for i := 0; i < 12; i++ {
		if ctx.Err() != nil {
			break
		}
		conn, _, err := receiverConnect(ctx, a, in, 0)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			sm.StreamError = streamErrorText(err)
			break
		}
		sm.Connections++
		var taken uint64
		stopConn := false
		for taken < limit && !stopConn {
			raw, err := conn.stream.Recv()
			if err != nil {
				sm.StreamError = streamErrorText(err)
				stopConn = true
				break
			}
			body, err := conn.session.Open(raw)
			if err != nil {
				stopConn = true
				break
			}
			if body.GetData() == nil {
				continue
			}
			n := uint64(len(body.GetData().GetData()))
			taken += n
			total += n
		}
		_ = conn.stream.Close()
		if ctx.Err() != nil {
			break
		}
	}
	sm.ReceivedBytes = total
	sm.Bytes = total
	return "failed", "connection_lost"
}

func (a *agent) receiveDropReopen(ctx context.Context, in *incomingOffer, sm *planSummary) (string, string) {
	conn, err := a.startReceiverConn(ctx, in, "drop_reopen_20s", sm, 0)
	if err != nil {
		return "failed", streamFailureReason(err)
	}
	stop := closeOnDone(ctx, conn)
	var verified uint64
	limit := uint64(optInt(in.options, "limit_bytes", 1<<20))
	for verified < limit {
		raw, err := conn.stream.Recv()
		if err != nil {
			stop()
			_ = conn.stream.Close()
			sm.StreamError = streamErrorText(err)
			return "failed", streamFailureReason(err)
		}
		body, err := conn.session.Open(raw)
		if err != nil {
			stop()
			_ = conn.stream.Close()
			return "failed", "checksum_mismatch"
		}
		if body.GetData() != nil {
			data := body.GetData()
			verified = data.GetOffset() + uint64(len(data.GetData()))
			sm.ReceivedBytes += uint64(len(data.GetData()))
		}
	}
	if err := sendAckBody(conn, verified, sm); err != nil {
		stop()
		_ = conn.stream.Close()
		return "failed", "protocol_error"
	}
	a.emit(event{Event: "ack", Agent: a.key, OfferID: in.offerID, Plan: "drop_reopen_20s", Offset: verified, Bytes: verified, OK: true, AtMs: atMs()})
	timer := time.NewTimer(time.Duration(optInt(in.options, "drop_wait_ms", 300)) * time.Millisecond)
	select {
	case <-ctx.Done():
		timer.Stop()
		stop()
		_ = conn.stream.Close()
		return "failed", "connection_lost"
	case <-timer.C:
	}
	stop()
	_ = conn.stream.Close()
	interval := time.Duration(optInt(in.options, "interval_ms", 20000)) * time.Millisecond
	for {
		if ctx.Err() != nil {
			return "failed", "connection_lost"
		}
		next, _, err := receiverConnect(ctx, a, in, verified)
		if err != nil {
			if ctx.Err() != nil {
				return "failed", "connection_lost"
			}
			sm.StreamError = streamErrorText(err)
			a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: "drop_reopen_20s", StreamError: sm.StreamError, AtMs: atMs()})
			awaitReceiveResult(ctx, in)
			return "failed", streamFailureReason(err)
		}
		_ = next
		sm.Connections++
		stopNext := closeOnDone(ctx, next)
		drained := make(chan struct{})
		go func() {
			defer close(drained)
			for {
				if _, err := next.stream.Recv(); err != nil {
					return
				}
			}
		}()
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		stopNext()
		_ = next.stream.Close()
		<-drained
	}
}

func awaitReceiveResult(ctx context.Context, in *incomingOffer) {
	in.mu.Lock()
	has := in.result != nil
	ch := in.resultCh
	in.mu.Unlock()
	if has {
		return
	}
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-ch:
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (a *agent) receiveWriteFast(ctx context.Context, in *incomingOffer, sm *planSummary) (string, string) {
	conn, err := a.startReceiverConn(ctx, in, "write_fast", sm, 0)
	if err != nil {
		sm.StreamError = streamErrorText(err)
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	stop := closeOnDone(ctx, conn)
	defer stop()
	duration := time.Duration(optInt(in.options, "duration_ms", 5000)) * time.Millisecond
	deadline := time.Now().Add(duration)
	payload := make([]byte, 512)
	for ctx.Err() == nil && time.Now().Before(deadline) {
		body := &localpb.SealedBody{Body: &localpb.SealedBody_Data{Data: &localpb.TransferData{Offset: 0, Data: payload}}}
		if err := sendBody(conn, body); err != nil {
			sm.StreamError = streamErrorText(err)
			return "failed", streamFailureReason(err)
		}
		sm.Pieces++
		sm.Bytes += uint64(len(payload))
	}
	return "completed", ""
}

func (a *agent) receiveAbortTokenText(ctx context.Context, in *incomingOffer, sm *planSummary) (string, string) {
	detail := optString(in.options, "detail")
	if detail == "" {
		detail = "the receiver's private diagnostic text"
	}
	stream, path, err := openConn(ctx, a, in.offerID, in.senderUnique)
	if err != nil {
		sm.StreamError = streamErrorText(err)
		return "failed", streamFailureReason(err)
	}
	sm.Connections++
	a.emit(event{Event: "stream_opened", OfferID: in.offerID, Plan: "abort_token_text", StreamPath: pathName(path), OK: true, AtMs: atMs()})
	if _, abort, err := readStart(stream); err != nil || abort != nil {
		_ = stream.Close()
		if abort != nil {
			return "failed", abort.GetReason()
		}
		return "failed", streamFailureReason(err)
	}
	_ = stream.Send(transfertest.Abort("token_rejected", detail))
	_ = stream.Close()
	sm.StreamError = "token_rejected"
	return "failed", "token_rejected"
}

func (a *agent) receiveIdle(ctx context.Context, in *incomingOffer, sm *planSummary) (string, string) {
	conn, err := a.startReceiverConn(ctx, in, "idle_after_start", sm, 0)
	if err != nil {
		sm.StreamError = streamErrorText(err)
		return "failed", streamFailureReason(err)
	}
	defer func() { _ = conn.stream.Close() }()
	stop := closeOnDone(ctx, conn)
	defer stop()
	for {
		raw, err := conn.stream.Recv()
		if err != nil {
			sm.StreamError = streamErrorText(err)
			a.emit(event{Event: "stream_ended", OfferID: in.offerID, Plan: "idle_after_start", StreamError: sm.StreamError, AtMs: atMs()})
			return "failed", streamFailureReason(err)
		}
		_, _ = conn.session.Open(raw)
	}
}
