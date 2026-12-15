package relay

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// TestQuotaPeriodBounds checks the UTC calendar bounds of the day, week and
// month quota periods and the reset time each reports.
func TestQuotaPeriodBounds(t *testing.T) {
	tests := []struct {
		name   string
		period QuotaPeriod
		now    time.Time
		start  time.Time
		resets time.Time
	}{
		{
			name:   "day",
			period: QuotaPeriodDay,
			now:    time.Date(2026, 12, 6, 23, 59, 59, 0, time.UTC),
			start:  time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC),
			resets: time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC),
		},
		{
			name:   "week on a Sunday night ends Monday",
			period: QuotaPeriodWeek,
			now:    time.Date(2026, 12, 6, 23, 59, 59, 0, time.UTC),
			start:  time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC),
			resets: time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC),
		},
		{
			name:   "week on a Monday starts that day",
			period: QuotaPeriodWeek,
			now:    time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC),
			start:  time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC),
			resets: time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC),
		},
		{
			name:   "month",
			period: QuotaPeriodMonth,
			now:    time.Date(2026, 12, 31, 23, 59, 59, 0, time.UTC),
			start:  time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
			resets: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name:   "month in a non-UTC zone takes UTC bounds",
			period: QuotaPeriodDay,
			now:    time.Date(2027, 1, 1, 0, 30, 0, 0, time.FixedZone("x", 3600)),
			start:  time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC),
			resets: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			start, resets := periodBounds(tc.period, tc.now)
			if !start.Equal(tc.start) || !resets.Equal(tc.resets) {
				t.Errorf("periodBounds(%s, %v) = %v, %v; want %v, %v",
					tc.period, tc.now, start, resets, tc.start, tc.resets)
			}
		})
	}
}

// TestMeterQuotaPeriodRolls checks that the meter rolls quota counters at the
// start of a UTC day, a week starting Monday and a month, using each user's
// effective period.
func TestMeterQuotaPeriodRolls(t *testing.T) {
	tests := []struct {
		name          string
		period        QuotaPeriod
		before        time.Time
		after         time.Time
		wantStart     time.Time
		wantNextStart time.Time
	}{
		{
			name:          "day",
			period:        QuotaPeriodDay,
			before:        time.Date(2026, 12, 6, 23, 59, 0, 0, time.UTC),
			after:         time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC),
			wantStart:     time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC),
			wantNextStart: time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC),
		},
		{
			name:          "week",
			period:        QuotaPeriodWeek,
			before:        time.Date(2026, 12, 6, 23, 59, 0, 0, time.UTC),
			after:         time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC),
			wantStart:     time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC),
			wantNextStart: time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC),
		},
		{
			name:          "month",
			period:        QuotaPeriodMonth,
			before:        time.Date(2026, 12, 31, 23, 59, 0, 0, time.UTC),
			after:         time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
			wantStart:     time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
			wantNextStart: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			now := tc.before
			m := newMeter(nil, nil, func() time.Time { return now })
			m.limits = func(string) quotaLimit { return quotaLimit{quota: 100, period: tc.period} }
			m.add("alice", 60)
			usage := m.usage().Users["alice"]
			if usage.QuotaUsed != 60 || !usage.QuotaPeriodStart.Equal(tc.wantStart) {
				t.Fatalf("before the roll: used %d start %v, want 60 %v", usage.QuotaUsed, usage.QuotaPeriodStart, tc.wantStart)
			}
			now = tc.after
			m.add("alice", 5)
			usage = m.usage().Users["alice"]
			if usage.QuotaUsed != 5 || !usage.QuotaPeriodStart.Equal(tc.wantNextStart) {
				t.Fatalf("after the roll: used %d start %v, want 5 %v", usage.QuotaUsed, usage.QuotaPeriodStart, tc.wantNextStart)
			}
			// The persisted snapshot carries the rolled counters.
			snapshot := m.usage()
			if got := snapshot.Users["alice"]; got.QuotaUsed != 5 || !got.QuotaPeriodStart.Equal(tc.wantNextStart) {
				t.Errorf("snapshot after roll = %+v, want used 5 start %v", got, tc.wantNextStart)
			}
		})
	}
}

// TestMeterQuotaNotifiedRaisedLoweredAndPeriodChange checks that QuotaUsedUp is
// reported once per period, resets when the quota is raised above the used
// bytes or removed, and that a changed effective period resets the count.
func TestMeterQuotaNotifiedRaisedLoweredAndPeriodChange(t *testing.T) {
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	m := newMeter(nil, nil, func() time.Time { return now })
	lim := quotaLimit{quota: 100, period: QuotaPeriodDay}
	m.limits = func(string) quotaLimit { return lim }

	res := m.addCounted("alice", 100, lim)
	if res.exhaustedBefore || !res.exhaustedAfter || !res.crossed || res.emit {
		t.Fatalf("crossing add = %+v, want crossed pending with no emit yet", res)
	}
	wantResets := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	// While the crossing message is in flight no check claims the event or
	// asks to close connections, and a dropped message is not counted.
	exhausted, resets, emit, pending := m.quotaState("alice", lim)
	if !exhausted || emit || !pending || !resets.Equal(wantResets) {
		t.Fatalf("quotaState while crossing = exhausted %v emit %v pending %v resets %v, want true false true %v",
			exhausted, emit, pending, resets, wantResets)
	}
	dropped := m.addCounted("alice", 5, lim)
	if !dropped.exhaustedBefore || !dropped.exhaustedAfter || !dropped.pending || dropped.emit {
		t.Fatalf("add past the quota = %+v, want exhausted before/after pending without emit", dropped)
	}
	if got := m.usage().Users["alice"].QuotaUsed; got != 100 {
		t.Fatalf("quota used after a dropped message = %d, want 100", got)
	}
	quota, finishResets, finishEmit, closeNow := m.finishCrossing("alice", res)
	if quota != 100 || !finishResets.Equal(wantResets) || !finishEmit || !closeNow {
		t.Fatalf("finishCrossing = quota %d resets %v emit %v close %v, want 100 %v true true",
			quota, finishResets, finishEmit, closeNow, wantResets)
	}
	exhausted, resets, emit, pending = m.quotaState("alice", lim)
	if !exhausted || emit || pending || !resets.Equal(wantResets) {
		t.Fatalf("quotaState after the emit = exhausted %v emit %v pending %v resets %v, want true false false %v",
			exhausted, emit, pending, resets, wantResets)
	}

	// Raising the quota above the used bytes resets the notified state and
	// allows traffic again in the same period.
	raised := quotaLimit{quota: 500, period: QuotaPeriodDay}
	exhausted, _, emit, pending = m.quotaState("alice", raised)
	if exhausted || emit || pending {
		t.Fatalf("quotaState at a raised quota = exhausted %v emit %v pending %v, want false, false, false", exhausted, emit, pending)
	}
	res = m.addCounted("alice", 400, raised)
	if res.exhaustedBefore || !res.exhaustedAfter || !res.crossed || res.emit {
		t.Fatalf("add after the raise = %+v, want crossed pending with no emit yet", res)
	}
	if _, _, emit, closeNow = m.finishCrossing("alice", res); !emit || !closeNow {
		t.Fatalf("finishCrossing after the raise = emit %v close %v, want true true", emit, closeNow)
	}

	// Removing the quota resets the notified state and stops the limit.
	removed := quotaLimit{quota: 0, period: QuotaPeriodDay}
	exhausted, _, emit, pending = m.quotaState("alice", removed)
	if exhausted || emit || pending {
		t.Fatalf("quotaState with the quota removed = exhausted %v emit %v pending %v, want false, false, false", exhausted, emit, pending)
	}

	// A lowered quota takes effect at the next check.
	lowered := quotaLimit{quota: 50, period: QuotaPeriodDay}
	exhausted, _, emit, pending = m.quotaState("alice", lowered)
	if !exhausted || !emit || pending {
		t.Fatalf("quotaState at a lowered quota = exhausted %v emit %v pending %v, want true, true, false", exhausted, emit, pending)
	}

	// A changed effective period resets the used count and the notified state.
	next := time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC)
	now = next
	periodChanged := quotaLimit{quota: 100, period: QuotaPeriodWeek}
	m.mu.Lock()
	m.rollAllLocked(now, map[string]quotaLimit{"alice": periodChanged})
	u := m.users["alice"]
	gotUsed, gotStart := u.usage.QuotaUsed, u.usage.QuotaPeriodStart
	notified := u.quotaNotified
	m.mu.Unlock()
	wantStart := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	if gotUsed != 0 || !gotStart.Equal(wantStart) || notified {
		t.Errorf("after the period change: used %d start %v notified %v, want 0 %v false", gotUsed, gotStart, notified, wantStart)
	}
}

// TestMeterQuotaPersistenceAcrossBoundary checks that a period boundary passed
// while the relay was down is applied on the next roll and saved.
func TestMeterQuotaPersistenceAcrossBoundary(t *testing.T) {
	now := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	store := &memoryUsageStore{loadSnapshot: UsageSnapshot{Users: map[string]UserUsage{
		"alice": {
			QuotaPeriodStart: time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC),
			QuotaUsed:        80,
		},
	}}}
	m := newMeter(store, nil, func() time.Time { return now })
	m.limits = func(string) quotaLimit { return quotaLimit{quota: 100, period: QuotaPeriodDay} }
	usage := m.usage().Users["alice"]
	if usage.QuotaUsed != 0 || !usage.QuotaPeriodStart.Equal(now) {
		t.Fatalf("rolled loaded usage: used %d start %v, want 0 %v", usage.QuotaUsed, usage.QuotaPeriodStart, now)
	}
	m.mu.Lock()
	m.dirty = true
	m.mu.Unlock()
	m.save()
	saves := store.saved()
	if len(saves) != 1 {
		t.Fatalf("saves = %d, want 1", len(saves))
	}
	if got := saves[0].Users["alice"]; got.QuotaUsed != 0 || !got.QuotaPeriodStart.Equal(now) {
		t.Errorf("saved alice = %+v, want the rolled period start %v and zero used", got, now)
	}
}

// quotaDialResult sends a dial and returns its result.
func quotaDial(t *testing.T, ts *httptest.Server, key, rid string) dialCall {
	t.Helper()
	return awaitDialCall(t, startDialPerforming(context.Background(), ts, key, rid))
}

// TestServerQuotaDialerRefusal checks that a dialer whose quota is used up is
// refused 403 quota_exhausted with the period end, that the refusal logs limit
// quota, that no dial reaches the target, and that the user's established
// relayed connection closes with 4003 quota_exhausted while QuotaUsedUp is
// emitted once.
func TestServerQuotaDialerRefusal(t *testing.T) {
	env := newServeDialEnv(t)
	limits := newUserLimits()
	limits.set("alice", Limits{Quota: 1000, QuotaPeriod: QuotaPeriodDay})
	env.srv.ledger.setLimits(limits)
	resp, reader, rid := env.register(t, 101)

	// Accumulate traffic below the quota, establish a connection, then lower
	// the quota below the used bytes: the next dial is refused and the
	// established connection closes as quota exhausted.
	env.srv.meter.add("alice", 100)
	firstDialer, firstTarget := env.dialAccept(t, reader, rid)
	establishedDialer, establishedTarget := env.spliceData(t, firstDialer, firstTarget)
	defer func() { _ = establishedDialer.Close() }()
	defer func() { _ = establishedTarget.Close() }()
	waitFor(t, func() bool { return env.srv.Snapshot().RelayedConnections == 1 })
	limits.set("alice", Limits{Quota: 50, QuotaPeriod: QuotaPeriodDay})

	call := quotaDialAt(t, env.client, env.addr, routingKey, rid)
	if call.status != http.StatusForbidden {
		t.Fatalf("dial status = %d, want 403: %s", call.status, call.body)
	}
	body, err := relayproto.DecodeErrorBody(call.body)
	if err != nil {
		t.Fatalf("decode refusal %q: %v", call.body, err)
	}
	if body.Error.Code != relayproto.CodeQuotaExhausted || body.Error.Limit != relayproto.LimitQuota {
		t.Fatalf("refusal = code %q limit %q, want quota_exhausted quota", body.Error.Code, body.Error.Limit)
	}
	if body.Error.ResetsAt == nil || !body.Error.ResetsAt.Equal(time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("resets_at = %v, want 2026-12-07T00:00:00Z", body.Error.ResetsAt)
	}
	if body.Error.Message != "this relay user's traffic quota is used up" {
		t.Errorf("message = %q, want it to state the traffic quota is used up", body.Error.Message)
	}

	refused := requestRefusedEvents(env.sink, "alice")
	if len(refused) != 1 || refused[0].Code != string(relayproto.CodeQuotaExhausted) ||
		refused[0].Limit != string(relayproto.LimitQuota) || refused[0].Endpoint != "dials" {
		t.Errorf("request refused events = %+v, want one quota_exhausted quota on dials", refused)
	}
	for _, conn := range []*relayws.Conn{establishedDialer, establishedTarget} {
		code, reason := readCloseFrame(t, conn)
		if code != relayproto.CloseQuotaExhausted || reason != "quota_exhausted" {
			t.Errorf("established connection close = %d %q, want 4003 quota_exhausted", code, reason)
		}
	}
	waitFor(t, func() bool {
		return len(quotaUsedUpEvents(env.sink)) == 1 && countRelayedConnectionClosed(env.sink) == 1
	})
	quotaEvents := quotaUsedUpEvents(env.sink)
	if len(quotaEvents) != 1 || quotaEvents[0].User != "alice" || quotaEvents[0].Quota != 50 ||
		!quotaEvents[0].ResetsAt.Equal(time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("QuotaUsedUp events = %+v, want one for alice with quota 50 and the day's end", quotaEvents)
	}
	for _, event := range env.sink.recorded() {
		if closed, ok := event.(RelayedConnectionClosed); ok && closed.CloseReason != "quota_exhausted" {
			t.Errorf("relayed connection closed with reason %q, want quota_exhausted", closed.CloseReason)
		}
	}

	// The target's stream received no dial event: closing the stream yields no
	// dial event among the remaining events.
	counts := readRemainingEventsAfterClose(t, reader, resp.Body)
	if counts[relayproto.EventDial] != 0 || counts[relayproto.EventDialRefused] != 0 {
		t.Errorf("target events after the refusal = %v, want no dial or dial_refused", counts)
	}
	// An attempt and a per-target entry were recorded before the quota check.
	env.srv.ledger.mu.Lock()
	window := env.srv.ledger.users["alice"].perTarget[rid]
	entries := 0
	if window != nil {
		entries = len(window.dials)
	}
	env.srv.ledger.mu.Unlock()
	if entries == 0 {
		t.Errorf("the refused dial recorded no per-target entry")
	}
}

// requestRefusedEvents returns the RequestRefused events of user.
func requestRefusedEvents(sink *recordingSink, user string) []RequestRefused {
	var out []RequestRefused
	for _, event := range sink.recorded() {
		if e, ok := event.(RequestRefused); ok && e.User == user {
			out = append(out, e)
		}
	}
	return out
}

// quotaUsedUpEvents returns the QuotaUsedUp events.
func quotaUsedUpEvents(sink *recordingSink) []QuotaUsedUp {
	var out []QuotaUsedUp
	for _, event := range sink.recorded() {
		if e, ok := event.(QuotaUsedUp); ok {
			out = append(out, e)
		}
	}
	return out
}

// readRemainingEventsAfterClose closes body and counts the events left on
// reader, waiting until the stream ends.
func readRemainingEventsAfterClose(t *testing.T, reader *bufio.Reader, body io.Closer) map[string]int {
	t.Helper()
	_ = body.Close()
	done := make(chan map[string]int, 1)
	go func() {
		counts := map[string]int{}
		name := ""
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				done <- counts
				return
			}
			line = strings.TrimRight(line, "\r\n")
			switch {
			case strings.HasPrefix(line, "event: "):
				name = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
			case line == "":
				if name != "" {
					counts[name]++
					name = ""
				}
			}
		}
	}()
	select {
	case counts := <-done:
		return counts
	case <-time.After(sseReadTimeout):
		t.Fatal("the registration stream did not end after its body was closed")
		return nil
	}
}

// TestServerQuotaTargetRefusalAtDial checks that a dial to a quota-exhausted
// target is refused 503 target_unavailable target_busy, writes dial_refused
// with limit quota on the target's registration, logs the refusal with limit
// quota and cause target_busy, emits QuotaUsedUp once for the target and closes
// the target's established relayed connection with 4003 quota_exhausted.
func TestServerQuotaTargetRefusalAtDial(t *testing.T) {
	env := newServeDialEnv(t)
	limits := newUserLimits()
	limits.set("bob", Limits{Quota: 1000, QuotaPeriod: QuotaPeriodWeek})
	env.srv.ledger.setLimits(limits)
	resp, reader, rid := env.register(t, 102)
	defer func() { _ = resp.Body.Close() }()

	env.srv.meter.add("bob", 100)
	firstDialer, firstTarget := env.dialAccept(t, reader, rid)
	establishedDialer, establishedTarget := env.spliceData(t, firstDialer, firstTarget)
	defer func() { _ = establishedDialer.Close() }()
	defer func() { _ = establishedTarget.Close() }()
	waitFor(t, func() bool { return env.srv.Snapshot().RelayedConnections == 1 })
	limits.set("bob", Limits{Quota: 50, QuotaPeriod: QuotaPeriodWeek})

	call := quotaDialAt(t, env.client, env.addr, routingKey, rid)
	if call.status != http.StatusServiceUnavailable {
		t.Fatalf("dial status = %d, want 503: %s", call.status, call.body)
	}
	body, err := relayproto.DecodeErrorBody(call.body)
	if err != nil {
		t.Fatalf("decode refusal %q: %v", call.body, err)
	}
	if body.Error.Code != relayproto.CodeTargetUnavailable || body.Error.Cause != relayproto.CauseTargetBusy {
		t.Fatalf("refusal = code %q cause %q, want target_unavailable target_busy", body.Error.Code, body.Error.Cause)
	}
	if body.Error.Limit != "" {
		t.Errorf("target refusal error limit = %q, want none (the dialer is not told the target's limit)", body.Error.Limit)
	}

	refused := requestRefusedEvents(env.sink, "alice")
	if len(refused) != 1 || refused[0].Code != string(relayproto.CodeTargetUnavailable) ||
		refused[0].Limit != string(relayproto.LimitQuota) || refused[0].Cause != relayproto.CauseTargetBusy {
		t.Errorf("request refused events = %+v, want target_unavailable quota target_busy", refused)
	}

	data := readSSEEvent(t, reader, relayproto.EventDialRefused)
	event, err := relayproto.DecodeEvent(relayproto.EventDialRefused, data)
	if err != nil {
		t.Fatalf("decode dial_refused: %v", err)
	}
	if got := event.(relayproto.DialRefused); got.Limit != relayproto.LimitQuota {
		t.Errorf("dial_refused limit = %q, want quota", got.Limit)
	}
	for _, conn := range []*relayws.Conn{establishedDialer, establishedTarget} {
		code, reason := readCloseFrame(t, conn)
		if code != relayproto.CloseQuotaExhausted || reason != "quota_exhausted" {
			t.Errorf("established connection close = %d %q, want 4003 quota_exhausted", code, reason)
		}
	}
	waitFor(t, func() bool {
		return len(quotaUsedUpEvents(env.sink)) == 1 && countRelayedConnectionClosed(env.sink) == 1
	})
	quotaEvents := quotaUsedUpEvents(env.sink)
	if len(quotaEvents) != 1 || quotaEvents[0].User != "bob" || quotaEvents[0].Quota != 50 {
		t.Errorf("QuotaUsedUp events = %+v, want one for bob with quota 50", quotaEvents)
	}
	for _, event := range env.sink.recorded() {
		if closed, ok := event.(RelayedConnectionClosed); ok && closed.CloseReason != "quota_exhausted" {
			t.Errorf("relayed connection closed with reason %q, want quota_exhausted", closed.CloseReason)
		}
	}
	if got := readRemainingEventsAfterClose(t, reader, resp.Body); got[relayproto.EventDial] != 0 {
		t.Errorf("target events after the refusal = %v, want no dial event", got)
	}
}

// TestServerQuotaTargetRefusalAtSplice checks that a target whose quota is used
// up between accepting a dial and the splice answers both data connections 503
// target_unavailable target_busy, writes dial_refused limit quota, emits dial
// failed target_busy and emits QuotaUsedUp for the target.
func TestServerQuotaTargetRefusalAtSplice(t *testing.T) {
	env := newServeDialEnv(t)
	limits := newUserLimits()
	limits.set("bob", Limits{Quota: 1000, QuotaPeriod: QuotaPeriodDay})
	env.srv.ledger.setLimits(limits)
	regResp, reader, rid := env.register(t, 103)
	defer func() { _ = regResp.Body.Close() }()

	env.srv.meter.add("bob", 100)
	firstDialer, firstTarget := env.dialAccept(t, reader, rid)
	limits.set("bob", Limits{Quota: 1000, QuotaPeriod: QuotaPeriodDay})
	first, second := env.spliceData(t, firstDialer, firstTarget)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()
	waitFor(t, func() bool { return env.srv.Snapshot().RelayedConnections == 1 })

	secondDialer, secondTarget := env.dialAccept(t, reader, rid)
	limits.set("bob", Limits{Quota: 50, QuotaPeriod: QuotaPeriodDay})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	results := make(chan dataResult, 2)
	go func() { results <- openDataConnAddr(ctx, env.addr, secondDialer) }()
	go func() { results <- openDataConnAddr(ctx, env.addr, secondTarget) }()
	for i := 0; i < 2; i++ {
		result := <-results
		if result.err == nil {
			_ = result.conn.Close()
			t.Fatal("a data connection was accepted past the target's traffic quota")
		}
		if result.resp == nil || result.resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status = %v, want 503 target_busy", result.resp)
		}
		body, err := relayproto.DecodeErrorBody(readBody(t, result.resp))
		if err != nil {
			t.Fatalf("decode refusal: %v", err)
		}
		if body.Error.Code != relayproto.CodeTargetUnavailable || body.Error.Cause != relayproto.CauseTargetBusy {
			t.Fatalf("refusal = code %q cause %q, want target_unavailable target_busy", body.Error.Code, body.Error.Cause)
		}
	}

	data := readSSEEvent(t, reader, relayproto.EventDialRefused)
	event, err := relayproto.DecodeEvent(relayproto.EventDialRefused, data)
	if err != nil {
		t.Fatalf("decode dial_refused: %v", err)
	}
	if got := event.(relayproto.DialRefused); got.Limit != relayproto.LimitQuota {
		t.Errorf("dial_refused limit = %q, want quota", got.Limit)
	}
	waitFor(t, func() bool {
		for _, event := range env.sink.recorded() {
			if failed, ok := event.(DialFailed); ok && failed.CloseReason == "target_busy" {
				return true
			}
		}
		return false
	})
	for _, conn := range []*relayws.Conn{first, second} {
		code, reason := readCloseFrame(t, conn)
		if code != relayproto.CloseQuotaExhausted || reason != "quota_exhausted" {
			t.Errorf("established connection close = %d %q, want 4003 quota_exhausted", code, reason)
		}
	}
	waitFor(t, func() bool {
		return len(quotaUsedUpEvents(env.sink)) == 1 && countRelayedConnectionClosed(env.sink) == 1
	})
	quotaEvents := quotaUsedUpEvents(env.sink)
	if len(quotaEvents) != 1 || quotaEvents[0].User != "bob" || quotaEvents[0].Quota != 50 {
		t.Errorf("QuotaUsedUp events = %+v, want one for bob with quota 50", quotaEvents)
	}
	for _, event := range env.sink.recorded() {
		if closed, ok := event.(RelayedConnectionClosed); ok && closed.CloseReason != "quota_exhausted" {
			t.Errorf("relayed connection closed with reason %q, want quota_exhausted", closed.CloseReason)
		}
	}
}

// readBody reads and closes an HTTP response body.
func readBody(t *testing.T, resp *http.Response) []byte {
	t.Helper()
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return body
}

// TestServerQuotaSameUserDial checks that a relay user over its quota dialing
// its own registration is refused as the dialer with 403 quota_exhausted, not
// as a busy target, and writes no dial_refused event.
func TestServerQuotaSameUserDial(t *testing.T) {
	srv, ts, _, _, sink := newDialServer(t)
	defer ts.Close()
	limits := newUserLimits()
	limits.set("bob", Limits{Quota: 1000, QuotaPeriod: QuotaPeriodDay})
	srv.ledger.setLimits(limits)
	target := newRegFixture(t, srv.config().Address, 104)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	srv.meter.add("bob", 100)
	limits.set("bob", Limits{Quota: 50, QuotaPeriod: QuotaPeriodDay})

	call := quotaDial(t, ts, bobKey, target.rid)
	if call.err != nil {
		t.Fatalf("dial request: %v", call.err)
	}
	if call.status != http.StatusForbidden {
		t.Fatalf("self dial status = %d, want 403: %s", call.status, call.body)
	}
	body, err := relayproto.DecodeErrorBody(call.body)
	if err != nil {
		t.Fatalf("decode refusal: %v", err)
	}
	if body.Error.Code != relayproto.CodeQuotaExhausted {
		t.Fatalf("self dial refusal = code %q, want quota_exhausted", body.Error.Code)
	}
	quotaEvents := quotaUsedUpEvents(sink)
	if len(quotaEvents) != 1 || quotaEvents[0].User != "bob" {
		t.Errorf("QuotaUsedUp events = %+v, want one for bob", quotaEvents)
	}
	if got := readRemainingEventsAfterClose(t, reader, resp.Body); got[relayproto.EventDialRefused] != 0 || got[relayproto.EventDial] != 0 {
		t.Errorf("target events after the refusal = %v, want no dial or dial_refused", got)
	}
}

// quotaSwitchLimits changes the meter's quota to used up on the fourth
// LimitsFor call of a dial. The dial makes four calls for one user in order:
// its attempt rate, the dialer's limits, its per-target rate and the target's
// limits, the last after the dialer's quota check and before the target's.
type quotaSwitchLimits struct {
	base      *userLimits
	meter     *meter
	calls     int
	switched  bool
	target    string
	usageLock sync.Mutex
}

func (l *quotaSwitchLimits) LimitsFor(user string) Limits {
	l.usageLock.Lock()
	if user == l.target {
		l.calls++
		if l.calls == 4 && !l.switched {
			l.switched = true
			l.meter.mu.Lock()
			if u := l.meter.users[l.target]; u != nil {
				u.usage.QuotaUsed = 100
				u.quotaNotified = false
			}
			l.meter.mu.Unlock()
		}
	}
	l.usageLock.Unlock()
	return l.base.LimitsFor(user)
}

// TestLedgerSameUserDialSkipsTargetQuotaCheck checks that a same-user dial
// whose quota becomes used up after the dialer's quota check still takes the
// dialer's path instead of refusing as a busy target.
func TestLedgerSameUserDialSkipsTargetQuotaCheck(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	base := newUserLimits()
	base.set("bob", Limits{Quota: 100, QuotaPeriod: QuotaPeriodDay})
	srv.ledger.setLimits(base)
	srv.meter.add("bob", 50)
	wrapped := &quotaSwitchLimits{base: base, meter: srv.meter, target: "bob"}
	srv.ledger.setLimits(wrapped)

	srv.ledger.mu.Lock()
	res, ref := srv.ledger.dial(dialReq{dialer: "bob", rendezvousID: "same-user-dial", target: "bob"})
	if !ref.ok() {
		srv.ledger.mu.Unlock()
		t.Fatalf("same-user dial refused with limit %q target %v, want admitted before target quota check: %+v",
			ref.limit, ref.target, ref)
	}
	if !wrapped.switched {
		srv.ledger.mu.Unlock()
		t.Fatalf("the quota switch did not run: LimitsFor calls = %d, want 4", wrapped.calls)
	}
	srv.ledger.release(res)
	srv.ledger.mu.Unlock()
}

// TestServerQuotaSameUserSpliceIgnoresTargetQuota checks that a same-user dial
// admitted before the quota was lowered still splices: a same-user splice takes
// no target quota check.
func TestServerQuotaSameUserSpliceIgnoresTargetQuota(t *testing.T) {
	srv, ts, _, _, _ := newDialServer(t)
	defer ts.Close()
	limits := newUserLimits()
	limits.set("bob", Limits{Quota: 1000, QuotaPeriod: QuotaPeriodDay})
	srv.ledger.setLimits(limits)
	target := newRegFixture(t, srv.config().Address, 105)
	resp, reader := openTargetRegistration(t, srv, ts, bobKey, target)
	defer func() { _ = resp.Body.Close() }()
	readSSEEvent(t, reader, relayproto.EventRegistered)

	srv.meter.add("bob", 100)
	dialerToken, targetToken := admitSelfDial(t, ts, reader, bobKey, target.rid)
	limits.set("bob", Limits{Quota: 50, QuotaPeriod: QuotaPeriodDay})
	first, second := joinDataConn(t, ts, dialerToken, targetToken)
	defer func() { _ = first.Close() }()
	defer func() { _ = second.Close() }()
	srv.ledger.mu.Lock()
	held := srv.ledger.user("bob").relayedConnections
	srv.ledger.mu.Unlock()
	if held != 2 {
		t.Errorf("same-user dial holds %d relayed connections, want 2 after the splice", held)
	}
}

// quotaDialAt sends one dial to addr with client and returns its answer.
func quotaDialAt(t *testing.T, client *http.Client, addr, key, rid string) dialCall {
	t.Helper()
	body := `{"rendezvous_id":"` + rid + `","purpose":"link"}`
	req, err := http.NewRequest(http.MethodPost, "http://"+addr+relayproto.PathDials, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new dial request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("dial request: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, _ := io.ReadAll(resp.Body)
	return dialCall{status: resp.StatusCode, body: data}
}

// dialerAndTargetConns opens one data connection of each side in order so the
// caller knows which connection is the dialer's.
func dialerAndTargetConns(t *testing.T, addr, dialerToken, targetToken string) (*relayws.Conn, *relayws.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dialerCh := make(chan dataResult, 1)
	targetCh := make(chan dataResult, 1)
	go func() { dialerCh <- openDataConnAddr(ctx, addr, dialerToken) }()
	go func() { targetCh <- openDataConnAddr(ctx, addr, targetToken) }()
	dialerRes := <-dialerCh
	targetRes := <-targetCh
	if dialerRes.err != nil {
		if targetRes.conn != nil {
			_ = targetRes.conn.Close()
		}
		t.Fatalf("dialer data connection: %v", dialerRes.err)
	}
	if targetRes.err != nil {
		_ = dialerRes.conn.Close()
		t.Fatalf("target data connection: %v", targetRes.err)
	}
	return dialerRes.conn, targetRes.conn
}

// readCloseFrame reads frames until a close frame and returns its code and
// reason.
func readCloseFrame(t *testing.T, conn *relayws.Conn) (relayproto.CloseCode, string) {
	t.Helper()
	buf := make([]byte, relayws.MaxMessage)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		frame, err := conn.NextFrame(buf)
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		switch frame.Kind {
		case relayws.FrameClose:
			return relayproto.CloseCode(frame.Code), frame.Reason
		case relayws.FramePing:
			_ = conn.WritePong(buf[:frame.N])
		}
	}
}

// TestServerQuotaCrossingClosesConnections checks that a message bringing a
// user's quota to the limit is forwarded, that both sides of every relayed
// connection of that user close with 4003 quota_exhausted, that the close log
// reason is quota_exhausted and that QuotaUsedUp is emitted once.
func TestServerQuotaCrossingClosesConnections(t *testing.T) {
	for _, sender := range []string{"dialer", "target"} {
		t.Run(sender, func(t *testing.T) {
			env := newServeDialEnv(t)
			limits := newUserLimits()
			if sender == "dialer" {
				limits.set("alice", Limits{Quota: 100, QuotaPeriod: QuotaPeriodDay})
			} else {
				limits.set("bob", Limits{Quota: 100, QuotaPeriod: QuotaPeriodDay})
			}
			env.srv.ledger.setLimits(limits)
			regResp, reader, rid := env.register(t, 106)
			defer func() { _ = regResp.Body.Close() }()

			// Two established relayed connections of alice to bob.
			type pair struct{ dialer, target *relayws.Conn }
			var pairs []pair
			for i := 0; i < 2; i++ {
				dialerToken, targetToken := env.dialAccept(t, reader, rid)
				d, tg := dialerAndTargetConns(t, env.addr, dialerToken, targetToken)
				defer func() { _ = d.Close() }()
				defer func() { _ = tg.Close() }()
				pairs = append(pairs, pair{dialer: d, target: tg})
			}

			// A message below the quota is forwarded and keeps the connections
			// open.
			under := bytes.Repeat([]byte("a"), 60)
			writeConn := func(p pair) *relayws.Conn {
				if sender == "dialer" {
					return p.dialer
				}
				return p.target
			}
			readConn := func(p pair) *relayws.Conn {
				if sender == "dialer" {
					return p.target
				}
				return p.dialer
			}
			if err := writeConn(pairs[0]).WriteBinary(under); err != nil {
				t.Fatalf("write under quota: %v", err)
			}
			if got := readBinaryFrame(t, readConn(pairs[0])); len(got) != len(under) {
				t.Fatalf("forwarded %d bytes under the quota, want %d", len(got), len(under))
			}

			// The crossing message is forwarded, then both connections close
			// with 4003 quota_exhausted.
			crossing := bytes.Repeat([]byte("b"), 40)
			if err := writeConn(pairs[0]).WriteBinary(crossing); err != nil {
				t.Fatalf("write crossing message: %v", err)
			}
			if got := readBinaryFrame(t, readConn(pairs[0])); len(got) != len(crossing) {
				t.Fatalf("forwarded %d bytes of the crossing message, want %d", len(got), len(crossing))
			}
			for i, p := range pairs {
				for _, conn := range []*relayws.Conn{p.dialer, p.target} {
					code, reason := readCloseFrame(t, conn)
					if code != relayproto.CloseQuotaExhausted || reason != "quota_exhausted" {
						t.Errorf("pair %d close = %d %q, want 4003 quota_exhausted", i, code, reason)
					}
				}
			}
			waitFor(t, func() bool {
				return len(quotaUsedUpEvents(env.sink)) == 1 && countRelayedConnectionClosed(env.sink) == 2
			})
			events := quotaUsedUpEvents(env.sink)
			who := "alice"
			if sender == "target" {
				who = "bob"
			}
			if events[0].User != who || events[0].Quota != 100 ||
				!events[0].ResetsAt.Equal(time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)) {
				t.Errorf("QuotaUsedUp = %+v, want user %s quota 100 resets 2026-12-07T00:00:00Z", events[0], who)
			}
			for _, event := range env.sink.recorded() {
				if closed, ok := event.(RelayedConnectionClosed); ok && closed.CloseReason != "quota_exhausted" {
					t.Errorf("relayed connection closed with reason %q, want quota_exhausted", closed.CloseReason)
				}
			}
			// A further dial by the user whose quota is used up is refused 403.
			key := routingKey
			if sender == "target" {
				// bob's own key dialing alice's registration is not set up; the
				// usage snapshot still proves the count.
				usage := env.srv.Snapshot().Usage
				found := false
				for _, record := range usage {
					if record.User == "bob" {
						found = true
						if record.Quota != 100 || record.QuotaUsed != 100 || record.Quota == 0 {
							t.Errorf("bob snapshot usage = %+v, want quota 100 used 100", record)
						}
					}
				}
				if !found {
					t.Error("snapshot has no usage record for bob")
				}
			} else {
				call := quotaDialAt(t, env.client, env.addr, key, rid)
				if call.status != http.StatusForbidden {
					t.Errorf("dial after the quota was used up = %d, want 403", call.status)
				}
			}
		})
	}
}

// TestServerQuotaLoweredClosesAtNextMessage checks that lowering the quota
// below the used bytes closes an established connection when its next message
// would be forwarded, without forwarding that message.
func TestServerQuotaLoweredClosesAtNextMessage(t *testing.T) {
	env := newServeDialEnv(t)
	limits := newUserLimits()
	limits.set("alice", Limits{Quota: 1000, QuotaPeriod: QuotaPeriodDay})
	env.srv.ledger.setLimits(limits)
	regResp, reader, rid := env.register(t, 107)
	defer func() { _ = regResp.Body.Close() }()
	dialerToken, targetToken := env.dialAccept(t, reader, rid)
	dialerConn, targetConn := dialerAndTargetConns(t, env.addr, dialerToken, targetToken)
	defer func() { _ = dialerConn.Close() }()
	defer func() { _ = targetConn.Close() }()

	if err := dialerConn.WriteBinary(bytes.Repeat([]byte("a"), 60)); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := readBinaryFrame(t, targetConn); len(got) != 60 {
		t.Fatalf("forwarded %d bytes, want 60", len(got))
	}
	limits.set("alice", Limits{Quota: 50, QuotaPeriod: QuotaPeriodDay})

	if err := dialerConn.WriteBinary([]byte("next message")); err != nil {
		t.Fatalf("write the next message: %v", err)
	}
	code, reason := readCloseFrame(t, targetConn)
	if code != relayproto.CloseQuotaExhausted || reason != "quota_exhausted" {
		t.Errorf("target close = %d %q, want 4003 quota_exhausted", code, reason)
	}
	code, reason = readCloseFrame(t, dialerConn)
	if code != relayproto.CloseQuotaExhausted || reason != "quota_exhausted" {
		t.Errorf("dialer close = %d %q, want 4003 quota_exhausted", code, reason)
	}
	waitFor(t, func() bool { return len(quotaUsedUpEvents(env.sink)) == 1 })
	snap := env.srv.Snapshot()
	var alice *UsageRecord
	for i := range snap.Usage {
		if snap.Usage[i].User == "alice" {
			alice = &snap.Usage[i]
		}
	}
	if alice == nil || alice.QuotaUsed != 60 {
		t.Errorf("alice's snapshot usage = %+v, want quota used 60 after the dropped message", alice)
	}
}

// TestServerQuotaMeAndSnapshot checks GET /v2/me and Snapshot carry the quota
// fields for a user with a quota and leave them out for a user without one.
func TestServerQuotaMeAndSnapshot(t *testing.T) {
	srv, _, _, _, _ := newRoutingServer(t)
	limits := newUserLimits()
	limits.set("alice", Limits{Quota: 100, QuotaPeriod: QuotaPeriodDay})
	srv.ledger.setLimits(limits)
	wantResets := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)

	// A user with a quota and no traffic yet reports zero used and the period end.
	rec := doRequest(srv.Handler(), http.MethodGet, relayproto.PathMe, routingKey, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("me status before traffic = %d: %s", rec.Code, rec.Body.String())
	}
	resp, err := relayproto.DecodeMe(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decode me before traffic: %v", err)
	}
	if resp.Usage.QuotaUsed == nil || *resp.Usage.QuotaUsed != 0 ||
		resp.Usage.QuotaResetsAt == nil || !resp.Usage.QuotaResetsAt.Equal(wantResets) {
		t.Errorf("me usage before traffic = quota_used %v resets_at %v, want 0 and %v",
			resp.Usage.QuotaUsed, resp.Usage.QuotaResetsAt, wantResets)
	}

	srv.meter.add("alice", 60)

	rec = doRequest(srv.Handler(), http.MethodGet, relayproto.PathMe, routingKey, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("me status = %d: %s", rec.Code, rec.Body.String())
	}
	resp, err = relayproto.DecodeMe(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decode me: %v", err)
	}
	if resp.Limits.Quota != 100 || resp.Limits.QuotaPeriod != string(QuotaPeriodDay) {
		t.Errorf("me limits = quota %d period %q, want 100 day", resp.Limits.Quota, resp.Limits.QuotaPeriod)
	}
	if resp.Usage.QuotaUsed == nil || *resp.Usage.QuotaUsed != 60 {
		t.Errorf("me usage.quota_used = %v, want 60", resp.Usage.QuotaUsed)
	}
	if resp.Usage.QuotaResetsAt == nil || !resp.Usage.QuotaResetsAt.Equal(wantResets) {
		t.Errorf("me usage.quota_resets_at = %v, want %v", resp.Usage.QuotaResetsAt, wantResets)
	}

	snap := srv.Snapshot()
	var alice *UsageRecord
	for i := range snap.Usage {
		if snap.Usage[i].User == "alice" {
			alice = &snap.Usage[i]
		}
	}
	if alice == nil {
		t.Fatalf("snapshot has no alice usage record: %+v", snap.Usage)
	}
	if alice.Quota != 100 || alice.QuotaUsed != 60 || !alice.QuotaResetsAt.Equal(wantResets) {
		t.Errorf("snapshot alice = %+v, want quota 100 used 60 resets %v", *alice, wantResets)
	}

	// A user without a quota has neither quota field in the snapshot.
	srv.meter.add("bob", 10)
	snap = srv.Snapshot()
	foundBob := false
	for _, record := range snap.Usage {
		if record.User == "bob" {
			foundBob = true
			if record.Quota != 0 || record.QuotaUsed != 0 || !record.QuotaResetsAt.IsZero() {
				t.Errorf("snapshot bob = %+v, want no quota fields", record)
			}
		}
	}
	if !foundBob {
		t.Errorf("snapshot has no bob usage record: %+v", snap.Usage)
	}

	// Without a quota GET /v2/me leaves the quota usage fields out.
	limits.set("alice", Limits{Quota: 0, QuotaPeriod: QuotaPeriodDay})
	rec = doRequest(srv.Handler(), http.MethodGet, relayproto.PathMe, routingKey, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("me status without quota = %d: %s", rec.Code, rec.Body.String())
	}
	resp, err = relayproto.DecodeMe(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decode me without quota: %v", err)
	}
	if resp.Usage.QuotaUsed != nil || resp.Usage.QuotaResetsAt != nil {
		t.Errorf("me usage quota fields without quota = %v, %v; want nil", resp.Usage.QuotaUsed, resp.Usage.QuotaResetsAt)
	}
}

// TestServerQuotaForwardRace changes the quota limits while messages are
// forwarded across the quota, exercising the ledger meter lock order under the
// race detector.
func TestServerQuotaForwardRace(t *testing.T) {
	env := newServeDialEnv(t)
	limits := newUserLimits()
	limits.set("alice", Limits{Quota: 100000, QuotaPeriod: QuotaPeriodDay})
	env.srv.ledger.setLimits(limits)
	regResp, reader, rid := env.register(t, 108)
	defer func() { _ = regResp.Body.Close() }()
	dialerToken, targetToken := env.dialAccept(t, reader, rid)
	dialerConn, targetConn := dialerAndTargetConns(t, env.addr, dialerToken, targetToken)
	defer func() { _ = dialerConn.Close() }()
	defer func() { _ = targetConn.Close() }()

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		quotas := []int64{100000, 500, 200000, 100, 30000}
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			limits.set("alice", Limits{Quota: quotas[i%len(quotas)], QuotaPeriod: QuotaPeriodDay})
		}
	}()

	var readWG sync.WaitGroup
	readWG.Add(1)
	go func() {
		defer readWG.Done()
		buf := make([]byte, relayws.MaxMessage)
		for {
			_ = targetConn.SetReadDeadline(time.Now().Add(2 * time.Second))
			frame, err := targetConn.NextFrame(buf)
			if err != nil || frame.Kind == relayws.FrameClose {
				return
			}
		}
	}()
	payload := bytes.Repeat([]byte("r"), 256)
	for i := 0; i < 50; i++ {
		if err := dialerConn.WriteBinary(payload); err != nil {
			break
		}
	}
	close(stop)
	wg.Wait()
	limits.set("alice", Limits{Quota: 1, QuotaPeriod: QuotaPeriodDay})
	// Cross the quota with one connection possibly still open. Ignore write
	// errors: the connection may already have been closed by the crossing.
	_ = dialerConn.WriteBinary(payload)
	waitFor(t, func() bool {
		for _, record := range env.srv.Snapshot().Usage {
			if record.User == "alice" && record.Quota == 1 && record.QuotaUsed > 0 {
				return true
			}
		}
		return false
	})
	readWG.Wait()
}

// TestServerQuotaPersistenceAcrossRestart checks that a relay whose usage file
// was saved with a used quota continues from it and resets after the period
// boundary.
func TestServerQuotaPersistenceAcrossRestart(t *testing.T) {
	clock := newFakeClock(time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC))
	limits := newUserLimits()
	limits.set("alice", Limits{Quota: 100, QuotaPeriod: QuotaPeriodDay})
	store := &memoryUsageStore{loadSnapshot: UsageSnapshot{Users: map[string]UserUsage{
		"alice": {
			QuotaPeriodStart: time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC),
			QuotaUsed:        100,
		},
	}}}
	srv, err := New(validConfig(), Deps{
		Users:        newMemUsers(),
		Limits:       limits,
		Usage:        store,
		Events:       &recordingSink{},
		DialerTagKey: [32]byte{1},
		Clock:        clock,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	snap := srv.Snapshot()
	found := false
	for _, record := range snap.Usage {
		if record.User == "alice" {
			found = true
			if record.Quota != 100 || record.QuotaUsed != 0 || !record.QuotaResetsAt.Equal(time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)) {
				t.Errorf("usage after restart = %+v, want quota 100 used 0 resets 2026-12-08T00:00:00Z", record)
			}
		}
	}
	if !found {
		t.Errorf("snapshot has no alice usage record: %+v", snap.Usage)
	}
}

// TestMeterPerUserPeriodsRollIndependently checks that users with different
// effective quota periods roll at their own boundaries.
func TestMeterPerUserPeriodsRollIndependently(t *testing.T) {
	now := time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC) // Monday
	m := newMeter(nil, nil, func() time.Time { return now })
	limits := map[string]quotaLimit{
		"day":   {quota: 100, period: QuotaPeriodDay},
		"week":  {quota: 100, period: QuotaPeriodWeek},
		"month": {quota: 100, period: QuotaPeriodMonth},
	}
	m.limits = func(user string) quotaLimit { return limits[user] }
	for _, user := range []string{"day", "week", "month"} {
		if res := m.addCounted(user, 40, limits[user]); res.crossed || res.exhaustedAfter {
			t.Fatalf("%s add under quota = %+v", user, res)
		}
	}
	now = time.Date(2026, 6, 16, 10, 0, 0, 0, time.UTC) // Tuesday
	usage := m.usage()
	wantStart := map[string]time.Time{
		"day":   time.Date(2026, 6, 16, 0, 0, 0, 0, time.UTC),
		"week":  time.Date(2026, 6, 15, 0, 0, 0, 0, time.UTC),
		"month": time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
	}
	wantUsed := map[string]int64{"day": 0, "week": 40, "month": 40}
	for _, user := range []string{"day", "week", "month"} {
		got := usage.Users[user]
		if got.QuotaUsed != wantUsed[user] || !got.QuotaPeriodStart.Equal(wantStart[user]) {
			t.Errorf("%s after the day roll: used %d start %v, want %d %v",
				user, got.QuotaUsed, got.QuotaPeriodStart, wantUsed[user], wantStart[user])
		}
	}
	for _, user := range []string{"day", "week", "month"} {
		if res := m.addCounted(user, 5, limits[user]); res.crossed || res.exhaustedAfter {
			t.Fatalf("%s add after roll = %+v", user, res)
		}
	}
	usage = m.usage()
	wantUsed = map[string]int64{"day": 5, "week": 45, "month": 45}
	for _, user := range []string{"day", "week", "month"} {
		if got := usage.Users[user].QuotaUsed; got != wantUsed[user] {
			t.Errorf("%s used after the roll and 5 more bytes = %d, want %d", user, got, wantUsed[user])
		}
	}
}

// quotaBoundaryClock is a concurrency-safe clock that tests move across the
// UTC day boundary.
type quotaBoundaryClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *quotaBoundaryClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *quotaBoundaryClock) set(t time.Time) {
	c.mu.Lock()
	c.now = t
	c.mu.Unlock()
}

// TestMeterQuotaStaleTimeNotRolledBack checks that a call waiting on the meter's
// mutex reads the clock after it acquires the mutex: advancing the clock and
// crossing the period while the call waits must not roll the new period back.
func TestMeterQuotaStaleTimeNotRolledBack(t *testing.T) {
	before := time.Date(2026, 6, 15, 23, 59, 59, 0, time.UTC)
	after := time.Date(2026, 6, 16, 1, 0, 0, 0, time.UTC)
	nextStart := time.Date(2026, 6, 16, 0, 0, 0, 0, time.UTC)
	limit := quotaLimit{quota: 1000, period: QuotaPeriodDay}
	setup := func(t *testing.T) (*meter, *quotaBoundaryClock) {
		t.Helper()
		clock := &quotaBoundaryClock{now: before}
		m := newMeter(nil, nil, clock.Now)
		m.limits = func(string) quotaLimit { return limit }
		if res := m.addCounted("alice", 10, limit); res.exhaustedBefore || res.crossed {
			t.Fatalf("seed add = %+v", res)
		}
		return m, clock
	}

	t.Run("forward add", func(t *testing.T) {
		m, clock := setup(t)
		m.mu.Lock()
		done := make(chan addResult, 1)
		go func() { done <- m.addCounted("alice", 5, limit) }()
		time.Sleep(10 * time.Millisecond)
		clock.set(after)
		m.mu.Unlock()
		<-done
		usage, _ := m.usageAt()
		got := usage.Users["alice"]
		if got.QuotaUsed != 5 || !got.QuotaPeriodStart.Equal(nextStart) {
			t.Errorf("after the boundary: used %d start %v, want 5 %v", got.QuotaUsed, got.QuotaPeriodStart, nextStart)
		}
	})

	t.Run("usage and snapshot", func(t *testing.T) {
		m, clock := setup(t)
		m.mu.Lock()
		done := make(chan UsageSnapshot, 1)
		go func() { done <- m.usage() }()
		time.Sleep(10 * time.Millisecond)
		clock.set(after)
		m.mu.Unlock()
		usage := <-done
		got := usage.Users["alice"]
		if got.QuotaUsed != 0 || !got.QuotaPeriodStart.Equal(nextStart) {
			t.Errorf("usage after the boundary: used %d start %v, want 0 %v", got.QuotaUsed, got.QuotaPeriodStart, nextStart)
		}
	})
}

// TestMeterQuotaBoundaryRace checks concurrent counting, save, usage and
// snapshot calls against a fake clock crossing the day boundary: no call may
// roll a newer period back to the older period.
func TestMeterQuotaBoundaryRace(t *testing.T) {
	clock := &quotaBoundaryClock{now: time.Date(2026, 6, 15, 23, 59, 59, 0, time.UTC)}
	next := time.Date(2026, 6, 16, 0, 0, 0, 0, time.UTC)
	limit := quotaLimit{quota: 1 << 40, period: QuotaPeriodDay}
	store := &memoryUsageStore{}
	m := newMeter(store, nil, clock.Now)
	m.limits = func(string) quotaLimit { return limit }
	if res := m.addCounted("alice", 10, limit); res.exhaustedBefore || res.crossed {
		t.Fatalf("seed add = %+v", res)
	}
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(4)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = m.addCounted("alice", 1, limit)
				}
			}
		}()
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					m.save()
				}
			}
		}()
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					usage, now := m.usageAt()
					u := usage.Users["alice"]
					if !u.QuotaPeriodStart.Equal(next) && !u.QuotaPeriodStart.Equal(time.Date(2026, 6, 15, 0, 0, 0, 0, time.UTC)) {
						t.Errorf("usage start = %v, want 15 or 16 June 00:00", u.QuotaPeriodStart)
					}
					if !now.Before(time.Date(2026, 6, 15, 23, 59, 59, 0, time.UTC)) {
						// Once the clock has moved, a rolled snapshot must be for the new period.
						if now.After(next) && u.QuotaUsed == 0 && !u.QuotaPeriodStart.Equal(next) {
							t.Errorf("zero used with start %v at %v, want %v", u.QuotaPeriodStart, now, next)
						}
					}
				}
			}
		}()
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _, _, _ = m.quotaState("alice", limit)
				}
			}
		}()
	}
	time.Sleep(5 * time.Millisecond)
	clock.set(next.Add(time.Second))
	time.Sleep(5 * time.Millisecond)
	close(stop)
	wg.Wait()
	usage, now := m.usageAt()
	u := usage.Users["alice"]
	if !u.QuotaPeriodStart.Equal(next) || !now.Equal(next.Add(time.Second)) {
		t.Fatalf("after the race: start %v used %d at %v, want start %v at %v", u.QuotaPeriodStart, u.QuotaUsed, now, next, next.Add(time.Second))
	}
}

// TestForwardQuotaCrossingForwardsBeforeClose checks that a crossing message
// from one direction is forwarded while the other direction's message is
// dropped, and that QuotaUsedUp is emitted once.
func TestForwardQuotaCrossingForwardsBeforeClose(t *testing.T) {
	dialer := newMemoryDataConn()
	target := newMemoryDataConn()
	bw := newFakeBandwidth()
	m := newMeter(nil, nil, time.Now)
	lim := quotaLimit{quota: 100, period: QuotaPeriodDay}
	m.limits = func(user string) quotaLimit {
		if user == "alice" {
			return lim
		}
		return quotaLimit{period: QuotaPeriodMonth}
	}
	var mu sync.Mutex
	emits := 0
	m.onQuotaExhausted = func(user string, quota int64, resetsAt time.Time, emit, closeConnections bool) {
		if emit {
			mu.Lock()
			emits++
			mu.Unlock()
		}
	}
	sides := sideInfo{
		dialerUser: "alice", targetUser: "alice", purpose: relayproto.PurposeLink,
		idleTimeout: func() time.Duration { return time.Hour }, pingInterval: time.Hour,
		frameTimeout: time.Hour, writeTimeout: time.Hour,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan closeResult, 1)
	go func() { done <- forward(ctx, dialer, target, sides, bw, m) }()

	under := bytes.Repeat([]byte("a"), 60)
	dialer.send(testBinary, under)
	if got := waitForWrite(t, target, "the message below the quota"); len(got) != len(under) {
		t.Fatalf("forwarded %d bytes below quota, want %d", len(got), len(under))
	}
	<-bw.entered // the bandwidth call of the message below quota

	release := make(chan struct{})
	bw.mu.Lock()
	bw.block["alice"] = release
	bw.mu.Unlock()
	crossing := bytes.Repeat([]byte("b"), 40)
	dialer.send(testBinary, crossing)
	waitBandwidthUsers(t, bw.entered, "alice")

	late := []byte("late message")
	target.send(testBinary, late)
	time.Sleep(30 * time.Millisecond)
	close(release)

	if got := waitForWrite(t, target, "the crossing message"); len(got) != len(crossing) {
		t.Fatalf("forwarded %d bytes of the crossing message, want %d", len(got), len(crossing))
	}
	result := waitForward(t, done)
	if result.cause != causeQuotaExhausted {
		t.Errorf("close cause = %v, want quota_exhausted", result.cause)
	}
	if result.fromDialer != 100 || result.fromTarget != 0 {
		t.Errorf("forwarded bytes = dialer %d target %d, want 100 and 0", result.fromDialer, result.fromTarget)
	}
	if writes, _, _, _, _ := dialer.snapshot(); len(writes) != 0 {
		t.Errorf("dialer received %d messages, want the dropped late message left out", len(writes))
	}
	if targetWrites, _, _, _, _ := target.snapshot(); len(targetWrites) != 2 {
		t.Errorf("target received %d messages, want the under and crossing messages", len(targetWrites))
	}
	for name, conn := range map[string]*memoryDataConn{"dialer": dialer, "target": target} {
		if _, _, _, _, cause := conn.snapshot(); cause != causeQuotaExhausted {
			t.Errorf("%s close cause = %v, want quota_exhausted", name, cause)
		}
	}
	mu.Lock()
	got := emits
	mu.Unlock()
	if got != 1 {
		t.Errorf("QuotaUsedUp emits = %d, want exactly 1", got)
	}
	if exhausted, _, emit, pending := m.quotaState("alice", lim); !exhausted || emit || pending {
		t.Errorf("quotaState after the crossing = exhausted %v emit %v pending %v, want true false false", exhausted, emit, pending)
	}
}

// TestForwardQuotaTerminationDuringWaitStillEmits checks that terminating a
// connection while its crossing message waits for bandwidth still emits
// QuotaUsedUp once and leaves no pending crossing behind.
func TestForwardQuotaTerminationDuringWaitStillEmits(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop func(cancel context.CancelCauseFunc, target *memoryDataConn)
	}{
		{"close frame", func(_ context.CancelCauseFunc, target *memoryDataConn) { target.send(testClose, nil) }},
		{"shutdown", func(cancel context.CancelCauseFunc, _ *memoryDataConn) { cancel(causeRelayStopping) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dialer := newMemoryDataConn()
			target := newMemoryDataConn()
			bw := newFakeBandwidth()
			release := make(chan struct{})
			bw.block["alice"] = release
			m := newMeter(nil, nil, time.Now)
			lim := quotaLimit{quota: 100, period: QuotaPeriodDay}
			m.limits = func(user string) quotaLimit {
				if user == "alice" {
					return lim
				}
				return quotaLimit{period: QuotaPeriodMonth}
			}
			var mu sync.Mutex
			emits := 0
			m.onQuotaExhausted = func(user string, quota int64, resetsAt time.Time, emit, closeConnections bool) {
				if emit {
					mu.Lock()
					emits++
					mu.Unlock()
				}
			}
			sides := sideInfo{
				dialerUser: "alice", targetUser: "bob", purpose: relayproto.PurposeLink,
				idleTimeout: func() time.Duration { return time.Hour }, pingInterval: time.Hour,
				frameTimeout: time.Hour, writeTimeout: time.Hour,
			}
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			done := make(chan closeResult, 1)
			go func() { done <- forward(ctx, dialer, target, sides, bw, m) }()
			dialer.send(testBinary, bytes.Repeat([]byte("q"), 100))
			waitBandwidthUsers(t, bw.entered, "alice")
			tc.stop(cancel, target)
			result := waitForward(t, done)
			if result.cause == 0 {
				t.Error("close cause is unset")
			}
			if writes, _, _, _, _ := target.snapshot(); len(writes) != 0 {
				t.Errorf("target received %d messages, want the cancelled crossing message not forwarded", len(writes))
			}
			mu.Lock()
			got := emits
			mu.Unlock()
			if got != 1 {
				t.Errorf("QuotaUsedUp emits = %d, want exactly 1", got)
			}
			if exhausted, _, emit, pending := m.quotaState("alice", lim); !exhausted || emit || pending {
				t.Errorf("quotaState after termination = exhausted %v emit %v pending %v, want true false false", exhausted, emit, pending)
			}
		})
	}
}

// TestForwardQuotaCloseCauseWinsOverConcurrentCause checks that the quota
// close cause is declared before QuotaUsedUp is emitted and closing other
// connections, so a concurrent close frame, idle timer or shutdown cannot
// replace quota_exhausted.
func TestForwardQuotaCloseCauseWinsOverConcurrentCause(t *testing.T) {
	for _, tc := range []struct {
		name  string
		clock *fakeTimerClock
		race  func(t *testing.T, clock *fakeTimerClock, cancel context.CancelCauseFunc, target *memoryDataConn)
	}{
		{"close frame", nil, func(_ *testing.T, _ *fakeTimerClock, _ context.CancelCauseFunc, target *memoryDataConn) {
			target.send(testClose, nil)
		}},
		{"idle timer", newFakeTimerClock(), func(_ *testing.T, clock *fakeTimerClock, _ context.CancelCauseFunc, _ *memoryDataConn) {
			clock.advance(2 * time.Second)
		}},
		{"shutdown", nil, func(_ *testing.T, _ *fakeTimerClock, cancel context.CancelCauseFunc, _ *memoryDataConn) {
			cancel(causeRelayStopping)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dialer := newMemoryDataConn()
			target := newMemoryDataConn()
			m := newMeter(nil, nil, time.Now)
			lim := quotaLimit{quota: 100, period: QuotaPeriodDay}
			m.limits = func(user string) quotaLimit {
				if user == "alice" {
					return lim
				}
				return quotaLimit{period: QuotaPeriodMonth}
			}
			entered := make(chan struct{}, 1)
			release := make(chan struct{})
			var mu sync.Mutex
			emits := 0
			m.onQuotaExhausted = func(user string, quota int64, resetsAt time.Time, emit, closeConnections bool) {
				if emit {
					mu.Lock()
					emits++
					mu.Unlock()
					select {
					case entered <- struct{}{}:
					default:
					}
					<-release
				}
			}
			var clock timerClock
			if tc.clock != nil {
				clock = tc.clock
			}
			sides := sideInfo{
				dialerUser: "alice", targetUser: "bob", purpose: relayproto.PurposeLink,
				idleTimeout: func() time.Duration { return time.Second }, pingInterval: time.Hour,
				frameTimeout: time.Hour, writeTimeout: time.Hour, clock: clock,
			}
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			done := make(chan closeResult, 1)
			go func() { done <- forward(ctx, dialer, target, sides, newFakeBandwidth(), m) }()
			crossing := bytes.Repeat([]byte("c"), 100)
			dialer.send(testBinary, crossing)
			if got := waitForWrite(t, target, "the crossing message"); len(got) != len(crossing) {
				t.Fatalf("forwarded %d bytes of the crossing message, want %d", len(got), len(crossing))
			}
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for QuotaUsedUp emission")
			}
			tc.race(t, tc.clock, cancel, target)
			time.Sleep(30 * time.Millisecond)
			close(release)
			result := waitForward(t, done)
			if result.cause != causeQuotaExhausted {
				t.Errorf("close cause = %v, want quota_exhausted", result.cause)
			}
			for name, conn := range map[string]*memoryDataConn{"dialer": dialer, "target": target} {
				if _, _, _, _, cause := conn.snapshot(); cause != causeQuotaExhausted {
					t.Errorf("%s close cause = %v, want quota_exhausted", name, cause)
				}
			}
			mu.Lock()
			got := emits
			mu.Unlock()
			if got != 1 {
				t.Errorf("QuotaUsedUp emits = %d, want exactly 1", got)
			}
		})
	}
}
