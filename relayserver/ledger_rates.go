package relayserver

import "time"

// ledgerPruneTimes drops the entries that have left the sliding rate window.
func ledgerPruneTimes(times []time.Time, now time.Time) []time.Time {
	cutoff := now.Add(-rateWindow)
	kept := times[:0]
	for _, t := range times {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	return kept
}

// ledgerPruneExpiries drops the entries that have passed.
func ledgerPruneExpiries(times []time.Time, now time.Time) []time.Time {
	kept := times[:0]
	for _, t := range times {
		if t.After(now) {
			kept = append(kept, t)
		}
	}
	return kept
}

// ledgerPruneUser drops a user's expired window entries.
func ledgerPruneUser(st *ledgerUser, now time.Time) {
	st.attempts = ledgerPruneTimes(st.attempts, now)
	for k, times := range st.perKey {
		times = ledgerPruneTimes(times, now)
		if len(times) == 0 {
			delete(st.perKey, k)
		} else {
			st.perKey[k] = times
		}
	}
	for id, dw := range st.perTarget {
		dw.dials = ledgerPruneTimes(dw.dials, now)
		if len(dw.dials) == 0 {
			delete(st.perTarget, id)
		}
	}
	for target, tw := range st.targetWindows {
		tw.windows = ledgerPruneExpiries(tw.windows, now)
		if tw.pending == 0 && len(tw.windows) == 0 {
			delete(st.targetWindows, target)
		}
	}
}

// maybeDrop deletes a user's state when it holds nothing, its windows are
// empty and its bucket is full at now.
func (l *ledger) maybeDrop(user string, now time.Time) {
	st := l.users[user]
	if st == nil {
		return
	}
	if st.registrations > 0 || st.relayedConnections > 0 || st.selfReserved > 0 || st.controlConnections > 0 || st.charging > 0 {
		return
	}
	ledgerPruneUser(st, now)
	if len(st.attempts) > 0 || len(st.perKey) > 0 || len(st.perTarget) > 0 || len(st.targetWindows) > 0 {
		return
	}
	rate := l.limitsFor(user).Bandwidth
	if rate < 1 {
		rate = 1
	}
	st.bucket.refill(now, rate)
	if st.bucket.tokens < float64(rate) {
		return
	}
	delete(l.users, user)
}

// sweep drops every user's state that can be dropped, at most once per rate
// window. A seam call runs it so state is reclaimed without a goroutine or a
// timer.
func (l *ledger) sweep(now time.Time) {
	if !l.lastSweep.IsZero() && now.Sub(l.lastSweep) < rateWindow {
		return
	}
	l.lastSweep = now
	for name := range l.users {
		l.maybeDrop(name, now)
	}
}

// attempt counts one attempt of user in the sliding attempt window and
// reports whether it is below limits.attempts_per_minute.
func (l *ledger) attempt(user string) refusal {
	now := l.clock.Now()
	l.sweep(now)
	lim := l.limitsFor(user).AttemptsPerMinute
	st := l.user(user)
	st.attempts = ledgerPruneTimes(st.attempts, now)
	if len(st.attempts) >= lim {
		return refusal{limit: limitAttempts, retryAfter: st.attempts[len(st.attempts)-lim].Add(rateWindow).Sub(now)}
	}
	st.attempts = append(st.attempts, now)
	return refusal{}
}

// perKey counts one request of keyID in the sliding window of its kind and
// reports whether it is below limits.registrations + 10.
func (l *ledger) perKey(user, keyID string, kind perKeyKind) refusal {
	now := l.clock.Now()
	l.sweep(now)
	lim := l.limitsFor(user).Registrations + perKeyExtra
	st := l.user(user)
	if st.perKey == nil {
		st.perKey = map[keyWindow][]time.Time{}
	}
	k := keyWindow{keyID: keyID, kind: kind}
	times := ledgerPruneTimes(st.perKey[k], now)
	if len(times) >= lim {
		st.perKey[k] = times
		return refusal{limit: limitPerKey, retryAfter: times[len(times)-lim].Add(rateWindow).Sub(now)}
	}
	st.perKey[k] = append(times, now)
	return refusal{}
}

// dialRate counts one dial from user to rendezvousID and reports whether it is
// below limits.dials_per_target_per_minute.
func (l *ledger) dialRate(user, rendezvousID string) refusal {
	now := l.clock.Now()
	l.sweep(now)
	lim := l.limitsFor(user).DialsPerTargetPerMinute
	st := l.user(user)
	ledgerPruneUser(st, now)
	if st.perTarget == nil {
		st.perTarget = map[string]*dialWindow{}
	}
	tw := st.perTarget[rendezvousID]
	if tw == nil {
		tw = &dialWindow{}
		st.perTarget[rendezvousID] = tw
	}
	if len(tw.dials) >= lim {
		return refusal{limit: limitDialsPerTarget, retryAfter: tw.dials[len(tw.dials)-lim].Add(rateWindow).Sub(now)}
	}
	tw.dials = append(tw.dials, now)
	return refusal{}
}

// charge charges a control-plane connection to user and reports whether the
// user is below limits.control_connections.
func (l *ledger) charge(connID, user string, viaGateway, active bool) refusal {
	now := l.clock.Now()
	l.sweep(now)
	cc := l.conns[connID]
	if viaGateway {
		if cc == nil {
			cc = &connCharge{viaGateway: true, active: map[string]int{}}
			l.conns[connID] = cc
		}
		if cc.active == nil {
			cc.active = map[string]int{}
		}
		if !active {
			n := cc.active[user]
			if n == 0 {
				l.maybeDrop(user, now)
				return refusal{}
			}
			if n > 1 {
				cc.active[user] = n - 1
				return refusal{}
			}
			delete(cc.active, user)
			l.user(user).controlConnections--
			l.maybeDrop(user, now)
			return refusal{}
		}
		if cc.active[user] > 0 {
			cc.active[user]++
			return refusal{}
		}
		lim := l.limitsFor(user).ControlConnections
		if l.user(user).controlConnections >= lim {
			l.maybeDrop(user, now)
			return refusal{limit: limitControlConnections}
		}
		l.user(user).controlConnections++
		cc.active[user] = 1
		return refusal{}
	}

	current := ""
	if cc != nil && !cc.viaGateway {
		current = cc.user
	}
	if current == user {
		return refusal{}
	}
	if current != "" {
		l.user(current).controlConnections--
		l.maybeDrop(current, now)
	}
	lim := l.limitsFor(user).ControlConnections
	if l.user(user).controlConnections >= lim {
		if cc != nil {
			cc.user = ""
		}
		l.maybeDrop(user, now)
		return refusal{limit: limitControlConnections}
	}
	if cc == nil {
		cc = &connCharge{}
		l.conns[connID] = cc
	}
	cc.user = user
	l.user(user).controlConnections++
	return refusal{}
}

// connClosed releases whatever the connection holds.
func (l *ledger) connClosed(connID string) {
	now := l.clock.Now()
	l.sweep(now)
	cc := l.conns[connID]
	if cc == nil {
		return
	}
	delete(l.conns, connID)
	l.releaseConn(cc, now)
}

// releaseConn returns every control-plane charge the connection holds.
func (l *ledger) releaseConn(cc *connCharge, now time.Time) {
	if cc.viaGateway {
		for user, n := range cc.active {
			if n > 0 {
				l.user(user).controlConnections--
				l.maybeDrop(user, now)
			}
		}
		return
	}
	if cc.user != "" {
		l.user(cc.user).controlConnections--
		l.maybeDrop(cc.user, now)
	}
}
