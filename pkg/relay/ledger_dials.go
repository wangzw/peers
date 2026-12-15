package relay

import "time"

// addRegistration takes one registration count for user and reports whether it
// is below limits.registrations. takesOver takes over a live registration's
// count of the same user.
func (l *ledger) addRegistration(user string, takesOver bool) refusal {
	now := l.clock.Now()
	l.sweep(now)
	lim := l.limitsFor(user).Registrations
	st := l.user(user)
	if takesOver {
		if st.registrations-1 >= lim {
			l.maybeDrop(user, now)
			return refusal{limit: limitRegistrations}
		}
		return refusal{}
	}
	if st.registrations >= lim {
		l.maybeDrop(user, now)
		return refusal{limit: limitRegistrations}
	}
	st.registrations++
	return refusal{}
}

// addRegistrationCount restores one registration count of user without a limit
// check. It undoes a release when a superseded registration is restored after
// its replacement could not be written.
func (l *ledger) addRegistrationCount(user string) {
	l.user(user).registrations++
}

// endRegistration releases one registration count of user.
func (l *ledger) endRegistration(user string) {
	now := l.clock.Now()
	l.sweep(now)
	st := l.users[user]
	if st == nil {
		return
	}
	if st.registrations > 0 {
		st.registrations--
	}
	l.maybeDrop(user, now)
}

// targetWindow returns the pending-dial and share window of one dialer user
// towards one target user.
func (l *ledger) targetWindow(dialer, target string) *targetWindow {
	st := l.user(dialer)
	if st.targetWindows == nil {
		st.targetWindows = map[string]*targetWindow{}
	}
	tw := st.targetWindows[target]
	if tw == nil {
		tw = &targetWindow{}
		st.targetWindows[target] = tw
	}
	return tw
}

// shareCount returns the dialer's share of the target user in use now.
func (tw *targetWindow) shareCount(now time.Time) int {
	tw.windows = ledgerPruneExpiries(tw.windows, now)
	return tw.pending + len(tw.windows)
}

// dial runs the dial checks for req and, on success, returns the dial's
// reservation.
func (l *ledger) dial(req dialReq) (*reservation, refusal) {
	now := l.clock.Now()
	l.sweep(now)

	if r := l.attempt(req.dialer); !r.ok() {
		return nil, r
	}

	dialer := l.user(req.dialer)
	dl := l.limitsFor(req.dialer)
	need := 1
	if req.target == req.dialer {
		// The splice takes a second count; reserve it now so no other dial
		// takes the room.
		need = 2
	}
	if dialer.relayedConnections+dialer.selfReserved+need > dl.RelayedConnections {
		return nil, refusal{limit: limitRelayedConnections}
	}

	if r := l.dialRate(req.dialer, req.rendezvousID); !r.ok() {
		return nil, r
	}

	if qr, exhausted := l.quotaRefusal(req.dialer, dl, false); exhausted {
		return nil, qr
	}

	if req.target == "" {
		return nil, refusal{limit: limitTargetNotRegistered}
	}

	tw := l.targetWindow(req.dialer, req.target)
	if tw.pending >= maxPendingDials {
		return nil, refusal{limit: limitPendingDials}
	}

	if req.target != req.dialer {
		share := l.limitsFor(req.target).RelayedConnections / 2
		if share < 1 {
			share = 1
		}
		if tw.shareCount(now) >= share {
			return nil, refusal{limit: limitTargetShare}
		}
	}

	if l.relayedConnections >= l.maxRelayedConnections {
		return nil, refusal{limit: limitMaxRelayedConnections}
	}

	target := l.user(req.target)
	targetLimits := l.limitsFor(req.target)
	if target.relayedConnections+target.selfReserved >= targetLimits.RelayedConnections {
		l.maybeDrop(req.target, now)
		return nil, refusal{limit: limitRelayedConnections, target: true}
	}
	// A same-user dial was already checked against the dialer's quota; checking
	// the target's quota again is the same quota and could refuse it as a busy
	// target if it crossed between the two checks.
	if req.target != req.dialer {
		if qr, exhausted := l.quotaRefusal(req.target, targetLimits, true); exhausted {
			l.maybeDrop(req.target, now)
			return nil, qr
		}
	}

	dialer.relayedConnections++
	if req.target == req.dialer {
		dialer.selfReserved++
	}
	l.relayedConnections++
	l.pendingDials++
	tw.pending++
	l.maybeDrop(req.target, now)
	return &reservation{
		dialer:        req.dialer,
		target:        req.target,
		rendezvousID:  req.rendezvousID,
		dialerRelayed: true,
		selfReserved:  req.target == req.dialer,
		relayWide:     true,
		pending:       true,
	}, refusal{}
}

// splice takes the target's counts. A dial between different users is checked
// against the target user's limit; a same-user dial takes the second count
// reserved at its admission. It changes nothing for a released reservation;
// callers never splice one.
func (l *ledger) splice(r *reservation) refusal {
	if r == nil || r.released || r.spliced {
		return refusal{}
	}
	now := l.clock.Now()
	l.sweep(now)
	target := l.user(r.target)
	if r.target == r.dialer {
		// Admission reserved this second count.
		target.relayedConnections++
		if r.selfReserved {
			if target.selfReserved > 0 {
				target.selfReserved--
			}
			r.selfReserved = false
		}
	} else {
		targetLimits := l.limitsFor(r.target)
		if target.relayedConnections+target.selfReserved >= targetLimits.RelayedConnections {
			return refusal{limit: limitRelayedConnections, target: true}
		}
		if qr, exhausted := l.quotaRefusal(r.target, targetLimits, true); exhausted {
			return qr
		}
		target.relayedConnections++
	}

	r.targetCount = true
	r.spliced = true
	r.shareEnd = now.Add(handshakeWindow)
	r.pending = false
	l.pendingDials--

	tw := l.targetWindow(r.dialer, r.target)
	if tw.pending > 0 {
		tw.pending--
	}
	if r.target != r.dialer {
		tw.windows = append(tw.windows, r.shareEnd)
	}
	return refusal{}
}

// windowEnd returns when the reservation's handshake window ends.
func (l *ledger) windowEnd(r *reservation) time.Time {
	l.sweep(l.clock.Now())
	if r == nil || !r.spliced {
		return time.Time{}
	}
	return r.shareEnd
}

// release returns every count the reservation still holds.
func (l *ledger) release(r *reservation) {
	if r == nil || r.released {
		return
	}
	now := l.clock.Now()
	l.sweep(now)
	r.released = true

	if r.dialerRelayed {
		if st := l.users[r.dialer]; st != nil {
			if st.relayedConnections > 0 {
				st.relayedConnections--
			}
			if r.selfReserved && st.selfReserved > 0 {
				st.selfReserved--
			}
		}
		r.selfReserved = false
		r.dialerRelayed = false
	}
	if r.targetCount {
		if st := l.users[r.target]; st != nil && st.relayedConnections > 0 {
			st.relayedConnections--
		}
		r.targetCount = false
	}
	if r.relayWide {
		if l.relayedConnections > 0 {
			l.relayedConnections--
		}
		r.relayWide = false
	}

	var tw *targetWindow
	if st := l.users[r.dialer]; st != nil {
		tw = st.targetWindows[r.target]
	}
	if !r.spliced && r.pending {
		if tw != nil && tw.pending > 0 {
			tw.pending--
		}
		if l.pendingDials > 0 {
			l.pendingDials--
		}
		r.pending = false
	}
	if r.spliced && r.target != r.dialer && tw != nil && now.Before(r.shareEnd) {
		tw.windows = ledgerRemoveOne(tw.windows, r.shareEnd)
	}

	l.maybeDrop(r.dialer, now)
	if r.target != r.dialer {
		l.maybeDrop(r.target, now)
	}
}

// ledgerRemoveOne removes one occurrence of t from times.
func ledgerRemoveOne(times []time.Time, t time.Time) []time.Time {
	for i, v := range times {
		if v.Equal(t) {
			return append(times[:i], times[i+1:]...)
		}
	}
	return times
}
