package relayserver

import "time"

// addRegistration takes one registration count for user and reports whether it
// is below limits.registrations. takesOver takes over a live registration's
// count of the same user.
func (l *ledger) addRegistration(user string, takesOver bool) refusal {
	_, _ = user, takesOver
	return refusal{}
}

// endRegistration releases one registration count of user.
func (l *ledger) endRegistration(user string) {
	_ = user
}

// dial runs the dial checks for req and, on success, returns the dial's
// reservation.
func (l *ledger) dial(req dialReq) (*reservation, refusal) {
	_ = req
	return nil, refusal{}
}

// splice checks the target user's relayed-connection limit and takes the
// target's counts.
func (l *ledger) splice(r *reservation) refusal {
	_ = r
	return refusal{}
}

// windowEnd returns when the reservation's handshake window ends.
func (l *ledger) windowEnd(r *reservation) time.Time {
	_ = r
	return time.Time{}
}

// release returns every count the reservation still holds.
func (l *ledger) release(r *reservation) {
	_ = r
}
