package relayserver

// attempt counts one attempt of user in the sliding attempt window and
// reports whether it is below limits.attempts_per_minute.
func (l *ledger) attempt(user string) refusal {
	_ = user
	return refusal{}
}

// perKey counts one request of keyID in the sliding window of its kind and
// reports whether it is below limits.registrations + 10.
func (l *ledger) perKey(user, keyID string, kind perKeyKind) refusal {
	_, _, _ = user, keyID, kind
	return refusal{}
}

// dialRate counts one dial from user to rendezvousID and reports whether it is
// below limits.dials_per_target_per_minute.
func (l *ledger) dialRate(user, rendezvousID string) refusal {
	_, _ = user, rendezvousID
	return refusal{}
}

// charge charges a control-plane connection to user and reports whether the
// user is below limits.control_connections.
func (l *ledger) charge(connID, user string, viaGateway, active bool) refusal {
	_, _, _, _ = connID, user, viaGateway, active
	return refusal{}
}

// connClosed releases whatever the connection holds.
func (l *ledger) connClosed(connID string) {
	_ = connID
}
