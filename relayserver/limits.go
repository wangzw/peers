package relayserver

// Limits are the limits in force for one relay user.
type Limits struct {
	// Registrations is the number of live registrations the relay user may hold.
	Registrations int
	// RelayedConnections is the number of relayed connections the relay user
	// may hold, as the dialer's user from a dial's creation and as the target's
	// user from the splice.
	RelayedConnections int
	// ControlConnections is the number of control-plane connections the relay
	// user may hold. Zero means four times Registrations.
	ControlConnections int
	// AttemptsPerMinute is the number of registration and dial requests the
	// relay user may make in any 60 seconds.
	AttemptsPerMinute int
	// DialsPerTargetPerMinute is the number of dials the relay user may make to
	// one rendezvous id in any 60 seconds.
	DialsPerTargetPerMinute int
	// Bandwidth is the rate, in bytes per second, at which the relay user's
	// sending sides may forward data.
	Bandwidth int64
	// Quota is the payload bytes the relay user may send in one quota period;
	// zero means no quota.
	Quota int64
	// QuotaPeriod is the calendar period Quota covers.
	QuotaPeriod QuotaPeriod
}

// QuotaPeriod is the calendar period a relay user's traffic quota covers.
type QuotaPeriod string

const (
	// QuotaPeriodDay is a calendar day, from 00:00 UTC.
	QuotaPeriodDay QuotaPeriod = "day"
	// QuotaPeriodWeek is a calendar week, from Monday 00:00 UTC.
	QuotaPeriodWeek QuotaPeriod = "week"
	// QuotaPeriodMonth is a calendar month, from the first day 00:00 UTC.
	QuotaPeriodMonth QuotaPeriod = "month"
)

// DefaultLimits returns the relay's default per-user limits. ControlConnections
// is zero, meaning four times the same value's Registrations.
func DefaultLimits() Limits {
	return Limits{}
}

// LimitSource supplies the limits in force for a relay user, with the product's
// per-user overrides already applied. LimitsFor is called with the engine's
// mutex held, so it must return without blocking and must not call into the
// engine.
type LimitSource interface {
	// LimitsFor returns the limits configured for user. A value may be partial:
	// the ledger replaces non-positive fields with DefaultLimits and derives
	// ControlConnections from Registrations when it is zero.
	LimitsFor(user string) Limits
}
