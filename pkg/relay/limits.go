package relay

// Limits are the limits in force for one relay user.
type Limits struct {
	// Registrations is the number of live registrations the relay user may hold.
	Registrations int
	// RelayedConnections is the number of relayed connections the relay user
	// may hold, as the dialer's user from a dial's creation and as the target's
	// user from the splice.
	RelayedConnections int
	// ControlConnections is the number of control-plane connections the relay
	// user may hold. A value below 1 means four times Registrations.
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
	// LinkConnectionBandwidth is the rate, in bytes per second, at which the
	// relay user's sending side of one relayed connection whose connection type
	// is link may forward data.
	LinkConnectionBandwidth int64
	// FileConnectionBandwidth is the same rate for one relayed connection of
	// connection type file.
	FileConnectionBandwidth int64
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
// is zero, which means four times the same value's Registrations.
func DefaultLimits() Limits {
	return Limits{
		Registrations:           64,
		RelayedConnections:      32,
		ControlConnections:      0,
		AttemptsPerMinute:       600,
		DialsPerTargetPerMinute: 120,
		Bandwidth:               1048576,
		LinkConnectionBandwidth: 1048576,
		FileConnectionBandwidth: 524288,
		Quota:                   0,
		QuotaPeriod:             QuotaPeriodMonth,
	}
}

// resolved returns the limits a value puts in force: a ControlConnections
// below 1 becomes four times Registrations, every other non-positive field
// except Quota becomes its default, a negative Quota becomes zero, and an
// unknown period becomes a month.
func (l Limits) resolved() Limits {
	d := DefaultLimits()
	if l.Registrations < 1 {
		l.Registrations = d.Registrations
	}
	if l.RelayedConnections < 1 {
		l.RelayedConnections = d.RelayedConnections
	}
	if l.AttemptsPerMinute < 1 {
		l.AttemptsPerMinute = d.AttemptsPerMinute
	}
	if l.DialsPerTargetPerMinute < 1 {
		l.DialsPerTargetPerMinute = d.DialsPerTargetPerMinute
	}
	if l.Bandwidth < 1 {
		l.Bandwidth = d.Bandwidth
	}
	if l.LinkConnectionBandwidth < 1 {
		l.LinkConnectionBandwidth = d.LinkConnectionBandwidth
	}
	if l.FileConnectionBandwidth < 1 {
		l.FileConnectionBandwidth = d.FileConnectionBandwidth
	}
	if l.ControlConnections < 1 {
		l.ControlConnections = controlConnectionFactor * l.Registrations
	}
	if l.Quota < 0 {
		l.Quota = 0
	}
	switch l.QuotaPeriod {
	case QuotaPeriodDay, QuotaPeriodWeek, QuotaPeriodMonth:
	default:
		l.QuotaPeriod = QuotaPeriodMonth
	}
	return l
}

// LimitSource supplies the limits in force for a relay user, with the product's
// per-user overrides already applied. LimitsFor is called with the engine's
// mutex held, so it must return without blocking and must not call into the
// engine.
type LimitSource interface {
	// LimitsFor returns the limits configured for user. A value may be partial:
	// the ledger replaces non-positive fields with DefaultLimits, derives
	// ControlConnections from Registrations when it is below 1, turns a
	// negative Quota into zero and an unknown QuotaPeriod into a month.
	LimitsFor(user string) Limits
}
