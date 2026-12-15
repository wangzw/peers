package relay

import (
	"sync"
	"time"
)

const (
	maxPendingDials         = 8
	handshakeWindow         = 20 * time.Second
	rateWindow              = 60 * time.Second
	perKeyExtra             = 10
	minMessageCost          = 512
	controlConnectionFactor = 4

	// defaultMaxRelayedConnections and defaultRelayBandwidth are the
	// relay-wide defaults newLedger starts with.
	defaultMaxRelayedConnections = 512
	defaultRelayBandwidth        = 64 << 20
)

// ledger is the engine's accounting state. Its mutex is the engine's shared
// mutex, which the control plane's registry locks through the ledger it holds.
type ledger struct {
	mu sync.Mutex

	clock                 Clock
	limits                LimitSource
	meter                 *meter
	maxRelayedConnections int
	relayBandwidth        int64

	users               map[string]*ledgerUser
	conns               map[string]*connCharge
	relayedConnections  int
	pendingDials        int
	bandwidthWaits      int
	relayBandwidthWaits int
	relayBucket         bucket
	lastSweep           time.Time
}

// ledgerUser is one relay user's counts and rate windows.
type ledgerUser struct {
	registrations      int
	relayedConnections int
	// selfReserved counts the second counts that admitted, unspliced dials to
	// the user's own registrations have reserved.
	selfReserved       int
	controlConnections int
	attempts           []time.Time
	perKey             map[keyWindow][]time.Time
	// perTarget holds the dial-rate windows keyed by rendezvous id;
	// targetWindows holds the pending dials and share places keyed by the
	// target relay user.
	perTarget     map[string]*dialWindow
	targetWindows map[string]*targetWindow
	bucket        bucket
	// charging counts the bandwidth charges in progress, so a sweep keeps the
	// user's bucket while one holds a part of it.
	charging int
}

type keyWindow struct {
	keyID string
	kind  perKeyKind
}

type dialWindow struct {
	dials []time.Time
}

type targetWindow struct {
	pending int
	windows []time.Time
}

type connCharge struct {
	viaGateway bool
	user       string
	active     map[string]int
}

// reservation is the set of counts one dial holds.
type reservation struct {
	dialer        string
	target        string
	rendezvousID  string
	dialerRelayed bool
	selfReserved  bool
	relayWide     bool
	pending       bool
	targetCount   bool
	spliced       bool
	released      bool
	shareEnd      time.Time
}

type dialReq struct {
	dialer       string
	rendezvousID string
	target       string
}

// refusal is a refused check. The zero value admits. quotaUser, quota,
// quotaResetsAt, quotaEmit and quotaPending carry a quota refusal's user and
// state so the caller can emit QuotaUsedUp and close the user's connections
// after releasing the ledger mutex; quotaPending defers the close while a
// counted crossing message is still being forwarded.
type refusal struct {
	limit         limitName
	retryAfter    time.Duration
	target        bool
	quotaUser     string
	quota         int64
	quotaResetsAt time.Time
	quotaEmit     bool
	quotaPending  bool
}

func (r refusal) ok() bool { return r.limit == "" }

type limitName string

const (
	limitRegistrations         limitName = "registrations"
	limitRelayedConnections    limitName = "relayed_connections"
	limitAttempts              limitName = "attempts_per_minute"
	limitQuota                 limitName = "quota"
	limitPendingDials          limitName = "pending_dials"
	limitTargetShare           limitName = "target_share"
	limitControlConnections    limitName = "control_connections"
	limitMaxRelayedConnections limitName = "max_relayed_connections"
	limitDialsPerTarget        limitName = "dials_per_target_per_minute"
	limitPerKey                limitName = "per_key"
	limitTargetNotRegistered   limitName = "target_not_registered"
)

type perKeyKind int

const (
	perKeyNonce perKeyKind = iota + 1
	perKeyMe
)

type heldCounts struct {
	registrations      int
	relayedConnections int
	controlConnections int
}

type ledgerCounts struct {
	relayedConnections  int
	pendingDials        int
	bandwidthWaits      int
	relayBandwidthWaits int
	users               map[string]heldCounts
}

// newLedger returns a ledger that reads time from c.
func newLedger(c Clock) *ledger {
	if c == nil {
		c = SystemClock()
	}
	return &ledger{
		clock:                 c,
		maxRelayedConnections: defaultMaxRelayedConnections,
		relayBandwidth:        defaultRelayBandwidth,
		users:                 map[string]*ledgerUser{},
		conns:                 map[string]*connCharge{},
	}
}

// user returns the state of a relay user, creating it if needed.
func (l *ledger) user(name string) *ledgerUser {
	st := l.users[name]
	if st == nil {
		st = &ledgerUser{}
		l.users[name] = st
	}
	return st
}

// setLimits replaces the source of per-user limits.
func (l *ledger) setLimits(src LimitSource) {
	l.limits = src
}

// setMeter sets the meter the quota checks read.
func (l *ledger) setMeter(m *meter) {
	l.meter = m
}

// quotaRefusal returns the refusal a quota check produced for user under lim.
// The meter reads the time for the roll and the reset time under its own mutex.
// Caller holds l.mu.
func (l *ledger) quotaRefusal(user string, lim Limits, target bool) (refusal, bool) {
	if l.meter == nil || lim.Quota <= 0 {
		return refusal{}, false
	}
	exhausted, resets, emit, pending := l.meter.quotaState(user, quotaLimitOf(lim))
	if !exhausted {
		return refusal{}, false
	}
	return refusal{
		limit:         limitQuota,
		target:        target,
		quotaUser:     user,
		quota:         lim.Quota,
		quotaResetsAt: resets,
		quotaEmit:     emit,
		quotaPending:  pending,
	}, true
}

// setRelayLimits sets the relay-wide caps.
func (l *ledger) setRelayLimits(maxRelayedConnections int, bandwidth int64) {
	l.maxRelayedConnections = maxRelayedConnections
	l.relayBandwidth = bandwidth
}

// limitsFor returns the limits in force for user after the reading rule.
func (l *ledger) limitsFor(user string) Limits {
	if l.limits == nil {
		return DefaultLimits().resolved()
	}
	return l.limits.LimitsFor(user).resolved()
}

// held returns the counts the relay user holds now.
func (l *ledger) held(user string) heldCounts {
	l.sweep(l.clock.Now())
	st := l.users[user]
	if st == nil {
		return heldCounts{}
	}
	return heldCounts{
		registrations:      st.registrations,
		relayedConnections: st.relayedConnections,
		controlConnections: st.controlConnections,
	}
}

// counts returns the relay-wide counts and every user's held counts.
func (l *ledger) counts() ledgerCounts {
	l.sweep(l.clock.Now())
	c := ledgerCounts{
		relayedConnections:  l.relayedConnections,
		pendingDials:        l.pendingDials,
		bandwidthWaits:      l.bandwidthWaits,
		relayBandwidthWaits: l.relayBandwidthWaits,
	}
	for name, st := range l.users {
		if st.registrations == 0 && st.relayedConnections == 0 && st.controlConnections == 0 {
			continue
		}
		if c.users == nil {
			c.users = map[string]heldCounts{}
		}
		c.users[name] = heldCounts{
			registrations:      st.registrations,
			relayedConnections: st.relayedConnections,
			controlConnections: st.controlConnections,
		}
	}
	return c
}
