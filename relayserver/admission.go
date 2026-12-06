package relayserver

import (
	"net"
	"net/netip"
	"sort"
	"strconv"
	"sync"
	"time"
)

// admissionConfig is the part of the engine configuration that admission
// applies. The control plane fills it from Config and validates the values
// before admission sees them.
type admissionConfig struct {
	maxConnections              int
	maxUnauthenticated          int
	maxUnauthenticatedPerSource int
	handshakeTimeout            time.Duration
	trustedGateways             []netip.Prefix
	clientAddressHeader         string
}

// admissionState is the connection state admission reports in a snapshot. The
// counts are the number of open connections of every kind, the number held in
// slots, the evictions since start, the untrusted forwarding requests of the
// last ten minutes, and the TCP peer of the most recent of them.
type admissionState struct {
	connections         int
	unauthenticated     int
	evictions           int
	untrustedForwarding int
	lastUntrustedPeer   netip.Addr
}

// sourceSummary is one source's closed-connection count, or an entry covering
// several sources. reasons is indexed by closeReason; untrustedForwarding is
// the number of untrusted forwarding requests of the source, not part of
// count.
type sourceSummary struct {
	source              string
	sources             int
	count               int
	reasons             [numCloseReasons]int
	untrustedForwarding int
}

// level is an unauthenticated connection's progress level, from least to most
// progressed.
type level int

const (
	// levelAccepted is a connection accepted with no byte received.
	levelAccepted level = 1 + iota
	// levelTLS is a connection whose TLS handshake is in progress.
	levelTLS
	// levelReading is a connection whose TLS handshake is complete, or which
	// received a first byte in off mode, with request headers incomplete.
	levelReading
	// levelHeaders is a connection whose request headers are complete.
	levelHeaders
)

const (
	// evictionProtected is how long after accept a connection cannot be
	// evicted.
	evictionProtected = time.Second
	// deadlineFloor is the least effective deadline.
	deadlineFloor = time.Second
	// deadlineFullFraction is the fraction of the base deadline left at full
	// occupancy.
	deadlineFullFraction = 0.2
	// sweepInterval is the interval at which the control plane sweeps.
	sweepInterval = 250 * time.Millisecond
	// maxRelayFull is the number of connections answered relay_full beyond
	// maxConnections.
	maxRelayFull = 64
	// untrustedForwardingWindow is the window over which untrusted forwarding
	// requests are counted for status.
	untrustedForwardingWindow = 10 * time.Minute
	// maxUntrustedMinutes is the most per-minute counts the untrusted
	// forwarding window holds.
	maxUntrustedMinutes = 11
	// maxSummarySources is the number of single sources one summary lists.
	maxSummarySources = 100
	// maxSummaryTable is the number of sources one summary period holds before
	// a new source counts into other.
	maxSummaryTable = 4096
	// sourceOther is the source text of a summary entry that covers the
	// sources beyond maxSummarySources.
	sourceOther = "other"
	// sourceUnknown is the source text of a peer address that carries no IP
	// address.
	sourceUnknown = "unknown"
)

// tracked is one connection admission decides on, from its accept until it
// closes.
type tracked struct {
	conn     net.Conn
	id       string
	peer     netip.Addr
	accepted time.Time
	base     time.Duration
	// deadline is the shortest allowance this connection has been subject to
	// since it was accepted; zero until the first sweep that sees it. Once the
	// relay has been full, a connection keeps the short allowance even after
	// the closures that made room lower the occupancy again.
	deadline   time.Duration
	level      level
	levelSince time.Time
	levelIndex int
	source     string
	inSlot     bool
	relayFull  bool
	auth       bool
	recorded   bool
	closeOnce  sync.Once
}

// full reports whether the connection is to be answered relay_full.
func (t *tracked) full() bool {
	return t.relayFull
}

// sourceCount is one source's total of closed unauthenticated connections and
// untrusted forwarding requests.
type sourceCount struct {
	sources             int
	count               int
	reasons             [numCloseReasons]int
	untrustedForwarding int
}

// untrustedMinute is the untrusted forwarding request count of one minute.
type untrustedMinute struct {
	minute time.Time
	count  int
}

// admission is the state before authentication: the open connections, the
// slots holding unauthenticated ones, the per-source counts and the close
// reasons. Its methods are safe for concurrent use.
type admission struct {
	mu  sync.Mutex
	cfg admissionConfig
	now func() time.Time

	open      map[*tracked]struct{}
	fullOpen  int
	slots     map[*tracked]struct{}
	levels    [levelHeaders + 1][]*tracked
	perSource map[string]int
	evictions int
	nextID    uint64

	untrustedMinutes  []untrustedMinute
	lastUntrustedPeer netip.Addr
	lastUntrustedAt   time.Time
	sources           map[string]*sourceCount
	otherCount        sourceCount
}

// newAdmission returns an admission that applies cfg and reads the current
// time from now.
func newAdmission(cfg admissionConfig, now func() time.Time) *admission {
	cfg.trustedGateways = append([]netip.Prefix(nil), cfg.trustedGateways...)
	return &admission{
		cfg:       cfg,
		now:       now,
		open:      make(map[*tracked]struct{}),
		slots:     make(map[*tracked]struct{}),
		perSource: make(map[string]int),
		sources:   make(map[string]*sourceCount),
	}
}

// accept admits c, or closes it and reports false when admission ends it at
// once. When it returns true, (*tracked).full tells whether c is to be answered
// relay_full.
func (a *admission) accept(c net.Conn) (*tracked, bool) {
	now := a.now()
	t := &tracked{
		conn:       c,
		peer:       remoteAddr(c.RemoteAddr()),
		accepted:   now,
		level:      levelAccepted,
		levelSince: now,
	}
	t.source = sourceOf(t.peer)

	a.mu.Lock()
	a.nextID++
	t.id = strconv.FormatUint(a.nextID, 10)
	t.base = a.cfg.handshakeTimeout

	if len(a.open)-a.fullOpen >= a.cfg.maxConnections {
		if a.fullOpen < maxRelayFull {
			t.relayFull = true
			a.addOpenLocked(t)
			a.mu.Unlock()
			return t, true
		}
		a.recordClosedLocked(t, reasonRelayFull)
		a.mu.Unlock()
		a.closeConn(t)
		return nil, false
	}

	if !a.trustedLocked(t.peer) && a.perSource[t.source] >= a.cfg.maxUnauthenticatedPerSource {
		a.recordClosedLocked(t, reasonSourceLimit)
		a.mu.Unlock()
		a.closeConn(t)
		return nil, false
	}

	var victim *tracked
	if len(a.slots) >= a.cfg.maxUnauthenticated {
		victim = a.evictableLocked(now)
		if victim == nil {
			a.recordClosedLocked(t, reasonRefusedAtAccept)
			a.mu.Unlock()
			a.closeConn(t)
			return nil, false
		}
		a.recordClosedLocked(victim, reasonEvicted)
		a.evictions++
	}

	a.addOpenLocked(t)
	a.addSlotLocked(t, t.source)
	a.mu.Unlock()

	if victim != nil {
		a.closeConn(victim)
	}
	return t, true
}

// closeConn closes the connection once.
func (a *admission) closeConn(t *tracked) {
	t.closeOnce.Do(func() {
		_ = t.conn.Close()
	})
}

// advance moves t to progress level l. A call that would keep t at its level or
// move it back is a no-op.
func (a *admission) advance(t *tracked, l level) {
	if l < levelAccepted || l >= levelHeaders {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if t.recorded || t.auth || t.relayFull {
		return
	}
	a.enterLevelLocked(t, l, a.now())
}

// headers places t at levelHeaders with client as the client address of the
// request. It reports false when admission ends t for the per-source limit.
func (a *admission) headers(t *tracked, client netip.Addr) bool {
	a.mu.Lock()
	if t.recorded {
		a.mu.Unlock()
		return false
	}
	if t.auth || t.relayFull || t.level >= levelHeaders {
		a.mu.Unlock()
		return true
	}
	a.enterLevelLocked(t, levelHeaders, a.now())
	client = normalizeAddr(client)
	if a.trustedLocked(t.peer) && client.IsValid() && client != t.peer {
		source := sourceOf(client)
		others := a.perSource[source]
		if t.inSlot && t.source == source {
			others--
		}
		limited := others >= a.cfg.maxUnauthenticatedPerSource
		a.moveSourceLocked(t, source)
		if limited {
			a.recordClosedLocked(t, reasonSourceLimit)
			a.mu.Unlock()
			a.closeConn(t)
			return false
		}
	}
	a.mu.Unlock()
	return true
}

// authenticated removes t from the slots and the per-source counts after its
// request authenticated. t stays among the open connections until closed.
func (a *admission) authenticated(t *tracked) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if t.recorded || t.auth || t.relayFull {
		return
	}
	t.auth = true
	a.removeSlotsLocked(t)
}

// closed records that t's TCP connection has closed with reason r. The first
// reason recorded for t wins; later calls are no-ops.
func (a *admission) closed(t *tracked, r closeReason) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.recordClosedLocked(t, r)
}

// sweep ends every unauthenticated connection whose age since accept exceeds
// its effective deadline at now.
func (a *admission) sweep(now time.Time) {
	a.mu.Lock()
	a.pruneUntrustedLocked(now)
	var closing []*tracked
	occupied := len(a.slots)
	for t := range a.open {
		if t.auth || t.recorded || (!t.relayFull && !t.inSlot) {
			continue
		}
		deadline := a.effectiveDeadlineLocked(t.base, occupied)
		if t.deadline == 0 || deadline < t.deadline {
			t.deadline = deadline
		}
		if now.Sub(t.accepted) <= t.deadline {
			continue
		}
		reason := reasonDeadline
		if t.relayFull {
			reason = reasonRelayFull
		}
		a.recordClosedLocked(t, reason)
		closing = append(closing, t)
	}
	a.mu.Unlock()
	for _, t := range closing {
		a.closeConn(t)
	}
}

// reconfigure applies cfg to every decision made from now on. It takes a copy
// of the trusted gateways so that no caller can change them afterwards.
func (a *admission) reconfigure(cfg admissionConfig) {
	cfg.trustedGateways = append([]netip.Prefix(nil), cfg.trustedGateways...)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cfg = cfg
}

// state returns admission's current connection counts.
func (a *admission) state() admissionState {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.pruneUntrustedLocked(a.now())
	st := admissionState{
		connections:     len(a.open),
		unauthenticated: len(a.slots),
		evictions:       a.evictions,
	}
	for _, minute := range a.untrustedMinutes {
		st.untrustedForwarding += minute.count
	}
	if a.lastUntrustedPeer.IsValid() {
		st.lastUntrustedPeer = a.lastUntrustedPeer
	}
	return st
}

// summaries returns the closed-connection counts per source and resets them.
func (a *admission) summaries() []sourceSummary {
	a.mu.Lock()
	defer a.mu.Unlock()

	var rows []sourceSummary
	for source, sc := range a.sources {
		if sc.count == 0 && sc.untrustedForwarding == 0 {
			continue
		}
		rows = append(rows, sourceSummary{
			source:              source,
			sources:             sc.sources,
			count:               sc.count,
			reasons:             sc.reasons,
			untrustedForwarding: sc.untrustedForwarding,
		})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].count != rows[j].count {
			return rows[i].count > rows[j].count
		}
		return rows[i].source < rows[j].source
	})

	single := len(rows)
	if single > maxSummarySources {
		single = maxSummarySources
	}
	out := rows[:single]
	other := sourceSummary{
		source:              sourceOther,
		sources:             a.otherCount.sources,
		count:               a.otherCount.count,
		reasons:             a.otherCount.reasons,
		untrustedForwarding: a.otherCount.untrustedForwarding,
	}
	for _, row := range rows[single:] {
		other.sources += row.sources
		other.count += row.count
		other.untrustedForwarding += row.untrustedForwarding
		for i := range other.reasons {
			other.reasons[i] += row.reasons[i]
		}
	}
	if other.sources > 0 || other.count > 0 || other.untrustedForwarding > 0 {
		out = append(out, other)
	}
	a.sources = make(map[string]*sourceCount)
	a.otherCount = sourceCount{}
	return out
}

// addOpenLocked records t among the open connections.
func (a *admission) addOpenLocked(t *tracked) {
	a.open[t] = struct{}{}
	if t.relayFull {
		a.fullOpen++
	}
}

// removeOpenLocked drops t from the open connections.
func (a *admission) removeOpenLocked(t *tracked) {
	if _, ok := a.open[t]; !ok {
		return
	}
	delete(a.open, t)
	if t.relayFull {
		a.fullOpen--
	}
}

// addSlotLocked holds t in a slot under source.
func (a *admission) addSlotLocked(t *tracked, source string) {
	a.slots[t] = struct{}{}
	a.perSource[source]++
	t.source = source
	t.inSlot = true
	t.levelIndex = -1
	a.appendLevelLocked(t)
}

// removeSlotsLocked drops t from its slot, its per-source count and its level
// list.
func (a *admission) removeSlotsLocked(t *tracked) {
	if !t.inSlot {
		return
	}
	a.removeLevelLocked(t)
	delete(a.slots, t)
	a.decrementSourceLocked(t.source)
	t.inSlot = false
}

// decrementSourceLocked removes one slot count from source.
func (a *admission) decrementSourceLocked(source string) {
	n := a.perSource[source]
	if n <= 1 {
		delete(a.perSource, source)
		return
	}
	a.perSource[source] = n - 1
}

// moveSourceLocked moves t's slot count to source.
func (a *admission) moveSourceLocked(t *tracked, source string) {
	if !t.inSlot || t.source == source {
		return
	}
	a.decrementSourceLocked(t.source)
	a.perSource[source]++
	t.source = source
}

// enterLevelLocked moves t forward to level l and records when it entered.
func (a *admission) enterLevelLocked(t *tracked, l level, now time.Time) {
	if l <= t.level || l < levelAccepted || l > levelHeaders {
		return
	}
	if t.inSlot {
		a.removeLevelLocked(t)
	}
	t.level = l
	t.levelSince = now
	if t.inSlot {
		a.appendLevelLocked(t)
	}
}

// appendLevelLocked adds t to the list of its level.
func (a *admission) appendLevelLocked(t *tracked) {
	a.levels[t.level] = append(a.levels[t.level], t)
	t.levelIndex = len(a.levels[t.level]) - 1
}

// removeLevelLocked removes t from the list of its level in constant time.
func (a *admission) removeLevelLocked(t *tracked) {
	if t.level < levelAccepted || t.level > levelHeaders {
		return
	}
	list := a.levels[t.level]
	i := t.levelIndex
	if i < 0 || i >= len(list) || list[i] != t {
		return
	}
	last := len(list) - 1
	list[i] = list[last]
	list[last] = nil
	a.levels[t.level] = list[:last]
	if i != last {
		list[i].levelIndex = i
	}
	t.levelIndex = -1
}

// recordClosedLocked records t's first close reason and counts it.
func (a *admission) recordClosedLocked(t *tracked, r closeReason) {
	if t.recorded {
		return
	}
	t.recorded = true
	a.removeSlotsLocked(t)
	a.removeOpenLocked(t)
	if t.auth {
		return
	}
	if t.relayFull {
		r = reasonRelayFull
	}
	sc := a.sourceCountLocked(t.source)
	sc.count++
	if r > reasonNone && r < numCloseReasons {
		sc.reasons[r]++
	}
}

// evictableLocked returns the connection eviction chooses at now: the earliest
// entry in the lowest level that holds a connection past its first second.
func (a *admission) evictableLocked(now time.Time) *tracked {
	for l := levelAccepted; l <= levelHeaders; l++ {
		var chosen *tracked
		for _, t := range a.levels[l] {
			if !t.inSlot || t.recorded || t.auth || t.relayFull || t.level != l {
				continue
			}
			if now.Sub(t.accepted) < evictionProtected {
				continue
			}
			if chosen == nil || t.levelSince.Before(chosen.levelSince) {
				chosen = t
			}
		}
		if chosen != nil {
			return chosen
		}
	}
	return nil
}

// effectiveDeadlineLocked returns the deadline of a connection with base at the
// given slot occupancy.
func (a *admission) effectiveDeadlineLocked(base time.Duration, occupied int) time.Duration {
	maxSlots := a.cfg.maxUnauthenticated
	if float64(2*occupied) <= float64(maxSlots) {
		return base
	}
	half := float64(maxSlots) / 2
	factor := deadlineFullFraction
	if half > 0 {
		factor = 1 - (1-deadlineFullFraction)*(float64(occupied)-half)/half
	}
	if factor < deadlineFullFraction {
		factor = deadlineFullFraction
	}
	deadline := time.Duration(float64(base) * factor)
	floor := base
	if deadlineFloor < floor {
		floor = deadlineFloor
	}
	if deadline < floor {
		deadline = floor
	}
	return deadline
}

// remoteAddr returns the IP address of an address, or the zero address when it
// carries none.
func remoteAddr(addr net.Addr) netip.Addr {
	if addr == nil {
		return netip.Addr{}
	}
	if tcp, ok := addr.(*net.TCPAddr); ok {
		if ip, ok := netip.AddrFromSlice(tcp.IP); ok {
			return normalizeAddr(ip)
		}
		return netip.Addr{}
	}
	host, _, err := net.SplitHostPort(addr.String())
	if err != nil {
		host = addr.String()
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}
	}
	return normalizeAddr(ip)
}
