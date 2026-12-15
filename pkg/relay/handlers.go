package relay

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

const (
	// requestBodyLimit bounds a declared request body.
	requestBodyLimit = 4 << 10
	// nonceLifetime is how long an issued nonce stays valid.
	nonceLifetime = 30 * time.Second
	// refusalsPerMinute is the most RequestRefused events one relay user gets
	// before the rest are suppressed.
	refusalsPerMinute = 10
)

// endpoint identifies a routed control-plane endpoint.
type endpoint int

const (
	epUnknown endpoint = iota
	epInfo
	epMe
	epNonces
	epRegistrations
	epKeepalive
	epDials
	epAccept
	epDecline
	epConnect
)

// routeInfo is a matched path.
type routeInfo struct {
	ep endpoint
	id string
}

// matchPath matches a request path against the version 2 endpoints.
func matchPath(path string) (routeInfo, bool) {
	switch path {
	case relayproto.PathInfo:
		return routeInfo{ep: epInfo}, true
	case relayproto.PathMe:
		return routeInfo{ep: epMe}, true
	case relayproto.PathNonces:
		return routeInfo{ep: epNonces}, true
	case relayproto.PathRegistrations:
		return routeInfo{ep: epRegistrations}, true
	case relayproto.PathDials:
		return routeInfo{ep: epDials}, true
	case relayproto.PathConnect:
		return routeInfo{ep: epConnect}, true
	}
	if rest, ok := strings.CutPrefix(path, relayproto.PathRegistrations+"/"); ok {
		if id, ok := strings.CutSuffix(rest, "/keepalive"); ok && id != "" && !strings.Contains(id, "/") {
			return routeInfo{ep: epKeepalive, id: id}, true
		}
	}
	if rest, ok := strings.CutPrefix(path, relayproto.PathDials+"/"); ok {
		if id, ok := strings.CutSuffix(rest, "/accept"); ok && id != "" && !strings.Contains(id, "/") {
			return routeInfo{ep: epAccept, id: id}, true
		}
		if id, ok := strings.CutSuffix(rest, "/decline"); ok && id != "" && !strings.Contains(id, "/") {
			return routeInfo{ep: epDecline, id: id}, true
		}
	}
	return routeInfo{}, false
}

// String returns the endpoint's name as the request-refused log records it.
func (e endpoint) String() string {
	switch e {
	case epInfo:
		return "info"
	case epMe:
		return "me"
	case epNonces:
		return "nonces"
	case epRegistrations:
		return "registrations"
	case epKeepalive:
		return "keepalive"
	case epDials:
		return "dials"
	case epAccept:
		return "accept"
	case epDecline:
		return "decline"
	case epConnect:
		return "connect"
	}
	return ""
}

// methodOf returns the method an endpoint takes.
func (e endpoint) methodOf() string {
	switch e {
	case epInfo, epMe, epConnect:
		return http.MethodGet
	}
	return http.MethodPost
}

// looksLikeVersioned reports whether path names another protocol version.
func looksLikeVersioned(path string) bool {
	if strings.HasPrefix(path, relayproto.PathPrefix) {
		return false
	}
	if !strings.HasPrefix(path, "/v") {
		return false
	}
	rest := path[2:]
	i := 0
	for i < len(rest) && rest[i] >= '0' && rest[i] <= '9' {
		i++
	}
	return i > 0 && i < len(rest) && rest[i] == '/'
}

// reqContext carries one request through the pipeline.
type reqContext struct {
	s    *Server
	w    http.ResponseWriter
	r    *http.Request
	peer netip.Addr
	cl   netip.Addr

	tracked *tracked

	user          string
	keyID         string
	keyHash       [32]byte
	endpoint      string
	authenticated bool
	gatewayCharge bool
	reason        closeReason
	finished      bool
}

// serveHTTP is the engine's request entry point.
func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	c := &reqContext{s: s, w: w, r: r}
	c.peer = peerOf(r)
	if t := trackedFromContext(r.Context()); t != nil {
		c.tracked = t
		defer func() {
			if c.gatewayCharge {
				s.ledger.mu.Lock()
				s.ledger.charge(t.id, c.user, true, false)
				s.ledger.mu.Unlock()
			}
			// A connection that never authenticated closes after its answer, so
			// its reason is recorded here; an authenticated connection reports
			// its reason when its TCP connection closes.
			if !c.authenticated {
				s.admission.closed(t, c.reason)
			}
		}()
		if c.tracked.full() {
			c.reason = reasonRelayFull
			c.refuse(relayproto.CodeRelayFull, relayproto.ErrorObject{
				Message: "the relay is at its connection limit",
				Limit:   relayproto.LimitMaxConnections,
			})
			return
		}
	}
	c.cl, _ = c.s.admission.clientAddress(c.peer, r.Header)
	if c.tracked != nil {
		if !s.admission.headers(c.tracked, c.cl) {
			c.finished = true
			return
		}
	}
	c.serve()
}

// serve runs one request through the checks in order.
func (c *reqContext) serve() {
	if c.r.ProtoMajor != 1 || c.r.ProtoMinor != 1 {
		c.refuse(relayproto.CodeBadRequest, relayproto.ErrorObject{Message: "request must be HTTP/1.1"})
		return
	}
	if c.r.Header.Get("Origin") != "" {
		c.reason = reasonBadRequest
		c.refuse(relayproto.CodeBadRequest, relayproto.ErrorObject{Message: "the Origin header is not accepted"})
		return
	}
	routed, ok := matchPath(c.r.URL.Path)
	if !ok {
		if looksLikeVersioned(c.r.URL.Path) {
			c.refuse(relayproto.CodeUnsupportedVersion, relayproto.ErrorObject{
				Message:   "this relay serves protocol version 2",
				Supported: []int{relayproto.Version},
			})
			return
		}
		c.refuse(relayproto.CodeNotFound, relayproto.ErrorObject{Message: "no such endpoint"})
		return
	}
	c.endpoint = routed.ep.String()
	if c.r.Method != routed.ep.methodOf() {
		c.refuse(relayproto.CodeMethodNotAllowed, relayproto.ErrorObject{Message: "the endpoint does not take this method"})
		return
	}
	if c.r.ContentLength > requestBodyLimit {
		c.refuse(relayproto.CodeRequestTooLarge, relayproto.ErrorObject{Message: "the request body is over 4 KiB"})
		return
	}
	switch routed.ep {
	case epInfo:
		c.handleInfo()
		return
	case epConnect:
		c.handleConnect()
		return
	}
	if !c.authenticate() {
		return
	}
	if !c.chargeControlConnection() {
		return
	}
	if routed.ep == epMe || routed.ep == epNonces {
		kind := perKeyMe
		if routed.ep == epNonces {
			kind = perKeyNonce
		}
		if !c.chargePerKey(kind) {
			return
		}
	}
	switch routed.ep {
	case epMe:
		c.handleMe()
	case epNonces:
		c.handleNonce()
	case epRegistrations:
		c.handleRegistrations()
	case epKeepalive:
		c.handleKeepalive(routed.id)
	case epDials:
		c.handleDials()
	case epAccept:
		c.handleAccept(routed.id)
	case epDecline:
		c.handleDecline(routed.id)
	}
}

// authenticate checks the presented relay API key.
func (c *reqContext) authenticate() bool {
	key, ok := bearerKey(c.r.Header)
	if !ok {
		c.reason = reasonKeyMissing
		c.refuse(relayproto.CodeKeyMissing, relayproto.ErrorObject{Message: "no relay API key was presented"})
		return false
	}
	hash := sha256.Sum256([]byte(key))
	info, found := c.s.userSource().Lookup(hash)
	if !found {
		c.reason = reasonKeyUnknown
		c.refuse(relayproto.CodeKeyUnknown, relayproto.ErrorObject{Message: "the relay does not hold the key"})
		return false
	}
	// The key's hash names the relay user even when the key is not usable, so a
	// revoked or disabled key is a refusal of a known user.
	c.user, c.keyID = info.User, info.KeyID
	switch info.State {
	case KeyValid:
	case KeyRevoked:
		c.noteRefusal(relayproto.CodeKeyRevoked, "", "", "")
		c.refuse(relayproto.CodeKeyRevoked, relayproto.ErrorObject{Message: "the key is revoked"})
		return false
	case UserDisabled:
		c.noteRefusal(relayproto.CodeUserDisabled, "", "", "")
		c.refuse(relayproto.CodeUserDisabled, relayproto.ErrorObject{Message: "the relay user is disabled"})
		return false
	default:
		c.reason = reasonKeyUnknown
		c.refuse(relayproto.CodeKeyUnknown, relayproto.ErrorObject{Message: "the key is not usable"})
		return false
	}
	c.keyHash = hash
	c.authenticated = true
	if c.tracked != nil {
		c.s.admission.authenticated(c.tracked)
	}
	return true
}

// chargeControlConnection applies the user's control-connection limit to this
// request's connection. A direct connection is charged until it closes; a
// request through a trusted gateway is charged until the request ends.
func (c *reqContext) chargeControlConnection() bool {
	if c.tracked == nil {
		return true
	}
	viaGateway := c.s.admission.trusted(c.peer)
	c.s.ledger.mu.Lock()
	ref := c.s.ledger.charge(c.tracked.id, c.user, viaGateway, true)
	c.s.ledger.mu.Unlock()
	if !ref.ok() {
		c.refuseLedger(ref, "")
		return false
	}
	c.gatewayCharge = viaGateway
	return true
}

// chargePerKey applies the per-key rate of one endpoint kind.
func (c *reqContext) chargePerKey(kind perKeyKind) bool {
	c.s.ledger.mu.Lock()
	ref := c.s.ledger.perKey(c.user, c.keyID, kind)
	c.s.ledger.mu.Unlock()
	if ref.ok() {
		return true
	}
	ms := ref.retryAfter.Milliseconds()
	c.noteRefusal(relayproto.CodeRateLimited, "", "", "")
	c.refuse(relayproto.CodeRateLimited, relayproto.ErrorObject{
		Message:      "too many requests for this key",
		RetryAfterMS: &ms,
	})
	return false
}

// refuseLedger answers a refused ledger check.
func (c *reqContext) refuseLedger(ref refusal, rendezvousID string) {
	if ref.ok() {
		return
	}
	retry := func() *int64 {
		if ref.retryAfter <= 0 {
			return nil
		}
		ms := ref.retryAfter.Milliseconds()
		return &ms
	}
	switch ref.limit {
	case limitAttempts:
		c.noteRefusal(relayproto.CodeUserLimit, relayproto.LimitAttemptsPerMinute, "", rendezvousID)
		c.refuse(relayproto.CodeUserLimit, relayproto.ErrorObject{
			Message:      "too many attempts in the last minute",
			Limit:        relayproto.LimitAttemptsPerMinute,
			RetryAfterMS: retry(),
		})
	case limitRegistrations:
		c.noteRefusal(relayproto.CodeUserLimit, relayproto.LimitRegistrations, "", rendezvousID)
		c.refuse(relayproto.CodeUserLimit, relayproto.ErrorObject{
			Message: "the relay user holds the most registrations it may",
			Limit:   relayproto.LimitRegistrations,
		})
	case limitRelayedConnections:
		if ref.target {
			c.noteRefusal(relayproto.CodeTargetUnavailable, relayproto.LimitRelayedConnections, relayproto.CauseTargetBusy, rendezvousID)
			c.refuse(relayproto.CodeTargetUnavailable, relayproto.ErrorObject{
				Message: "the target relay user holds the most relayed connections it may",
				Cause:   relayproto.CauseTargetBusy,
			})
			return
		}
		c.noteRefusal(relayproto.CodeUserLimit, relayproto.LimitRelayedConnections, "", rendezvousID)
		c.refuse(relayproto.CodeUserLimit, relayproto.ErrorObject{
			Message: "the relay user holds the most relayed connections it may",
			Limit:   relayproto.LimitRelayedConnections,
		})
	case limitQuota:
		if ref.target {
			c.noteRefusal(relayproto.CodeTargetUnavailable, relayproto.LimitQuota, relayproto.CauseTargetBusy, rendezvousID)
			c.refuse(relayproto.CodeTargetUnavailable, relayproto.ErrorObject{
				Message: "the target relay user's traffic quota is used up",
				Cause:   relayproto.CauseTargetBusy,
			})
			return
		}
		resets := ref.quotaResetsAt.UTC()
		c.noteRefusal(relayproto.CodeQuotaExhausted, relayproto.LimitQuota, "", rendezvousID)
		c.refuse(relayproto.CodeQuotaExhausted, relayproto.ErrorObject{
			Message:  "this relay user's traffic quota is used up",
			Limit:    relayproto.LimitQuota,
			ResetsAt: &resets,
		})
	case limitPendingDials:
		c.noteRefusal(relayproto.CodeUserLimit, relayproto.LimitPendingDials, "", rendezvousID)
		c.refuse(relayproto.CodeUserLimit, relayproto.ErrorObject{
			Message: "the relay user holds the most pending dials towards the target it may",
			Limit:   relayproto.LimitPendingDials,
		})
	case limitTargetShare:
		c.noteRefusal(relayproto.CodeUserLimit, relayproto.LimitTargetShare, "", rendezvousID)
		c.refuse(relayproto.CodeUserLimit, relayproto.ErrorObject{
			Message: "the relay user holds the most of the target's relayed connections it may",
			Limit:   relayproto.LimitTargetShare,
		})
	case limitControlConnections:
		c.noteRefusal(relayproto.CodeUserLimit, relayproto.LimitControlConnections, "", rendezvousID)
		c.refuse(relayproto.CodeUserLimit, relayproto.ErrorObject{
			Message: "the relay user holds the most control-plane connections it may",
			Limit:   relayproto.LimitControlConnections,
		})
	case limitMaxRelayedConnections:
		c.noteRefusal(relayproto.CodeRelayFull, relayproto.LimitMaxRelayedConnections, "", rendezvousID)
		c.refuse(relayproto.CodeRelayFull, relayproto.ErrorObject{
			Message: "the relay holds the most relayed connections it may",
			Limit:   relayproto.LimitMaxRelayedConnections,
		})
	case limitDialsPerTarget:
		c.noteRefusal(relayproto.CodeDialRateLimited, "", "", rendezvousID)
		c.refuse(relayproto.CodeDialRateLimited, relayproto.ErrorObject{
			Message:      "too many dials to this rendezvous id in the last minute",
			RetryAfterMS: retry(),
		})
	case limitPerKey:
		c.noteRefusal(relayproto.CodeRateLimited, "", "", rendezvousID)
		c.refuse(relayproto.CodeRateLimited, relayproto.ErrorObject{
			Message:      "too many requests for this key",
			RetryAfterMS: retry(),
		})
	case limitTargetNotRegistered:
		c.noteRefusal(relayproto.CodeTargetNotRegistered, "", "", rendezvousID)
		c.refuse(relayproto.CodeTargetNotRegistered, relayproto.ErrorObject{
			Message: "no registration holds this rendezvous id",
		})
	}
}

// handleInfo answers GET /v2/info.
func (c *reqContext) handleInfo() {
	c.w.Header().Set("Connection", "close")
	c.writeJSON(http.StatusOK, relayproto.InfoResponse{Versions: []int{relayproto.Version}})
}

// handleMe answers GET /v2/me.
func (c *reqContext) handleMe() {
	cfg := c.s.config()
	c.s.ledger.mu.Lock()
	limits := c.s.ledger.limitsFor(c.user)
	held := c.s.ledger.held(c.user)
	c.s.ledger.mu.Unlock()
	usage := c.s.meter.usage()
	userUsage := usage.Users[c.user]
	resp := relayproto.MeResponse{
		Address: cfg.Address,
		User:    c.user,
		KeyID:   c.keyID,
		Limits: relayproto.MeLimits{
			Registrations:           int64(limits.Registrations),
			RelayedConnections:      int64(limits.RelayedConnections),
			ControlConnections:      int64(limits.ControlConnections),
			AttemptsPerMinute:       int64(limits.AttemptsPerMinute),
			DialsPerTargetPerMinute: int64(limits.DialsPerTargetPerMinute),
			Bandwidth:               limits.Bandwidth,
			Quota:                   limits.Quota,
			QuotaPeriod:             string(limits.QuotaPeriod),
		},
		Usage: relayproto.MeUsage{
			Registrations:      int64(held.registrations),
			RelayedConnections: int64(held.relayedConnections),
			ControlConnections: int64(held.controlConnections),
			BytesSent:          userUsage.BytesSent,
		},
	}
	if limits.Quota > 0 {
		used := userUsage.QuotaUsed
		_, resets := periodBounds(limits.QuotaPeriod, c.s.clock.Now())
		resp.Usage.QuotaUsed = &used
		resp.Usage.QuotaResetsAt = &resets
	}
	c.writeJSON(http.StatusOK, resp)
}

// readRequestBody reads the request body up to the 4 KiB bound, refusing an
// oversized one with request_too_large. It reports whether the caller may go on.
func (c *reqContext) readRequestBody() ([]byte, bool) {
	body, tooLarge, err := readLimitedBody(c.r, requestBodyLimit)
	if tooLarge {
		c.refuse(relayproto.CodeRequestTooLarge, relayproto.ErrorObject{Message: "the request body is over 4 KiB"})
		return nil, false
	}
	if err != nil {
		c.refuse(relayproto.CodeBadRequest, relayproto.ErrorObject{Message: "the body could not be read"})
		return nil, false
	}
	return body, true
}

// handleNonce answers POST /v2/nonces.
func (c *reqContext) handleNonce() {
	if _, ok := c.readRequestBody(); !ok {
		return
	}
	raw := make([]byte, 32)
	if _, err := io.ReadFull(c.s.rand, raw); err != nil {
		c.refuse(relayproto.CodeBadRequest, relayproto.ErrorObject{Message: "the nonce could not be generated"})
		return
	}
	token := base64RawURL(raw)
	now := c.s.clock.Now()
	c.s.ledger.mu.Lock()
	c.s.pruneNoncesLocked(now)
	c.s.nonces[token] = &nonceEntry{user: c.user, expires: now.Add(nonceLifetime)}
	c.s.ledger.mu.Unlock()
	c.writeJSON(http.StatusCreated, relayproto.NonceResponse{
		Nonce:       token,
		ExpiresInMS: nonceLifetime.Milliseconds(),
	})
}

// pruneNoncesLocked drops expired nonces. The caller holds ledger.mu.
func (s *Server) pruneNoncesLocked(now time.Time) {
	for token, entry := range s.nonces {
		if !now.Before(entry.expires) {
			delete(s.nonces, token)
		}
	}
}

// refuse writes a refusal answer.
func (c *reqContext) refuse(code relayproto.Code, obj relayproto.ErrorObject) {
	obj.Code = code
	status := code.Status()
	if status == 0 {
		status = http.StatusInternalServerError
	}
	header := c.w.Header()
	header.Set("Cache-Control", "no-store")
	header.Set("Content-Type", "application/json")
	if status == http.StatusUnauthorized {
		header.Set("WWW-Authenticate", `Bearer error="invalid_token"`)
	}
	if obj.RetryAfterMS != nil {
		seconds := (*obj.RetryAfterMS + 999) / 1000
		header.Set("Retry-After", itoa(seconds))
	}
	if c.closesAfter(status) {
		header.Set("Connection", "close")
		if c.reason == reasonNone {
			c.reason = reasonForCode(code)
		}
	}
	c.w.WriteHeader(status)
	_ = json.NewEncoder(c.w).Encode(relayproto.ErrorBody{Error: obj})
}

// closesAfter reports whether an error answer of the given status closes its
// connection.
func (c *reqContext) closesAfter(status int) bool {
	if !c.authenticated {
		return true
	}
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusTooManyRequests:
		return true
	}
	return false
}

// writeJSON writes a successful answer.
func (c *reqContext) writeJSON(status int, body any) {
	header := c.w.Header()
	header.Set("Cache-Control", "no-store")
	header.Set("Content-Type", "application/json")
	c.w.WriteHeader(status)
	_ = json.NewEncoder(c.w).Encode(body)
}

// noteRefusal reports a refusal of the authenticated user, bounded per minute.
func (c *reqContext) noteRefusal(code relayproto.Code, limit relayproto.Limit, cause, rendezvousID string) {
	c.s.noteRefusal(c.user, RequestRefused{
		User:         c.user,
		KeyID:        c.keyID,
		Endpoint:     c.endpoint,
		Code:         string(code),
		Limit:        string(limit),
		Cause:        cause,
		RendezvousID: rendezvousID,
		Client:       c.cl,
	})
}

// noteRefusal emits a RequestRefused event within the per-user bound and
// suppresses the rest until the next minute.
func (s *Server) noteRefusal(user string, event RequestRefused) {
	if user == "" || s.deps.Events == nil {
		return
	}
	s.ledger.mu.Lock()
	now := s.clock.Now()
	minute := now.Truncate(time.Minute)
	window := s.refusalWindows[user]
	if window == nil {
		window = &refusalWindow{minute: minute}
		s.refusalWindows[user] = window
	}
	var suppressed *RequestRefusalsSuppressed
	if !window.minute.Equal(minute) {
		if window.suppressed > 0 {
			suppressed = &RequestRefusalsSuppressed{User: user, Count: window.suppressed}
		}
		window.minute = minute
		window.emitted = 0
		window.suppressed = 0
	}
	emit := false
	if window.emitted < refusalsPerMinute {
		window.emitted++
		emit = true
	} else {
		window.suppressed++
	}
	s.ledger.mu.Unlock()
	if suppressed != nil {
		s.emit(*suppressed)
	}
	if emit {
		s.emit(event)
	}
}

// emit reports one event.
func (s *Server) emit(event Event) {
	if s.deps.Events != nil {
		s.deps.Events.Event(event)
	}
}

// flushRefusalWindows emits the pending suppressions of every user whose minute
// has ended.
func (s *Server) flushRefusalWindows() {
	now := s.clock.Now()
	minute := now.Truncate(time.Minute)
	var pending []RequestRefusalsSuppressed
	s.ledger.mu.Lock()
	for user, window := range s.refusalWindows {
		if window.minute.Equal(minute) {
			continue
		}
		if window.suppressed > 0 {
			pending = append(pending, RequestRefusalsSuppressed{User: user, Count: window.suppressed})
		}
		window.suppressed = 0
		window.emitted = 0
		window.minute = minute
	}
	s.ledger.mu.Unlock()
	for _, event := range pending {
		s.emit(event)
	}
}

// refusalWindow counts one user's refusals in one minute.
type refusalWindow struct {
	minute     time.Time
	emitted    int
	suppressed int
}

// bearerKey returns the API key of an Authorization header.
func bearerKey(h http.Header) (string, bool) {
	value := strings.TrimSpace(h.Get("Authorization"))
	scheme, rest, ok := strings.Cut(value, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	key := strings.TrimSpace(rest)
	if !relayproto.ValidAPIKey(key) {
		return "", false
	}
	return key, true
}

// peerOf returns the request's TCP peer address.
func peerOf(r *http.Request) netip.Addr {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}
	}
	return normalizeAddr(addr)
}

// reasonForCode maps a refusal code to the admission close reason it counts.
func reasonForCode(code relayproto.Code) closeReason {
	switch code {
	case relayproto.CodeKeyMissing:
		return reasonKeyMissing
	case relayproto.CodeKeyUnknown:
		return reasonKeyUnknown
	case relayproto.CodeTokenInvalid:
		return reasonTokenInvalid
	case relayproto.CodeBadRequest, relayproto.CodeRequestTooLarge, relayproto.CodeMethodNotAllowed,
		relayproto.CodeNotFound, relayproto.CodeUnsupportedVersion:
		return reasonBadRequest
	}
	return reasonNone
}

// base64RawURL encodes bytes as unpadded base64url.
func base64RawURL(b []byte) string {
	return base64.RawURLEncoding.EncodeToString(b)
}

// itoa returns the decimal text of a non-negative integer.
func itoa(v int64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

// trackedKey is the request-context key of a tracked connection.
type trackedKey struct{}

// trackedFromContext returns the tracked connection of a served request.
func trackedFromContext(ctx context.Context) *tracked {
	t, _ := ctx.Value(trackedKey{}).(*tracked)
	return t
}
