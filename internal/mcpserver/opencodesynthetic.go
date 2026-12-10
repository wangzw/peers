package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/wangzw/peers/internal/adapter"
	"github.com/wangzw/peers/internal/netdial"
	"github.com/wangzw/peers/pkg/peers/envelope"
)

const (
	// opencodeAttemptTimeout bounds one request to the background service.
	opencodeAttemptTimeout = 2 * time.Second
	// opencodeRetryBackoff is the wait after an uncertain attempt; it doubles
	// to opencodeMaxBackoff.
	opencodeRetryBackoff = 100 * time.Millisecond
	opencodeMaxBackoff   = time.Second
	// opencodeMinAttempt is the least time limit left that earns another
	// attempt.
	opencodeMinAttempt = 100 * time.Millisecond
	// opencodeBasicUser is the user name of the service record's password.
	opencodeBasicUser = "opencode"
	// opencodeDeliverySteer asks the service to show the message before the
	// session's next model call.
	opencodeDeliverySteer = "steer"
	// opencodeReplyMargin is the room above the frame cap for the JSON keys and
	// ids around the echoed text in a 200 answer.
	opencodeReplyMargin = 64 << 10
	// opencodeReplyMaxBytes bounds the reply body read. A 200 answer echoes the
	// whole text (a probe finding, #514 item 8), so the body reaches the system's
	// frame cap plus the JSON around it; a smaller limit would reject a message
	// the service accepted.
	opencodeReplyMaxBytes = envelope.MaxFrameBytes + opencodeReplyMargin
)

// errOpencodeNotLoopback marks a dial the client refused because the service's
// address is not a loopback IP literal. The connection was never made, so a
// delivery that fails this way sent nothing and is not accepted.
var errOpencodeNotLoopback = errors.New("the opencode service must be a loopback address")

// dialAttempt records whether the client opened a connection for one attempt.
// It travels in the request's context, so an error before any connection is
// told apart from one after the request was sent.
type dialAttempt struct {
	opened atomic.Bool
}

// dialAttemptKey is the context key under which an attempt holds its
// dialAttempt.
type dialAttemptKey struct{}

// newOpencodeHTTPClient returns the client that carries a delivery to the
// background service. Each attempt opens its own connection, no proxy is used,
// no redirect is followed, and a dial refuses any host that is not a loopback
// address, so the service record's password cannot reach another host.
func newOpencodeHTTPClient() *http.Client {
	transport := &http.Transport{
		// A nil Proxy ignores HTTP_PROXY, HTTPS_PROXY and NO_PROXY.
		Proxy: nil,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			if !isLoopbackHost(host) {
				return nil, fmt.Errorf("refusing to dial %q: %w", host, errOpencodeNotLoopback)
			}
			conn, err := netdial.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			if attempt, ok := ctx.Value(dialAttemptKey{}).(*dialAttempt); ok {
				attempt.opened.Store(true)
			}
			return conn, nil
		},
		DisableKeepAlives: true,
	}
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// isLoopbackHost reports whether host is a loopback IP literal. A name such as
// localhost is refused even though it usually resolves to a loopback address,
// because a name may resolve elsewhere; only the literal form is trusted.
func isLoopbackHost(host string) bool {
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// opencodeSyntheticDelivery is the request body the route takes: exactly the
// five fields the probe exercised, with no metadata.
type opencodeSyntheticDelivery struct {
	ID          string `json:"id"`
	Text        string `json:"text"`
	Description string `json:"description"`
	Delivery    string `json:"delivery"`
	Resume      bool   `json:"resume"`
}

// opencodeSyntheticReply is the part of the route's answer that tells whether
// the message was added.
type opencodeSyntheticReply struct {
	Data struct {
		ID        string `json:"id"`
		SessionID string `json:"sessionID"`
	} `json:"data"`
}

// syntheticWriter delivers messages into one opencode session through the
// background service's synthetic route.
type syntheticWriter struct {
	src       serviceRecordSource
	sessionID string
	client    *http.Client
	log       *slog.Logger
	// notice is I18: a refusal's remedy, shown once in the session's next tool
	// result. The registration that owns the writer sets it.
	notice func(string)
	// sem hands deliveries to the service one at a time in arrival order.
	sem chan struct{}
	// waitBackoff waits a retry backoff and reports whether the time limit is
	// still live. Tests replace it to observe the retry schedule without real
	// time.
	waitBackoff func(ctx context.Context, d time.Duration) bool
	// attemptTimeout bounds one attempt; zero means opencodeAttemptTimeout and a
	// negative value leaves the attempt to the delivery's time limit.
	attemptTimeout time.Duration
}

// newSyntheticWriter builds the writer of one registered opencode session.
func newSyntheticWriter(src serviceRecordSource, sessionID string, client *http.Client, log *slog.Logger) deliveryWriter {
	if client == nil {
		client = newOpencodeHTTPClient()
	}
	if log == nil {
		log = slog.Default()
	}
	return &syntheticWriter{
		src:         src,
		sessionID:   sessionID,
		client:      client,
		log:         log,
		sem:         make(chan struct{}, 1),
		waitBackoff: waitContext,
	}
}

// setNotice installs I18's notice. The registration that owns this writer
// calls it before its first delivery.
func (w *syntheticWriter) setNotice(fn func(string)) {
	w.notice = fn
}

// Write answers one delivery; it satisfies deliveryWriter.
func (w *syntheticWriter) Write(ctx context.Context, d adapter.Delivery) adapter.Outcome {
	if ctx.Err() != nil {
		return adapter.NotAccepted
	}
	if !envelope.SignatureIntact(d.Sender) {
		w.log.Error("a delivery signature would be altered by the receiver", "delivery_id", d.ID, "message_id", d.MessageID)
		return adapter.NotAccepted
	}
	request := opencodeSyntheticDelivery{
		ID:          syntheticID(d.MessageID),
		Text:        envelope.Wrap(d.Sender, d.Text),
		Description: syntheticLabel(d.Sender),
		Delivery:    opencodeDeliverySteer,
		Resume:      true,
	}

	// A channel send queues waiters in arrival order, so messages reach the
	// session in the order the Broker handed them. A delivery whose time limit
	// passes while it waits is not accepted.
	select {
	case w.sem <- struct{}{}:
		defer func() { <-w.sem }()
	case <-ctx.Done():
		return adapter.NotAccepted
	}
	if ctx.Err() != nil {
		return adapter.NotAccepted
	}
	return w.deliverWithRetries(ctx, d, request)
}

// deliverWithRetries repeats an uncertain attempt with the same body while the
// delivery's time limit allows. A refusal after an uncertain attempt leaves
// the delivery uncertain, because the earlier attempt may have added it.
func (w *syntheticWriter) deliverWithRetries(ctx context.Context, d adapter.Delivery, request opencodeSyntheticDelivery) adapter.Outcome {
	uncertain := false
	backoff := opencodeRetryBackoff
	for {
		switch outcome := w.attempt(ctx, d, request); outcome {
		case adapter.Accepted:
			return adapter.Accepted
		case adapter.NotAccepted:
			if uncertain {
				return adapter.Uncertain
			}
			return adapter.NotAccepted
		}
		uncertain = true
		if !w.waitBeforeRetry(ctx, backoff) {
			return adapter.Uncertain
		}
		backoff = min(2*backoff, opencodeMaxBackoff)
	}
}

// waitBeforeRetry waits backoff, or less so that opencodeMinAttempt stays
// within the time limit, and reports whether another attempt may run.
func (w *syntheticWriter) waitBeforeRetry(ctx context.Context, backoff time.Duration) bool {
	deadline, ok := ctx.Deadline()
	if !ok {
		return false
	}
	remaining := time.Until(deadline)
	if remaining < opencodeMinAttempt {
		return false
	}
	wait := min(backoff, remaining-opencodeMinAttempt)
	if wait <= 0 {
		return true
	}
	return w.waitBackoff(ctx, wait)
}

// waitContext is the default waitBackoff: it waits d, or reports false if ctx
// ends first.
func waitContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// attempt loads the record and sends one request. The record is read at every
// attempt, so a restarted service's new password is picked up.
func (w *syntheticWriter) attempt(ctx context.Context, d adapter.Delivery, request opencodeSyntheticDelivery) adapter.Outcome {
	svc, err := w.src.load()
	if err != nil {
		w.log.Error("opencode_service_record", "delivery_id", d.ID, "path", w.src.path, "reason", err)
		return adapter.NotAccepted
	}
	body, err := json.Marshal(request)
	if err != nil {
		// The body holds only strings and a bool, so json.Marshal cannot fail.
		w.log.Error("opencode service request body", "delivery_id", d.ID, "error", err)
		return adapter.NotAccepted
	}
	endpoint := strings.TrimRight(svc.URL, "/") + "/api/session/" + url.PathEscape(w.sessionID) + "/synthetic"

	timeout := w.attemptTimeout
	if timeout == 0 {
		timeout = opencodeAttemptTimeout
	}
	attemptCtx := ctx
	if timeout > 0 {
		var cancel context.CancelFunc
		attemptCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	dialed := &dialAttempt{}
	attemptCtx = context.WithValue(attemptCtx, dialAttemptKey{}, dialed)
	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		w.log.Error("opencode service request", "delivery_id", d.ID, "error", err)
		return adapter.NotAccepted
	}
	req.SetBasicAuth(opencodeBasicUser, svc.Password)
	req.Header.Set("Content-Type", "application/json")

	resp, err := w.client.Do(req)
	if err != nil {
		return w.classifyClientError(d, err, dialed.opened.Load())
	}
	defer func() { _ = resp.Body.Close() }()
	return w.classifyResponse(d, request, resp)
}

// classifyClientError maps a request that got no answer. opened reports whether
// the client opened a connection: without one nothing was sent, and with one the
// request may have reached the service.
func (w *syntheticWriter) classifyClientError(d adapter.Delivery, err error, opened bool) adapter.Outcome {
	// The client refused the dial itself; log the rule it enforced, though the
	// missing connection already settles the outcome.
	if errors.Is(err, errOpencodeNotLoopback) {
		w.log.Debug("refusing to deliver to a non-loopback opencode service", "delivery_id", d.ID, "error", err)
		return adapter.NotAccepted
	}
	if !opened {
		w.log.Debug("the opencode service could not be reached", "delivery_id", d.ID, "error", err)
		return adapter.NotAccepted
	}
	w.log.Warn("an opencode delivery may not have reached the service", "delivery_id", d.ID, "error", err)
	return adapter.Uncertain
}

// classifyResponse maps the service's answer onto an outcome.
func (w *syntheticWriter) classifyResponse(d adapter.Delivery, request opencodeSyntheticDelivery, resp *http.Response) adapter.Outcome {
	switch resp.StatusCode {
	case http.StatusOK:
		return w.classifyItem(d, request, resp)
	case http.StatusUnauthorized:
		remedy := opencodeUnauthorizedRemedy(w.src.path)
		w.log.Error("opencode_unauthorized", "delivery_id", d.ID, "remedy", remedy)
		if w.notice != nil {
			w.notice(remedy)
		}
		return adapter.NotAccepted
	case http.StatusNotFound, http.StatusConflict, http.StatusBadRequest,
		http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		if resp.StatusCode == http.StatusConflict {
			w.log.Error("the opencode service holds the message id in another session", "delivery_id", d.ID)
		}
		return adapter.NotAccepted
	default:
		w.log.Debug("the opencode service answered unexpectedly", "delivery_id", d.ID, "status", resp.StatusCode)
		return adapter.Uncertain
	}
}

// classifyItem accepts a 200 only when its body is the added item with the
// sent id and this session's id.
func (w *syntheticWriter) classifyItem(d adapter.Delivery, request opencodeSyntheticDelivery, resp *http.Response) adapter.Outcome {
	body, err := io.ReadAll(io.LimitReader(resp.Body, opencodeReplyMaxBytes+1))
	if err != nil || len(body) > opencodeReplyMaxBytes {
		return adapter.Uncertain
	}
	var reply opencodeSyntheticReply
	if err := json.Unmarshal(body, &reply); err != nil {
		return adapter.Uncertain
	}
	if reply.Data.ID != request.ID || reply.Data.SessionID != w.sessionID {
		return adapter.Uncertain
	}
	w.log.Debug("opencode accepted the message", "delivery_id", d.ID, "status", resp.StatusCode, "id", request.ID)
	return adapter.Accepted
}

// syntheticID is the id the route carries: "msg_peers_" followed by the 32 hex
// digits of the message's UUID in lower case. Every attempt and every Broker
// retry of one message carries it, so the service adds the message once.
func syntheticID(messageID string) string {
	return "msg_peers_" + strings.ToLower(strings.ReplaceAll(messageID, "-", ""))
}

// syntheticLabel is the description the session's terminal shows, built from
// the sender field alone.
func syntheticLabel(sender string) string {
	return "peers: message from " + sender
}

// opencodeUnauthorizedRemedy is what the receiving user reads after the
// service refuses the record's password.
func opencodeUnauthorizedRemedy(recordPath string) string {
	return fmt.Sprintf("opencode's background service refused the credentials in %s; run opencode service restart", recordPath)
}
