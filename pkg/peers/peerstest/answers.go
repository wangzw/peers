package peerstest

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// UpdateStatusAnswer returns an UpdateStatus handler that reports currentVersion.
func UpdateStatusAnswer(currentVersion string) func(context.Context, *localpb.UpdateStatusRequest) (*localpb.UpdateStatusResponse, error) {
	return func(context.Context, *localpb.UpdateStatusRequest) (*localpb.UpdateStatusResponse, error) {
		return &localpb.UpdateStatusResponse{CurrentVersion: currentVersion}, nil
	}
}

// UpdateStatusFailure returns an UpdateStatus handler that fails with code and message.
func UpdateStatusFailure(code codes.Code, message string) func(context.Context, *localpb.UpdateStatusRequest) (*localpb.UpdateStatusResponse, error) {
	return func(context.Context, *localpb.UpdateStatusRequest) (*localpb.UpdateStatusResponse, error) {
		return nil, status.Error(code, message)
	}
}

// ListedBroker is one Broker entry of a ListBrokers answer.
type ListedBroker struct {
	Alias  string
	IsPeer bool
}

// ListBrokersAnswer returns a ListBrokers handler that reports an empty local Broker state and one entry per broker.
func ListBrokersAnswer(brokers ...ListedBroker) func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
	return func(context.Context, *localpb.ListBrokersRequest) (*localpb.ListBrokersResponse, error) {
		resp := &localpb.ListBrokersResponse{Local: &localpb.LocalBrokerState{}}
		for _, b := range brokers {
			resp.Brokers = append(resp.Brokers, &localpb.BrokerInfo{Alias: b.Alias, IsPeer: b.IsPeer})
		}
		return resp, nil
	}
}

// FilePolicyAnswer returns a GetFilePolicy handler that always answers p.
func FilePolicyAnswer(p *localpb.FilePolicy) func(context.Context, *localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
	return func(context.Context, *localpb.FilePolicyRequest) (*localpb.FilePolicy, error) {
		return p, nil
	}
}

// DefaultFilePolicy returns the file policy of the design's configuration
// defaults.
func DefaultFilePolicy() *localpb.FilePolicy {
	return &localpb.FilePolicy{
		ReceiveQuotaMib: 10240,
		MinFreeMib:      1024,
		NoWriteDirs: []string{
			"/etc", "/usr", "/bin", "/sbin", "/lib", "/lib32", "/lib64", "/boot",
			"/System", "/Library", "/private/etc",
			"~/.ssh", "~/.gnupg", "~/.aws", "~/.config", "~/.local", "~/.bashrc.d",
			"~/.zshrc.d", "~/.ipython", "~/.mozilla", "~/.vscode", "~/.cursor",
			"~/.peers", "~/.claude", "~/.codex", "~/Library/LaunchAgents",
			".git", ".claude", ".github", "site-packages",
		},
		NeverSend: []string{
			"/proc", "/sys", "/dev",
			"~/.ssh", "~/.gnupg", "~/.aws", "~/.azure", "~/.kube",
			"~/.docker/config.json", "~/.config/gcloud", "~/.config/gh",
			"~/.config/op", "~/.netrc", "~/.git-credentials", "~/.npmrc",
			"~/.pypirc", "~/.cargo/credentials.toml", "~/.password-store",
			"~/.local/share/keyrings", "~/.peers", "~/.claude/.credentials.json",
			"~/.codex/auth.json", "/etc/peers", "/var/lib/peers", "/etc/shadow",
			"/etc/ssh",
		},
		OfferLifetime: durationpb.New(30 * time.Minute),
		ResumeWindow:  durationpb.New(5 * time.Minute),
		StallTimeout:  durationpb.New(2 * time.Minute),
	}
}

// FileEventAnswer returns a ReportFileEvent handler that accepts every report.
// The server records each request in its Calls.
func FileEventAnswer() func(context.Context, *localpb.FileEventRequest) (*localpb.FileEventResponse, error) {
	return func(context.Context, *localpb.FileEventRequest) (*localpb.FileEventResponse, error) {
		return &localpb.FileEventResponse{}, nil
	}
}

// fileDeliveryTimeLimitMs is the time limit a FileRoute delivery carries, the
// same order as a Broker's file delivery limit.
const fileDeliveryTimeLimitMs = 30000

// UniqueAddress returns a full agent unique address, "<name> [<6 hex>]@<64
// hex>", whose fingerprint is derived from seed. The 64-digit fingerprint lets
// a receiver's offer check accept the address; a short address would make
// CheckOffer silently refuse every offer.
func UniqueAddress(name, seed string) string {
	fp := seedFingerprint(seed)
	return name + " [" + fp[:6] + "]@" + fp
}

// SenderField returns a sender field, "<name>#<12 hex>", whose 12 hex digits
// are the first 12 of the fingerprint UniqueAddress(name, seed) derives.
func SenderField(name, seed string) string {
	return name + "#" + seedFingerprint(seed)[:12]
}

func seedFingerprint(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return hex.EncodeToString(sum[:])
}

// CompleteAt completes the stream with agentID and sets both the display and the
// unique address to uniqueAddress, so the SDK records a full unique address,
// and sets the sender field to SenderField(uniqueAddress, uniqueAddress).
func (c *AgentConn) CompleteAt(agentID, uniqueAddress string, autoJoin bool) error {
	return c.CompleteWithSender(agentID, uniqueAddress, uniqueAddress, SenderField(uniqueAddress, uniqueAddress), autoJoin)
}

// fileOfferState is one offer's routing state.
type fileOfferState struct {
	senderID, destID string
	state            string
	ended            bool
}

// routeOutcome is one handled message's stored answer.
type routeOutcome struct {
	resp *localpb.SendResponse
	err  error
}

// FileRoute delivers messages between the attached agents of one test server.
// It records each file offer's direction and state, refuses a message from the
// wrong side, and answers a repeated message id with the first outcome.
type FileRoute struct {
	mu          sync.Mutex
	byID        map[string]string
	idByAddr    map[string]string
	byAddr      map[string]*AgentConn
	offers      map[string]*fileOfferState
	seen        map[string]routeOutcome
	waitReports bool
	delivery    atomic.Uint64
}

// NewFileRoute returns an empty route that waits for each delivery's report.
func NewFileRoute() *FileRoute {
	return &FileRoute{
		byID:        make(map[string]string),
		idByAddr:    make(map[string]string),
		byAddr:      make(map[string]*AgentConn),
		offers:      make(map[string]*fileOfferState),
		seen:        make(map[string]routeOutcome),
		waitReports: true,
	}
}

// SetWaitReports makes Send wait for the destination's delivery report (true,
// the default) or answer once the frame is written (false), for a test that
// drives raw registration streams without the SDK's report loop.
func (r *FileRoute) SetWaitReports(wait bool) {
	r.mu.Lock()
	r.waitReports = wait
	r.mu.Unlock()
}

// Attach records one agent's connection, agent id and unique address, so a
// message the agent sends carries its unique address and reaches the agent its
// destination names.
func (r *FileRoute) Attach(c *AgentConn, agentID, uniqueAddress string) {
	r.mu.Lock()
	r.byID[agentID] = uniqueAddress
	r.idByAddr[uniqueAddress] = agentID
	r.byAddr[uniqueAddress] = c
	r.mu.Unlock()
}

// Send is a Handlers.Send answer. A text message reaches the destination agent
// as a text delivery; an empty text is refused. A file message reaches the
// destination with sender_unique_address set and, on an offer, sender_allowed
// true, and must come from the side the Sent-by table allows for the offer's
// state. Send waits for the destination's delivery report, and a repeated
// (sender, message id) answers the first outcome without a second delivery.
func (r *FileRoute) Send(ctx context.Context, req *localpb.SendRequest) (*localpb.SendResponse, error) {
	msgID := req.GetMessageId()
	if msgID == "" {
		msgID = routeUUID()
	} else if !routeUUIDValid(msgID) {
		return nil, routeError(codes.InvalidArgument, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "message_id is not a canonical UUID")
	}
	from := req.GetAgentId()
	toAddr := req.GetToAddress()

	r.mu.Lock()
	key := from + "\x00" + msgID
	if out, ok := r.seen[key]; ok {
		r.mu.Unlock()
		return out.resp, out.err
	}
	dest := r.byAddr[toAddr]
	fromAddr := r.byID[from]
	destID := r.idByAddr[toAddr]
	if dest == nil || fromAddr == "" {
		r.mu.Unlock()
		return nil, routeError(codes.NotFound, localpb.ErrorCode_ERROR_CODE_NOT_FOUND, "no such agent")
	}

	fm := req.GetFile()
	if fm == nil {
		if req.GetMessage() == "" {
			err := routeError(codes.InvalidArgument, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "an empty message")
			r.seen[key] = routeOutcome{err: err}
			r.mu.Unlock()
			return nil, err
		}
		deliver := &localpb.Delivery{
			DeliveryId:  r.delivery.Add(1),
			MessageId:   msgID,
			Sender:      fromAddr,
			Text:        req.GetMessage(),
			TimeLimitMs: fileDeliveryTimeLimitMs,
		}
		waitReports := r.waitReports
		resp := &localpb.SendResponse{}
		r.seen[key] = routeOutcome{resp: resp}
		r.mu.Unlock()
		if err, definite := r.deliverAndWait(ctx, dest, deliver, waitReports); err != nil {
			if definite {
				r.mu.Lock()
				delete(r.seen, key)
				r.mu.Unlock()
			}
			return nil, err
		}
		return resp, nil
	}

	if accept := fm.GetAccept(); accept != nil && accept.GetLocalDirectCopy() != nil {
		// A local-only direct-copy block never crosses a link or reaches an
		// ineligible party; this fake Broker strips it as a remote Broker does.
		accept.LocalDirectCopy = nil
	}
	reason, action := r.checkLocked(from, destID, fm)
	if reason != "" {
		err := routeError(codes.InvalidArgument, localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, reason)
		r.seen[key] = routeOutcome{err: err}
		r.mu.Unlock()
		return nil, err
	}
	deliver := &localpb.Delivery{
		DeliveryId:          r.delivery.Add(1),
		MessageId:           msgID,
		Sender:              fromAddr,
		TimeLimitMs:         fileDeliveryTimeLimitMs,
		File:                fm,
		SenderUniqueAddress: fromAddr,
		SenderAllowed:       fm.GetOffer() != nil,
	}
	waitReports := r.waitReports
	// The state moves at the start of the handoff, so a message the answer
	// releases (the sender's content after an accept) is valid while this send
	// still waits for its report. A definite failure restores it; an uncertain
	// outcome keeps it, and the stored success answers a repeat of the id.
	resp := &localpb.SendResponse{}
	r.applyLocked(action)
	r.seen[key] = routeOutcome{resp: resp}
	r.mu.Unlock()
	if err, definite := r.deliverAndWait(ctx, dest, deliver, waitReports); err != nil {
		if definite {
			r.mu.Lock()
			r.restoreLocked(action)
			delete(r.seen, key)
			r.mu.Unlock()
		}
		return nil, err
	}
	return resp, nil
}

// deliverAndWait writes one delivery and, when waitReports is set, waits for the
// destination's report of it. The boolean is true for a definite failure that
// means the message certainly did not arrive.
func (r *FileRoute) deliverAndWait(ctx context.Context, dest *AgentConn, deliver *localpb.Delivery, waitReports bool) (error, bool) {
	var await func(context.Context) error
	if waitReports {
		await = dest.reportWaiter(deliver.GetDeliveryId())
	}
	if err := dest.Deliver(deliver); err != nil {
		return routeError(codes.Unavailable, localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE, "the destination agent ended"), true
	}
	if await == nil {
		return nil, false
	}
	waitCtx, cancel := context.WithTimeout(ctx, time.Duration(fileDeliveryTimeLimitMs+5000)*time.Millisecond)
	defer cancel()
	if err := await(waitCtx); err != nil {
		// Uncertain: the message may have been delivered, so the state stays.
		return routeError(codes.Unavailable, localpb.ErrorCode_ERROR_CODE_PEER_UNREACHABLE, "the destination did not report the delivery"), false
	}
	return nil, false
}

// restoreLocked undoes an action after a definite delivery failure; the caller
// holds r.mu. An offer is removed only while it is still offered, and a state
// change is undone only while the state is still the one applied.
func (r *FileRoute) restoreLocked(a routeAction) {
	if a.create {
		if st := r.offers[a.offerID]; st != nil && st.state == "offered" {
			delete(r.offers, a.offerID)
		}
		return
	}
	if a.set {
		if st := r.offers[a.offerID]; st != nil && st.state == a.state {
			st.state = a.fromState
			st.ended = false
		}
	}
}

// routeAction describes the state change a successful delivery applies.
type routeAction struct {
	offerID   string
	create    bool
	offer     *fileOfferState
	set       bool
	fromState string
	state     string
	ended     bool
}

// applyLocked records a validated message's effect; the caller holds r.mu. An
// offer is created once, and a state change applies only if the offer has not
// moved on since the check.
func (r *FileRoute) applyLocked(a routeAction) {
	if a.create {
		if _, ok := r.offers[a.offerID]; !ok {
			r.offers[a.offerID] = a.offer
		}
		return
	}
	if !a.set {
		return
	}
	if st := r.offers[a.offerID]; st != nil && st.state == a.fromState {
		st.state = a.state
		st.ended = a.ended
	}
}

// checkLocked validates one file message against the Sent-by table and the
// offer's state and returns a refusal reason or the action to apply after the
// delivery succeeds. It never changes the state.
func (r *FileRoute) checkLocked(from, toID string, fm *localpb.FileMessage) (string, routeAction) {
	id := fm.GetOfferId()
	st := r.offers[id]
	switch {
	case fm.GetOffer() != nil:
		if st != nil {
			if st.senderID != from || st.destID != toID {
				return "an offer id held by another transfer", routeAction{}
			}
			if st.ended {
				return "an offer that already ended", routeAction{}
			}
			return "", routeAction{}
		}
		return "", routeAction{offerID: id, create: true, offer: &fileOfferState{senderID: from, destID: toID, state: "offered"}}
	case fm.GetAccept() != nil:
		if st == nil || st.ended || st.state != "offered" || from != st.destID || toID != st.senderID {
			return "an accept outside the offered state or from the wrong side", routeAction{}
		}
		return "", routeAction{offerID: id, set: true, fromState: "offered", state: "accepted"}
	case fm.GetDecline() != nil:
		if st == nil || st.ended || st.state != "offered" || from != st.destID || toID != st.senderID {
			return "a decline outside the offered state or from the wrong side", routeAction{}
		}
		return "", routeAction{offerID: id, set: true, fromState: "offered", state: "declined", ended: true}
	case fm.GetContent() != nil:
		if st == nil || st.state != "accepted" || from != st.senderID || toID != st.destID {
			return "content before the accept or from the wrong side", routeAction{}
		}
		return "", routeAction{}
	case fm.GetResult() != nil:
		return r.resultCheckLocked(id, st, from, toID, fm.GetResult())
	}
	return "an unknown file message", routeAction{}
}

// resultCheckLocked checks a result's side by both its sender and its
// destination and returns the state it applies after delivery.
func (r *FileRoute) resultCheckLocked(id string, st *fileOfferState, from, toID string, res *localpb.FileResult) (string, routeAction) {
	if st == nil || st.ended {
		return "a result for an offer that ended", routeAction{}
	}
	fromSender := from == st.senderID && toID == st.destID
	fromReceiver := from == st.destID && toID == st.senderID
	action := routeAction{offerID: id, set: true, fromState: st.state, ended: true}
	switch res.GetOutcome() {
	case "completed":
		if !fromReceiver || st.state != "accepted" {
			return "a completed result outside the accepted state or from the wrong side", routeAction{}
		}
		action.state = "completed"
	case "failed":
		switch res.GetReason() {
		case "source_changed":
			if !fromSender || st.state != "accepted" {
				return "source_changed outside the accepted state or from the wrong side", routeAction{}
			}
		case "token_rejected", "size_mismatch", "checksum_mismatch", "write_failed", "no_space":
			if !fromReceiver || st.state != "accepted" {
				return "a receiver-side failure outside the accepted state or from the wrong side", routeAction{}
			}
		default:
			if !fromSender && !fromReceiver {
				return "a failure from neither side", routeAction{}
			}
			if st.state != "accepted" {
				return "a failed result outside the accepted state", routeAction{}
			}
		}
		action.state = "failed"
	case "cancelled", "expired":
		if !fromSender && !fromReceiver {
			return "a result from neither side", routeAction{}
		}
		if st.state != "offered" && st.state != "accepted" {
			return "a result outside an active transfer", routeAction{}
		}
		action.state = res.GetOutcome()
	default:
		return "an unknown result outcome", routeAction{}
	}
	return "", action
}

func routeError(code codes.Code, errCode localpb.ErrorCode, message string) error {
	return ErrorStatus(code, &localpb.ErrorDetail{Code: errCode, Message: "peerstest: " + message})
}

// routeUUID returns a random canonical version 4 UUID.
func routeUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "00000000-0000-4000-8000-000000000000"
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// routeUUIDValid reports whether id is a canonical lowercase UUID.
func routeUUIDValid(id string) bool {
	if len(id) != 36 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if id[i] != '-' {
				return false
			}
			continue
		}
		c := id[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// TransferSplice returns a Handlers.Transfer answer that pairs the two agents'
// streams of one offer id, answers each with TRANSFER_PATH_LOCAL once both are
// open, and copies records one to one in both directions until either ends.
func TransferSplice() func(localpb.Local_TransferServer) error {
	s := &transferSplice{pending: make(map[string]*spliceHalf)}
	return s.serve
}

// transferSplice holds the halves that wait for a partner.
type transferSplice struct {
	mu      sync.Mutex
	pending map[string]*spliceHalf
}

// spliceHalf is one side of a paired transfer stream.
type spliceHalf struct {
	stream  localpb.Local_TransferServer
	partner *spliceHalf
	joined  chan *spliceHalf
	// opened is closed once this half sent its Opened answer, so neither side
	// forwards a record before the destination saw Opened.
	opened chan struct{}
	done   chan struct{}
	once   sync.Once
	// sendMu guards the writes to this half's stream: its own Opened and the
	// partner's forwarded records.
	sendMu sync.Mutex
	// endCode is the status this half ends with when the pair stops.
	endCode codes.Code
}

// send writes one message on this half's stream, one writer at a time.
func (h *spliceHalf) send(msg *localpb.TransferDown) error {
	h.sendMu.Lock()
	defer h.sendMu.Unlock()
	return h.stream.Send(msg)
}

// finish tells the other half that this one ended.
func (h *spliceHalf) finish() { h.once.Do(func() { close(h.done) }) }

// serve joins one stream to its partner and copies both directions.
func (s *transferSplice) serve(stream localpb.Local_TransferServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	open := first.GetOpen()
	if open == nil {
		return status.Error(codes.InvalidArgument, "peerstest: a Transfer stream must open first")
	}
	key := open.GetOfferId()
	half := &spliceHalf{stream: stream, joined: make(chan *spliceHalf, 1), opened: make(chan struct{}), done: make(chan struct{})}

	s.mu.Lock()
	partner := s.pending[key]
	if partner == nil {
		s.pending[key] = half
		s.mu.Unlock()
		select {
		case partner = <-half.joined:
		case <-stream.Context().Done():
			s.mu.Lock()
			if s.pending[key] == half {
				delete(s.pending, key)
			}
			s.mu.Unlock()
			return stream.Context().Err()
		}
		half.partner = partner
		return half.copy()
	}
	delete(s.pending, key)
	partner.partner = half
	half.partner = partner
	s.mu.Unlock()
	partner.joined <- half
	return half.copy()
}

// copy sends Opened, waits for the partner's Opened, then forwards each record
// to the partner until either side ends.
func (h *spliceHalf) copy() error {
	if err := h.send(&localpb.TransferDown{Msg: &localpb.TransferDown_Opened{
		Opened: &localpb.TransferOpened{Path: localpb.TransferPath_TRANSFER_PATH_LOCAL},
	}}); err != nil {
		h.finish()
		return err
	}
	close(h.opened)
	select {
	case <-h.partner.opened:
	case <-h.partner.done:
		h.finish()
		return status.Error(codes.Unavailable, "peerstest: the other side ended before it opened")
	}
	type recvResult struct {
		msg *localpb.TransferUp
		err error
	}
	recs := make(chan recvResult, 1)
	go func() {
		for {
			up, err := h.stream.Recv()
			select {
			case recs <- recvResult{msg: up, err: err}:
			case <-h.done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	for {
		select {
		case <-h.partner.done:
			h.finish()
			code := h.endCode
			if code == codes.OK {
				code = codes.Unavailable
			}
			return status.Error(code, "peerstest: the other side of the transfer stream ended")
		case r := <-recs:
			if r.err != nil {
				h.finish()
				return r.err
			}
			if r.msg.GetRecord() == nil {
				continue
			}
			if err := h.partner.send(&localpb.TransferDown{Msg: &localpb.TransferDown_Record{Record: r.msg.GetRecord()}}); err != nil {
				h.finish()
				return err
			}
		}
	}
}
