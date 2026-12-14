package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"os/user"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/internal/testkit/transfertest"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

const inlineMaxBytes = 750_000

// agent is one agent this process registered on a Broker.
type agent struct {
	d      *driver
	key    string
	conn   *localclient.Conn
	client localpb.LocalClient
	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	agentID  string
	address  string
	unique   string
	up       localpb.Local_RegisterAgentClient
	upMu     sync.Mutex
	offers   map[string]*outgoingOffer
	incoming map[string]*incomingOffer
}

// outgoingOffer is one offer this agent made.
type outgoingOffer struct {
	agent     *agent
	offerID   string
	to        string
	peerAddr  string
	fileName  string
	mediaType string
	delivery  string
	path      string
	realPath  string
	pathType  string
	mode      uint32
	ownerUID  uint32
	ownerName string
	modified  string
	note      string
	expiresIn uint64
	size      uint64
	sha256    string
	source    string
	data      []byte
	plan      string
	options   map[string]any
	keys      transfertest.Keys
	hasKeys   bool

	mu      sync.Mutex
	token   []byte
	recvKey []byte
	result  *resultInfo
	cancel  context.CancelFunc
	release chan struct{}
}

// incomingOffer is one offer another agent made to this agent.
type incomingOffer struct {
	agent        *agent
	offerID      string
	sender       string
	senderUnique string
	senderOK     bool
	fileName     string
	mediaType    string
	delivery     string
	path         string
	realPath     string
	pathType     string
	mode         uint32
	ownerUID     uint32
	ownerName    string
	modified     string
	note         string
	expiresIn    uint64
	size         uint64
	sha256       string
	senderKey    []byte

	mu       sync.Mutex
	token    []byte
	keys     transfertest.Keys
	hasKeys  bool
	plan     string
	options  map[string]any
	result   *resultInfo
	resultCh chan struct{}
	cancel   context.CancelFunc
}

type resultInfo struct {
	Outcome         string
	Reason          string
	Bytes           uint64
	SecurityWarning bool
	AtMs            int64
}

type registrationResult struct {
	agentID string
	address string
	unique  string
	err     error
}

func newAgent(d *driver, key string, conn *localclient.Conn) (*agent, error) {
	if key == "" {
		return nil, fmt.Errorf("register needs an agent key")
	}
	ctx, cancel := context.WithCancel(d.ctx)
	return &agent{
		d:        d,
		key:      key,
		conn:     conn,
		client:   conn.Client,
		ctx:      ctx,
		cancel:   cancel,
		offers:   map[string]*outgoingOffer{},
		incoming: map[string]*incomingOffer{},
	}, nil
}

func (a *agent) close() {
	a.cancel()
	a.mu.Lock()
	up := a.up
	a.mu.Unlock()
	if up != nil {
		_ = up.CloseSend()
	}
}

func (a *agent) emit(ev event) {
	if ev.Agent == "" {
		ev.Agent = a.key
	}
	a.d.out.emit(ev)
}

func (a *agent) info() (agentID, address, unique string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.agentID, a.address, a.unique
}

// register opens the agent's RegisterAgent stream, waits for
// registration_complete, joins the command's topics and emits registered.
func (a *agent) register(cmd command) error {
	if cmd.Name == "" {
		return fmt.Errorf("register needs a name")
	}
	stableID := cmd.StableID
	if stableID == "" {
		stableID = cmd.Name
	}
	stream, err := a.client.RegisterAgent(a.ctx)
	if err != nil {
		return fmt.Errorf("opening the registration stream: %v", err)
	}
	a.mu.Lock()
	a.up = stream
	a.mu.Unlock()
	if err := stream.Send(&localpb.AgentUp{Event: &localpb.AgentUp_Registration{
		Registration: &localpb.Registration{Name: cmd.Name, StableId: stableID},
	}}); err != nil {
		return fmt.Errorf("sending the registration: %v", err)
	}
	complete := make(chan registrationResult, 1)
	go a.readAgentDown(complete)
	select {
	case res := <-complete:
		if res.err != nil {
			return res.err
		}
	case <-time.After(15 * time.Second):
		return fmt.Errorf("the Broker did not complete the registration within 15s")
	case <-a.ctx.Done():
		return a.ctx.Err()
	}
	var joined []string
	for _, topic := range cmd.Topics {
		if err := a.joinTopicQuiet(topic, false, ""); err != nil {
			return err
		}
		joined = append(joined, topic)
	}
	agentID, address, unique := a.info()
	a.emit(event{
		Event:         "registered",
		AgentID:       agentID,
		Address:       address,
		UniqueAddress: unique,
		Topics:        joined,
		OK:            true,
		AtMs:          atMs(),
	})
	return nil
}

// readAgentDown reads registration answers and deliveries until the stream
// ends.
func (a *agent) readAgentDown(complete chan<- registrationResult) {
	var completeOnce sync.Once
	signal := func(res registrationResult) {
		completeOnce.Do(func() { complete <- res })
	}
	for {
		down, err := a.up.Recv()
		if err != nil {
			signal(registrationResult{err: fmt.Errorf("the registration stream ended: %v", err)})
			a.emit(event{Event: "agent_ended", Message: err.Error(), AtMs: atMs()})
			return
		}
		switch ev := down.GetEvent().(type) {
		case *localpb.AgentDown_RegistrationComplete:
			rc := ev.RegistrationComplete
			a.mu.Lock()
			a.agentID = rc.GetAgentId()
			a.address = rc.GetAgentAddress()
			a.unique = rc.GetAgentUniqueAddress()
			a.mu.Unlock()
			signal(registrationResult{agentID: rc.GetAgentId(), address: rc.GetAgentAddress(), unique: rc.GetAgentUniqueAddress()})
		case *localpb.AgentDown_AgentChanged:
			ac := ev.AgentChanged
			a.mu.Lock()
			if ac.GetAgentAddress() != "" {
				a.address = ac.GetAgentAddress()
			}
			if ac.GetAgentUniqueAddress() != "" {
				a.unique = ac.GetAgentUniqueAddress()
			}
			a.mu.Unlock()
		case *localpb.AgentDown_NotRegistered:
			signal(registrationResult{err: fmt.Errorf("not registered: %s", ev.NotRegistered.GetDetail())})
		case *localpb.AgentDown_Delivery:
			delivery := ev.Delivery
			post := a.handleDelivery(delivery)
			a.reportDelivery(delivery.GetDeliveryId())
			if post != nil {
				go post()
			}
		}
	}
}

// reportDelivery reports one delivery as ACCEPTED.
func (a *agent) reportDelivery(id uint64) {
	a.mu.Lock()
	up := a.up
	a.mu.Unlock()
	if up == nil {
		return
	}
	a.upMu.Lock()
	defer a.upMu.Unlock()
	_ = up.Send(&localpb.AgentUp{Event: &localpb.AgentUp_DeliveryReport{
		DeliveryReport: &localpb.DeliveryReport{
			DeliveryId: id,
			Outcome:    localpb.DeliveryOutcome_DELIVERY_OUTCOME_ACCEPTED,
		},
	}})
}

func (a *agent) joinTopicQuiet(topic string, public bool, description string) error {
	agentID, _, _ := a.info()
	ctx, cancel := context.WithTimeout(a.ctx, 15*time.Second)
	defer cancel()
	_, err := a.client.JoinTopic(ctx, &localpb.JoinTopicRequest{
		AgentId: agentID, Name: topic, IsPublic: public, Description: description,
	})
	if err != nil {
		return fmt.Errorf("joining topic %q: %v", topic, err)
	}
	return nil
}

func (a *agent) joinTopic(topic string, public bool, description string) error {
	if topic == "" {
		return fmt.Errorf("join_topic needs a topic name")
	}
	if err := a.joinTopicQuiet(topic, public, description); err != nil {
		return err
	}
	a.emit(event{Event: "joined", Topics: []string{topic}, OK: true, AtMs: atMs()})
	return nil
}

// sendFile sends one file message through Local.Send.
func (a *agent) sendFile(ctx context.Context, to string, fm *localpb.FileMessage, msgID string) error {
	agentID, _, _ := a.info()
	if msgID == "" {
		msgID = newUUID()
	}
	callCtx, cancel := context.WithTimeout(ctx, 35*time.Second)
	defer cancel()
	_, err := a.client.Send(callCtx, &localpb.SendRequest{
		AgentId:   agentID,
		ToAddress: to,
		File:      fm,
		MessageId: msgID,
	})
	return err
}

func (a *agent) sendResult(ctx context.Context, to, offerID, outcome, reason string, bytes uint64, warning bool) error {
	fm := &localpb.FileMessage{
		OfferId: offerID,
		Kind: &localpb.FileMessage_Result{Result: &localpb.FileResult{
			Outcome: outcome, Reason: reason, Bytes: bytes, SecurityWarning: warning,
		}},
	}
	err := a.sendFile(ctx, to, fm, newUUID())
	if err != nil {
		code, message := rpcError(err)
		a.emit(event{Event: "result_sent", OfferID: offerID, OK: false, Code: code, Message: message, AtMs: atMs()})
		return err
	}
	a.emit(event{Event: "result_sent", OfferID: offerID, Outcome: outcome, Reason: reason, Bytes: bytes, OK: true, AtMs: atMs()})
	return nil
}

// handleDelivery handles one AgentDown delivery and returns a function to run
// after its delivery report.
func (a *agent) handleDelivery(delivery *localpb.Delivery) func() {
	fm := delivery.GetFile()
	if fm == nil {
		return nil
	}
	offerID := fm.GetOfferId()
	switch kind := fm.GetKind().(type) {
	case *localpb.FileMessage_Offer:
		o := kind.Offer
		in := &incomingOffer{
			agent:        a,
			offerID:      offerID,
			sender:       delivery.GetSender(),
			senderUnique: delivery.GetSenderUniqueAddress(),
			senderOK:     delivery.GetSenderAllowed(),
			fileName:     o.GetName(),
			mediaType:    o.GetMediaType(),
			delivery:     o.GetDelivery(),
			path:         o.GetPath(),
			realPath:     o.GetRealPath(),
			pathType:     o.GetPathType(),
			mode:         o.GetMode(),
			ownerUID:     o.GetOwner().GetUid(),
			ownerName:    o.GetOwner().GetName(),
			modified:     o.GetModified(),
			note:         o.GetNote(),
			expiresIn:    o.GetExpiresInMs(),
			size:         o.GetSize(),
			sha256:       o.GetSha256(),
			senderKey:    append([]byte(nil), o.GetKey()...),
			resultCh:     make(chan struct{}, 1),
		}
		if in.senderUnique == "" {
			in.senderUnique = delivery.GetSender()
		}
		a.mu.Lock()
		a.incoming[offerID] = in
		a.mu.Unlock()
		a.emit(event{
			Event:               "offer",
			OfferID:             offerID,
			MessageID:           delivery.GetMessageId(),
			Sender:              in.sender,
			SenderUniqueAddress: in.senderUnique,
			SenderAllowed:       in.senderOK,
			FileName:            in.fileName,
			Path:                in.path,
			RealPath:            in.realPath,
			PathType:            in.pathType,
			Mode:                in.mode,
			OwnerUID:            in.ownerUID,
			OwnerName:           in.ownerName,
			Modified:            in.modified,
			Delivery:            in.delivery,
			MediaType:           in.mediaType,
			Note:                in.note,
			Size:                in.size,
			SHA256:              in.sha256,
			ExpiresInMs:         in.expiresIn,
			Key:                 base64.StdEncoding.EncodeToString(in.senderKey),
			OK:                  true,
			AtMs:                atMs(),
		})
		return nil

	case *localpb.FileMessage_Accept:
		ac := kind.Accept
		a.mu.Lock()
		o := a.offers[offerID]
		a.mu.Unlock()
		if o == nil {
			return nil
		}
		o.mu.Lock()
		o.token = append([]byte(nil), ac.GetToken()...)
		o.recvKey = append([]byte(nil), ac.GetKey()...)
		if delivery.GetSenderUniqueAddress() != "" {
			o.peerAddr = delivery.GetSenderUniqueAddress()
		}
		o.mu.Unlock()
		a.emit(event{
			Event:   "accepted",
			OfferID: offerID,
			Token:   base64.StdEncoding.EncodeToString(ac.GetToken()),
			Key:     base64.StdEncoding.EncodeToString(ac.GetKey()),
			OK:      true,
			AtMs:    atMs(),
		})
		plan := o.plan
		if plan != "" {
			return func() { go a.runSendPlan(o, plan) }
		}
		return nil

	case *localpb.FileMessage_Decline:
		d := kind.Decline
		a.emit(event{
			Event:   "declined",
			OfferID: offerID,
			Reason:  d.GetReason(),
			Note:    d.GetNote(),
			OK:      true,
			AtMs:    atMs(),
		})
		return nil

	case *localpb.FileMessage_Content:
		c := kind.Content
		a.mu.Lock()
		in := a.incoming[offerID]
		a.mu.Unlock()
		if in == nil {
			return nil
		}
		in.mu.Lock()
		token := append([]byte(nil), in.token...)
		plan := in.plan
		in.mu.Unlock()
		tokenMatch := len(token) == 32 && bytes.Equal(token, c.GetToken())
		sizeMatch := uint64(len(c.GetRaw())) == in.size
		sum := sha256.Sum256(c.GetRaw())
		digest := hex.EncodeToString(sum[:])
		digestMatch := digest == in.sha256
		outcome, reason, warning := "completed", "", false
		switch {
		case !tokenMatch:
			outcome, reason = "failed", "token_rejected"
		case !sizeMatch:
			outcome, reason, warning = "failed", "size_mismatch", true
		case !digestMatch:
			outcome, reason, warning = "failed", "checksum_mismatch", true
		}
		a.emit(event{
			Event:           "content",
			OfferID:         offerID,
			Bytes:           uint64(len(c.GetRaw())),
			SHA256:          digest,
			TokenMatch:      tokenMatch,
			SizeMatch:       sizeMatch,
			DigestMatch:     digestMatch,
			SecurityWarning: warning,
			Reason:          reason,
			Outcome:         outcome,
			OK:              true,
			AtMs:            atMs(),
		})
		if plan == "record" || plan == "honest" || plan == "" {
			a.emit(event{
				Event:          "plan_done",
				OfferID:        offerID,
				Plan:           plan,
				Outcome:        outcome,
				Reason:         reason,
				ReceivedBytes:  uint64(len(c.GetRaw())),
				ReceivedSHA256: digest,
				OK:             outcome == "completed",
				AtMs:           atMs(),
			})
		}
		to := in.senderUnique
		return func() {
			_ = a.sendResult(a.ctx, to, offerID, outcome, reason, uint64(len(c.GetRaw())), warning)
		}

	case *localpb.FileMessage_Result:
		r := kind.Result
		info := &resultInfo{
			Outcome: r.GetOutcome(), Reason: r.GetReason(), Bytes: r.GetBytes(),
			SecurityWarning: r.GetSecurityWarning(), AtMs: atMs(),
		}
		a.mu.Lock()
		out := a.offers[offerID]
		in := a.incoming[offerID]
		a.mu.Unlock()
		if out != nil {
			out.mu.Lock()
			out.result = info
			cancel := out.cancel
			out.mu.Unlock()
			if cancel != nil {
				cancel()
			}
		}
		if in != nil {
			in.mu.Lock()
			in.result = info
			cancel := in.cancel
			ch := in.resultCh
			in.mu.Unlock()
			if ch != nil {
				select {
				case ch <- struct{}{}:
				default:
				}
			}
			if cancel != nil {
				cancel()
			}
		}
		a.emit(event{
			Event:           "result",
			OfferID:         offerID,
			Outcome:         info.Outcome,
			Reason:          info.Reason,
			Bytes:           info.Bytes,
			SecurityWarning: info.SecurityWarning,
			OK:              info.Outcome == "completed",
			AtMs:            info.AtMs,
		})
		return nil
	}
	return nil
}

// contentAt returns n bytes of the offer's content at offset.
func (o *outgoingOffer) contentAt(offset uint64, n int) ([]byte, error) {
	if offset >= o.size {
		return make([]byte, n), nil
	}
	want := uint64(n)
	if offset+want > o.size {
		want = o.size - offset
	}
	out := make([]byte, n)
	if o.data != nil {
		copy(out[:want], o.data[offset:offset+want])
		return out, nil
	}
	if o.source != "" {
		f, err := os.Open(o.source)
		if err != nil {
			return nil, err
		}
		defer func() { _ = f.Close() }()
		got, err := f.ReadAt(out[:want], int64(offset))
		if err != nil && (err != io.EOF || uint64(got) != want) {
			return nil, err
		}
		return out, nil
	}
	return out, nil
}

// allContent returns the whole offered content.
func (o *outgoingOffer) allContent() ([]byte, error) {
	if o.size > 64<<20 {
		return nil, fmt.Errorf("inline content of %d bytes is too large", o.size)
	}
	return o.contentAt(0, int(o.size))
}

// contentDigest returns the SHA-256 of the offer's source or data.
func contentDigest(source string, data []byte, size uint64) string {
	h := sha256.New()
	if data != nil {
		h.Write(data)
		return hex.EncodeToString(h.Sum(nil))
	}
	if source != "" {
		if f, err := os.Open(source); err == nil {
			_, _ = io.Copy(h, f)
			_ = f.Close()
			return hex.EncodeToString(h.Sum(nil))
		}
	}
	var zero [32 << 10]byte
	remaining := size
	for remaining > 0 {
		chunk := uint64(len(zero))
		if remaining < chunk {
			chunk = remaining
		}
		h.Write(zero[:chunk])
		remaining -= chunk
	}
	return hex.EncodeToString(h.Sum(nil))
}

// buildOfferState validates the command and records the offer state before it
// is sent.
func (a *agent) buildOfferState(cmd command) (*outgoingOffer, *localpb.FileMessage, error) {
	offerID := cmd.OfferID
	if offerID == "" && !cmd.Raw {
		offerID = newUUID()
	}
	if cmd.To == "" {
		return nil, nil, fmt.Errorf("offer needs a destination address")
	}
	name := cmd.FileName
	if name == "" && !cmd.Raw {
		name = "file.bin"
	}
	path := cmd.Path
	if path == "" && !cmd.Raw {
		path = "/e2e/" + name
	}
	realPath := cmd.RealPath
	if realPath == "" && !cmd.Raw {
		realPath = path
	}
	pathType := cmd.PathType
	if pathType == "" && !cmd.Raw {
		pathType = "file"
	}
	mode := cmd.Mode
	if mode == 0 && !cmd.Raw {
		mode = 0o644
	}
	ownerUID := cmd.OwnerUID
	if cmd.OwnerName == "" && cmd.OwnerUID == 0 && !cmd.Raw {
		ownerUID = uint32(os.Getuid())
		if u, err := user.LookupId(strconv.Itoa(os.Getuid())); err == nil {
			cmd.OwnerName = u.Username
		}
	}
	modified := cmd.Modified
	if modified == "" && !cmd.Raw {
		modified = time.Now().UTC().Format(time.RFC3339)
	}
	delivery := cmd.Delivery
	if delivery == "" && !cmd.Raw {
		if cmd.Size <= inlineMaxBytes {
			delivery = "inline"
		} else {
			delivery = "channel"
		}
	}
	mediaType := cmd.MediaType
	if mediaType == "" && !cmd.Raw {
		mediaType = "application/octet-stream"
	}
	expiresIn := cmd.ExpiresInMs
	if expiresIn == 0 && !cmd.Raw {
		expiresIn = 1800000
	}
	var data []byte
	if cmd.DataBase64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(cmd.DataBase64)
		if err != nil {
			return nil, nil, fmt.Errorf("decoding data_base64: %v", err)
		}
		data = decoded
	} else if cmd.Data != "" {
		data = []byte(cmd.Data)
	}
	sha := cmd.SHA256
	if sha == "" {
		sha = contentDigest(cmd.Source, data, cmd.Size)
	}
	o := &outgoingOffer{
		agent: a, offerID: offerID, to: cmd.To, fileName: name, mediaType: mediaType,
		delivery: delivery, path: path, realPath: realPath, pathType: pathType,
		mode: mode, ownerUID: ownerUID, ownerName: cmd.OwnerName, modified: modified,
		note: cmd.Note, expiresIn: expiresIn, size: cmd.Size, sha256: sha,
		source: cmd.Source, data: data, plan: cmd.Plan, options: cmd.Options,
		release: make(chan struct{}, 1),
	}
	decodeBytes := func(field, encoded string) ([]byte, error) {
		if encoded == "" {
			return nil, nil
		}
		raw, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return nil, fmt.Errorf("decoding %s: %v", field, err)
		}
		return raw, nil
	}
	pathBytes, err := decodeBytes("path_bytes", cmd.PathBytes)
	if err != nil {
		return nil, nil, err
	}
	realPathBytes, err := decodeBytes("real_path_bytes", cmd.RealPathBytes)
	if err != nil {
		return nil, nil, err
	}
	nameBytes, err := decodeBytes("name_bytes", cmd.NameBytes)
	if err != nil {
		return nil, nil, err
	}
	keyBytes, err := decodeBytes("key_base64", cmd.KeyBase64)
	if err != nil {
		return nil, nil, err
	}
	offer := &localpb.FileOffer{
		Path: path, RealPath: realPath, Name: name, PathType: pathType,
		Size: cmd.Size, Sha256: sha, Mode: mode,
		PathBytes: pathBytes, RealPathBytes: realPathBytes, NameBytes: nameBytes,
		Modified: modified, Delivery: delivery, ExpiresInMs: expiresIn,
		Note: cmd.Note, MediaType: mediaType,
	}
	if !cmd.OmitOwner {
		offer.Owner = &localpb.FileOwner{Uid: ownerUID, Name: cmd.OwnerName}
	}
	fm := &localpb.FileMessage{
		OfferId: offerID,
		Kind:    &localpb.FileMessage_Offer{Offer: offer},
	}
	if len(keyBytes) > 0 {
		offer.Key = keyBytes
	} else if delivery == "channel" && !cmd.Raw {
		keys, err := transfertest.NewKeys()
		if err != nil {
			return nil, nil, fmt.Errorf("drawing the sender key pair: %v", err)
		}
		o.keys = keys
		o.hasKeys = true
		offer.Key = keys.Public
	}
	return o, fm, nil
}

// commandOffer handles the offer command.
func (a *agent) commandOffer(cmd command) {
	o, fm, err := a.buildOfferState(cmd)
	if err != nil {
		a.emit(event{Event: "offer_sent", OK: false, Message: err.Error(), AtMs: atMs()})
		return
	}
	a.mu.Lock()
	if _, exists := a.offers[o.offerID]; exists {
		a.mu.Unlock()
		a.emit(event{Event: "offer_sent", OfferID: o.offerID, OK: false, Code: "invalid_argument", Message: "offer id already used", AtMs: atMs()})
		return
	}
	a.offers[o.offerID] = o
	a.mu.Unlock()
	msgID := cmd.MessageID
	if msgID == "" {
		msgID = newUUID()
	}
	if err := a.sendFile(a.ctx, o.to, fm, msgID); err != nil {
		code, message := rpcError(err)
		a.emit(event{Event: "offer_sent", OfferID: o.offerID, MessageID: msgID, OK: false, Code: code, Message: message, AtMs: atMs()})
		return
	}
	a.emit(event{Event: "offer_sent", OfferID: o.offerID, MessageID: msgID, Delivery: o.delivery, Size: o.size, OK: true, AtMs: atMs()})
}

// commandRelease releases a sending plan paused before its extra block.
func (a *agent) commandRelease(cmd command) {
	a.mu.Lock()
	o := a.offers[cmd.OfferID]
	a.mu.Unlock()
	if o == nil {
		a.emit(event{Event: "plan_released", OfferID: cmd.OfferID, OK: false, Code: "not_found", Message: "no such offer", AtMs: atMs()})
		return
	}
	select {
	case o.release <- struct{}{}:
	default:
	}
	a.emit(event{Event: "plan_released", OfferID: cmd.OfferID, OK: true, AtMs: atMs()})
}

// commandOfferBatch sends count offers with fresh ids and emits one summary.
func (a *agent) commandOfferBatch(cmd command) {
	count := cmd.Count
	if count <= 0 {
		count = 1
	}
	ev := event{Event: "offers_sent", Agent: a.key, OK: true, AtMs: atMs()}
	ev.Codes = map[string]int{}
	for i := 0; i < count; i++ {
		next := cmd
		next.OfferID = newUUID()
		o, fm, err := a.buildOfferState(next)
		if err != nil {
			ev.Failed++
			ev.Failures = append(ev.Failures, failureEntry{OfferID: next.OfferID, Message: err.Error()})
			continue
		}
		a.mu.Lock()
		a.offers[o.offerID] = o
		a.mu.Unlock()
		msgID := newUUID()
		if err := a.sendFile(a.ctx, o.to, fm, msgID); err != nil {
			code, message := rpcError(err)
			setFailure(&ev, o.offerID, code, message)
			continue
		}
		ev.Made++
		ev.Offers = append(ev.Offers, o.offerID)
	}
	ev.Failed = count - ev.Made
	ev.OK = ev.Failed == 0
	a.emit(ev)
}

func setFailure(ev *event, offerID, code, message string) {
	ev.Failures = append(ev.Failures, failureEntry{OfferID: offerID, Code: code, Message: message})
	if ev.Codes == nil {
		ev.Codes = map[string]int{}
	}
	key := code
	if key == "" {
		key = "error"
	}
	ev.Codes[key]++
}

// commandAccept answers a received offer.
func (a *agent) commandAccept(cmd command) {
	a.mu.Lock()
	in := a.incoming[cmd.OfferID]
	a.mu.Unlock()
	if in == nil {
		a.emit(event{Event: "accept_sent", OfferID: cmd.OfferID, OK: false, Code: "not_found", Message: "no such offer", AtMs: atMs()})
		return
	}
	token := make([]byte, 32)
	if cmd.Token != "" {
		decoded, err := base64.StdEncoding.DecodeString(cmd.Token)
		if err != nil {
			a.emit(event{Event: "accept_sent", OfferID: cmd.OfferID, OK: false, Code: "invalid_argument", Message: "token is not base64: " + err.Error(), AtMs: atMs()})
			return
		}
		token = decoded
	} else if _, err := rand.Read(token); err != nil {
		a.emit(event{Event: "accept_sent", OfferID: cmd.OfferID, OK: false, Message: err.Error(), AtMs: atMs()})
		return
	}
	accept := &localpb.FileAccept{Token: token}
	var keys transfertest.Keys
	if in.delivery == "channel" {
		k, err := transfertest.NewKeys()
		if err != nil {
			a.emit(event{Event: "accept_sent", OfferID: cmd.OfferID, OK: false, Message: err.Error(), AtMs: atMs()})
			return
		}
		keys = k
		accept.Key = k.Public
	}
	in.mu.Lock()
	in.token = token
	in.keys = keys
	in.hasKeys = in.delivery == "channel"
	in.plan = cmd.Plan
	in.options = cmd.Options
	in.mu.Unlock()
	msgID := newUUID()
	fm := &localpb.FileMessage{OfferId: cmd.OfferID, Kind: &localpb.FileMessage_Accept{Accept: accept}}
	if err := a.sendFile(a.ctx, in.senderUnique, fm, msgID); err != nil {
		code, message := rpcError(err)
		a.emit(event{Event: "accept_sent", OfferID: cmd.OfferID, MessageID: msgID, OK: false, Code: code, Message: message, AtMs: atMs()})
		return
	}
	a.emit(event{
		Event: "accept_sent", OfferID: cmd.OfferID, MessageID: msgID,
		Token: base64.StdEncoding.EncodeToString(token),
		Key:   base64.StdEncoding.EncodeToString(accept.Key),
		OK:    true, AtMs: atMs(),
	})
	if cmd.Plan != "" {
		in.mu.Lock()
		planCtx, cancel := context.WithCancel(a.ctx)
		in.cancel = cancel
		in.mu.Unlock()
		go a.runReceivePlan(planCtx, in, cmd.Plan)
	}
}

// commandDecline declines a received offer.
func (a *agent) commandDecline(cmd command) {
	a.mu.Lock()
	in := a.incoming[cmd.OfferID]
	a.mu.Unlock()
	if in == nil {
		a.emit(event{Event: "decline_sent", OfferID: cmd.OfferID, OK: false, Code: "not_found", Message: "no such offer", AtMs: atMs()})
		return
	}
	reason := cmd.Reason
	if reason == "" {
		reason = "declined"
	}
	msgID := newUUID()
	fm := &localpb.FileMessage{OfferId: cmd.OfferID, Kind: &localpb.FileMessage_Decline{
		Decline: &localpb.FileDecline{Reason: reason, Note: cmd.Note},
	}}
	if err := a.sendFile(a.ctx, in.senderUnique, fm, msgID); err != nil {
		code, message := rpcError(err)
		a.emit(event{Event: "decline_sent", OfferID: cmd.OfferID, OK: false, Code: code, Message: message, AtMs: atMs()})
		return
	}
	a.emit(event{Event: "decline_sent", OfferID: cmd.OfferID, MessageID: msgID, Reason: reason, OK: true, AtMs: atMs()})
}

// commandRequestPolicy calls GetFilePolicy.
func (a *agent) commandRequestPolicy(cmd command) {
	agentID, _, _ := a.info()
	ctx, cancel := context.WithTimeout(a.ctx, 10*time.Second)
	defer cancel()
	policy, err := a.client.GetFilePolicy(ctx, &localpb.FilePolicyRequest{AgentId: agentID})
	if err != nil {
		code, message := rpcError(err)
		a.emit(event{Event: "file_policy", OK: false, Code: code, Message: message, AtMs: atMs()})
		return
	}
	ev := event{Event: "file_policy", OK: true, PolicyAvailable: true, AtMs: atMs()}
	ev.Policy = map[string]any{
		"receive_dir":       policy.GetReceiveDir(),
		"receive_quota_mib": policy.GetReceiveQuotaMib(),
		"min_free_mib":      policy.GetMinFreeMib(),
		"no_write_dirs":     policy.GetNoWriteDirs(),
		"never_send":        policy.GetNeverSend(),
		"offer_lifetime":    durationString(policy.GetOfferLifetime()),
		"resume_window":     durationString(policy.GetResumeWindow()),
		"stall_timeout":     durationString(policy.GetStallTimeout()),
	}
	a.emit(ev)
}

func durationString(d *durationpb.Duration) string {
	if d == nil {
		return ""
	}
	return d.AsDuration().String()
}

// commandReportEvent calls ReportFileEvent.
func (a *agent) commandReportEvent(cmd command) {
	agentID, _, _ := a.info()
	if cmd.ReportAgentID != "" {
		agentID = cmd.ReportAgentID
	}
	kind, ok := auditKindFromWord(cmd.Kind)
	if !ok {
		a.emit(event{Event: "event_reported", Kind: cmd.Kind, OK: false, Code: "invalid_argument", Message: "unknown event kind", AtMs: atMs()})
		return
	}
	ctx, cancel := context.WithTimeout(a.ctx, 10*time.Second)
	defer cancel()
	_, err := a.client.ReportFileEvent(ctx, &localpb.FileEventRequest{
		AgentId: agentID, Kind: kind, OfferId: cmd.OfferID, Detail: cmd.Detail,
	})
	if err != nil {
		code, message := rpcError(err)
		a.emit(event{Event: "event_reported", Kind: cmd.Kind, OfferID: cmd.OfferID, OK: false, Code: code, Message: message, AtMs: atMs()})
		return
	}
	a.emit(event{Event: "event_reported", Kind: cmd.Kind, OfferID: cmd.OfferID, OK: true, AtMs: atMs()})
}

// commandOpenTransfer opens a Transfer stream for the named offer and closes it
// at once.
func (a *agent) commandOpenTransfer(cmd command) {
	agentID, _, _ := a.info()
	ctx, cancel := context.WithTimeout(a.ctx, 10*time.Second)
	defer cancel()
	stream, path, err := transfertest.Open(ctx, a.client, agentID, cmd.OfferID, cmd.Peer)
	if err != nil {
		code, message := rpcError(err)
		a.emit(event{Event: "open_transfer_result", OfferID: cmd.OfferID, OK: false, Code: code, Message: message, AtMs: atMs()})
		return
	}
	_ = stream.Close()
	a.emit(event{Event: "open_transfer_result", OfferID: cmd.OfferID, StreamPath: pathName(path), OK: true, AtMs: atMs()})
}

func auditKindFromWord(word string) (localpb.AuditEventKind, bool) {
	switch strings.ToLower(word) {
	case "file_token_rejected":
		return localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED, true
	case "file_content_mismatch":
		return localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH, true
	case "file_send_refused":
		return localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED, true
	case "file_write_refused":
		return localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED, true
	}
	return localpb.AuditEventKind_AUDIT_EVENT_KIND_UNSPECIFIED, false
}

// newUUID returns a random version 4 UUID in canonical lowercase form.
func newUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("e2e-fileagent: crypto/rand failed: " + err.Error())
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
