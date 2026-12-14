// Command e2e-fileagent is the end-to-end file-transfer test adapter. It
// registers one or more agents on a Broker through localpb directly, offers and
// answers file messages itself, and speaks the Transfer stream with
// internal/testkit/transfertest following a plan per offer. Commands arrive as
// one JSON object per line on stdin and events go out as one JSON object per
// line on stdout.
//
// Connection: the --socket flag names the Broker local socket, and --system
// marks it a system Broker (without --socket it selects /run/peers/broker.sock
// as the system socket). Without either the program selects the Broker the way
// any local client does.
//
// Commands:
//
//	register {agent, name, stable_id?, topics?, ...}: registers one agent and
//	  joins its topics, emitting registered.
//	join_topic {agent, topic}: joins a topic, emitting joined.
//	offer {agent, to, file_name, size, sha256, delivery?, media_type?, path?,
//	  real_path?, path_type?, mode?, owner_uid?, owner_name?, modified?, note?,
//	  expires_in_ms?, source?, data_base64?, data?, path_bytes?,
//	  real_path_bytes?, name_bytes?, key_base64?, raw?, omit_owner?, plan?,
//	  options?}: sends a file offer with a canonical message id, emitting
//	  offer_sent. For a channel offer the agent draws its X25519 key pair and
//	  offers its public key. With raw true the offer carries the given values
//	  verbatim, without filling empty or zero members, and key_base64 supplies
//	  the channel key bytes instead of drawing a key; omit_owner leaves the
//	  owner absent. The sending plan starts when the receiver's accept
//	  delivery arrives.
//	offer_batch {agent, to, count, ...same offer fields...}: sends count
//	  offers with fresh ids, emitting offers_sent with the ids, made and failed
//	  counts and the failures.
//	accept {agent, offer_id, token?, plan?, options?}: answers a received
//	  offer with an accept (drawing a token unless token gives base64 standard
//	  bytes, and a receiver X25519 key pair for a channel offer), emitting
//	  accept_sent, then runs the receiving plan.
//	decline {agent, offer_id, reason?, note?}: sends a decline, emitting
//	  decline_sent.
//	request_policy {agent}: calls GetFilePolicy, emitting file_policy.
//	report_event {agent, kind, offer_id?, detail?, report_agent_id?}: calls
//	  ReportFileEvent, emitting event_reported. report_agent_id overrides the
//	  agent id the report names.
//	open_transfer {agent, offer_id, peer}: opens a Transfer stream for offer_id
//	  to peer and reports open_transfer_result, closing the stream at once.
//	release {agent, offer_id}: releases a sending plan paused before its extra
//	  block, emitting plan_released.
//
// Sending plans (offer field "plan", options under "options"):
//
//	inline_honest: sends the offered bytes inline.
//	wrong_token_inline: sends the inline content with a token that is not the
//	  receiver's.
//	inline_plus_one, inline_minus_one, inline_bad_digest: sends one byte more,
//	  one fewer, or the offered size with one byte changed inline.
//	channel_honest: opens a Transfer stream, exchanges Start and Ready, sends
//	  the file in 64 KiB blocks, then End, and waits for the result.
//	corrupt_sealed_data: opens a channel connection and sends one Data record
//	  whose sealed ciphertext has one byte flipped.
//	one_byte_more, one_byte_fewer, another_digest: sends channel content one
//	  byte more or fewer than offered, or the offered size with one byte
//	  changed.
//	wrong_token_connection: starts a connection presenting a wrong token.
//	start_other_offer {other_offer_id}: starts its accepted offer's connection
//	  naming other_offer_id with a wrong token.
//	pieces_of_one, empty_piece: sends one piece of one byte or an empty piece.
//	one_past_size: sends valid pieces covering the offered size and then one
//	  more block at offset size; pause_before_extra waits for the full-size Ack
//	  and a release command before the extra block.
//	stall_1mib: sends 1 MiB and keeps the connection open without sending more.
//	rate_8kib: sends one 64 KiB block every 8 seconds (8 KiB/s).
//	pieces_64k_every_8s: sends 64 KiB blocks every 8 seconds, reporting each
//	  piece's send and each acknowledgement's arrival time.
//	nothing_after_accept: sends nothing after the accept.
//	connection_every_20s_no_token: opens a connection every 20 seconds whose
//	  Start presents no token.
//	drop_reopen_20s: sends 1 MiB, then drops and reopens the connection every
//	  20 seconds without sending more.
//	idle_after_start: exchanges Start and Ready and then sends nothing.
//	record_incoming {duration_ms?}: exchanges Start and Ready and records how
//	  many bytes arrive from the receiving side in each second; a stream that
//	  ends before the duration fails connection_lost.
//
// Receiving plans (accept field "plan"):
//
//	no_open: accepts and opens no Transfer stream.
//	no_start: accepts, opens a Transfer stream, takes each Start and answers
//	  nothing, reopening after a drop.
//	record: takes the transfer and records every verified byte it opens.
//	honest: receives to completion, acknowledging and answering Done.
//	stop_ack: takes data on an open connection without acknowledging or Done.
//	slow_8kib: takes 6400 KiB at 8 KiB/s, acknowledging as the protocol allows.
//	ack_unsent, ack_regress, ack_every_piece, ack_resume0_after_8mib: sends the
//	  acknowledgements REQ-file-transfer-110 refuses.
//	drop_after_ack_1mib, drop_after_unacked_30mib: drops each connection after
//	  taking that many bytes, acknowledging the first and none of the second.
//	drop_reopen_20s: takes 1 MiB, acknowledges it, then drops and reopens every
//	  20 seconds without verifying more.
//	write_fast {duration_ms?}: exchanges Start and Ready, then sends records
//	  toward the sender as fast as it can, failing connection_lost if it cannot.
//	abort_token_text {detail?}: ends the connection with a clear token_rejected
//	  Abort carrying its own detail text.
//	idle_after_start: exchanges Start and Ready and then sends nothing.
//
// Events: registered, joined, offer, offer_sent, offers_sent, accept_sent,
// accepted, decline_sent, declined, content, result, result_sent, file_policy,
// event_reported, stream_opened, stream_ended, ready, piece_sent, data_sent,
// ack, plan_paused, plan_released, plan_waiting, plan_done, error. Timing events carry at_ms,
// milliseconds since the process started, and at_unix_ms, the wall clock in
// milliseconds when the event was emitted.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

var processStart = time.Now()

// atMs returns the milliseconds since process start.
func atMs() int64 { return time.Since(processStart).Milliseconds() }

// emitter serializes event writes.
type emitter struct {
	mu  sync.Mutex
	enc *json.Encoder
}

func newEmitter(w io.Writer) *emitter {
	e := &emitter{enc: json.NewEncoder(w)}
	e.enc.SetEscapeHTML(false)
	return e
}

func (e *emitter) emit(ev event) {
	if ev.AtMs != 0 && ev.AtUnixMs == 0 {
		ev.AtUnixMs = time.Now().UnixMilli()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	_ = e.enc.Encode(ev)
}

// event is one output line. Timing events carry AtMs, milliseconds since the
// process started.
type event struct {
	Event         string `json:"event"`
	Agent         string `json:"agent,omitempty"`
	AgentID       string `json:"agent_id,omitempty"`
	Address       string `json:"address,omitempty"`
	UniqueAddress string `json:"unique_address,omitempty"`
	OfferID       string `json:"offer_id,omitempty"`
	Plan          string `json:"plan,omitempty"`
	AtMs          int64  `json:"at_ms,omitempty"`
	AtUnixMs      int64  `json:"at_unix_ms,omitempty"`
	OK            bool   `json:"ok"`
	Code          string `json:"code,omitempty"`
	Message       string `json:"message,omitempty"`

	MessageID           string `json:"message_id,omitempty"`
	Sender              string `json:"sender,omitempty"`
	SenderUniqueAddress string `json:"sender_unique_address,omitempty"`
	SenderAllowed       bool   `json:"sender_allowed,omitempty"`
	FileName            string `json:"file_name,omitempty"`
	Path                string `json:"path,omitempty"`
	RealPath            string `json:"real_path,omitempty"`
	PathType            string `json:"path_type,omitempty"`
	Mode                uint32 `json:"mode,omitempty"`
	OwnerUID            uint32 `json:"owner_uid,omitempty"`
	OwnerName           string `json:"owner_name,omitempty"`
	Modified            string `json:"modified,omitempty"`
	Delivery            string `json:"delivery,omitempty"`
	MediaType           string `json:"media_type,omitempty"`
	Note                string `json:"note,omitempty"`
	Size                uint64 `json:"size,omitempty"`
	SHA256              string `json:"sha256,omitempty"`
	ExpiresInMs         uint64 `json:"expires_in_ms,omitempty"`
	Token               string `json:"token,omitempty"`
	Key                 string `json:"key,omitempty"`
	Outcome             string `json:"outcome,omitempty"`
	Reason              string `json:"reason,omitempty"`
	Bytes               uint64 `json:"bytes"`
	SecurityWarning     bool   `json:"security_warning,omitempty"`
	Offset              uint64 `json:"offset"`

	StreamPath  string `json:"stream_path,omitempty"`
	StreamError string `json:"stream_error,omitempty"`
	Resume      uint64 `json:"resume,omitempty"`

	TokenMatch  bool `json:"token_match,omitempty"`
	SizeMatch   bool `json:"size_match,omitempty"`
	DigestMatch bool `json:"digest_match,omitempty"`

	ReceivedBytes   uint64         `json:"received_bytes,omitempty"`
	ReceivedSHA256  string         `json:"received_sha256,omitempty"`
	ArrivalsPerSec  []int64        `json:"arrivals_per_second,omitempty"`
	Connections     int            `json:"connections,omitempty"`
	Acks            int            `json:"acks,omitempty"`
	ElapsedMs       int64          `json:"elapsed_ms,omitempty"`
	Offers          []string       `json:"offers,omitempty"`
	Made            int            `json:"made,omitempty"`
	Failed          int            `json:"failed,omitempty"`
	Failures        []failureEntry `json:"failures,omitempty"`
	Codes           map[string]int `json:"codes,omitempty"`
	Topics          []string       `json:"topics,omitempty"`
	Policy          map[string]any `json:"policy,omitempty"`
	Kind            string         `json:"kind,omitempty"`
	Detail          string         `json:"detail,omitempty"`
	Evidence        string         `json:"evidence,omitempty"`
	Pieces          int            `json:"pieces,omitempty"`
	LastAck         uint64         `json:"last_ack,omitempty"`
	RequestDetail   string         `json:"request_detail,omitempty"`
	PolicyAvailable bool           `json:"policy_available,omitempty"`
}

type failureEntry struct {
	OfferID string `json:"offer_id"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

// command is one input line.
type command struct {
	Cmd         string         `json:"cmd"`
	Agent       string         `json:"agent"`
	Name        string         `json:"name"`
	StableID    string         `json:"stable_id"`
	Topics      []string       `json:"topics"`
	Topic       string         `json:"topic"`
	Public      bool           `json:"public"`
	Description string         `json:"description"`
	To          string         `json:"to"`
	OfferID     string         `json:"offer_id"`
	MessageID   string         `json:"message_id"`
	Token       string         `json:"token"`
	Plan        string         `json:"plan"`
	Options     map[string]any `json:"options"`

	FileName      string `json:"file_name"`
	Path          string `json:"path"`
	RealPath      string `json:"real_path"`
	PathType      string `json:"path_type"`
	Size          uint64 `json:"size"`
	SHA256        string `json:"sha256"`
	Mode          uint32 `json:"mode"`
	OwnerUID      uint32 `json:"owner_uid"`
	OwnerName     string `json:"owner_name"`
	Modified      string `json:"modified"`
	Delivery      string `json:"delivery"`
	MediaType     string `json:"media_type"`
	Note          string `json:"note"`
	ExpiresInMs   uint64 `json:"expires_in_ms"`
	Source        string `json:"source"`
	DataBase64    string `json:"data_base64"`
	Data          string `json:"data"`
	PathBytes     string `json:"path_bytes"`
	RealPathBytes string `json:"real_path_bytes"`
	NameBytes     string `json:"name_bytes"`
	KeyBase64     string `json:"key_base64"`
	Raw           bool   `json:"raw"`
	OmitOwner     bool   `json:"omit_owner"`
	Count         int    `json:"count"`

	Kind            string `json:"kind"`
	Detail          string `json:"detail"`
	Peer            string `json:"peer"`
	ReportAgentID   string `json:"report_agent_id"`
	Outcome         string `json:"outcome"`
	Reason          string `json:"reason"`
	Bytes           uint64 `json:"bytes"`
	SecurityWarning bool   `json:"security_warning"`
}

func optString(opts map[string]any, key string) string {
	if opts == nil {
		return ""
	}
	v, _ := opts[key].(string)
	return v
}

func optInt(opts map[string]any, key string, def int) int {
	if opts == nil {
		return def
	}
	switch v := opts[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case json.Number:
		if n, err := v.Int64(); err == nil {
			return int(n)
		}
	}
	return def
}

func optBool(opts map[string]any, key string) bool {
	if opts == nil {
		return false
	}
	v, _ := opts[key].(bool)
	return v
}

// driver holds the connection and the registered agents.
type driver struct {
	out    *emitter
	socket string
	system bool

	mu     sync.Mutex
	conn   *localclient.Conn
	agents map[string]*agent
	ctx    context.Context
	cancel context.CancelFunc
}

func main() {
	socket := flag.String("socket", "", "the Broker local socket to use instead of selecting one")
	system := flag.Bool("system", false, "use the system Broker socket")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	d := &driver{
		out:    newEmitter(os.Stdout),
		socket: *socket,
		system: *system,
		agents: map[string]*agent{},
		ctx:    ctx,
		cancel: cancel,
	}
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64<<10), 32<<20)
	for scanner.Scan() {
		d.handleLine(scanner.Bytes())
	}
	if err := scanner.Err(); err != nil {
		d.out.emit(event{Event: "error", Message: "reading a command: " + err.Error(), AtMs: atMs()})
	}
	d.close()
}

func (d *driver) handleLine(line []byte) {
	var cmd command
	if err := json.Unmarshal(line, &cmd); err != nil {
		d.out.emit(event{Event: "error", Message: "decoding a command: " + err.Error(), AtMs: atMs()})
		return
	}
	if err := d.handle(cmd); err != nil {
		d.out.emit(event{Event: "error", Agent: cmd.Agent, Message: err.Error(), AtMs: atMs()})
	}
}

func (d *driver) close() {
	d.cancel()
	d.mu.Lock()
	conn := d.conn
	agents := make([]*agent, 0, len(d.agents))
	for _, a := range d.agents {
		agents = append(agents, a)
	}
	d.mu.Unlock()
	for _, a := range agents {
		a.close()
	}
	if conn != nil {
		_ = conn.CC.Close()
	}
}

// connection returns the shared Broker connection, dialing it on first use.
func (d *driver) connection() (*localclient.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.conn != nil {
		return d.conn, nil
	}
	var connector *localclient.Connector
	if d.socket != "" || d.system {
		path := d.socket
		if path == "" {
			path = "/run/peers/broker.sock"
		}
		kind := localclient.KindUser
		if d.system {
			kind = localclient.KindSystem
		}
		connector = localclient.NewConnectorWith(localclient.ConnectorOptions{
			Target: &localclient.Target{Path: path, Kind: kind},
			Caller: "e2e-fileagent",
		})
	} else {
		connector = localclient.NewConnectorWith(localclient.ConnectorOptions{Caller: "e2e-fileagent"})
	}
	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for {
		ctx, cancel := context.WithTimeout(d.ctx, 5*time.Second)
		conn, err := connector.Connect(ctx)
		cancel()
		if err == nil {
			d.conn = conn
			return conn, nil
		}
		lastErr = err
		if time.Now().After(deadline) || d.ctx.Err() != nil {
			return nil, fmt.Errorf("connecting to the Broker: %v", lastErr)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (d *driver) agent(key string) (*agent, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	a := d.agents[key]
	if a == nil {
		return nil, fmt.Errorf("no agent is registered under %q", key)
	}
	return a, nil
}

func (d *driver) handle(cmd command) error {
	switch cmd.Cmd {
	case "register":
		conn, err := d.connection()
		if err != nil {
			return err
		}
		a, err := newAgent(d, cmd.Agent, conn)
		if err != nil {
			return err
		}
		d.mu.Lock()
		if d.agents[cmd.Agent] != nil {
			d.mu.Unlock()
			return fmt.Errorf("an agent is already registered under %q", cmd.Agent)
		}
		d.agents[cmd.Agent] = a
		d.mu.Unlock()
		if err := a.register(cmd); err != nil {
			return err
		}
		return nil
	case "join_topic":
		a, err := d.agent(cmd.Agent)
		if err != nil {
			return err
		}
		return a.joinTopic(cmd.Topic, cmd.Public, cmd.Description)
	case "offer":
		a, err := d.agent(cmd.Agent)
		if err != nil {
			return err
		}
		a.commandOffer(cmd)
		return nil
	case "offer_batch":
		a, err := d.agent(cmd.Agent)
		if err != nil {
			return err
		}
		a.commandOfferBatch(cmd)
		return nil
	case "accept":
		a, err := d.agent(cmd.Agent)
		if err != nil {
			return err
		}
		a.commandAccept(cmd)
		return nil
	case "decline":
		a, err := d.agent(cmd.Agent)
		if err != nil {
			return err
		}
		a.commandDecline(cmd)
		return nil
	case "request_policy":
		a, err := d.agent(cmd.Agent)
		if err != nil {
			return err
		}
		a.commandRequestPolicy(cmd)
		return nil
	case "report_event":
		a, err := d.agent(cmd.Agent)
		if err != nil {
			return err
		}
		a.commandReportEvent(cmd)
		return nil
	case "open_transfer":
		a, err := d.agent(cmd.Agent)
		if err != nil {
			return err
		}
		a.commandOpenTransfer(cmd)
		return nil
	case "release":
		a, err := d.agent(cmd.Agent)
		if err != nil {
			return err
		}
		a.commandRelease(cmd)
		return nil
	default:
		return fmt.Errorf("unknown command %q", cmd.Cmd)
	}
}

// rpcError returns the product error code word and message of err, or an empty
// code for a gRPC-level failure.
func rpcError(err error) (string, string) {
	if err == nil {
		return "", ""
	}
	message := strings.TrimSpace(err.Error())
	if detail := errorDetail(err); detail != nil {
		return errorCodeWord(detail.GetCode()), detail.GetMessage()
	}
	return "", message
}

func errorCodeWord(code localpb.ErrorCode) string {
	return strings.ToLower(strings.TrimPrefix(code.String(), "ERROR_CODE_"))
}

func errorDetail(err error) *localpb.ErrorDetail {
	st, ok := status.FromError(err)
	if !ok {
		return nil
	}
	for _, detail := range st.Details() {
		if ed, ok := detail.(*localpb.ErrorDetail); ok {
			return ed
		}
	}
	return nil
}
