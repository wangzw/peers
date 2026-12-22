package termcmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// UnaryTimeout bounds a unary call to the Local service that has no deadline of
// its own, such as Hello, Status, config reads and writes, key creation, broker
// listing and disconnect. RunPeerConnect does not use it. The Audit stream has
// no overall deadline; it ends when the command is interrupted.
const UnaryTimeout = 10 * time.Second

// ErrDiagnosticsOnly reports that the Broker runs degraded with diagnostics
// only. Its status has already been written when RunStatus returns it; the
// status command exits with 1 without repeating the reason on standard error.
var ErrDiagnosticsOnly = errors.New("the Broker runs degraded with diagnostics only")

// ErrLinkNotEstablished reports that the link to the newly paired peer failed
// or is not up yet. The pairing result lines have already been written when
// RunPeerConnect returns it; the command exits with 1 without repeating the
// reason on standard error.
var ErrLinkNotEstablished = errors.New("the link to the new peer is not established")

// Role words accepted by RunPeerAdd and `peers broker add`.
const (
	peerRoleDialer   = "dialer"
	peerRoleAcceptor = "acceptor"
)

// Text for a Broker of an earlier release that answers Unimplemented to the
// card calls.
const (
	earlierReleaseExportCard = "the running Broker is of an earlier release and cannot export a broker card; update it with peers update and run the command again"
	earlierReleaseAddPeer    = "the running Broker is of an earlier release and cannot add a peer from a broker card; update it with peers update and run the command again"
)

// Dialer opens a client connection to the Broker on the selected socket. The
// production value checks the peer before gRPC uses the connection.
type Dialer = func() (*grpc.ClientConn, localpb.LocalClient, error)

// NewInProcessDialer returns a Dialer whose connections come from dial, the
// in-process dialer of an embedded Broker or a persistence directory service.
// gRPC dials lazily, so the returned Dialer builds the client and calls dial
// only when a call is made.
func NewInProcessDialer(dial func(context.Context) (net.Conn, error)) Dialer {
	return func() (*grpc.ClientConn, localpb.LocalClient, error) {
		cc, err := grpc.NewClient("passthrough:///embedded",
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithIdleTimeout(0),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return dial(ctx)
			}),
		)
		if err != nil {
			return nil, nil, err
		}
		return cc, localpb.NewLocalClient(cc), nil
	}
}

// Selector returns the socket path of a running Broker together with a function
// that opens a connection to it. It never starts a Broker.
type Selector func(ctx context.Context) (socketPath string, dial Dialer, err error)

// KeyDoc returns the one-sentence description of a configuration key, or the
// empty string for a key that has none. The terminal commands take it from
// their caller because this package does not depend on the config package.
type KeyDoc func(key string) string

// RunStatus connects to the selected Broker, checks that both ends speak the
// same local protocol version and writes the Broker status to w: the text lines
// by default, or one JSON document when asJSON is set. It returns
// ErrDiagnosticsOnly after writing the status when the Broker runs diagnostics
// only.
func RunStatus(ctx context.Context, sel Selector, w io.Writer, asJSON bool) error {
	client, level, closeConn, err := dial(ctx, sel)
	if err != nil {
		return err
	}
	defer closeConn()

	callCtx, cancel := context.WithTimeout(ctx, UnaryTimeout)
	defer cancel()

	resp, err := client.Status(callCtx, &localpb.StatusRequest{})
	if err != nil {
		return describedError(err)
	}
	if asJSON {
		if err := writeStatusDocument(w, level, resp); err != nil {
			return err
		}
	} else if err := WriteStatus(w, level, resp); err != nil {
		return err
	}
	if resp.GetDegraded().GetLevel() == localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY {
		return ErrDiagnosticsOnly
	}
	return nil
}

// RunAudit streams the audit log from the selected Broker to w, one line per
// event as it arrives. limit is passed to the server, where zero means no
// limit. Events written before a stream error stay in w. With asJSON it writes
// one streamed JSON document instead, in constant memory: nothing before the
// first event or a clean end, then every event as it arrives, and the closing
// brackets and newline only at a clean end.
func RunAudit(ctx context.Context, sel Selector, limit uint32, w io.Writer, asJSON bool) error {
	client, _, closeConn, err := dial(ctx, sel)
	if err != nil {
		return err
	}
	defer closeConn()

	stream, err := client.Audit(ctx, &localpb.AuditRequest{Limit: limit})
	if err != nil {
		return describedError(err)
	}
	if asJSON {
		return runAuditJSON(stream, w)
	}
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return describedError(err)
		}
		if err := WriteAuditEvent(w, ev); err != nil {
			return err
		}
	}
}

// RunConfigGet connects to the selected Broker and writes the requested
// configuration entries to w: the text form by default, with each key's
// description taken from doc, or with asJSON one JSON document of the entries
// sorted by key. An empty key asks for every entry.
func RunConfigGet(ctx context.Context, sel Selector, key string, w io.Writer, asJSON bool, doc KeyDoc) error {
	client, _, closeConn, err := dial(ctx, sel)
	if err != nil {
		return err
	}
	defer closeConn()

	callCtx, cancel := context.WithTimeout(ctx, UnaryTimeout)
	defer cancel()

	resp, err := client.GetConfig(callCtx, &localpb.GetConfigRequest{Key: key})
	if err != nil {
		return describedError(err)
	}
	if asJSON {
		return WriteJSON(w, configDocumentOf(resp.GetEntries()))
	}
	return WriteConfigEntries(w, resp.GetEntries(), doc)
}

// RunConfigSet connects to the selected Broker, sets one configuration value
// and writes the old and new values to w.
func RunConfigSet(ctx context.Context, sel Selector, key, value string, w io.Writer) error {
	client, level, socketPath, closeConn, err := dialPath(ctx, sel)
	if err != nil {
		return err
	}
	defer closeConn()

	callCtx, cancel := context.WithTimeout(ctx, UnaryTimeout)
	defer cancel()

	resp, err := client.SetConfig(callCtx, &localpb.SetConfigRequest{Key: key, Value: value})
	if err != nil {
		return describedError(err)
	}
	return writeConfigChange(w, brokerLabel{level: level, socketPath: socketPath}, key, resp.GetOldValue(), resp.GetNewValue())
}

// RunSetOnline connects to the selected Broker, sets broker.offline and
// reports the new state in one line, saying whether it changed.
func RunSetOnline(ctx context.Context, sel Selector, online bool, w io.Writer) error {
	client, level, socketPath, closeConn, err := dialPath(ctx, sel)
	if err != nil {
		return err
	}
	defer closeConn()

	callCtx, cancel := context.WithTimeout(ctx, UnaryTimeout)
	defer cancel()

	value := "true"
	if online {
		value = "false"
	}
	resp, err := client.SetConfig(callCtx, &localpb.SetConfigRequest{
		Key:   "broker.offline",
		Value: value,
	})
	if err != nil {
		return describedError(err)
	}
	changed := resp.GetOldValue().GetBoolValue() != resp.GetNewValue().GetBoolValue()
	_, err = fmt.Fprintln(w, brokerStateLine(brokerLabel{level: level, socketPath: socketPath}, online, changed))
	return err
}

func brokerStateLine(label brokerLabel, online, changed bool) string {
	state := "offline"
	if online {
		state = "online"
	}
	if !changed {
		return fmt.Sprintf("The %s was already %s; nothing changed.", label.phrase(), state)
	}
	return fmt.Sprintf("The %s is now %s.", label.phrase(), state)
}

// ParsePairingKeyLifetime parses a one-time key lifetime written as a Go
// duration and checks the bounds the local interface accepts. It returns the
// local interface's error unchanged, so a caller shows the same text.
func ParsePairingKeyLifetime(s string) (time.Duration, error) {
	return localpb.ParsePairingKeyLifetime(s)
}

// RunPairingKeyCreate connects to the selected Broker, creates a one-time
// pairing key valid for lifetime and writes the key, its expiry and the
// addresses to dial, or with asJSON one JSON document. A lifetime of zero leaves
// the choice to the Broker, which uses 10 minutes. A Broker of an earlier
// release ignores a chosen lifetime; when one other than the default was chosen
// and the reply carries none, the key is written as usual and an error says that
// the key expires at its reported time.
func RunPairingKeyCreate(ctx context.Context, sel Selector, lifetime time.Duration, w io.Writer, asJSON bool) error {
	client, level, socketPath, closeConn, err := dialPath(ctx, sel)
	if err != nil {
		return err
	}
	defer closeConn()

	callCtx, cancel := context.WithTimeout(ctx, UnaryTimeout)
	defer cancel()

	req := &localpb.CreatePairingKeyRequest{}
	if lifetime != 0 {
		req.Lifetime = durationpb.New(lifetime)
	}
	resp, err := client.CreatePairingKey(callCtx, req)
	if err != nil {
		return errors.New(pairingKeyErrorText(err))
	}
	if asJSON {
		out := mcpserver.PairingKeyOutOf(resp)
		doc := pairingKeyJSON{
			Format:         1,
			Level:          levelName(level),
			Key:            out.Key,
			ExpiresAt:      out.ExpiresAt,
			ShownAddresses: out.Addresses,
			ConnectPrompt:  out.ConnectPrompt,
		}
		if err := WriteJSON(w, doc); err != nil {
			return err
		}
	} else if err := writePairingKey(w, brokerLabel{level: level, socketPath: socketPath}, resp); err != nil {
		return err
	}
	if lifetime != 0 && lifetime != localpb.DefaultPairingKeyLifetime && resp.GetLifetime() == nil {
		return errors.New("the Broker runs an earlier release and ignored --expires-in, so the key expires at " +
			resp.GetExpiresAt().AsTime().UTC().Format(time.RFC3339) +
			"; restart the Broker with this peers version to choose how long a key stays valid")
	}
	return nil
}

// pairingKeyJSON is the `peers key create --json` document. It carries the
// create_pairing_key members except note, which is an instruction for a model.
type pairingKeyJSON struct {
	Format         int      `json:"format"`
	Level          string   `json:"level,omitempty"`
	Key            string   `json:"key"`
	ExpiresAt      string   `json:"expires_at"`
	ShownAddresses []string `json:"shown_addresses"`
	ConnectPrompt  string   `json:"connect_prompt,omitempty"`
}

func pairingKeyErrorText(err error) string {
	text := Describe(err)
	if errorCode(err) == localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		text += "; ask the other side to create a pairing key and pair from here with `peers broker connect`"
	}
	return text
}

// RunPeerList connects to the selected Broker and writes every other Broker it
// knows as a table, or with asJSON as one JSON document. When the Broker runs
// diagnostics only it writes nothing and returns the error naming peers-broker
// status.
func RunPeerList(ctx context.Context, sel Selector, w io.Writer, asJSON bool) error {
	client, _, closeConn, err := dial(ctx, sel)
	if err != nil {
		return err
	}
	defer closeConn()

	resp, err := listBrokers(ctx, client)
	if err != nil {
		if errorCode(err) == localpb.ErrorCode_ERROR_CODE_BROKER_DEGRADED {
			return errors.New(brokerDegradedListText)
		}
		return describedError(err)
	}
	if asJSON {
		return writeBrokerListJSON(w, resp.GetBrokers())
	}
	return WriteBrokerList(w, resp.GetBrokers())
}

// brokerListJSON is the `peers broker list --json` document. Each entry is the
// list_brokers entry unchanged, and the document says nothing about this Broker.
type brokerListJSON struct {
	Format  int                   `json:"format"`
	Brokers []mcpserver.BrokerOut `json:"brokers"`
}

func writeBrokerListJSON(w io.Writer, brokers []*localpb.BrokerInfo) error {
	doc := brokerListJSON{
		Format:  1,
		Brokers: make([]mcpserver.BrokerOut, 0, len(brokers)),
	}
	for _, b := range brokers {
		doc.Brokers = append(doc.Brokers, mcpserver.BrokerOutOf(b))
	}
	return WriteJSON(w, doc)
}

// RunPeerConnect connects to the selected Broker and pairs with the Broker at
// address. The result lines, or with asJSON the JSON document, go to w. The call
// is not bounded by UnaryTimeout: the Broker's pairing handshake has its own
// ten-second timeout, and its wait for the link is bounded too, so a deadline of
// the same length would cancel the call before the Broker could report either.
// It returns ErrLinkNotEstablished after writing the result when the reply says
// the link failed or is not up yet.
func RunPeerConnect(ctx context.Context, sel Selector, address, key string, w io.Writer, asJSON bool) error {
	client, level, socketPath, closeConn, err := dialPath(ctx, sel)
	if err != nil {
		return err
	}
	defer closeConn()

	resp, err := client.Connect(ctx, &localpb.ConnectRequest{
		Address: address,
		Key:     key,
	})
	if err != nil {
		return errors.New(Describe(err))
	}
	if asJSON {
		out := mcpserver.ConnectBrokerOutOf(resp)
		out.LinkOutcome = connectLinkOutcomeJSON(resp.GetLinkOutcome())
		out.LinkPath = linkPathJSON(resp.GetLinkPath())
		doc := brokerConnectJSON{Format: 1, Level: levelName(level), ConnectBrokerOut: out}
		if err := WriteJSON(w, doc); err != nil {
			return err
		}
	} else if err := writePairingResult(w, brokerLabel{level: level, socketPath: socketPath}, resp); err != nil {
		return err
	}
	switch resp.GetLinkOutcome() {
	case localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
		localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED:
		return ErrLinkNotEstablished
	}
	return nil
}

// RunPeerRedial connects to the selected Broker and makes it dial the paired
// peer named broker at once, whichever side's role. The result line, or with
// asJSON the JSON document, goes to w. The call is not bounded by UnaryTimeout,
// as RunPeerConnect's is not. It returns ErrLinkNotEstablished after writing
// the result when the reply says the link failed or is not up yet.
func RunPeerRedial(ctx context.Context, sel Selector, broker string, w io.Writer, asJSON bool) error {
	client, level, closeConn, err := dial(ctx, sel)
	if err != nil {
		return err
	}
	defer closeConn()

	resp, err := client.Redial(ctx, &localpb.RedialRequest{Broker: broker})
	if err != nil {
		if st, ok := status.FromError(err); ok && st.Code() == codes.Unimplemented {
			return errors.New("the running Broker is of an earlier release and cannot redial; update it with peers update and run the command again")
		}
		return errors.New(Describe(err))
	}
	if asJSON {
		out := mcpserver.RedialBrokerOutOf(resp)
		out.LinkOutcome = connectLinkOutcomeJSON(resp.GetLinkOutcome())
		out.LinkPath = linkPathJSON(resp.GetLinkPath())
		doc := brokerConnectJSON{Format: 1, Level: levelName(level), ConnectBrokerOut: out}
		if err := WriteJSON(w, doc); err != nil {
			return err
		}
	} else if err := WriteRedialResult(w, resp); err != nil {
		return err
	}
	switch resp.GetLinkOutcome() {
	case localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED,
		localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED:
		return ErrLinkNotEstablished
	}
	return nil
}

// brokerConnectJSON is the `peers broker connect --json` document: the
// connect_broker result with this Broker's level in front of it.
type brokerConnectJSON struct {
	Format int    `json:"format"`
	Level  string `json:"level,omitempty"`
	mcpserver.ConnectBrokerOut
}

// connectLinkOutcomeJSON is the document's link_outcome: the name of a known
// value, the decimal number of an unknown one, and empty for a value the Broker
// did not report.
func connectLinkOutcomeJSON(v localpb.ConnectLinkOutcome) string {
	if v == localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_UNSPECIFIED {
		return ""
	}
	if name := localpb.ConnectLinkOutcomeName(v); name != "" {
		return name
	}
	return fmt.Sprint(int32(v))
}

// linkPathJSON is the document's link_path, written the same way.
func linkPathJSON(v localpb.LinkPath) string {
	if v == localpb.LinkPath_LINK_PATH_UNSPECIFIED {
		return ""
	}
	if name := localpb.LinkPathName(v); name != "" {
		return name
	}
	return fmt.Sprint(int32(v))
}

// RunPeerDisconnect connects to the selected Broker, removes one paired Broker
// and writes the line naming it.
func RunPeerDisconnect(ctx context.Context, sel Selector, broker string, w io.Writer) error {
	client, level, socketPath, closeConn, err := dialPath(ctx, sel)
	if err != nil {
		return err
	}
	defer closeConn()

	callCtx, cancel := context.WithTimeout(ctx, UnaryTimeout)
	defer cancel()

	if _, err := client.Disconnect(callCtx, &localpb.DisconnectRequest{Broker: broker}); err != nil {
		return errors.New(disconnectErrorText(err))
	}
	_, err = fmt.Fprintf(w, "Unpaired the %s from %s.\n",
		brokerLabel{level: level, socketPath: socketPath}.phrase(), broker)
	return err
}

func disconnectErrorText(err error) string {
	text := Describe(err)
	if errorCode(err) == localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		text += "; `peers broker list` shows the paired Brokers"
	}
	return text
}

// RunCardExport connects to the selected Broker and writes this Broker's broker
// card to w as one line, or with asJSON as one JSON document. A Broker of an
// earlier release that does not implement ExportCard reports that it is of an
// earlier release and cannot export a broker card.
func RunCardExport(ctx context.Context, sel Selector, w io.Writer, asJSON bool) error {
	client, _, closeConn, err := dial(ctx, sel)
	if err != nil {
		return err
	}
	defer closeConn()

	callCtx, cancel := context.WithTimeout(ctx, UnaryTimeout)
	defer cancel()

	resp, err := client.ExportCard(callCtx, &localpb.ExportCardRequest{})
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			return errors.New(earlierReleaseExportCard)
		}
		return describedError(err)
	}
	if asJSON {
		return writeCardExportJSON(w, resp)
	}
	return WriteCardText(w, resp.GetCard())
}

// peerRole maps the role word dialer or acceptor to the local interface's
// PeerRole. Another word is an error sent to no Broker.
func peerRole(role string) (localpb.PeerRole, error) {
	switch role {
	case peerRoleDialer:
		return localpb.PeerRole_PEER_ROLE_DIALER, nil
	case peerRoleAcceptor:
		return localpb.PeerRole_PEER_ROLE_ACCEPTOR, nil
	default:
		return localpb.PeerRole_PEER_ROLE_UNSPECIFIED, fmt.Errorf("invalid role %q: want dialer or acceptor", role)
	}
}

// RunPeerAdd connects to the selected Broker, adds the Broker whose broker card
// text is card as a peer with role this side's role (dialer or acceptor), and
// writes the result lines to w, or with asJSON one JSON document. A role word
// other than dialer or acceptor is an error sent to no Broker. A refused card
// writes nothing to w and returns the Broker's reason.
func RunPeerAdd(ctx context.Context, sel Selector, card, role string, w io.Writer, asJSON bool) error {
	protoRole, err := peerRole(role)
	if err != nil {
		return err
	}
	client, level, socketPath, closeConn, err := dialPath(ctx, sel)
	if err != nil {
		return err
	}
	defer closeConn()

	callCtx, cancel := context.WithTimeout(ctx, UnaryTimeout)
	defer cancel()

	resp, err := client.AddPeer(callCtx, &localpb.AddPeerRequest{Card: card, Role: protoRole})
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			return errors.New(earlierReleaseAddPeer)
		}
		return describedError(err)
	}
	if asJSON {
		return writePeerAddJSON(w, resp, role)
	}
	broker := ""
	if role == peerRoleDialer {
		broker = brokerNameForAdd(ctx, client, resp)
	}
	return writePeerAdd(w, brokerLabel{level: level, socketPath: socketPath}, resp, role, broker)
}

// brokerNameForAdd returns the name the dialer's add line uses for the added
// peer: its alias when no other peer reports that alias, otherwise its 12-digit
// fingerprint prefix. A response without an alias or fingerprint yields the
// prefix of the fingerprint, empty when the response has none.
func brokerNameForAdd(ctx context.Context, client localpb.LocalClient, resp *localpb.AddPeerResponse) string {
	alias := resp.GetAlias()
	fp := strings.ToLower(resp.GetFingerprint())
	prefix := fp
	if len(prefix) > 12 {
		prefix = prefix[:12]
	}
	if alias == "" {
		return prefix
	}
	list, err := listBrokers(ctx, client)
	if err != nil {
		return alias
	}
	for _, b := range list.GetBrokers() {
		if !b.GetIsPeer() || b.GetAlias() != alias {
			continue
		}
		if fingerprintHex(b.GetFingerprint()) != fp {
			return prefix
		}
	}
	return alias
}

// PeerNames returns the completion candidates of a broker argument: an alias
// only when exactly one paired Broker reports it, and every paired Broker's full
// fingerprint. A Broker known through the directory but not paired contributes
// nothing; it writes nothing and leaves the meaning of a failure to the caller.
func PeerNames(ctx context.Context, sel Selector) ([]string, error) {
	client, _, closeConn, err := dial(ctx, sel)
	if err != nil {
		return nil, err
	}
	defer closeConn()

	resp, err := listBrokers(ctx, client)
	if err != nil {
		return nil, describedError(err)
	}
	aliasCount := make(map[string]int)
	for _, b := range resp.GetBrokers() {
		if b.GetIsPeer() && b.GetAlias() != "" {
			aliasCount[b.GetAlias()]++
		}
	}
	var names []string
	for _, b := range resp.GetBrokers() {
		if !b.GetIsPeer() {
			continue
		}
		if alias := b.GetAlias(); alias != "" && aliasCount[alias] == 1 {
			names = append(names, alias)
		}
		if fingerprint := fingerprintHex(b.GetFingerprint()); fingerprint != "" {
			names = append(names, fingerprint)
		}
	}
	return names, nil
}

func listBrokers(ctx context.Context, client localpb.LocalClient) (*localpb.ListBrokersResponse, error) {
	callCtx, cancel := context.WithTimeout(ctx, UnaryTimeout)
	defer cancel()
	return client.ListBrokers(callCtx, &localpb.ListBrokersRequest{})
}

func dial(ctx context.Context, sel Selector) (localpb.LocalClient, localpb.ServiceLevel, func(), error) {
	client, level, _, closeConn, err := dialPath(ctx, sel)
	return client, level, closeConn, err
}

// dialPath is dial with the socket path the selector returned, which names the
// persistence directory of an embedded Broker in a command's output.
func dialPath(ctx context.Context, sel Selector) (localpb.LocalClient, localpb.ServiceLevel, string, func(), error) {
	path, open, err := sel(ctx)
	if err != nil {
		// A NoPermissionError already names the socket and the permission in
		// a complete sentence, so it is returned as it is rather than wrapped.
		var denied *localclient.NoPermissionError
		if errors.As(err, &denied) {
			return nil, 0, "", nil, denied
		}
		return nil, 0, "", nil, fmt.Errorf("cannot reach the Broker: %w", err)
	}

	conn, client, err := open()
	if err != nil {
		return nil, 0, "", nil, describedError(err)
	}
	closeConn := func() { _ = conn.Close() }

	callCtx, cancel := context.WithTimeout(ctx, UnaryTimeout)
	defer cancel()

	res, err := localclient.Hello(callCtx, client)
	if err != nil {
		closeConn()
		if st, ok := status.FromError(err); ok && st.Code() == codes.Unavailable {
			return nil, 0, "", nil, fmt.Errorf("cannot reach the Broker at %s: %s", path, sanitizeText(st.Message()))
		}
		return nil, 0, "", nil, describedError(err)
	}
	if !res.Compatible {
		closeConn()
		if res.Refusal != "" {
			return nil, 0, "", nil, errors.New(versionMismatchText(res.Refusal))
		}
		return nil, 0, "", nil, &VersionMismatchError{Broker: res.BrokerVersion, Client: localpb.ProtocolVersion}
	}
	return client, res.Level, path, closeConn, nil
}
