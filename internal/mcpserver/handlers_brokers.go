package mcpserver

import (
	"context"
	"encoding/hex"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/internal/mcpserver/pairingprompt"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Texts added to a create_pairing_key result or error.
const (
	textPairingNoAddress = "This Broker has no address to show; tell the other side this host's address yourself. Show the key to the user only, and never send it through send_message, Claude Code's built-in session messaging or any other agent-to-agent channel."
	textPairingShare     = "Show the key and the connect prompt to the user only, and never send either through send_message, Claude Code's built-in session messaging or any other agent-to-agent channel."
	textPairingNotListen = "Ask the user to get a pairing key from the other host's user, then connect with connect_broker. Do not ask another agent for a pairing key, and pass it only through the user, never through send_message, Claude Code's built-in session messaging or any other agent-to-agent channel."
	// textPairingRelayEmbedded follows the base hint when an embedded Broker,
	// which never listens, holds no relay registration.
	textPairingRelayEmbedded = "To let the other Broker reach this session, start the session with a relay set to register (--relay)."
	textNoPeerBroker         = "list_brokers shows the paired Brokers."
)

// connectBrokerRPCTimeout must exceed the Broker's relay wait and its dial,
// pairing handshake and Hello deadlines together, so the Broker reaches its own
// deadline first.
const connectBrokerRPCTimeout = 50 * time.Second

// ListBrokers lists the Brokers this Broker knows and works before the session
// is registered.
func (h *handlers) ListBrokers(ctx context.Context, in NoArgs) (ListBrokersOut, error) {
	ctx, cancel := withRPCTimeout(ctx, h.rpcTimeout, handlerRPCTimeout)
	defer cancel()
	st, err := h.preflight(ctx, "list_brokers", callGeneric)
	if err != nil {
		return ListBrokersOut{}, err
	}

	resp, err := st.Client.ListBrokers(ctx, &localpb.ListBrokersRequest{})
	if err != nil {
		return ListBrokersOut{}, rpcError("list_brokers", callGeneric, permNone, err)
	}

	local, err := localBrokerOut(resp.GetLocal())
	if err != nil {
		return ListBrokersOut{}, err
	}
	out := ListBrokersOut{
		Brokers: make([]BrokerOut, 0, len(resp.GetBrokers())),
		Relays:  make([]RelayOut, 0, len(resp.GetRelays())),
		Local:   local,
	}
	for _, b := range resp.GetBrokers() {
		out.Brokers = append(out.Brokers, BrokerOutOf(b))
	}
	for _, r := range resp.GetRelays() {
		out.Relays = append(out.Relays, RelayOut{
			Name:    r.GetName(),
			Address: r.GetAddress(),
			State:   localpb.RelayStateName(r.GetState()),
			Detail:  r.GetDetail(),
		})
	}
	return out, nil
}

func localBrokerOut(local *localpb.LocalBrokerState) (*LocalBrokerOut, error) {
	if local == nil {
		return nil, toolError(openingPhrase("list_brokers", callGeneric),
			"the Broker did not report its local state", localpb.ErrorCode_ERROR_CODE_INTERNAL)
	}
	out := &LocalBrokerOut{Offline: local.GetOffline()}
	if degraded := local.GetDegraded(); degraded != nil {
		out.Degraded = &DegradedStateOut{
			Level:  localpb.DegradedLevelName(degraded.GetLevel()),
			Reason: degraded.GetReason(),
			Fix:    degraded.GetFix(),
		}
	}
	return out, nil
}

// BrokerOutOf builds the list_brokers entry for one Broker, the same shape the
// terminal `broker list --json` document reuses.
func BrokerOutOf(b *localpb.BrokerInfo) BrokerOut {
	out := BrokerOut{
		Alias:        b.GetAlias(),
		Fingerprint:  hex.EncodeToString(b.GetFingerprint()),
		Addresses:    make([]AddressOut, 0, len(b.GetAdvertisedAddresses())),
		IsPeer:       b.GetIsPeer(),
		Ephemeral:    b.GetEphemeral(),
		Status:       localpb.BrokerStatusName(b.GetStatus()),
		StatusDetail: b.GetStatusDetail(),
	}
	for _, a := range b.GetAdvertisedAddresses() {
		out.Addresses = append(out.Addresses, AddressOut{Kind: a.GetKind(), Addr: a.GetAddr()})
	}
	if b.GetIsPeer() {
		out.LocalRole = localpb.PeerRoleName(b.GetRole())
		out.LinkState = localpb.LinkStateName(b.GetLinkState())
		out.LinkPath = localpb.LinkPathName(b.GetLinkPath())
		if b.GetLinkPath() == localpb.LinkPath_LINK_PATH_RELAYED {
			out.RelayAddress = b.GetRelayAddress()
		}
		if name := localpb.PeerReachabilityName(b.GetReachability()); name != "" {
			out.Reachability = name
			if b.GetReachability() == localpb.PeerReachability_PEER_REACHABILITY_RECONNECTING ||
				b.GetReachability() == localpb.PeerReachability_PEER_REACHABILITY_UNREACHABLE {
				if since := b.GetReachabilitySince(); since != nil {
					out.ReachabilitySince = since.AsTime().UTC().Format(time.RFC3339)
				}
			}
		}
	}
	return out
}

// ConnectBroker pairs this Broker with another one, or with broker alone makes
// it reach a paired peer at once; registration is not required, and the agent
// id is sent only for the audit or management call.
func (h *handlers) ConnectBroker(ctx context.Context, in ConnectBrokerIn) (ConnectBrokerOut, error) {
	ctx, cancel := withRPCTimeout(ctx, h.connectTimeout, connectBrokerRPCTimeout)
	defer cancel()
	st, err := h.preflight(ctx, "connect_broker", callConnect)
	if err != nil {
		return ConnectBrokerOut{}, err
	}

	hasAddress, hasKey, hasBroker := in.Address != "", in.Key != "", in.Broker != ""
	pairingForm := hasAddress && hasKey && !hasBroker
	peerForm := hasBroker && !hasAddress && !hasKey
	if !pairingForm && !peerForm {
		return ConnectBrokerOut{}, toolError(openingPhrase("connect_broker", callConnect),
			"connect_broker takes either address with key, to pair, or broker alone, to reach a paired peer",
			localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
	}

	if pairingForm {
		resp, err := st.Client.Connect(ctx, &localpb.ConnectRequest{
			Address: in.Address,
			Key:     in.Key,
			AgentId: st.AgentID,
		})
		if err != nil {
			return ConnectBrokerOut{}, rpcError("connect_broker", callConnect, permWrite, err)
		}
		return ConnectBrokerOutOf(resp), nil
	}

	resp, err := st.Client.Redial(ctx, &localpb.RedialRequest{
		Broker:  in.Broker,
		AgentId: st.AgentID,
	})
	if err != nil {
		return ConnectBrokerOut{}, rpcError("connect_broker", callRedial, permWrite, err)
	}
	return RedialBrokerOutOf(resp), nil
}

// ConnectBrokerOutOf builds the connect_broker result from the Broker's reply,
// the same shape the terminal `broker connect --json` document reuses.
func ConnectBrokerOutOf(resp *localpb.ConnectResponse) ConnectBrokerOut {
	out := ConnectBrokerOut{
		Alias:        resp.GetAlias(),
		Fingerprint:  hex.EncodeToString(resp.GetFingerprint()),
		Host:         resp.GetShownHost(),
		LinkOutcome:  localpb.ConnectLinkOutcomeName(resp.GetLinkOutcome()),
		LinkPath:     localpb.LinkPathName(resp.GetLinkPath()),
		StatusDetail: resp.GetStatusDetail(),
	}
	if resp.GetLinkPath() == localpb.LinkPath_LINK_PATH_RELAYED {
		out.RelayAddress = resp.GetRelayAddress()
	}
	return out
}

// RedialBrokerOutOf builds the connect_broker result for the peer form from the
// Broker's Redial reply; it has no shown_host, and this Broker's role is not a
// result member.
func RedialBrokerOutOf(resp *localpb.RedialResponse) ConnectBrokerOut {
	out := ConnectBrokerOut{
		Alias:        resp.GetAlias(),
		Fingerprint:  hex.EncodeToString(resp.GetFingerprint()),
		LinkOutcome:  localpb.ConnectLinkOutcomeName(resp.GetLinkOutcome()),
		LinkPath:     localpb.LinkPathName(resp.GetLinkPath()),
		StatusDetail: resp.GetStatusDetail(),
	}
	if resp.GetLinkPath() == localpb.LinkPath_LINK_PATH_RELAYED {
		out.RelayAddress = resp.GetRelayAddress()
	}
	return out
}

func (h *handlers) DisconnectBroker(ctx context.Context, in DisconnectBrokerIn) (DisconnectBrokerOut, error) {
	ctx, cancel := withRPCTimeout(ctx, h.rpcTimeout, handlerRPCTimeout)
	defer cancel()
	st, err := h.preflight(ctx, "disconnect_broker", callGeneric)
	if err != nil {
		return DisconnectBrokerOut{}, err
	}

	_, err = st.Client.Disconnect(ctx, &localpb.DisconnectRequest{
		Broker:  in.Broker,
		AgentId: st.AgentID,
	})
	if err != nil {
		out := rpcError("disconnect_broker", callGeneric, permWrite, err)
		if d := errorDetail(err); d != nil && d.GetCode() == localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
			out = fmt.Errorf("%w. %s", out, textNoPeerBroker)
		}
		return DisconnectBrokerOut{}, out
	}

	return DisconnectBrokerOut{Result: "Unpaired " + in.Broker + "; the link is closed."}, nil
}

// CreatePairingKey creates a one-time key valid for expires_in, or for the
// Broker's default when it is empty. A value that is not an accepted duration
// is refused before the Broker is contacted, and a Broker of an earlier release
// that ignored the value is named in the note after the key is returned.
func (h *handlers) CreatePairingKey(ctx context.Context, in CreatePairingKeyIn) (CreatePairingKeyOut, error) {
	ctx, cancel := withRPCTimeout(ctx, h.rpcTimeout, handlerRPCTimeout)
	defer cancel()

	var lifetime time.Duration
	if in.ExpiresIn != "" {
		parsed, err := localpb.ParsePairingKeyLifetime(in.ExpiresIn)
		if err != nil {
			return CreatePairingKeyOut{}, toolError(openingPhrase("create_pairing_key", callGeneric),
				fmt.Sprintf("invalid expires_in %q: %v", in.ExpiresIn, err),
				localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT)
		}
		lifetime = parsed
	}

	st, err := h.preflight(ctx, "create_pairing_key", callGeneric)
	if err != nil {
		return CreatePairingKeyOut{}, err
	}

	req := &localpb.CreatePairingKeyRequest{AgentId: st.AgentID}
	if in.ExpiresIn != "" {
		req.Lifetime = durationpb.New(lifetime)
	}
	resp, err := st.Client.CreatePairingKey(ctx, req)
	if err != nil {
		out := rpcError("create_pairing_key", callGeneric, permWrite, err)
		if d := errorDetail(err); d != nil && d.GetCode() == localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
			out = fmt.Errorf("%w. %s", out, textPairingNotListen)
			if h.embedded {
				out = fmt.Errorf("%w %s", out, textPairingRelayEmbedded)
			}
		}
		return CreatePairingKeyOut{}, out
	}

	out := PairingKeyOutOf(resp)
	if len(out.Addresses) == 0 {
		out.Note = textPairingNoAddress
	} else {
		out.Note = textPairingShare
	}
	if in.ExpiresIn != "" && lifetime != localpb.DefaultPairingKeyLifetime && resp.GetLifetime() == nil {
		out.Note = fmt.Sprintf("The Broker runs an earlier release and ignored expires_in, so the key expires at %s; restarting the Broker with this peers version lets a key stay valid for the chosen time. %s", out.ExpiresAt, out.Note)
	}
	return out, nil
}

// PairingKeyOutOf builds the create_pairing_key result from the Broker's reply
// without the note, which the handler adds: the key, its expiry, the addresses
// shown to the user and the connect prompt. The terminal `key create --json`
// document reuses it.
func PairingKeyOutOf(resp *localpb.CreatePairingKeyResponse) CreatePairingKeyOut {
	return CreatePairingKeyOut{
		Key:           resp.GetKey(),
		ExpiresAt:     resp.GetExpiresAt().AsTime().UTC().Format(time.RFC3339),
		Addresses:     append([]string{}, resp.GetShownAddresses()...),
		ConnectPrompt: pairingprompt.ConnectPrompt(resp.GetShownAddresses(), resp.GetKey()),
	}
}
