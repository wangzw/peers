package pairing

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing/pairingpb"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"google.golang.org/protobuf/proto"
)

const (
	handshakeTimeout = 10 * time.Second

	nonceLength     = 32
	lookupTagLength = 8
	proofLength     = sha256.Size
)

// Connect pairs with the Broker at address using key and commits the peer.
// address is a direct address, a relay address, or either inside the
// "host(name)" form. The handshake has a ten-second deadline that starts after
// the dial and ends in a *PairingError with ReasonTimeout. shownHost is the
// display-only host name from the "host(name)" form. It returns ErrNotOpen,
// ErrInvalidAddress, ErrPeerUnreachable, ErrProtocol, ErrStore, link's ErrClosed,
// the ctx error or a *PairingError, and leaves the connection to link on success.
// At a checked address the transport checks inside the TLS handshake that the
// endpoint presents the fingerprint of a card held for it; a mismatch there is a
// *PairingError with ReasonCardMismatch. A failed dial returns an error that
// matches ErrPeerUnreachable and wraps the dial error, so errors.As reaches the
// error the transport reported. An *EndpointMismatchError from a relay address
// is returned unchanged.
func (p *Pairing) Connect(ctx context.Context, address, key string) (Peer, string, error) {
	if !p.handshakeReady() {
		return Peer{}, "", ErrNotOpen
	}
	dialAddr, shownHost, err := parseConnectAddress(address)
	if err != nil {
		return Peer{}, "", err
	}
	if !isRelayAddress(dialAddr) {
		if host, _, splitErr := net.SplitHostPort(dialAddr); splitErr == nil && nonCanonicalNumericHost(host) {
			return Peer{}, "", ErrInvalidAddress
		}
	}
	// The cards held for a globally unique address are the expectation the
	// endpoint must meet; the lookup happens before the dial and is skipped for
	// every other address. The transport checks the fingerprints inside the TLS
	// handshake.
	expected := p.heldCards(dialAddr)
	expect := cardFingerprints(expected)
	ownAlias, err := p.alias()
	if err != nil {
		return Peer{}, "", err
	}
	advertised, err := p.settings.Advertised()
	if err != nil {
		return Peer{}, "", fmt.Errorf("%w: %v", ErrStore, err)
	}
	ni, err := p.nonce()
	if err != nil {
		return Peer{}, "", err
	}
	hint := computeHint([]byte(key), ni, p.identity.fingerprint())

	var result Peer
	err = p.transport.PairDial(ctx, dialAddr, expect, func(conn PairConn) error {
		// The handshake deadline starts after the dial; link's dial timeout
		// has already bounded the connect.
		runCtx, cancel := withClockTimeout(ctx, p.clock, handshakeTimeout)
		defer cancel()

		peer, err := p.runInitiator(runCtx, ctx, conn, key, ni, hint, ownAlias, advertised, dialAddr)
		if err != nil {
			return err
		}
		result = peer
		return nil
	})
	if err != nil {
		var mismatch *EndpointMismatchError
		switch {
		case errors.Is(err, ErrDialFailed):
			// A canceled dial is the caller's cancellation: link reports every
			// dial failure as ErrDialFailed, so cancellation is read from ctx.Err().
			if ctxErr := ctx.Err(); ctxErr != nil {
				return Peer{}, "", ctxErr
			}
			return Peer{}, "", fmt.Errorf("%w: %w", ErrPeerUnreachable, err)
		case errors.As(err, &mismatch):
			// The transport checks the expectation inside the TLS handshake. A
			// direct mismatch is the card check, reported exactly as before; a
			// relay mismatch is a distinct reason for the caller to map.
			switch {
			case mismatch.Relay != "":
				return Peer{}, "", err
			case len(expected) == 0:
				return Peer{}, "", fmt.Errorf("%w: %v", ErrProtocol, err)
			default:
				return Peer{}, "", cardMismatchError(dialAddr, mismatch.Presented, expected)
			}
		case errors.Is(err, context.DeadlineExceeded):
			return Peer{}, "", &PairingError{Reason: ReasonTimeout, Detail: "handshake timed out"}
		default:
			return Peer{}, "", err
		}
	}
	return result, shownHost, nil
}

// runInitiator withholds the initiator's alias and advertised address list
// until the responder proof verifies: both travel only in PairConfirm, sent
// after that check.
func (p *Pairing) runInitiator(runCtx, parent context.Context, conn PairConn, key string, ni, hint []byte, ownAlias string, ownAdvertised []config.AdvertisedAddr, dialAddr string) (Peer, error) {
	acceptorFP := conn.PeerFingerprint()
	acceptorPub := conn.PeerPublicKey()
	if len(acceptorPub) != 32 || FingerprintOf(acceptorPub) != acceptorFP {
		return closeAndFail(conn, &PairingError{Reason: ReasonVerificationFailed, Detail: "peer certificate does not match its fingerprint"})
	}

	request := &pairingpb.PairRequest{
		InitiatorNonce:  ni,
		LookupTag:       hint,
		ProtocolVersion: conn.ProtocolVersion(),
	}
	if err := sendMessage(runCtx, conn, kindPairRequest, request); err != nil {
		return Peer{}, p.initiatorFrameError(conn, parent, runCtx, err)
	}

	kind, payload, err := conn.Receive(runCtx)
	if err != nil {
		return Peer{}, p.initiatorFrameError(conn, parent, runCtx, err)
	}
	if kind == kindPairReject {
		return closeAndFail(conn, rejectError(payload))
	}
	if kind != kindPairChallenge {
		return closeAndFail(conn, fmt.Errorf("%w: expected PairChallenge, got frame %d", ErrProtocol, kind))
	}
	var challenge pairingpb.PairChallenge
	if err := proto.Unmarshal(payload, &challenge); err != nil {
		return closeAndFail(conn, fmt.Errorf("%w: cannot decode PairChallenge: %v", ErrProtocol, err))
	}
	nr := challenge.GetResponderNonce()
	if len(nr) != nonceLength || len(challenge.GetProof()) != proofLength {
		return closeAndFail(conn, fmt.Errorf("%w: PairChallenge has a malformed nonce or proof", ErrProtocol))
	}

	want := responderProof([]byte(key), ni, nr, acceptorFP, p.identity.fingerprint())
	if !hmac.Equal(want, challenge.GetProof()) {
		return closeAndFail(conn, &PairingError{Reason: ReasonVerificationFailed, Detail: "responder proof did not verify"})
	}

	proof := initiatorProof([]byte(key), ni, nr, p.identity.fingerprint(), acceptorFP)
	confirm := &pairingpb.PairConfirm{
		Proof:               proof,
		InitiatorAlias:      ownAlias,
		Ephemeral:           p.settings.Ephemeral(),
		AdvertisedAddresses: advertisedToPB(ownAdvertised),
	}
	if err := sendMessage(runCtx, conn, kindPairConfirm, confirm); err != nil {
		return Peer{}, p.initiatorFrameError(conn, parent, runCtx, err)
	}

	kind, payload, err = conn.Receive(runCtx)
	if err != nil {
		return Peer{}, p.initiatorFrameError(conn, parent, runCtx, err)
	}
	switch kind {
	case kindPairReject:
		return closeAndFail(conn, rejectError(payload))
	case kindPairDone:
	default:
		return closeAndFail(conn, fmt.Errorf("%w: expected PairDone, got frame %d", ErrProtocol, kind))
	}

	advertised := advertisedFromPB(challenge.GetAdvertisedAddresses())
	entry := p.dialerEntry(acceptorFP, acceptorPub, challenge.GetResponderAlias(), dialAddr, advertised, challenge.GetEphemeral())
	obsErr := p.prepareObservedWrite()
	committed, replaced, err := p.peers.putCommittedWith(entry, obsErr)
	if err != nil {
		return closeAndFail(conn, err)
	}
	if replaced {
		p.transport.Drop(acceptorFP)
	}
	// A list refused in PairChallenge is marked and audited only once the pairing
	// commits; a failed pairing leaves no mark and writes nothing. The record
	// names the committed alias from the entry, not a later table lookup: an
	// Unpair may remove the entry before this line.
	if entry.refused {
		auditAddressListRefused(p.settings, p.clock.Now(), acceptorFP, displayAliasFor(acceptorFP, entry.obs.alias))
	}
	return committed.toPeer(), nil
}

// heldCards returns the cards this Broker holds for dialAddr when the card
// check covers it, and nil otherwise. The index is copied under its own lock
// and then called with no lock held, because it takes its own lock and may call
// back into pairing.
func (p *Pairing) heldCards(dialAddr string) []CardRef {
	ix := p.cardIndex()
	if ix == nil || !checkedPairingAddress(dialAddr) {
		return nil
	}
	return ix.CardsByAddress(CanonicalAddress(dialAddr))
}

// cardFingerprints returns the fingerprints of cards in their order, the
// expectation handed to the transport. No cards means no expectation.
func cardFingerprints(cards []CardRef) []Fingerprint {
	if len(cards) == 0 {
		return nil
	}
	out := make([]Fingerprint, len(cards))
	for i, c := range cards {
		out[i] = c.Fingerprint
	}
	return out
}

// cardMismatchError names the presented fingerprint and every card held for
// address. address is the dialed address as the caller spelled it.
func cardMismatchError(address string, presented Fingerprint, cards []CardRef) *PairingError {
	var b strings.Builder
	b.WriteString("the Broker at ")
	b.WriteString(address)
	b.WriteString(" presented fingerprint ")
	b.WriteString(presented.String())
	b.WriteString(", which matches no card this Broker holds for that address; cards held for it: ")
	for i, c := range cards {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(c.Alias)
		b.WriteString(" (")
		b.WriteString(c.Fingerprint.String())
		b.WriteString(")")
	}
	b.WriteString("; a card is reported by its publisher and stays valid until 7 days after its publisher last renewed it, so pairing with this address succeeds once this Broker holds the card of the Broker at that address or once these cards expire")
	return &PairingError{
		Reason:    ReasonCardMismatch,
		Detail:    b.String(),
		Presented: presented,
		Cards:     append([]CardRef(nil), cards...),
	}
}

// Accept runs the acceptor side of a pairing handshake over conn, which link
// hands over when the first frame is a PairRequest. It has a ten-second
// deadline that ends in a *PairingError with ReasonTimeout. On success the
// connection is left open for link; a failure after the handshake begins closes
// it, while ErrNotOpen returns without closing conn and leaves it to the caller.
func (p *Pairing) Accept(conn PairConn) error {
	if !p.handshakeReady() {
		return ErrNotOpen
	}
	if conn == nil {
		return fmt.Errorf("%w: nil connection", ErrProtocol)
	}
	ctx, cancel := withClockTimeout(context.Background(), p.clock, handshakeTimeout)
	defer cancel()

	initiatorFP := conn.PeerFingerprint()
	initiatorPub := conn.PeerPublicKey()
	if len(initiatorPub) != 32 || FingerprintOf(initiatorPub) != initiatorFP {
		return closeWithError(conn, fmt.Errorf("%w: peer certificate does not match its fingerprint", ErrProtocol))
	}

	kind, payload, err := conn.Receive(ctx)
	if err != nil {
		return p.acceptFrameError(conn, ctx, initiatorFP, "", err)
	}
	if kind != kindPairRequest {
		return closeWithError(conn, fmt.Errorf("%w: expected PairRequest, got frame %d", ErrProtocol, kind))
	}
	var request pairingpb.PairRequest
	if err := proto.Unmarshal(payload, &request); err != nil {
		return closeWithError(conn, fmt.Errorf("%w: cannot decode PairRequest: %v", ErrProtocol, err))
	}
	// The version check comes before any key lookup, so a version mismatch is
	// never reported as a wrong key.
	if request.GetProtocolVersion() != conn.ProtocolVersion() {
		return p.rejectAcceptor(conn, ctx, initiatorFP, ReasonVersionIncompatible, p.clock.Now())
	}
	ni := request.GetInitiatorNonce()
	if len(ni) != nonceLength || len(request.GetLookupTag()) != lookupTagLength {
		return closeWithError(conn, fmt.Errorf("%w: PairRequest has a malformed nonce or lookup tag", ErrProtocol))
	}

	// The alias arrives in PairConfirm and is read only after the initiator
	// proof verifies; every earlier failure records the fingerprint alone.
	initiatorAlias := ""

	now := p.clock.Now()
	maxFailures, err := p.settings.MaxFailures()
	if err != nil {
		return closeWithError(conn, fmt.Errorf("%w: %v", ErrStore, err))
	}
	maxAttempts, err := p.settings.MaxAttemptsPerMinute()
	if err != nil {
		return closeWithError(conn, fmt.Errorf("%w: %v", ErrStore, err))
	}
	match, found, lookupErr := p.keys.lookupAtRequest(ni, request.GetLookupTag(), initiatorFP, now, sourcePrefix(conn.RemoteAddr()), maxAttempts, p.settings.StaticKey)
	if !found {
		reason := ReasonKeyInvalid
		if lookupErr != nil {
			var pairErr *PairingError
			if errors.As(lookupErr, &pairErr) {
				reason = pairErr.Reason
			}
		}
		return p.rejectAcceptor(conn, ctx, initiatorFP, reason, now)
	}

	nr, err := p.nonce()
	if err != nil {
		return closeWithError(conn, err)
	}
	ownAlias, err := p.alias()
	if err != nil {
		return closeWithError(conn, err)
	}
	advertised, err := p.settings.Advertised()
	if err != nil {
		return closeWithError(conn, fmt.Errorf("%w: %v", ErrStore, err))
	}

	challenge := &pairingpb.PairChallenge{
		ResponderNonce:      nr,
		ResponderAlias:      ownAlias,
		AdvertisedAddresses: advertisedToPB(advertised),
		Proof:               responderProof([]byte(match.key), ni, nr, p.identity.fingerprint(), initiatorFP),
		Ephemeral:           p.settings.Ephemeral(),
	}
	if err := sendMessage(ctx, conn, kindPairChallenge, challenge); err != nil {
		return p.acceptFrameError(conn, ctx, initiatorFP, "", err)
	}

	kind, payload, err = conn.Receive(ctx)
	if err != nil {
		return p.acceptFrameError(conn, ctx, initiatorFP, "", err)
	}
	if kind != kindPairConfirm {
		return closeWithError(conn, fmt.Errorf("%w: expected PairConfirm, got frame %d", ErrProtocol, kind))
	}
	var confirm pairingpb.PairConfirm
	if err := proto.Unmarshal(payload, &confirm); err != nil {
		return closeWithError(conn, fmt.Errorf("%w: cannot decode PairConfirm: %v", ErrProtocol, err))
	}
	if len(confirm.GetProof()) != proofLength {
		return closeWithError(conn, fmt.Errorf("%w: PairConfirm has a malformed proof", ErrProtocol))
	}

	verifiedAt := p.clock.Now()
	ok, gone := func() (bool, RejectReason) {
		match.proof = confirm.GetProof()
		return p.keys.verifyAtConfirm(match, ni, nr, p.identity.fingerprint(), initiatorFP, p.settings.StaticKey(), verifiedAt)
	}()
	if gone != 0 {
		return p.rejectAcceptor(conn, ctx, initiatorFP, gone, verifiedAt)
	}
	if !ok {
		p.keys.recordVerificationFailure(match, maxFailures, verifiedAt)
		return p.rejectAcceptor(conn, ctx, initiatorFP, ReasonVerificationFailed, verifiedAt)
	}

	initiatorAlias = confirm.GetInitiatorAlias()
	// The frame errors after this point name the alias the peer will be shown
	// under: its normalized alias, or the fingerprint prefix when it reports
	// none.
	peerAlias := displayAliasFor(initiatorFP, initiatorAlias)

	pending := peerEntry{
		rel: peerRelationship{
			fingerprint: initiatorFP,
			publicKey:   append([]byte(nil), initiatorPub...),
			role:        RoleAcceptor,
			pairedAt:    p.clock.Now(),
		},
		obs:       peerObservation{alias: initiatorAlias},
		ephemeral: confirm.GetEphemeral(),
	}
	if advertised := advertisedFromPB(confirm.GetAdvertisedAddresses()); overAdvertisedCaps(advertised) {
		pending.refused = true
	} else {
		recorded := adoptKnown(advertised)
		pending.rel.recorded = recorded
		pending.obs.peer = append([]config.AdvertisedAddr(nil), recorded...)
	}

	if err := sendMessage(ctx, conn, kindPairDone, &pairingpb.PairDone{}); err != nil {
		return p.acceptFrameError(conn, ctx, initiatorFP, peerAlias, err)
	}

	// The peer commits only after the initiator's first link Hello arrives; the
	// frame is put back for link to read.
	kind, payload, err = conn.Receive(ctx)
	if err != nil {
		return p.acceptFrameError(conn, ctx, initiatorFP, peerAlias, err)
	}
	if kind != kindHello {
		return closeWithError(conn, fmt.Errorf("%w: expected link Hello after PairDone, got frame %d", ErrProtocol, kind))
	}
	conn.Unread(kindHello, payload)

	obsErr := p.prepareObservedWrite()
	committed, replaced, err := p.peers.putCommittedWith(pending, obsErr)
	if err != nil {
		return closeWithError(conn, err)
	}
	if replaced {
		p.transport.Drop(initiatorFP)
	}

	committedAt := p.clock.Now()
	committedAlias := displayAliasFor(initiatorFP, committed.obs.alias)
	auditPairingSucceeded(p.settings, committedAt, initiatorFP, committedAlias, committed.ephemeral)
	if committed.refused {
		auditAddressListRefused(p.settings, p.clock.Now(), initiatorFP, committedAlias)
	}
	return nil
}

func pairProof(label string, key, ni, nr []byte, self, seen Fingerprint) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(label))
	mac.Write(ni)
	mac.Write(nr)
	mac.Write(self[:])
	mac.Write(seen[:])
	return mac.Sum(nil)
}

func responderProof(key, ni, nr []byte, acceptor, initiatorSeen Fingerprint) []byte {
	return pairProof(pairResponderLabel, key, ni, nr, acceptor, initiatorSeen)
}

func initiatorProof(key, ni, nr []byte, initiator, acceptorSeen Fingerprint) []byte {
	return pairProof(pairInitiatorLabel, key, ni, nr, initiator, acceptorSeen)
}

func (p *Pairing) rejectAcceptor(conn PairConn, ctx context.Context, fp Fingerprint, reason RejectReason, now time.Time) error {
	switch reason {
	case ReasonTryLater:
		auditPairingFailed(p.settings, now, fp, "", auditReasonTryLater, auditSourceMergeKey(conn.RemoteAddr()))
	case ReasonVerificationFailed:
		auditPairingFailed(p.settings, now, fp, "", auditReasonVerificationFailed, "")
	case ReasonKeyExpired:
		auditPairingFailed(p.settings, now, fp, "", auditReasonKeyExpired, "")
	case ReasonVersionIncompatible:
		// A version mismatch is not counted as an attempt, so the audit merges
		// these by source to bound the log.
		auditPairingFailed(p.settings, now, fp, "", auditReasonVersionIncompatible, auditSourceMergeKey(conn.RemoteAddr()))
	default:
		auditPairingFailed(p.settings, now, fp, "", auditReasonKeyInvalid, "")
	}
	_ = sendRejectAndLinger(ctx, conn, reason)
	return &PairingError{Reason: reason, Detail: rejectDetail(reason)}
}

func (p *Pairing) acceptFrameError(conn PairConn, ctx context.Context, fp Fingerprint, alias string, err error) error {
	_ = conn.Close()
	if errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		auditPairingFailed(p.settings, p.clock.Now(), fp, alias, auditReasonTimeout, "")
		return &PairingError{Reason: ReasonTimeout, Detail: "handshake timed out"}
	}
	auditPairingFailed(p.settings, p.clock.Now(), fp, alias, auditReasonNotConnected, "")
	return &PairingError{Reason: ReasonNotConnected, Detail: "connection closed during pairing"}
}

// initiatorFrameError only classifies the error: the broker owns the
// initiator's audit event.
func (p *Pairing) initiatorFrameError(conn PairConn, parent, runCtx context.Context, err error) error {
	_ = conn.Close()
	if parent.Err() != nil {
		return parent.Err()
	}
	if runCtx.Err() != nil {
		return &PairingError{Reason: ReasonTimeout, Detail: "handshake timed out"}
	}
	return &PairingError{Reason: ReasonNotConnected, Detail: "connection closed during pairing"}
}

func closeAndFail(conn PairConn, err error) (Peer, error) {
	_ = conn.Close()
	return Peer{}, err
}

func closeWithError(conn PairConn, err error) error {
	_ = conn.Close()
	return err
}

// displayAliasFor returns the alias a peer is shown under: its normalized
// reported alias, or the fingerprint prefix when that is empty.
func displayAliasFor(fp Fingerprint, alias string) string {
	if a := normalizeAlias(alias); a != "" {
		return a
	}
	return fingerprintHex(fp)[:renderedPrefixLen]
}

// dialerEntry builds the committed entry for an initiator, refusing the
// acceptor's list whole when it is over a cap. The pairing address and the
// adopted list are recorded with the relationship; the observed peer list
// starts as that same list and the last connected address is the dialed one.
// ephemeral is the acceptor's declaration.
func (p *Pairing) dialerEntry(fp Fingerprint, pub []byte, alias, dialAddr string, advertised []config.AdvertisedAddr, ephemeral bool) peerEntry {
	entry := peerEntry{
		rel: peerRelationship{
			fingerprint: fp,
			publicKey:   append([]byte(nil), pub...),
			role:        RoleDialer,
			pairedAt:    p.clock.Now(),
			pairingAddr: dialAddr,
		},
		obs: peerObservation{
			alias:         alias,
			lastConnected: dialAddr,
		},
		ephemeral: ephemeral,
	}
	if prior, ok := p.peers.get(fp); ok {
		entry.obs.card = append([]config.AdvertisedAddr(nil), prior.obs.card...)
	}
	if overAdvertisedCaps(advertised) {
		entry.refused = true
	} else {
		recorded := adoptKnown(advertised)
		entry.rel.recorded = recorded
		entry.obs.peer = append([]config.AdvertisedAddr(nil), recorded...)
	}
	return entry
}

// sendRejectAndLinger keeps the connection open briefly so the PairReject can
// leave the transport's write buffer before the close.
func sendRejectAndLinger(ctx context.Context, conn PairConn, reason RejectReason) error {
	pbReason, ok := rejectReasonToPB(reason)
	if !ok {
		return conn.Close()
	}
	payload, err := proto.Marshal(&pairingpb.PairReject{Reason: pbReason})
	if err != nil {
		_ = conn.Close()
		return err
	}
	if sender, ok := conn.(finalSender); ok {
		return sender.SendAndLinger(ctx, kindPairReject, payload)
	}
	if err := conn.Send(ctx, kindPairReject, payload); err != nil {
		_ = conn.Close()
		return err
	}
	return conn.Close()
}

func rejectError(payload []byte) error {
	var reject pairingpb.PairReject
	if err := proto.Unmarshal(payload, &reject); err != nil {
		return fmt.Errorf("%w: cannot decode PairReject: %v", ErrProtocol, err)
	}
	reason, ok := rejectReasonFromPB(reject.GetReason())
	if !ok {
		return fmt.Errorf("%w: unknown PairReject reason %d", ErrProtocol, int32(reject.GetReason()))
	}
	return &PairingError{Reason: reason, Detail: rejectDetail(reason)}
}

func rejectReasonToPB(reason RejectReason) (pairingpb.PairingRejectReason, bool) {
	switch reason {
	case ReasonKeyInvalid:
		return pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_KEY_INVALID, true
	case ReasonVerificationFailed:
		return pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_VERIFICATION_FAILED, true
	case ReasonTryLater:
		return pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_TRY_LATER, true
	case ReasonKeyExpired:
		return pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_KEY_EXPIRED, true
	case ReasonVersionIncompatible:
		return pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_VERSION_INCOMPATIBLE, true
	default:
		return pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_UNSPECIFIED, false
	}
}

func rejectReasonFromPB(reason pairingpb.PairingRejectReason) (RejectReason, bool) {
	switch reason {
	case pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_KEY_INVALID:
		return ReasonKeyInvalid, true
	case pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_VERIFICATION_FAILED:
		return ReasonVerificationFailed, true
	case pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_TRY_LATER:
		return ReasonTryLater, true
	case pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_KEY_EXPIRED:
		return ReasonKeyExpired, true
	case pairingpb.PairingRejectReason_PAIRING_REJECT_REASON_VERSION_INCOMPATIBLE:
		return ReasonVersionIncompatible, true
	default:
		return 0, false
	}
}

func rejectDetail(reason RejectReason) string {
	switch reason {
	case ReasonKeyInvalid:
		return "pairing key is invalid"
	case ReasonVerificationFailed:
		return "verification failed"
	case ReasonTryLater:
		return "try again later"
	case ReasonTimeout:
		return "handshake timed out"
	case ReasonNotConnected:
		return "not connected"
	case ReasonKeyExpired:
		return "key expired; ask the other side to generate a new pairing key"
	case ReasonVersionIncompatible:
		return "link protocol version incompatible with the other Broker; upgrade the older Broker"
	default:
		return "pairing rejected"
	}
}

func sendMessage(ctx context.Context, conn PairConn, kind uint32, msg proto.Message) error {
	payload, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	return conn.Send(ctx, kind, payload)
}

func advertisedToPB(addrs []config.AdvertisedAddr) []*pairingpb.AdvertisedAddress {
	out := make([]*pairingpb.AdvertisedAddress, 0, len(addrs))
	for _, addr := range addrs {
		out = append(out, &pairingpb.AdvertisedAddress{Kind: addr.Kind, Addr: addr.Addr})
	}
	return out
}

func advertisedFromPB(addrs []*pairingpb.AdvertisedAddress) []config.AdvertisedAddr {
	out := make([]config.AdvertisedAddr, 0, len(addrs))
	for _, addr := range addrs {
		if addr == nil {
			continue
		}
		out = append(out, config.AdvertisedAddr{Kind: addr.GetKind(), Addr: addr.GetAddr()})
	}
	return out
}

func parseConnectAddress(address string) (dialAddr, shownHost string, err error) {
	if address == "" {
		return "", "", ErrInvalidAddress
	}
	dialAddr = address
	if i := strings.LastIndexByte(address, '('); i >= 0 {
		if i == 0 || !strings.HasSuffix(address, ")") {
			return "", "", ErrInvalidAddress
		}
		shownHost = address[:i]
		dialAddr = address[i+1 : len(address)-1]
		if strings.Contains(shownHost, "(") || strings.Contains(shownHost, ")") {
			return "", "", ErrInvalidAddress
		}
	}
	if isRelayAddress(dialAddr) {
		relay, id, parseErr := relayaddr.Parse(dialAddr)
		if parseErr != nil {
			return "", "", ErrInvalidAddress
		}
		return relayaddr.Format(relay, id), shownHost, nil
	}
	host, port, splitErr := net.SplitHostPort(dialAddr)
	if splitErr != nil || host == "" || !validDialPort(port) || !config.ValidDialHost(host) {
		return "", "", ErrInvalidAddress
	}
	return dialAddr, shownHost, nil
}

func isRelayAddress(address string) bool {
	return len(address) >= len(relayaddr.Scheme) && strings.EqualFold(address[:len(relayaddr.Scheme)], relayaddr.Scheme)
}

func (p *Pairing) alias() (string, error) {
	alias, err := p.settings.Alias()
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrStore, err)
	}
	return alias, nil
}

func (p *Pairing) nonce() ([]byte, error) {
	buf := make([]byte, nonceLength)
	if err := p.randomBytes(buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func (p *Pairing) handshakeReady() bool {
	return p != nil && p.identity != nil && p.transport != nil &&
		p.settings != nil && p.clock != nil && p.peers != nil && p.keys != nil
}
