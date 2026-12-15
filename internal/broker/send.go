package broker

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// Send runs one send for caller under a budget counted from now.
func (d *delivery) Send(ctx context.Context, caller agentView, to, text string) error {
	return d.sendWithin(ctx, caller, to, text, nil, "", d.budgetAt(ctx, time.Now()))
}

// budgetAt returns the hard budget of a send entered at start: the request
// timeout, or one second before the call's own deadline when that is earlier.
func (d *delivery) budgetAt(ctx context.Context, start time.Time) sendBudget {
	deadline := start.Add(d.deps.Settings.Send().RequestTimeout)
	if callDeadline, ok := ctx.Deadline(); ok {
		if cut := callDeadline.Add(-time.Second); cut.Before(deadline) {
			deadline = cut
		}
	}
	return sendBudget{Start: start, Deadline: deadline}
}

// sendWithin runs one send for caller and returns nil or a *Error. The body, the
// longest-signature frame size and the address are checked in that order, so an
// oversized message is rejected before any request leaves or any inbox write.
func (d *delivery) sendWithin(ctx context.Context, caller agentView, to, text string, file *localpb.FileMessage, msgID string, budget sendBudget) (err error) {
	start := budget.Start

	// The log line is written whatever the result, including a validation
	// failure that never produced a message id or a parsed target.
	target := to
	defer func() {
		d.logSend(caller, target, msgID, err, time.Since(start))
	}()

	if file != nil {
		if text != "" {
			return notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "a send carries a message or a file, not both")
		}
		if msgID == "" {
			msgID = d.messageID()
		} else if !canonicalUUID(msgID) {
			return notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "message id %q is not a canonical UUID", msgID)
		}
		return d.sendFileDeduped(ctx, caller, to, file, msgID, budget)
	}

	if text == "" {
		return notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "message is empty")
	}
	if msgID == "" {
		msgID = d.messageID()
	} else if !canonicalUUID(msgID) {
		return notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "message id %q is not a canonical UUID", msgID)
	}

	size := MaxSendFrameSize(caller.Name, caller.Ref, text)
	if size > envelope.MaxFrameBytes {
		return notSent(localpb.ErrorCode_ERROR_CODE_TOO_LARGE,
			"message encodes to %d bytes with the longest possible signature; the limit is %d",
			size, envelope.MaxFrameBytes)
	}

	addr, parseErr := parseTargetAddress(to)
	if parseErr != nil {
		return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", parseErr)
	}
	target = addr.Name

	return d.sendResolved(ctx, caller, addr, strings.TrimSpace(to), text, nil, msgID, budget)
}

// sendFileDeduped runs one file send, answering a resend under the same message
// id with the first outcome and not delivering it again.
func (d *delivery) sendFileDeduped(ctx context.Context, caller agentView, to string, file *localpb.FileMessage, msgID string, budget sendBudget) (err error) {
	accountKey, keyErr := accountKeyFor(caller.UID)
	if keyErr != nil {
		// A failed account lookup shares the unknown-account bucket, never a
		// bucket of its own.
		accountKey = unknownAccountKey
	}
	key := localDedupeKey{account: accountKey, agent: caller.ID, messageID: msgID}
	entry, owner := d.localDedupe.acquire(key)
	if !owner {
		res, ok := entry.wait(ctx)
		if !ok {
			return unknownResult("the first copy of message %s is still being processed", msgID)
		}
		return errorFromResult(res)
	}
	defer func() {
		if isDeliveryUnknown(err) {
			// A delivery_unknown stores nothing, so a resend goes out again.
			d.localDedupe.discard(entry, key, resultOfError(err))
			return
		}
		d.localDedupe.complete(entry, resultOfError(err))
	}()

	if checkErr := d.checkFileSend(caller, file); checkErr != nil {
		return checkErr
	}
	addr, parseErr := parseTargetAddress(to)
	if parseErr != nil {
		return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", parseErr)
	}
	return d.sendResolved(ctx, caller, addr, strings.TrimSpace(to), "", file, msgID, budget)
}

// sendResolved routes a parsed address: it resolves the Broker reference, then
// the agent part, as the two-address model describes. given is the caller's
// address text, used in an ambiguity error.
func (d *delivery) sendResolved(ctx context.Context, caller agentView, addr parsedAddress, given, text string, file *localpb.FileMessage, msgID string, budget sendBudget) error {
	if d.deps.Brokers == nil {
		return notSent(localpb.ErrorCode_ERROR_CODE_INTERNAL, "Broker lookup is not wired")
	}
	matches := d.deps.Brokers.Match(addr.Broker)
	if len(matches) == 0 {
		return notSent(localpb.ErrorCode_ERROR_CODE_NOT_FOUND, "no Broker is known as %q", addr.Broker.Text)
	}
	if namesSeveralBrokers(matches) {
		return notSent(localpb.ErrorCode_ERROR_CODE_AMBIGUOUS, "%q matches several Brokers: %s",
			addr.Broker.Text, brokerLabels(matches))
	}
	if len(matches) == 1 {
		return d.sendToMatch(ctx, caller, addr, matches[0], text, file, msgID, budget)
	}
	return d.sendAmongAliases(ctx, caller, addr, given, matches, text, file, msgID, budget)
}

// sendToMatch sends to the one Broker the reference names.
func (d *delivery) sendToMatch(ctx context.Context, caller agentView, addr parsedAddress, m brokerMatch, text string, file *localpb.FileMessage, msgID string, budget sendBudget) error {
	if m.Self {
		return d.sendLocal(ctx, caller, addr, d.deps.Settings.LocalAlias(), text, file, msgID, budget.Deadline)
	}
	addr.Alias = m.Alias
	if d.toPeer == nil {
		return notSent(localpb.ErrorCode_ERROR_CODE_INTERNAL, "remote delivery is not wired")
	}
	return d.toPeer(ctx, peerSend{
		Caller:    caller,
		Peer:      m.Fingerprint,
		Addr:      addr,
		MessageID: msgID,
		Text:      text,
		File:      file,
		Budget:    budget,
	})
}

// selectedTarget is one agent a display address selects over several Brokers.
type selectedTarget struct {
	cand  candidate
	fp    peerID
	self  bool
	alias string
}

// sendAmongAliases handles a display address whose alias names several Brokers:
// it selects the agents the agent part names among every Broker's visible
// candidates and sends to the only one, or reports the ambiguity.
func (d *delivery) sendAmongAliases(ctx context.Context, caller agentView, addr parsedAddress, given string, matches []brokerMatch, text string, file *localpb.FileMessage, msgID string, budget sendBudget) error {
	d.waitForAliasRosters(ctx, matches, budget)

	var sel []selectedTarget
	invisible := false
	ownerSkip := false
	refSkip := false
	var prevAddrs []string
	var refusal nameOwnerRefusal
	var unreachable []unreachableMatch
	selfFP := d.deps.Brokers.Self()
	for _, m := range matches {
		if !m.Self {
			if reach, ok := d.reachability(m.Fingerprint); ok && reach.State == ReachUnreachable {
				unreachable = append(unreachable, unreachableMatch{match: m, reach: reach})
				continue
			}
		}
		var cands []candidate
		var refMatch func(candidate, string) bool
		if m.Self {
			cands = localCandidates(d.deps.Agents.All(),
				func(a agentView) bool { return d.deps.Topics.VisibleLocal(caller.ID, a.ID) },
				uniqueAddressFunc(selfFP))
			refMatch = localRefMatch
		} else {
			cands = remoteCandidates(d.deps.Topics.RemoteMembers(m.Fingerprint),
				func(member remoteMember) bool {
					return d.deps.Topics.VisibleRemote(caller.ID, m.Fingerprint, member.Name, member.Ref)
				},
				uniqueAddressFunc(m.Fingerprint))
			refMatch = remoteRefMatch
		}
		r := selectAgents(addr, cands, refMatch)
		invisible = invisible || r.invisible
		ownerSkip = ownerSkip || r.ownerSkip
		refSkip = refSkip || r.refSkip
		prevAddrs = append(prevAddrs, r.prevNameAddrs...)
		if r.refusal.OwnerKnown {
			refusal = r.refusal
		}
		for _, i := range r.selected {
			sel = append(sel, selectedTarget{cand: cands[i], fp: m.Fingerprint, self: m.Self, alias: m.Alias})
		}
	}

	switch len(sel) {
	case 0:
		if invisible {
			return notSent(localpb.ErrorCode_ERROR_CODE_NOT_VISIBLE,
				"%s is not visible on the Brokers known as %q", addr.Name, addr.Broker.Text)
		}
		if ownerSkip {
			if refusal.OwnerKnown {
				d.logDeliveryRefusedOwner(refusal.Name, refusal.OwnerUID, refusal.MatchedUIDs, caller.Ref)
			}
			return d.withUnreachableSuffix(notSent(localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
				"no agent named %q on the Brokers known as %q: the name belongs to another account; an agent of a different account is reached only by its full address with a disambiguator",
				addr.Name, addr.Broker.Text), unreachable)
		}
		if refSkip {
			return d.withUnreachableSuffix(notSent(localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
				"%s does not name the agent with ref %s on the Brokers known as %q",
				addr.Name, addr.Ref, addr.Broker.Text), unreachable)
		}
		if len(prevAddrs) > 0 {
			sort.Strings(prevAddrs)
			return d.withUnreachableSuffix(notSent(localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
				"%s is now %s on the Brokers known as %q",
				addr.Name, strings.Join(prevAddrs, ", "), addr.Broker.Text), unreachable)
		}
		return d.withUnreachableSuffix(notSent(localpb.ErrorCode_ERROR_CODE_NOT_FOUND,
			"no agent named %q on the Brokers known as %q: %s; %s",
			addr.Name, addr.Broker.Text, brokerLabels(matches), sharedTopicHint), unreachable)
	case 1:
		s := sel[0]
		if s.self {
			return d.sendLocal(ctx, caller, addr, d.deps.Settings.LocalAlias(), text, file, msgID, budget.Deadline)
		}
		addr.Alias = s.alias
		if d.toPeer == nil {
			return notSent(localpb.ErrorCode_ERROR_CODE_INTERNAL, "remote delivery is not wired")
		}
		return d.toPeer(ctx, peerSend{
			Caller:    caller,
			Peer:      s.fp,
			Addr:      addr,
			MessageID: msgID,
			Text:      text,
			File:      file,
			Budget:    budget,
		})
	default:
		addrs := make([]string, 0, len(sel))
		for _, s := range sel {
			addrs = append(addrs, s.cand.Address)
		}
		sort.Strings(addrs)
		return notSent(localpb.ErrorCode_ERROR_CODE_AMBIGUOUS,
			"%s is ambiguous: %s", given, strings.Join(addrs, ", "))
	}
}

// unreachableMatch is one Broker known as a shared alias that is unreachable.
type unreachableMatch struct {
	match brokerMatch
	reach Reachability
}

// waitForAliasRosters waits within the budget for the roster of every matched
// peer whose link is established and whose roster has not arrived.
func (d *delivery) waitForAliasRosters(ctx context.Context, matches []brokerMatch, budget sendBudget) {
	if d.deps.Roster == nil || d.deps.Link == nil {
		return
	}
	for _, m := range matches {
		if m.Self {
			continue
		}
		downGen := d.waiter.downGeneration(m.Fingerprint)
		if !d.deps.Link.Established(m.Fingerprint) {
			continue
		}
		ready := d.deps.Roster.RosterReady(m.Fingerprint)
		if ready == nil || channelClosed(ready) {
			continue
		}
		if d.waiter.waitRoster(ctx, m.Fingerprint, time.Until(budget.Deadline), ready, d.unreachableCh(m.Fingerprint), downGen) {
			continue
		}
		if ctx.Err() != nil || !time.Now().Before(budget.Deadline) {
			return
		}
	}
}

// withUnreachableSuffix appends the shared-alias not_found suffix once per
// unreachable Broker in fingerprint order and prompts the dialer to redial each.
func (d *delivery) withUnreachableSuffix(err error, peers []unreachableMatch) error {
	if len(peers) == 0 {
		return err
	}
	var e *Error
	if !errors.As(err, &e) || e.Code != localpb.ErrorCode_ERROR_CODE_NOT_FOUND {
		return err
	}
	sort.Slice(peers, func(i, j int) bool {
		return bytes.Compare(peers[i].match.Fingerprint[:], peers[j].match.Fingerprint[:]) < 0
	})
	var b strings.Builder
	for _, p := range peers {
		b.WriteString("; Broker ")
		b.WriteString(brokerLabel(p.match))
		b.WriteString(" has been unreachable since ")
		b.WriteString(p.reach.Since.UTC().Format(time.RFC3339))
		b.WriteString(", so its agents are not known")
		d.promptRedial(p.match.Fingerprint, p.reach, d.deps.Peers.Role(p.match.Fingerprint))
	}
	e.Message += b.String()
	return e
}

// brokerLabels renders the Brokers an error lists, sorted, as alias and full
// fingerprint.
func brokerLabels(matches []brokerMatch) string {
	labels := make([]string, 0, len(matches))
	for _, m := range matches {
		labels = append(labels, brokerLabel(m))
	}
	sort.Strings(labels)
	return strings.Join(labels, ", ")
}

// uniqueAddressFunc renders a candidate's unique address under the hosting
// Broker's fingerprint.
func uniqueAddressFunc(fp peerID) func(name, ref string, _ bool) string {
	return func(name, ref string, _ bool) string {
		return FormatUnique(name, ref, [32]byte(fp))
	}
}

func (d *delivery) sendLocal(ctx context.Context, caller agentView, addr parsedAddress, alias, text string, file *localpb.FileMessage, msgID string, deadline time.Time) error {
	selfFP := d.deps.Brokers.Self()
	all := d.deps.Agents.All()
	cands := localCandidates(all,
		func(a agentView) bool {
			return d.deps.Topics.VisibleLocal(caller.ID, a.ID)
		},
		uniqueAddressFunc(selfFP))

	var refusal nameOwnerRefusal
	idx, perr := pickTargetRecording(addr, cands, localRefMatch, "on Broker "+alias, &refusal)
	if perr != nil {
		if refusal.OwnerKnown {
			d.logDeliveryRefusedOwner(refusal.Name, refusal.OwnerUID, refusal.MatchedUIDs, caller.Ref)
		}
		return perr
	}
	name := cands[idx].Label

	target, ok := d.deps.Agents.Lookup(cands[idx].ID)
	if !ok {
		return notSent(localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, "%s is no longer registered", name)
	}

	if file != nil {
		return d.sendFileLocal(ctx, caller, target, name, file, msgID, deadline)
	}

	sig, ok := FormatSender(caller.Name, caller.Ref, alias, caller.RefMandatory, [32]byte(selfFP))
	if !ok {
		return notSent(localpb.ErrorCode_ERROR_CODE_INTERNAL, "cannot build a signature for %q", caller.Name)
	}

	switch d.writeInbox(ctx, deadline, target, sig, text, msgID) {
	case written:
		return nil
	case uncertain:
		return unknownResult("%s did not confirm the message; it may have been delivered", name)
	case gone:
		return notSent(localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, "%s is no longer registered", name)
	default:
		return notSent(localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, "%s did not accept the message", name)
	}
}

// sendFileLocal hands a file message to a local target after its checks, its
// offer table work and the local file quota.
func (d *delivery) sendFileLocal(ctx context.Context, caller, target agentView, name string, file *localpb.FileMessage, msgID string, deadline time.Time) error {
	if accept := file.GetAccept(); accept != nil && accept.GetLocalDirectCopy() != nil {
		if caller.UID != target.UID || forceSealedDirectCopy() || forceDirectTransport() {
			// Direct copy is local-only: an ineligible accept leaves without the
			// block, before any validation, audit or hand-off sees it.
			accept.LocalDirectCopy = nil
		} else if member := directCopyCheck(accept.GetLocalDirectCopy()); member != "" {
			d.auditFileRefused(&caller, nil, nil, file.GetOfferId(), member)
			return notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "file message has an invalid %s", member)
		}
	}
	if ok, retryAfter := d.inbound.takeLocal(caller.ID, target.ID); !ok {
		secs := inboundRetrySeconds(retryAfter)
		unit := "seconds"
		if secs == 1 {
			unit = "second"
		}
		return notSent(localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			"%s is receiving too many messages from your Broker; try again in %d %s", name, secs, unit)
	}

	other := FormatUniqueFull(target.Name, target.Ref, [32]byte(d.deps.Brokers.Self()))
	abort, cancel, finish, ferr := d.prepareFileSend(caller, file, msgID, other, localOfferSide, &target, "")
	if ferr != nil {
		return ferr.err
	}
	sig, ok := FormatSender(caller.Name, caller.Ref, d.deps.Settings.LocalAlias(), caller.RefMandatory, [32]byte(d.deps.Brokers.Self()))
	if !ok {
		if abort != nil {
			abort()
		}
		return notSent(localpb.ErrorCode_ERROR_CODE_INTERNAL, "cannot build a signature for %q", caller.Name)
	}
	msg := fileHandoffMessage{
		Sig:                 sig,
		MessageID:           msgID,
		File:                file,
		SenderUniqueAddress: FormatUniqueFull(caller.Name, caller.Ref, [32]byte(d.deps.Brokers.Self())),
		SenderFingerprint:   [32]byte(d.deps.Brokers.Self()),
		SenderID:            caller.ID,
	}
	switch d.writeFileInbox(ctx, deadline, target, msg) {
	case written:
		if finish != nil {
			finish()
		}
		return nil
	case uncertain:
		if finish != nil {
			finish()
		}
		return unknownResult("%s did not confirm the message; it may have been delivered", name)
	case gone:
		if cancel != nil {
			cancel()
		}
		return notSent(localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, "%s is no longer registered", name)
	default:
		if abort != nil {
			abort()
		}
		return notSent(localpb.ErrorCode_ERROR_CODE_INBOX_UNWRITABLE, "%s did not accept the message", name)
	}
}

func (d *delivery) messageID() string {
	if d.deps.NewID != nil {
		return d.deps.NewID()
	}
	return newMessageID()
}

// checkFileSend runs the offer check or the kind checks on a local agent's file
// message and audits a refusal.
func (d *delivery) checkFileSend(caller agentView, file *localpb.FileMessage) *Error {
	var failed string
	switch kind := file.GetKind().(type) {
	case *localpb.FileMessage_Offer:
		fp := d.selfFingerprintHex()
		failed = offerCheck(file, offerCheckContext{
			Fingerprint: fp,
			URL:         offerURL(fp, file.GetOfferId()),
			Filename:    kind.Offer.GetName(),
			MediaType:   kind.Offer.GetMediaType(),
		})
	case nil:
		failed = "kind"
	default:
		failed = kindCheck(file)
	}
	if failed == "" {
		return nil
	}
	d.auditFileRefused(&caller, nil, nil, file.GetOfferId(), failed)
	return notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "file message has an invalid %s", failed)
}

// prepareFileSend runs the offer table work before a file message leaves: an
// offer is admitted, and any other kind is moved against the entry it addresses.
// abort undoes the change when the send fails definitely, and cancel ends the
// transfer as cancelled when the target is gone. alias names the peer Broker for
// a send to a peer, and is empty for a local send.
func (d *delivery) prepareFileSend(caller agentView, file *localpb.FileMessage, msgID, otherUnique string, otherSide offerSide, localTarget *agentView, alias string) (abort, cancel, finish func(), ferr *fileApplyError) {
	if d.deps.Offers == nil {
		return nil, nil, nil, &fileApplyError{Member: "offer", err: notSent(localpb.ErrorCode_ERROR_CODE_INTERNAL, "the offer table is not wired")}
	}
	now := d.now()
	if offer := file.GetOffer(); offer != nil {
		var targetID AgentID
		if localTarget != nil {
			targetID = AgentID(localTarget.ID)
		}
		key := offerKey{side: otherSide, sender: caller.ID, offerID: file.GetOfferId(), dir: outgoing}
		inKey := offerKey{side: localOfferSide, sender: caller.ID, offerID: file.GetOfferId(), dir: incoming}
		discardEntries := func() {
			n := d.now()
			d.deps.Offers.discard(key, n)
			if localTarget != nil {
				d.deps.Offers.discard(inKey, n)
			}
		}
		if d.deps.Offers.resumable(key, msgID) {
			// A resend after delivery_unknown goes out again under the entry the
			// first attempt admitted.
			return discardEntries, discardEntries, nil, nil
		}
		offersUntil := d.deps.Offers.offeredUntil(now, offer.GetExpiresInMs())
		entry := offerEntry{
			key:          key,
			local:        AgentID(caller.ID),
			localAddress: caller.Address,
			accountKey:   d.accountKey(caller.UID),
			other:        otherUnique,
			delivery:     offer.GetDelivery(),
			size:         offer.GetSize(),
			name:         offer.GetName(),
			mediaType:    offer.GetMediaType(),
			state:        offerStateOffered,
			offeredAt:    now,
			offersUntil:  offersUntil,
			localTarget:  targetID,
			pairedLocal:  targetID,
			messageID:    msgID,
		}
		var incoming *offerEntry
		if localTarget != nil {
			ie := offerEntry{
				key:          inKey,
				local:        targetID,
				localAddress: localTarget.Address,
				accountKey:   d.accountKey(localTarget.UID),
				other:        FormatUniqueFull(caller.Name, caller.Ref, [32]byte(d.deps.Brokers.Self())),
				delivery:     offer.GetDelivery(),
				size:         offer.GetSize(),
				name:         offer.GetName(),
				mediaType:    offer.GetMediaType(),
				state:        offerStateOffered,
				offeredAt:    now,
				offersUntil:  offersUntil,
				pairedLocal:  AgentID(caller.ID),
				messageID:    msgID,
			}
			incoming = &ie
		}
		var aerr error
		if incoming != nil {
			aerr = d.deps.Offers.admitPair(entry, *incoming, now)
		} else {
			aerr = d.deps.Offers.admit(entry, now)
		}
		if aerr != nil {
			if ce := offerCapOf(aerr); ce != nil {
				if localTarget != nil && ce.cap.incomingOnly() {
					return nil, nil, nil, &fileApplyError{err: receivingCapError(ce.cap, localTarget.Name)}
				}
				return nil, nil, nil, &fileApplyError{err: sendingCapError(ce.cap, caller.Name, alias)}
			}
			d.auditFileRefused(&caller, nil, localTarget, file.GetOfferId(), "offer_id")
			return nil, nil, nil, &fileApplyError{Member: "offer_id", err: notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "offer id %s is already held", file.GetOfferId())}
		}
		return discardEntries, discardEntries, nil, nil
	}

	kind := answerKindName(file)
	if d.deps.Offers.resumableAnswer(AgentID(caller.ID), file.GetOfferId(), otherUnique, msgID, kind) {
		// A resend of the same answer is accepted in the state that answer moved
		// the entry to.
		return nil, nil, nil, nil
	}
	pre, paired, finishRec, member := d.deps.Offers.prepareAnswer(AgentID(caller.ID), file.GetOfferId(), otherUnique, file, true, msgID, now)
	if member != "" {
		d.auditFileRefused(&caller, nil, localTarget, file.GetOfferId(), member)
		return nil, nil, nil, &fileApplyError{Member: member, err: notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "offer %s does not accept this message", file.GetOfferId())}
	}
	if pre != nil {
		abort = func() { d.deps.Offers.revoke(pre, paired, msgID, kind) }
		cancel = func() {
			if f := d.deps.Offers.cancelAnswer(pre, paired, msgID, kind, d.now()); f != nil {
				d.deps.Offers.logFinished(*f)
			}
		}
	}
	if finishRec != nil {
		f := *finishRec
		finish = func() {
			d.deps.Offers.completeEnd(pre, paired)
			d.deps.Offers.logFinished(f)
		}
	}
	return abort, cancel, finish, nil
}

func offerCapOf(err error) *offerCapError {
	var ce *offerCapError
	if errors.As(err, &ce) {
		return ce
	}
	return nil
}

// accountKey returns the key an offer is charged to, sharing one bucket for
// accounts with no entry; a failed lookup is charged to that bucket too.
func (d *delivery) accountKey(uid uint32) uint32 {
	key, err := accountKeyFor(uid)
	if err != nil {
		return unknownAccountKey
	}
	return key
}

// sendingCapError builds the busy answer for a Send refused by a cap, naming
// only the agent or Broker at its own limit.
func sendingCapError(cap offerCap, agentName, alias string) *Error {
	switch cap {
	case capAgentOutgoing:
		return notSent(localpb.ErrorCode_ERROR_CODE_BUSY, "%s has too many open file offers", agentName)
	case capPeerOutgoing:
		return notSent(localpb.ErrorCode_ERROR_CODE_BUSY, "too many open file offers to Broker %s", alias)
	case capAccount:
		return notSent(localpb.ErrorCode_ERROR_CODE_BUSY, "your account has too many open file offers")
	default:
		return notSent(localpb.ErrorCode_ERROR_CODE_BUSY, "this Broker has too many open file offers")
	}
}

// receivingCapError builds the busy answer for a DeliverRequest refused by a cap.
func receivingCapError(cap offerCap, targetName string) *Error {
	switch cap {
	case capAgentIncoming:
		return notSent(localpb.ErrorCode_ERROR_CODE_BUSY, "%s has too many open file offers", targetName)
	case capSendingBrokerPerAgent:
		return notSent(localpb.ErrorCode_ERROR_CODE_BUSY, "%s has too many open file offers from your Broker", targetName)
	case capPeerIncoming:
		return notSent(localpb.ErrorCode_ERROR_CODE_BUSY, "this Broker has too many open file offers from your Broker")
	case capAccount:
		return notSent(localpb.ErrorCode_ERROR_CODE_BUSY, "the receiving account has too many open file offers")
	default:
		return notSent(localpb.ErrorCode_ERROR_CODE_BUSY, "this Broker has too many open file offers")
	}
}

// isDeliveryUnknown reports whether err says the message's fate is unknown.
func isDeliveryUnknown(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == localpb.ErrorCode_ERROR_CODE_DELIVERY_UNKNOWN
}

// auditFileRefused records file_transfer_refused for a message this Broker
// refused: a peer's message leaves actor and account empty and names the peer,
// and a local agent's own message carries that agent as actor and account.
func (d *delivery) auditFileRefused(caller *agentView, peer *peerID, target *agentView, offerID, failed string) {
	if d.deps.Audit == nil {
		return
	}
	e := config.Event{
		Event:    config.EventFileTransferRefused,
		MergeKey: "invalid_argument",
		Detail:   fileRefusalDetail("invalid_argument", offerID, failed),
	}
	if peer != nil {
		alias, _ := d.deps.Peers.Alias(*peer)
		e.Peer = &config.PeerRef{Fingerprint: *peer, Alias: alias}
		if target != nil {
			e.Target = &config.TargetRef{Address: target.Address, Account: target.Account}
		}
	} else {
		e.Actor = caller.Address
		e.Account = caller.Account
		e.Target = &config.TargetRef{Address: caller.Address, Account: caller.Account}
	}
	d.deps.Audit.Audit(e)
}

// selfFingerprintHex returns this Broker's fingerprint as 64 lowercase hex
// digits, or the empty string when none is known.
func (d *delivery) selfFingerprintHex() string {
	if d.deps.Brokers == nil {
		return ""
	}
	fp := d.deps.Brokers.Self()
	return hex.EncodeToString(fp[:])
}

// now returns the delivery's clock.
func (d *delivery) now() time.Time {
	if d.deps.Clock != nil {
		return d.deps.Clock()
	}
	return time.Now()
}

func (d *delivery) logSend(caller agentView, target, msgID string, err error, elapsed time.Duration) {
	logger := d.deps.Log
	if logger == nil {
		logger = slog.Default()
	}
	logger.Info("send",
		"message_id", msgID,
		"sender", caller.Name,
		"target", target,
		"result", sendResultName(err),
		"elapsed_ms", elapsed.Milliseconds(),
	)
}

func sendResultName(err error) string {
	if err == nil {
		return "delivered"
	}
	var e *Error
	if errors.As(err, &e) {
		name := strings.TrimPrefix(e.Code.String(), "ERROR_CODE_")
		return strings.ToLower(name)
	}
	return "internal"
}
