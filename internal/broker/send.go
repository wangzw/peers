package broker

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/envelope"
)

// Send runs one send for caller under a budget counted from now.
func (d *delivery) Send(ctx context.Context, caller agentView, to, text string) error {
	return d.sendWithin(ctx, caller, to, text, d.budgetAt(ctx, time.Now()))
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
func (d *delivery) sendWithin(ctx context.Context, caller agentView, to, text string, budget sendBudget) (err error) {
	start := budget.Start

	// The log line is written whatever the result, including a validation
	// failure that never produced a message id or a parsed target.
	msgID := ""
	target := to
	defer func() {
		d.logSend(caller, target, msgID, err, time.Since(start))
	}()

	if text == "" {
		return notSent(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "message is empty")
	}

	msgID = d.messageID()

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

	return d.sendResolved(ctx, caller, addr, strings.TrimSpace(to), text, msgID, budget)
}

// sendResolved routes a parsed address: it resolves the Broker reference, then
// the agent part, as the two-address model describes. given is the caller's
// address text, used in an ambiguity error.
func (d *delivery) sendResolved(ctx context.Context, caller agentView, addr parsedAddress, given, text, msgID string, budget sendBudget) error {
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
		return d.sendToMatch(ctx, caller, addr, matches[0], text, msgID, budget)
	}
	return d.sendAmongAliases(ctx, caller, addr, given, matches, text, msgID, budget)
}

// sendToMatch sends to the one Broker the reference names.
func (d *delivery) sendToMatch(ctx context.Context, caller agentView, addr parsedAddress, m brokerMatch, text, msgID string, budget sendBudget) error {
	if m.Self {
		return d.sendLocal(ctx, caller, addr, d.deps.Settings.LocalAlias(), text, msgID, budget.Deadline)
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
func (d *delivery) sendAmongAliases(ctx context.Context, caller agentView, addr parsedAddress, given string, matches []brokerMatch, text, msgID string, budget sendBudget) error {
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
			return d.sendLocal(ctx, caller, addr, d.deps.Settings.LocalAlias(), text, msgID, budget.Deadline)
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

func (d *delivery) sendLocal(ctx context.Context, caller agentView, addr parsedAddress, alias, text, msgID string, deadline time.Time) error {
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

func (d *delivery) messageID() string {
	if d.deps.NewID != nil {
		return d.deps.NewID()
	}
	return newMessageID()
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
