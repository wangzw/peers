package broker

import (
	"context"
	"sync"
	"time"

	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// adapterReg is one open RegisterAgent stream: the caller's account, the agent
// once registered, its downstream queues fed to one sender, and the signal the
// Broker uses to end the stream. agent and endErr are guarded by Broker.mu and
// the endOnce/ended pair; out and the delivery fields have their own locks.
type adapterReg struct {
	caller     Caller
	accountKey uint32
	id         AgentID
	agent      *agent
	out        *agentDownQueue
	deliveries *deliveryQueue

	// sessionBound is fixed when the stream opens from its Registration frame,
	// so paths can know the registration's kind without Broker.mu.
	sessionBound bool
	// sessionReport is the registration's latest report without its memory;
	// guarded by Broker.mu and nil for a plain registration.
	sessionReport *registrationSessionReport

	// deliveryMu guards the pending-deliveries table and its limit.
	deliveryMu     sync.Mutex
	deliveryClosed bool
	// deliveryGone records that the registration closed because its agent left,
	// so an attempt that reaches it knows the agent is gone, not merely this
	// stream.
	deliveryGone   bool
	nextDeliveryID uint64
	pending        map[uint64]*handedDelivery

	endOnce sync.Once
	ended   chan struct{}
	endErr  *Error
}

// finish asks the stream's handler to end with err. Only the first call has an
// effect.
func (c *adapterReg) finish(err *Error) {
	c.endOnce.Do(func() {
		c.endErr = err
		close(c.ended)
	})
}

// RegisterAgent serves one adapter registration stream: it validates the first
// frame's statement, creates or attaches the agent, queues
// registration_complete, then applies the adapter's reports until the stream
// ends. registration_complete and agent_changed travel on the downstream queue
// out; deliveries travel on their own queue.
func (b *Broker) RegisterAgent(stream localpb.Local_RegisterAgentServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	ctx := stream.Context()
	caller, ok := CallerFrom(ctx)
	if !ok {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL,
			"no caller identified on this connection"))
	}

	statement := first.GetRegistration()
	if statement == nil {
		return toStatus(protocolError())
	}
	id, socketPath, stmtErr := checkStatement(caller.UID, statement.GetName(), statement.GetStableId(), statement.GetInboxSocketPath())
	if stmtErr != nil {
		return toStatus(stmtErr)
	}
	var checkedReport *sessionReport
	if statement.GetSession() != nil {
		checked, refusal := b.checkSessionReport(caller.UID, statement.GetSession())
		if refusal != nil {
			return toStatus(refusal)
		}
		checkedReport = &checked
	}
	if socketPath != "" && !socketOwnedBy(socketPath, caller.UID) {
		return toStatus(inboxSocketDenied())
	}
	// The account key is looked up outside Broker.mu, so the lookup cannot block
	// other Broker calls.
	accountKey, err := accountKeyFor(caller.UID)
	if err != nil {
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_INTERNAL,
			"cannot register: looking up account %d: %v", caller.UID, err))
	}
	if checkedReport != nil && checkedReport.memory != nil {
		holdSessionMemory(ctx)
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	c := &adapterReg{
		caller:         caller,
		accountKey:     accountKey,
		id:             id,
		out:            newAgentDownQueue(),
		deliveries:     newDeliveryQueue(),
		nextDeliveryID: 1,
		pending:        make(map[uint64]*handedDelivery),
		ended:          make(chan struct{}),
		sessionBound:   statement.GetSession() != nil,
	}

	sendCtx, cancelSend := context.WithCancel(ctx)
	defer cancelSend()

	senderDone := make(chan struct{})
	go func() {
		defer close(senderDone)
		for {
			down, ok := c.nextDown()
			if !ok {
				return
			}
			if sendCtx.Err() != nil {
				return
			}
			if delivery := down.GetDelivery(); delivery != nil {
				if !c.markHanded(delivery.GetDeliveryId()) {
					// A settled attempt is never sent.
					continue
				}
			}
			if err := stream.Send(down); err != nil {
				return
			}
		}
	}()

	if refusal := b.startAdapterRegistration(c, statement, checkedReport); refusal != nil {
		c.out.close()
		return toStatus(refusal)
	}

	// The Broker reads no later frame until registration_complete is queued, so
	// every later frame is judged as arriving after completion.
	recvDone := make(chan struct{})
	go func() {
		defer close(recvDone)
		for {
			up, err := stream.Recv()
			if err != nil {
				return
			}
			b.handleAgentUp(c, up)
		}
	}()

	select {
	case <-recvDone:
	case <-ctx.Done():
	case <-c.ended:
	case <-c.out.stopped:
	}

	b.dropAdapterRegistration(c)
	c.out.close()
	c.deliveries.close()
	if c.out.overflowInfo() {
		// Ending the stream lets the adapter register again; the sender may be
		// blocked in a Send the client is not reading, so do not wait for it.
		cancelSend()
		b.log.Warn(EvRegisterEventsOverflow, "uid", c.caller.UID, "agent", shortID(c.id))
		return toStatus(Errorf(localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			"cannot send registration events: more than %d are waiting to be read", registrationEventLimit))
	}
	select {
	case <-c.ended:
		cancelSend()
		return toStatus(c.endErr)
	default:
	}
	<-senderDone
	return nil
}

// registrationSessionReport is the latest report a registration carried,
// without its memory.
type registrationSessionReport struct {
	key           sessionKey
	continuedFrom string
	defaultTopics []string
}

func registrationReportFromChecked(r *sessionReport) *registrationSessionReport {
	if r == nil {
		return nil
	}
	return &registrationSessionReport{
		key:           r.key,
		continuedFrom: r.continuedFrom,
		defaultTopics: append([]string(nil), r.defaultTopics...),
	}
}

func sessionProcessOfRegsLocked(regs []*adapterReg) (uint32, int64, bool) {
	for _, r := range regs {
		if r.sessionReport != nil {
			return r.sessionReport.key.pid, r.sessionReport.key.startedAtMs, true
		}
	}
	return 0, 0, false
}

// sessionKeyInputsFromRegsLocked returns E2's inputs when every open
// registration reports the same session key. Callers must hold Broker.mu.
func sessionKeyInputsFromRegsLocked(regs []*adapterReg) (sessionKeyInputs, bool) {
	if len(regs) == 0 || regs[0].sessionReport == nil {
		return sessionKeyInputs{}, false
	}
	key := regs[0].sessionReport.key
	for _, r := range regs[1:] {
		rep := r.sessionReport
		if rep == nil || rep.key.pid != key.pid || rep.key.startedAtMs != key.startedAtMs || rep.key.sessionID != key.sessionID {
			return sessionKeyInputs{}, false
		}
	}
	continuedFrom := ""
	for _, r := range regs {
		if rep := r.sessionReport; rep != nil && rep.continuedFrom != "" {
			continuedFrom = rep.continuedFrom
			break
		}
	}
	return sessionKeyInputs{
		key:           key,
		continuedFrom: continuedFrom,
		defaultTopics: append([]string(nil), regs[0].sessionReport.defaultTopics...),
	}, true
}

// sessionKeyLiveUnderAnotherAgentLocked reports whether key is live under an
// agent other than self in uid's table. Callers must hold Broker.mu.
func (b *Broker) sessionKeyLiveUnderAnotherAgentLocked(uid uint32, key sessionKey, self *agent, now time.Time) bool {
	e := b.sessions.heldLocked(uid, key, now)
	return e != nil && e.agent != nil && e.agent != self
}

// applySessionMemoryLocked inserts rep's memory for the key of rep's process
// and the memory's session id when the table has no held entry for it.
// Callers must hold Broker.mu.
func (b *Broker) applySessionMemoryLocked(uid uint32, rep sessionReport, now time.Time) {
	if rep.memory == nil {
		return
	}
	memKey := sessionKey{
		pid:         rep.key.pid,
		startedAtMs: rep.key.startedAtMs,
		sessionID:   rep.memory.sessionID,
	}
	b.sessions.insertMemoryLocked(uid, memKey, rep.memory.name, rep.memory.topics, time.UnixMilli(rep.memory.updatedAtMs), now)
}

// startAdapterRegistration creates the agent or attaches this stream to the one
// its ID names, applies the stated name and status as reports, and queues
// registration_complete. It returns a refusal that ends the stream instead. A
// registration that carried a session report holds accountTopicMu before
// Broker.mu; a key change's directory calls run after Broker.mu is released.
func (b *Broker) startAdapterRegistration(c *adapterReg, statement *localpb.Registration, report *sessionReport) *Error {
	if c.sessionBound {
		b.accountTopicMu.Lock()
		defer b.accountTopicMu.Unlock()
	}
	b.mu.Lock()
	var work *sessionDirectoryWork
	var workAgent *agent
	refusal := b.startAdapterRegistrationLocked(c, statement, report, &work, &workAgent)
	b.mu.Unlock()
	if refusal != nil {
		return refusal
	}
	if work != nil {
		b.finishSessionKeyChange(workAgent, work)
	}
	return nil
}

// startAdapterRegistrationLocked performs the attachment or creation under
// Broker.mu, recording any E2 work for the caller to finish after releasing
// Broker.mu. All refusals run before anything is applied.
func (b *Broker) startAdapterRegistrationLocked(c *adapterReg, statement *localpb.Registration, report *sessionReport, workOut **sessionDirectoryWork, workAgentOut **agent) *Error {
	existing, ok := b.agents[c.id]
	if ok {
		if existing.caller.UID != c.caller.UID {
			return inboxSocketDenied()
		}
		existingSessionBound := existing.session != nil
		if c.sessionBound != existingSessionBound {
			return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", sessionReportPresenceText)
		}
		now := b.deps.Clock.Now()
		if c.sessionBound {
			if pid, startedAt, known := sessionProcessOfRegsLocked(existing.regs); known &&
				(report.key.pid != pid || report.key.startedAtMs != startedAt) {
				return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", sessionReportSameProcessText)
			}
			if b.sessionKeyLiveUnderAnotherAgentLocked(c.caller.UID, report.key, existing, now) {
				return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", sessionReportKeyLiveText)
			}
		}
		// Apply the stated name and status before adding this stream to the
		// agent, so registration_complete is its first downstream event.
		status := existing.status
		if statement.Status != nil {
			status = agentStatusString(statement.GetStatus())
		}
		b.applyAgentStateLocked(existing, statement.GetName(), status)
		existing.regs = append(existing.regs, c)
		c.agent = existing
		if c.sessionBound {
			b.applySessionMemoryLocked(c.caller.UID, *report, now)
			c.sessionReport = registrationReportFromChecked(report)
		}
		b.queueRegistrationCompleteLocked(c, existing)
		if c.sessionBound {
			if in, agree := sessionKeyInputsFromRegsLocked(existing.regs); agree && (existing.session == nil || existing.session.key != in.key) {
				*workOut = b.changeSessionKeyLocked(existing, in, now)
				*workAgentOut = existing
			} else if v := b.sessionValueLocked(existing); v != nil {
				b.queueSessionValueLocked(c, v)
			}
		}
		return nil
	}

	now := b.deps.Clock.Now()
	if c.sessionBound {
		if b.sessionKeyLiveUnderAnotherAgentLocked(c.caller.UID, report.key, nil, now) {
			return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", sessionReportKeyLiveText)
		}
	}
	if refusal := b.agentLimitLocked(c.caller, c.accountKey); refusal != nil {
		return refusal
	}
	if c.sessionBound {
		b.applySessionMemoryLocked(c.caller.UID, *report, now)
	}
	a := &agent{
		id:         c.id,
		caller:     c.caller,
		accountKey: c.accountKey,
		name:       statement.GetName(),
		status:     initialAgentStatus(statement),
		public:     make(map[string]string),
	}
	b.agents[a.id] = a
	b.nextAgentSeq++
	a.seq = b.nextAgentSeq
	b.recordNameOwnerLocked(a.name, c.caller.UID, c.accountKey, now)
	a.regs = append(a.regs, c)
	c.agent = a
	if c.sessionBound {
		c.sessionReport = registrationReportFromChecked(report)
	}
	b.log.Info(EvAgentRegistered, "agent", shortID(a.id), "name", a.name, "uid", c.caller.UID)
	b.recomputeRefsLocked()
	b.queueRegistrationCompleteLocked(c, a)
	if c.sessionBound {
		if in, agree := sessionKeyInputsFromRegsLocked(a.regs); agree {
			*workOut = b.changeSessionKeyLocked(a, in, now)
			*workAgentOut = a
		}
	}
	return nil
}

// queueRegistrationCompleteLocked queues registration_complete for a stream.
// Callers must hold Broker.mu.
func (b *Broker) queueRegistrationCompleteLocked(c *adapterReg, a *agent) {
	c.out.push(&localpb.AgentDown{
		Event: &localpb.AgentDown_RegistrationComplete{
			RegistrationComplete: &localpb.RegistrationComplete{
				AgentId:             string(a.id),
				AgentAddress:        b.addressOf(a),
				AutoJoin:            b.autoJoinLocked(),
				AgentUniqueAddress:  b.uniqueAddressOf(a),
				AgentSenderField:    b.senderFieldOf(a),
				SessionScanInterval: b.sessionScanIntervalLocked(),
			},
		},
	})
}

// handleAgentUp applies one upstream frame after registration_complete. A
// second registration breaks the protocol and ends only this stream; a
// delivery_report settles the delivery attempt it names.
func (b *Broker) handleAgentUp(c *adapterReg, up *localpb.AgentUp) {
	switch {
	case up.GetNameReport() != nil:
		b.applyAdapterNameReport(c, up.GetNameReport().GetName())
	case up.GetStatusReport() != nil:
		b.applyAdapterStatusReport(c, up.GetStatusReport().GetStatus())
	case up.GetSessionReport() != nil:
		b.applyAdapterSessionReport(c, up.GetSessionReport())
	case up.GetDeliveryReport() != nil:
		b.reportDelivery(c, up.GetDeliveryReport())
	case up.GetRegistration() != nil:
		c.finish(protocolError())
	}
}

// applyAdapterNameReport renames the agent for a compliant name; a
// non-compliant report removes the agent and ends every registration with the
// name refusal.
func (b *Broker) applyAdapterNameReport(c *adapterReg, name string) {
	if nameErr := envelope.CheckName(name); nameErr != nil {
		b.removeAdapterAgent(c, Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", nameErr.Error()))
		return
	}
	if c.sessionBound {
		if hook := accountTopicWaitHook; hook != nil {
			hook("name")
		}
		b.accountTopicMu.Lock()
		defer b.accountTopicMu.Unlock()
	}
	b.mu.Lock()
	if a := b.registeredAgentLocked(c); a != nil {
		b.applyAgentStateLocked(a, name, a.status)
	}
	b.mu.Unlock()
}

// applyAdapterSessionReport handles E3: it checks a session_report, applies a
// memory only once the frame is accepted, replaces the registration's latest
// report and runs E2 when the open registrations now agree on a new key.
func (b *Broker) applyAdapterSessionReport(c *adapterReg, r *localpb.SessionReport) {
	if !c.sessionBound {
		c.finish(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", sessionReportPresenceText))
		return
	}
	checked, refusal := b.checkSessionReport(c.caller.UID, r)
	if refusal != nil {
		c.finish(refusal)
		return
	}
	b.accountTopicMu.Lock()
	b.mu.Lock()
	if c.sessionReport == nil {
		b.mu.Unlock()
		b.accountTopicMu.Unlock()
		c.finish(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", sessionReportPresenceText))
		return
	}
	a := b.registeredAgentLocked(c)
	if a == nil {
		b.mu.Unlock()
		b.accountTopicMu.Unlock()
		return
	}
	if checked.key.pid != c.sessionReport.key.pid || checked.key.startedAtMs != c.sessionReport.key.startedAtMs {
		b.mu.Unlock()
		b.accountTopicMu.Unlock()
		c.finish(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", sessionReportSameProcessText))
		return
	}
	now := b.deps.Clock.Now()
	if b.sessionKeyLiveUnderAnotherAgentLocked(c.caller.UID, checked.key, a, now) {
		b.mu.Unlock()
		b.accountTopicMu.Unlock()
		c.finish(Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", sessionReportKeyLiveText))
		return
	}

	b.applySessionMemoryLocked(c.caller.UID, checked, now)
	c.sessionReport = registrationReportFromChecked(&checked)
	var work *sessionDirectoryWork
	if in, agree := sessionKeyInputsFromRegsLocked(a.regs); agree && (a.session == nil || a.session.key != in.key) {
		work = b.changeSessionKeyLocked(a, in, now)
	}
	if work == nil {
		b.mu.Unlock()
		b.accountTopicMu.Unlock()
		return
	}
	b.mu.Unlock()
	b.finishSessionKeyChange(a, work)
	b.accountTopicMu.Unlock()
}

// applyAdapterStatusReport applies a status report, which changes the listed
// status and sends no agent_changed.
func (b *Broker) applyAdapterStatusReport(c *adapterReg, status localpb.AgentStatus) {
	b.mu.Lock()
	if a := b.registeredAgentLocked(c); a != nil {
		b.applyAgentStateLocked(a, a.name, agentStatusString(status))
	}
	b.mu.Unlock()
}

// registeredAgentLocked returns the agent c names when it is still the table's
// entry. Callers must hold Broker.mu.
func (b *Broker) registeredAgentLocked(c *adapterReg) *agent {
	a := c.agent
	if a == nil || b.agents[a.id] != a {
		return nil
	}
	return a
}

// removeAdapterAgent removes c's agent from the table and ends every one of its
// registrations with err, as a non-compliant name report requires.
func (b *Broker) removeAdapterAgent(c *adapterReg, err *Error) {
	if c.sessionBound {
		b.accountTopicMu.Lock()
		defer b.accountTopicMu.Unlock()
	}
	b.mu.Lock()
	a := c.agent
	if a == nil || b.agents[a.id] != a {
		b.mu.Unlock()
		return
	}
	regs := a.regs
	holder := agentHolder{UID: a.caller.UID}
	for _, r := range regs {
		holder.PIDs = append(holder.PIDs, r.caller.PID)
	}
	a.regs = nil
	for _, r := range regs {
		r.agent = nil
	}
	// Every registration ends with the agent, so every queued delivery is gone.
	for _, r := range regs {
		r.settleDeliveries(true)
	}
	stops := b.unregisterLockedWithHolder(a, holder)
	for _, r := range regs {
		r.finish(err)
	}
	b.unlockAndNotify(stops)
}

// dropAdapterRegistration runs the end path of a stream: it detaches the
// registration, recomputes a session key from the remaining registrations, and
// for the last one removes the agent from the table.
func (b *Broker) dropAdapterRegistration(c *adapterReg) {
	if c.sessionBound {
		if hook := accountTopicWaitHook; hook != nil {
			hook("drop")
		}
		b.accountTopicMu.Lock()
		defer b.accountTopicMu.Unlock()
	}
	b.mu.Lock()
	a := c.agent
	c.agent = nil
	var stops []func()
	var work *sessionDirectoryWork
	var workAgent *agent
	if a != nil {
		a.regs = removeAdapterReg(a.regs, c)
		last := len(a.regs) == 0 && b.agents[a.id] == a
		// Settling runs before the last registration removes the agent from the
		// table; a queued attempt on that registration is gone with it.
		c.settleDeliveries(last)
		if last {
			stops = b.unregisterLockedWithHolder(a, agentHolder{UID: c.caller.UID, PIDs: []int32{c.caller.PID}})
		} else if c.sessionBound && b.agents[a.id] == a {
			now := b.deps.Clock.Now()
			if in, agree := sessionKeyInputsFromRegsLocked(a.regs); agree && (a.session == nil || a.session.key != in.key) {
				if b.sessionKeyLiveUnderAnotherAgentLocked(c.caller.UID, in.key, a, now) {
					// Each remaining registration reports a key live under another
					// agent, so E1 refuses each and applies nothing. Ending them
					// lets their handlers remove the agent and end its key.
					refusal := Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", sessionReportKeyLiveText)
					for _, r := range a.regs {
						r.finish(refusal)
					}
				} else {
					work = b.changeSessionKeyLocked(a, in, now)
					workAgent = a
				}
			}
		}
	}
	if work != nil {
		b.mu.Unlock()
		b.finishSessionKeyChange(workAgent, work)
		return
	}
	b.unlockAndNotify(stops)
}

func removeAdapterReg(regs []*adapterReg, c *adapterReg) []*adapterReg {
	for i, r := range regs {
		if r == c {
			return append(regs[:i], regs[i+1:]...)
		}
	}
	return regs
}

// initialAgentStatus maps the status a new agent states in its registration:
// absent is idle, and AGENT_STATUS_UNSPECIFIED is stored as the empty status.
func initialAgentStatus(statement *localpb.Registration) string {
	if statement.Status == nil {
		return "idle"
	}
	return agentStatusString(statement.GetStatus())
}

// agentStatusString maps a wire status to the value the agent table keeps;
// AGENT_STATUS_UNSPECIFIED and unknown values become the empty string.
func agentStatusString(status localpb.AgentStatus) string {
	switch status {
	case localpb.AgentStatus_AGENT_STATUS_IDLE:
		return "idle"
	case localpb.AgentStatus_AGENT_STATUS_BUSY:
		return "busy"
	case localpb.AgentStatus_AGENT_STATUS_WAITING:
		return "waiting"
	case localpb.AgentStatus_AGENT_STATUS_SHELL:
		return "shell"
	default:
		return ""
	}
}

func protocolError() *Error {
	return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
		"a registration stream starts with one registration and carries no other")
}

func inboxSocketDenied() *Error {
	return Errorf(localpb.ErrorCode_ERROR_CODE_PERMISSION_DENIED,
		"the inbox socket does not belong to this account")
}
