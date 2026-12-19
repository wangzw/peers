package peers

import "github.com/wangzw/peers/pkg/peers/localpb"

// ReportSession reports a changed session while the agent is registered. On a
// session-bound agent it sends a session_report frame carrying the memory when
// the normalized SessionID or ContinuedFrom differs from what the stream last
// carried, and sends nothing otherwise. While the agent is not registered
// (before the first Registration frame, after the first Registration frame was
// sent but before it completed, after not_registered, or after the stream
// ended) it sends and keeps nothing and returns the checks' error or nil; a
// change passed to it then is not kept and must be reported again with
// ReportSession after the next completion. A failed check, including the
// process check, returns an *Error of invalid_argument and sends nothing. On a
// plain agent it returns an *Error of invalid_argument and sends nothing. Safe
// for concurrent use.
func (a *Agent) ReportSession(r SessionReport) error {
	if a.opts.Session == nil {
		return errNotSessionBound()
	}

	a.sessionReportMu.Lock()
	defer a.sessionReportMu.Unlock()

	a.mu.Lock()
	if a.closed || a.state.Phase != Registered || a.stream == nil {
		var memory *SessionValue
		if a.sessionMem != nil {
			v := cloneSessionValue(*a.sessionMem)
			memory = &v
		}
		var process *sessionProcess
		if a.sessionProc != nil {
			p := *a.sessionProc
			process = &p
		}
		a.mu.Unlock()
		return checkSessionReport(r, memory, process)
	}

	stream := a.stream
	if err := checkSessionReport(r, a.sessionMem, a.sessionProc); err != nil {
		a.mu.Unlock()
		return err
	}
	id, continuedFrom := sessionCarriedIDs(r)
	if stream.sessionCarried.id == id && stream.sessionCarried.continuedFrom == continuedFrom {
		a.mu.Unlock()
		return nil
	}
	up := &localpb.AgentUp{Event: &localpb.AgentUp_SessionReport{
		SessionReport: sessionReportProto(r, a.sessionMem),
	}}
	stream.sessionCarried = carriedSession{id: id, continuedFrom: continuedFrom}
	a.mu.Unlock()
	stream.enqueue(up)
	return nil
}

// SessionMemory returns a deep copy of the session value the agent holds, and
// false while it holds none. It still answers after Close and is safe for
// concurrent use.
func (a *Agent) SessionMemory() (SessionValue, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.sessionMem == nil {
		return SessionValue{}, false
	}
	return cloneSessionValue(*a.sessionMem), true
}

// handleSessionValue replaces the memory with a session value the Broker sent
// and schedules its callbacks in arrival order, off the stream's event loop.
func (a *Agent) handleSessionValue(m *localpb.SessionValue) {
	if a.opts.Session == nil {
		return
	}
	value := sessionValueFromProto(m)
	stored := cloneSessionValue(value)

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return
	}
	a.sessionMem = &stored
	prev := a.sessionApplyDone
	done := make(chan struct{})
	a.sessionApplyDone = done
	a.mu.Unlock()

	a.work.Add(1)
	go func() {
		defer a.work.Done()
		defer close(done)
		if prev != nil {
			select {
			case <-prev:
			case <-a.stop.Done():
				return
			}
		}
		if a.stop.Err() != nil {
			return
		}
		a.applySessionValue(value)
	}()
}

// applySessionValue replaces the topic memory with a value's topics, then calls
// OnSessionValue and OnMembership under the topic-operation lock.
func (a *Agent) applySessionValue(value SessionValue) {
	if err := a.memory.lock(a.stop); err != nil {
		return
	}
	defer a.memory.unlock()
	a.memory.replace(value.Topics)
	if a.opts.OnSessionValue != nil {
		a.opts.OnSessionValue(cloneSessionValue(value))
	}
	if a.opts.OnMembership != nil {
		a.opts.OnMembership(topicCopy(value.Topics))
	}
}
