package broker

import (
	"os"
	"sync"
	"syscall"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// registerRefusalText tells the operator of an MCP server from an earlier
// release how to reconnect it.
const registerRefusalText = "This MCP server runs an older peers than the Broker. Add --agent-type claude-code to the peer MCP server's registration (claude mcp add) and reconnect it with /mcp, or restart the Broker if it is the one running the older peers."

// Register answers a client of an earlier release: the stream ends at once with
// version_mismatch and a text naming the fix.
func (b *Broker) Register(localpb.Local_RegisterServer) error {
	return toStatus(registerRefused())
}

func registerRefused() *Error {
	return Errorf(localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH, "%s", registerRefusalText)
}

// autoJoinLocked reads topics.auto_join for registration_complete; a failed read
// keeps automatic joining on and is logged. Callers must hold Broker.mu.
func (b *Broker) autoJoinLocked() bool {
	autoJoin := true
	if v, err := b.deps.Config.Get("topics.auto_join"); err != nil {
		b.log.Warn(EvAgentRegistered, "error", err, "key", "topics.auto_join")
	} else {
		autoJoin = v.Bool
	}
	return autoJoin
}

// sessionScanIntervalLocked reads broker.session_scan_interval for
// registration_complete; a failed read leaves the field absent and is logged.
// Callers must hold Broker.mu.
func (b *Broker) sessionScanIntervalLocked() *durationpb.Duration {
	v, err := b.deps.Config.Get("broker.session_scan_interval")
	if err != nil {
		b.log.Warn(EvAgentRegistered, "error", err, "key", "broker.session_scan_interval")
		return nil
	}
	return durationpb.New(v.Duration)
}

func socketOwnedBy(path string, uid uint32) bool {
	fi, err := os.Lstat(path)
	if err != nil {
		return false
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return false
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return false
	}
	return st.Uid == uid
}

// registrationEventLimit is how many downstream events one registration stream
// may have waiting for its sender, so a client that stops reading cannot make
// the Broker keep every event it produces.
const registrationEventLimit = 64

// queueCore is the bounded, per-connection downstream queue that feeds one
// sender goroutine. coalesce replaces a trailing, unsent event when it returns
// true; a push past the limit stops the queue so the handler ends the stream.
type queueCore[T any] struct {
	mu       sync.Mutex
	items    []T
	closed   bool
	overflow bool
	signal   chan struct{}
	stopped  chan struct{}
	coalesce func(items []T, item T) bool
}

func newQueueCore[T any](coalesce func([]T, T) bool) queueCore[T] {
	return queueCore[T]{
		signal:   make(chan struct{}, 1),
		stopped:  make(chan struct{}),
		coalesce: coalesce,
	}
}

// push queues item and reports whether it was accepted. An event that would pass
// registrationEventLimit is refused and the queue stops.
func (q *queueCore[T]) push(item T) bool {
	q.mu.Lock()
	if q.closed || q.overflow {
		q.mu.Unlock()
		return false
	}
	if q.coalesce != nil && q.coalesce(q.items, item) {
		q.mu.Unlock()
		return true
	}
	if len(q.items) >= registrationEventLimit {
		q.overflow = true
		close(q.stopped)
		q.mu.Unlock()
		return false
	}
	q.items = append(q.items, item)
	q.mu.Unlock()
	select {
	case q.signal <- struct{}{}:
	default:
	}
	return true
}

func (q *queueCore[T]) overflowInfo() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.overflow
}

func (q *queueCore[T]) close() {
	q.mu.Lock()
	q.closed = true
	q.items = nil
	q.mu.Unlock()
	select {
	case q.signal <- struct{}{}:
	default:
	}
}

// agentDownQueue is a RegisterAgent stream's downstream queue. Consecutive
// agent_changed events for one agent and consecutive session_value events are
// coalesced, so an unread stream keeps only the latest of each; closing it
// discards pending events.
type agentDownQueue struct {
	queueCore[*localpb.AgentDown]
}

func newAgentDownQueue() *agentDownQueue {
	return &agentDownQueue{queueCore: newQueueCore(coalesceAgentDown)}
}

func coalesceAgentDown(items []*localpb.AgentDown, item *localpb.AgentDown) bool {
	if len(items) == 0 {
		return false
	}
	last := items[len(items)-1]
	if changed := item.GetAgentChanged(); changed != nil {
		previous := last.GetAgentChanged()
		if previous == nil || previous.GetAgentId() != changed.GetAgentId() {
			return false
		}
		items[len(items)-1] = item
		return true
	}
	if item.GetSessionValue() != nil {
		if last.GetSessionValue() == nil {
			return false
		}
		items[len(items)-1] = item
		return true
	}
	return false
}
