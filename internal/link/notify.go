package link

import (
	"sync"

	"github.com/wangzw/peers/internal/config"
)

type subscription struct {
	onUp   func(peer Fingerprint, salt []byte)
	onDown func(peer Fingerprint)
}

// event is one queued link up, down or failure notification; delivered is
// non-nil only for up events and is closed once every onUp callback returned or
// the event is discarded. failure is non-nil only for a failure report, and
// failureSubs are the OnFailure callbacks registered when it was posted.
type event struct {
	up          bool
	peer        Fingerprint
	salt        []byte
	reason      FailReason
	delivered   chan struct{}
	failure     *FailureReport
	failureSubs []func(Fingerprint, FailureReport)
}

// notifier hands link up and down events to the subscribers one at a time in
// posting order. Posting never blocks and may happen while holding Link.mu; the
// notifier's own mutex is a leaf lock.
type notifier struct {
	l *Link

	mu      sync.Mutex
	cond    *sync.Cond
	queue   []event
	started bool
	stopped bool
	done    chan struct{}
}

func newNotifier(l *Link) *notifier {
	n := &notifier{l: l, done: make(chan struct{})}
	n.cond = sync.NewCond(&n.mu)
	return n
}

// post appends ev to the queue and wakes the delivery goroutine; after stop it
// discards the event, closing the delivered channel of an up event so its
// waiter is released.
func (n *notifier) post(ev event) {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		release(ev)
		return
	}
	n.queue = append(n.queue, ev)
	n.cond.Signal()
	n.mu.Unlock()
}

// Events posted before the delivery goroutine starts are delivered once it
// runs.
func (n *notifier) start() {
	n.mu.Lock()
	if n.started || n.stopped {
		n.mu.Unlock()
		return
	}
	n.started = true
	n.mu.Unlock()
	go n.run()
}

// stop discards the queued events, releases their waiters and waits for the
// delivery goroutine to exit; a callback already running finishes first.
func (n *notifier) stop() {
	n.mu.Lock()
	n.stopped = true
	started := n.started
	n.cond.Broadcast()
	if !started {
		rest := n.queue
		n.queue = nil
		n.mu.Unlock()
		releaseAll(rest)
		return
	}
	n.mu.Unlock()
	<-n.done
}

func (n *notifier) run() {
	defer close(n.done)
	for {
		n.mu.Lock()
		for len(n.queue) == 0 && !n.stopped {
			n.cond.Wait()
		}
		if n.stopped {
			rest := n.queue
			n.queue = nil
			n.mu.Unlock()
			releaseAll(rest)
			return
		}
		ev := n.queue[0]
		n.queue = n.queue[1:]
		n.mu.Unlock()
		n.deliver(ev)
	}
}

// postFailure queues r for the OnFailure callbacks registered now; it posts
// nothing when none is registered. The caller may hold Link.mu, so a report is
// enqueued in the same critical section that records the failure.
func (l *Link) postFailure(peer Fingerprint, r FailureReport) {
	l.subMu.RLock()
	subs := make([]func(Fingerprint, FailureReport), len(l.failureSubs))
	copy(subs, l.failureSubs)
	l.subMu.RUnlock()
	if len(subs) == 0 {
		return
	}
	l.notifier.post(event{peer: peer, failure: &r, failureSubs: subs})
}

// deliver calls every subscriber, then writes the audit event; it holds no Link
// lock, so callbacks may use Link methods. A failure report reaches only the
// OnFailure callbacks that were registered when it was posted and writes no
// audit event.
func (n *notifier) deliver(ev event) {
	if ev.failure != nil {
		for _, f := range ev.failureSubs {
			f(ev.peer, *ev.failure)
		}
		return
	}

	l := n.l
	l.subMu.RLock()
	subs := append([]subscription(nil), l.subs...)
	l.subMu.RUnlock()

	if ev.up {
		for _, s := range subs {
			s.onUp(ev.peer, append([]byte(nil), ev.salt...))
		}
	} else {
		for _, s := range subs {
			s.onDown(ev.peer)
		}
	}

	alias, _ := l.peers.Alias(ev.peer)
	e := config.Event{
		Time: l.clock.Now(),
		Peer: &config.PeerRef{
			Fingerprint: ev.peer,
			Alias:       alias,
		},
	}
	if ev.up {
		e.Event = config.EventLinkUp
	} else {
		e.Event = config.EventLinkDown
		e.Detail = ev.reason.String()
	}
	l.settings.Audit(e)

	release(ev)
}

// release closes the delivered channel of an up event; it is safe to call once
// per event.
func release(ev event) {
	if ev.up && ev.delivered != nil {
		close(ev.delivered)
	}
}

func releaseAll(events []event) {
	for _, ev := range events {
		release(ev)
	}
}
