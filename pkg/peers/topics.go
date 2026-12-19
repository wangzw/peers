package peers

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	topicRestoreTimeout        = 10 * time.Second
	topicRestoreBackoffInitial = 250 * time.Millisecond
	topicRestoreBackoffMax     = 30 * time.Second
	topicRestoreWarnAfter      = 3
)

// Topic is one topic an agent joined, with the public declaration and the
// description given at join time.
type Topic struct {
	Name        string
	Public      bool
	Description string
}

// topicMemory is one registration's remembered topic membership. A Broker
// membership call and the memory write it causes run under one lock, as does
// each attempt of a restoring round.
type topicMemory struct {
	mu     sync.Mutex
	topics []Topic

	ops     chan struct{}
	opsOnce sync.Once

	onMembership func(context.Context, []Topic)
	onDropped    func(string, error)
	log          *slog.Logger

	// rpcTimeout bounds each JoinTopic call of one restoring attempt; zero
	// means topicRestoreTimeout.
	rpcTimeout time.Duration
	// wait pauses between restoring rounds; nil sleeps on a real timer.
	wait func(ctx context.Context, d time.Duration) error
}

func newTopicMemory(initial []Topic, onMembership func(context.Context, []Topic), onDropped func(string, error), log *slog.Logger) *topicMemory {
	return &topicMemory{
		topics:       topicCopy(initial),
		onMembership: onMembership,
		onDropped:    onDropped,
		log:          log,
	}
}

func (m *topicMemory) lock(ctx context.Context) error {
	m.opsOnce.Do(func() { m.ops = make(chan struct{}, 1) })
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case m.ops <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *topicMemory) unlock() { <-m.ops }

// list returns a copy of the remembered topics in insertion order.
func (m *topicMemory) list() []Topic {
	m.mu.Lock()
	defer m.mu.Unlock()
	return topicCopy(m.topics)
}

func topicCopy(topics []Topic) []Topic {
	if len(topics) == 0 {
		return nil
	}
	out := make([]Topic, len(topics))
	copy(out, topics)
	return out
}

// replace sets the remembered topics to a copy of topics without notifying
// membership.
func (m *topicMemory) replace(topics []Topic) {
	m.mu.Lock()
	m.topics = topicCopy(topics)
	m.mu.Unlock()
}

func (m *topicMemory) get(name string) (Topic, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, t := range m.topics {
		if t.Name == name {
			return t, true
		}
	}
	return Topic{}, false
}

func (m *topicMemory) remember(ctx context.Context, t Topic) {
	m.mu.Lock()
	found := false
	for i := range m.topics {
		if m.topics[i].Name == t.Name {
			m.topics[i] = t
			found = true
			break
		}
	}
	if !found {
		m.topics = append(m.topics, t)
	}
	snapshot := topicCopy(m.topics)
	m.mu.Unlock()
	m.notify(ctx, snapshot)
}

func (m *topicMemory) forget(ctx context.Context, name string) {
	m.mu.Lock()
	removed := false
	for i, t := range m.topics {
		if t.Name == name {
			m.topics = append(m.topics[:i], m.topics[i+1:]...)
			removed = true
			break
		}
	}
	snapshot := topicCopy(m.topics)
	m.mu.Unlock()
	if removed {
		m.notify(ctx, snapshot)
	}
}

func (m *topicMemory) notify(ctx context.Context, topics []Topic) {
	if m.onMembership != nil {
		m.onMembership(ctx, topics)
	}
}

// dropped reports a topic restoration removed on a definite refusal, before the
// memory forgets it and so before notify reports the removal.
func (m *topicMemory) dropped(name string, err error) {
	if m.onDropped != nil {
		m.onDropped(name, err)
	}
}

// join joins one topic at the Broker and remembers it once the Broker accepts
// the join. It returns the Broker's topic list or its error unchanged.
func (m *topicMemory) join(ctx context.Context, c localpb.LocalClient, agentID, name string, public bool, description string) ([]string, error) {
	topics, _, err := m.joinIf(ctx, c, agentID, name, public, description, nil)
	return topics, err
}

// joinIf is join with a condition consulted under the topic-operation lock,
// after the lock is held and before the Broker call. When cond returns false
// the join is skipped: no Broker call is made, the memory is unchanged, and
// joined is false with a nil error. A nil cond always joins. The condition must
// not call back into the adapter and must not block.
func (m *topicMemory) joinIf(ctx context.Context, c localpb.LocalClient, agentID, name string, public bool, description string, cond func() bool) ([]string, bool, error) {
	if err := m.lock(ctx); err != nil {
		return nil, false, err
	}
	defer m.unlock()
	if cond != nil && !cond() {
		return nil, false, nil
	}
	resp, err := c.JoinTopic(ctx, &localpb.JoinTopicRequest{
		AgentId:     agentID,
		Name:        name,
		IsPublic:    public,
		Description: description,
	})
	if err != nil {
		return nil, false, err
	}
	m.remember(ctx, Topic{Name: name, Public: public, Description: description})
	return resp.GetTopics(), true, nil
}

// leave leaves one topic at the Broker and forgets it once the Broker accepts
// the leave. It returns the Broker's topic list or its error unchanged.
func (m *topicMemory) leave(ctx context.Context, c localpb.LocalClient, agentID, name string) ([]string, error) {
	if err := m.lock(ctx); err != nil {
		return nil, err
	}
	defer m.unlock()
	resp, err := c.LeaveTopic(ctx, &localpb.LeaveTopicRequest{
		AgentId: agentID,
		Name:    name,
	})
	if err != nil {
		return nil, err
	}
	m.forget(ctx, name)
	return resp.GetTopics(), nil
}

// leaveJoined leaves each of names the memory holds, one Broker call at a time
// under the topic-operation lock, and returns the Broker's topic list after the
// last leave. A name the memory does not hold is skipped with no Broker call.
// When nothing is left it makes no Broker call and returns the memory's topic
// names, sorted. A Broker refusal is returned unchanged, with the leaves made
// before it kept. Taking the lock makes a join still settling visible, so a
// leave that follows a join immediately still covers the topic the join added.
func (m *topicMemory) leaveJoined(ctx context.Context, c localpb.LocalClient, agentID string, names []string) ([]string, error) {
	if err := m.lock(ctx); err != nil {
		return nil, err
	}
	defer m.unlock()
	var topics []string
	left := false
	for _, name := range names {
		if _, ok := m.get(name); !ok {
			continue
		}
		resp, err := c.LeaveTopic(ctx, &localpb.LeaveTopicRequest{
			AgentId: agentID,
			Name:    name,
		})
		if err != nil {
			return nil, err
		}
		m.forget(ctx, name)
		topics = resp.GetTopics()
		left = true
	}
	if !left {
		topics = topicNames(m.list())
		sort.Strings(topics)
	}
	return topics, nil
}

// restore rejoins the topics given, one Broker call at a time, and returns
// when every topic is settled or ctx ends. A quota refusal defers its topic to
// a later round after a backoff; any other refusal is definite except
// not_registered and an error without an ErrorDetail, which stop the round and
// keep the topic.
func (m *topicMemory) restore(ctx context.Context, c localpb.LocalClient, agentID string, pending []string) {
	backoff := topicRestoreBackoffInitial
	refusals := make(map[string]int)
	warned := make(map[string]bool)

	for len(pending) > 0 {
		var deferred []string
		for _, name := range pending {
			if ctx.Err() != nil {
				return
			}
			outcome, err := m.restoreOnce(ctx, c, agentID, name)
			switch outcome {
			case topicRestoreStop:
				return
			case topicRestoreQuota:
				deferred = append(deferred, name)
				refusals[name]++
				if refusals[name] == topicRestoreWarnAfter && !warned[name] {
					warned[name] = true
					m.warnKept(name, err)
				}
			}
		}
		if len(deferred) == 0 {
			return
		}
		pending = deferred
		if err := m.waitFor(ctx, topicRestoreJitter(backoff)); err != nil {
			return
		}
		backoff = nextTopicRestoreBackoff(backoff)
	}
}

func topicNames(topics []Topic) []string {
	names := make([]string, len(topics))
	for i, t := range topics {
		names[i] = t.Name
	}
	return names
}

type topicRestoreOutcome int

const (
	topicRestoreFinished topicRestoreOutcome = iota
	topicRestoreQuota
	// topicRestoreStop stops the round and keeps every entry for the next
	// registration.
	topicRestoreStop
)

func (m *topicMemory) restoreOnce(ctx context.Context, c localpb.LocalClient, agentID, name string) (topicRestoreOutcome, error) {
	if err := m.lock(ctx); err != nil {
		return topicRestoreStop, err
	}
	t, ok := m.get(name)
	if !ok {
		m.unlock()
		return topicRestoreFinished, nil
	}
	outcome, err := m.attempt(ctx, c, agentID, t)
	m.unlock()
	return outcome, err
}

func (m *topicMemory) attempt(ctx context.Context, c localpb.LocalClient, agentID string, t Topic) (topicRestoreOutcome, error) {
	err := m.joinOnce(ctx, c, agentID, t)
	if err == nil {
		return topicRestoreFinished, nil
	}
	d := topicErrorDetail(err)
	if d == nil {
		return topicRestoreStop, err
	}
	if topicQuota(d) {
		return topicRestoreQuota, err
	}
	if topicRegistrationGone(d) {
		return topicRestoreStop, err
	}
	if !t.Public {
		refusal := mapBrokerError(err)
		m.dropped(t.Name, refusal)
		m.forget(ctx, t.Name)
		m.warnDropped(t.Name, refusal)
		return topicRestoreFinished, err
	}
	t.Public = false
	err = m.joinOnce(ctx, c, agentID, t)
	if err == nil {
		m.remember(ctx, t)
		return topicRestoreFinished, nil
	}
	d = topicErrorDetail(err)
	if d == nil {
		return topicRestoreStop, err
	}
	if topicQuota(d) {
		m.remember(ctx, t)
		return topicRestoreQuota, err
	}
	if topicRegistrationGone(d) {
		return topicRestoreStop, err
	}
	refusal := mapBrokerError(err)
	m.dropped(t.Name, refusal)
	m.forget(ctx, t.Name)
	m.warnDropped(t.Name, refusal)
	return topicRestoreFinished, err
}

func (m *topicMemory) joinOnce(ctx context.Context, c localpb.LocalClient, agentID string, t Topic) error {
	timeout := m.rpcTimeout
	if timeout <= 0 {
		timeout = topicRestoreTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_, err := c.JoinTopic(ctx, &localpb.JoinTopicRequest{
		AgentId:     agentID,
		Name:        t.Name,
		IsPublic:    t.Public,
		Description: t.Description,
	})
	return err
}

func (m *topicMemory) waitFor(ctx context.Context, d time.Duration) error {
	if m.wait != nil {
		return m.wait(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func nextTopicRestoreBackoff(d time.Duration) time.Duration {
	d *= 2
	if d > topicRestoreBackoffMax {
		d = topicRestoreBackoffMax
	}
	return d
}

// topicRestoreJitter scales d by a random factor in [0.5, 1.5) and clamps the
// result to the restore bounds, so registrations refused together do not retry
// in lockstep.
func topicRestoreJitter(d time.Duration) time.Duration {
	jittered := time.Duration(float64(d) * (0.5 + rand.Float64()))
	if jittered > topicRestoreBackoffMax {
		return topicRestoreBackoffMax
	}
	if jittered < topicRestoreBackoffInitial {
		return topicRestoreBackoffInitial
	}
	return jittered
}

func topicErrorDetail(err error) *localpb.ErrorDetail {
	s, _ := status.FromError(err)
	if s == nil {
		return nil
	}
	for _, detail := range s.Details() {
		if d, ok := detail.(*localpb.ErrorDetail); ok {
			return d
		}
	}
	return nil
}

func topicQuota(d *localpb.ErrorDetail) bool {
	return d.GetCode() == localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED
}

// topicRegistrationGone reports whether d says the agent this restore joins as
// no longer exists; the entry is kept for the next registration.
func topicRegistrationGone(d *localpb.ErrorDetail) bool {
	return d.GetCode() == localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED
}

func (m *topicMemory) warnKept(name string, err error) {
	if m.log == nil {
		return
	}
	m.log.Warn("adapter: a topic is still refused by quota; retrying it with backoff while the connection stays up", "topic", name, "error", err)
}

func (m *topicMemory) warnDropped(name string, err error) {
	if m.log == nil {
		return
	}
	m.log.Warn("adapter: dropping a topic that could not be restored", "topic", name, "error", err)
}
