package broker

import (
	"errors"
	"sort"
	"time"

	"github.com/wangzw/peers/internal/config"
)

// sessionKeyInputs are E2's inputs: the new session key and the report fields
// that select a value when the key starts new.
type sessionKeyInputs struct {
	key           sessionKey
	continuedFrom string
	defaultTopics []string
}

type sessionDeclaration struct {
	name        string
	description string
}

// sessionDirectoryWork is the directory work a key change leaves for
// finishSessionKeyChange. Its fields are opaque to callers.
type sessionDirectoryWork struct {
	retire  []string
	declare []sessionDeclaration
}

// publicLocked reports whether broker.public is on. A missing key leaves the
// Broker private, so a test fake needs to set it only for public scenarios. A
// failed read logs a Warn naming the key and reports known false, so callers
// keep the retained topics' PublicTopics entries and declarations unchanged;
// new topics may take the non-public form. Callers must hold Broker.mu.
func (b *Broker) publicLocked() (isPublic, known bool) {
	if b.deps.Config == nil {
		return false, true
	}
	v, err := b.deps.Config.Get("broker.public")
	if err != nil {
		if errors.Is(err, config.ErrUnknownKey) {
			return false, true
		}
		if b.log != nil {
			b.log.Warn(EvAgentRegistered, "error", err, "key", "broker.public")
		}
		return false, false
	}
	return v.Bool, true
}

// warnSessionTopicDroppedLocked logs one dropped topic during a key change.
// Callers must hold Broker.mu.
func (b *Broker) warnSessionTopicDroppedLocked(uid uint32, name, reason string) {
	if b.log != nil {
		b.log.Warn(EvSessionTopicDropped, "uid", uid, "topic", name, "reason", reason)
	}
}

// changeSessionKeyLocked runs E2 step 1: it ends the agent's old live entry if
// any, finds or copies the new key's entry (or starts it new), and makes the
// agent's membership, PublicTopics and directory work match the value. The
// caller holds accountTopicMu and Broker.mu; call finishSessionKeyChange after
// releasing Broker.mu, still holding accountTopicMu.
func (b *Broker) changeSessionKeyLocked(a *agent, in sessionKeyInputs, now time.Time) *sessionDirectoryWork {
	if a == nil {
		return &sessionDirectoryWork{}
	}
	if a.session != nil && a.session.key == in.key {
		return &sessionDirectoryWork{}
	}
	uid := a.caller.UID

	if e := b.sessions.byKey[sessionTableKey{uid: uid, key: in.key}]; e != nil && e.agent != nil && e.agent != a {
		// The key is live under another agent; E1 and E3 refuse this before
		// E2 runs. Leave the agent's old entry untouched.
		return &sessionDirectoryWork{}
	}

	// E2 step 1 ends the old key before it looks up the new one, so an ended
	// entry evicted by the old key's end is no longer held and the new key's
	// value comes from rules 1 to 3.
	if a.session != nil {
		b.sessions.endLocked(a.session, b.entryTopicsLocked(a.session), now)
	}

	var valueTopics []sessionTopic
	revived := false
	if held := b.sessions.heldLocked(uid, in.key, now); held != nil {
		if held.agent != nil {
			return &sessionDirectoryWork{}
		}
		if b.sessions.reviveLocked(held, a) {
			valueTopics = append([]sessionTopic(nil), held.topics...)
			revived = true
		}
	}
	if !revived {
		if src := b.sessions.sourceLocked(uid, in.key, in.continuedFrom, now); src != nil {
			valueTopics = b.entryTopicsLocked(src)
			b.sessions.newLiveLocked(uid, in.key, a, valueTopics, src.updatedAt)
		} else {
			if b.autoJoinLocked() {
				for _, name := range in.defaultTopics {
					valueTopics = append(valueTopics, sessionTopic{name: name})
				}
			}
			b.sessions.newLiveLocked(uid, in.key, a, valueTopics, now)
		}
	}

	currentNames := b.deps.Topics.TopicsOf(a.id)
	current := make(map[string]struct{}, len(currentNames))
	for _, name := range currentNames {
		current[name] = struct{}{}
	}
	desired := make(map[string]sessionTopic, len(valueTopics))
	for _, t := range valueTopics {
		desired[t.name] = t
	}

	removed := make(map[string]struct{})
	var left []string
	for _, name := range currentNames {
		if _, ok := desired[name]; !ok {
			left = append(left, name)
		}
	}
	sort.Strings(left)
	for _, name := range left {
		_ = b.deps.Topics.Leave(a.id, name)
		if _, ok := a.public[name]; ok {
			delete(a.public, name)
			removed[name] = struct{}{}
		}
	}

	isPublic, publicKnown := b.publicLocked()
	var declares []sessionDeclaration
	for _, v := range valueTopics {
		name := v.name
		if _, stayed := current[name]; stayed {
			if !publicKnown {
				// A failed read leaves retained topics' PublicTopics entries
				// and declarations untouched, as applyCurrentPublic does.
				continue
			}
			oldDesc, wasPublic := a.public[name]
			switch {
			case v.public && isPublic:
				if !wasPublic || oldDesc != v.description {
					a.public[name] = v.description
					declares = append(declares, sessionDeclaration{name: name, description: v.description})
				}
			case wasPublic:
				delete(a.public, name)
				removed[name] = struct{}{}
			}
			continue
		}
		if b.overAccountTopicLimitLocked(a, name) {
			b.warnSessionTopicDroppedLocked(uid, name, ErrTopicQuotaExceeded.Error())
			continue
		}
		if err := b.deps.Topics.Join(a.id, name); err != nil {
			b.warnSessionTopicDroppedLocked(uid, name, err.Error())
			continue
		}
		if v.public && isPublic {
			a.public[name] = v.description
			declares = append(declares, sessionDeclaration{name: name, description: v.description})
		}
	}

	var retire []string
	for name := range removed {
		if !b.publicTopicInUseLocked(name) {
			retire = append(retire, name)
		}
	}
	sort.Strings(retire)
	return &sessionDirectoryWork{retire: retire, declare: declares}
}

// finishSessionKeyChange runs E2 steps 2 and 3 and queues the agent's new
// session value on every open registration. The caller holds accountTopicMu
// and not Broker.mu. It tolerates the agent having left the table meanwhile.
func (b *Broker) finishSessionKeyChange(a *agent, w *sessionDirectoryWork) {
	if a == nil || w == nil {
		return
	}
	dir := b.directory()
	for _, name := range w.retire {
		dir.RetirePublicTopic(name)
	}
	failed := make([]bool, len(w.declare))
	for i, d := range w.declare {
		if err := dir.DeclarePublicTopic(d.name, d.description); err != nil {
			failed[i] = true
		}
	}

	b.mu.Lock()
	var retireAfter []string
	for i, d := range w.declare {
		if !failed[i] {
			continue
		}
		delete(a.public, d.name)
		if !b.publicTopicInUseLocked(d.name) {
			retireAfter = append(retireAfter, d.name)
		}
	}
	registered := b.agents[a.id] == a
	if !registered {
		for i, d := range w.declare {
			if failed[i] {
				continue
			}
			if !b.publicTopicInUseLocked(d.name) {
				retireAfter = append(retireAfter, d.name)
			}
		}
	}
	if a.session != nil {
		if v := b.sessionValueLocked(a); v != nil {
			b.pushSessionValueLocked(a, v)
		}
	}
	b.mu.Unlock()

	sort.Strings(retireAfter)
	for _, name := range retireAfter {
		dir.RetirePublicTopic(name)
	}
}

// endSessionKeyLocked runs E4 when an agent leaves the table, ending its live
// entry with the membership, public flags and descriptions it holds at that
// moment. Callers must hold Broker.mu, and for a session-bound agent also
// accountTopicMu.
func (b *Broker) endSessionKeyLocked(a *agent, now time.Time) {
	if a == nil || a.session == nil || b.sessions == nil {
		return
	}
	b.sessions.endLocked(a.session, b.entryTopicsLocked(a.session), now)
}
