package broker

import (
	"sort"
	"sync"
)

// fakeAgents is a localAgents fake over an in-memory snapshot table.
type fakeAgents struct {
	mu   sync.Mutex
	byID map[string]agentView
}

func newFakeAgents(views ...agentView) *fakeAgents {
	f := &fakeAgents{byID: make(map[string]agentView, len(views))}
	for _, view := range views {
		f.byID[view.ID] = view
	}
	return f
}

func (f *fakeAgents) Lookup(id string) (agentView, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	view, ok := f.byID[id]
	return view, ok
}

// All returns the snapshots sorted by ID, like Broker.allAgents.
func (f *fakeAgents) All() []agentView {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]agentView, 0, len(f.byID))
	for _, view := range f.byID {
		out = append(out, view)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

var _ localAgents = (*fakeAgents)(nil)
