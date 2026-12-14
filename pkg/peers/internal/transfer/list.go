package transfer

import (
	"sort"
	"time"
)

// finishedMax is how many finished transfers Transfers lists at most.
const finishedMax = 100

// pruneFinishedLocked drops finished transfers past their retention and keeps
// the newest finishedMax of the rest; the caller holds e.mu.
func (e *Engine) pruneFinishedLocked(now time.Time) {
	cutoff := now.Add(-finishedRetention())
	var finished []*entry
	for id, ent := range e.entries {
		if !ent.state.terminal() {
			continue
		}
		if ent.ended.Before(cutoff) {
			delete(e.entries, id)
			continue
		}
		finished = append(finished, ent)
	}
	if len(finished) <= finishedMax {
		return
	}
	sort.Slice(finished, func(i, j int) bool { return finished[i].seq < finished[j].seq })
	for _, ent := range finished[:len(finished)-finishedMax] {
		delete(e.entries, ent.offerID)
	}
}
