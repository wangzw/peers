package topic

import (
	"sort"

	"github.com/wangzw/peers/internal/link"
)

// visible returns the local topic names that local and other share, ascending,
// or nil when they share none; a zero Peer means a local agent named by ID, and a
// non-zero Peer selects the link with Ref its roster entry.
func visible(lt *localTable, peers map[link.Fingerprint]*peerState, retained map[link.Fingerprint]retainedRoster, local AgentID, other AgentRef) []string {
	if lt == nil {
		return nil
	}
	la, ok := lt.agents[local]
	if !ok || len(la.topics) == 0 {
		return nil
	}

	var shared []string
	if other.Peer.IsZero() {
		oa, ok := lt.agents[other.ID]
		if !ok {
			return nil
		}
		shared = sharedTopicNames(querySortedTopics(la.topics), oa.topics)
	} else {
		ps := peers[other.Peer]
		kept := retained[other.Peer]
		if ps == nil && len(kept) == 0 {
			return nil
		}
		for _, name := range querySortedTopics(la.topics) {
			if _, ok := sharedMember(ps, kept, name, other.Ref); ok {
				shared = append(shared, name)
			}
		}
	}
	if len(shared) == 0 {
		return nil
	}
	return shared
}

// visibleAgents orders local agents before remote ones and merges a remote agent
// in several shared topics into one entry.
func visibleAgents(lt *localTable, peers map[link.Fingerprint]*peerState, retained map[link.Fingerprint]retainedRoster, local AgentID) []VisibleAgent {
	if lt == nil {
		return nil
	}
	la, ok := lt.agents[local]
	if !ok || len(la.topics) == 0 {
		return nil
	}

	var out []VisibleAgent

	localTopics := querySortedTopics(la.topics)

	ids := make([]AgentID, 0, len(lt.agents))
	for id := range lt.agents {
		if id != local {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		shared := sharedTopicNames(localTopics, lt.agents[id].topics)
		if len(shared) == 0 {
			continue
		}
		out = append(out, VisibleAgent{
			Agent:  AgentRef{ID: id},
			Member: lt.agents[id].info,
			Shared: shared,
		})
	}

	fps := make([]link.Fingerprint, 0, len(peers))
	for fp := range peers {
		fps = append(fps, fp)
	}
	for fp := range retained {
		if _, ok := peers[fp]; !ok {
			fps = append(fps, fp)
		}
	}
	sortByBytes(fps)

	for _, fp := range fps {
		ps := peers[fp]
		kept := retained[fp]
		type remoteEntry struct {
			shared []string
			member Member
			onLink bool
		}
		byRef := map[string]*remoteEntry{}
		for _, name := range localTopics {
			entries, onLink := sourceEntries(ps, kept, name)
			for ref, member := range entries {
				if ref == "" {
					continue
				}
				e, ok := byRef[ref]
				if !ok {
					e = &remoteEntry{member: member, onLink: onLink}
					byRef[ref] = e
				} else if onLink && !e.onLink {
					e.member = member
					e.onLink = true
				}
				e.shared = append(e.shared, name)
			}
		}

		refs := make([]string, 0, len(byRef))
		for ref := range byRef {
			refs = append(refs, ref)
		}
		sort.Strings(refs)
		for _, ref := range refs {
			e := byRef[ref]
			out = append(out, VisibleAgent{
				Agent:  AgentRef{Peer: fp, Ref: ref},
				Member: e.member,
				Shared: e.shared,
			})
		}
	}
	return out
}

// remoteMembers returns the peer's agents under the shared digests and the
// retained topics that still have a local member, deduplicated by Ref and
// ordered by Ref, or nil when there are none.
func remoteMembers(lt *localTable, ps *peerState, retained retainedRoster) []Member {
	names := map[string]struct{}{}
	for _, name := range sharedNames(ps) {
		names[name] = struct{}{}
	}
	for name := range retained {
		if _, ok := names[name]; ok {
			continue
		}
		if lt != nil && len(lt.topics[name]) == 0 {
			continue
		}
		names[name] = struct{}{}
	}
	if len(names) == 0 {
		return nil
	}

	first := map[string]Member{}
	firstOnLink := map[string]bool{}
	for _, name := range sortedKeys(names) {
		entries, onLink := sourceEntries(ps, retained, name)
		for ref, member := range entries {
			if ref == "" {
				continue
			}
			if _, ok := first[ref]; !ok {
				first[ref] = member
				firstOnLink[ref] = onLink
			} else if onLink && !firstOnLink[ref] {
				first[ref] = member
				firstOnLink[ref] = true
			}
		}
	}
	if len(first) == 0 {
		return nil
	}
	refs := make([]string, 0, len(first))
	for ref := range first {
		refs = append(refs, ref)
	}
	sort.Strings(refs)
	out := make([]Member, 0, len(refs))
	for _, ref := range refs {
		out = append(out, first[ref])
	}
	return out
}

func sharedMember(ps *peerState, retained retainedRoster, name, ref string) (Member, bool) {
	if ref == "" {
		return Member{}, false
	}
	entries, _ := sourceEntries(ps, retained, name)
	member, ok := entries[ref]
	return member, ok
}

func sharedNames(ps *peerState) []string {
	if ps == nil {
		return nil
	}
	names := make([]string, 0, len(ps.shared))
	for d := range ps.shared {
		names = append(names, ps.recvName[d])
	}
	sort.Strings(names)
	return names
}

func querySortedTopics(topics map[string]struct{}) []string {
	return sortedKeys(topics)
}

func sharedTopicNames(localTopics []string, other map[string]struct{}) []string {
	var shared []string
	for _, name := range localTopics {
		if _, ok := other[name]; ok {
			shared = append(shared, name)
		}
	}
	return shared
}
