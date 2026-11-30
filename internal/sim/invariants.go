package sim

import (
	"fmt"
	"sort"

	"github.com/VideoGameOutlaw/quorumcraft/internal/kv"
	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
)

type grantKey struct {
	term raft.Term
	to   raft.NodeID
}

type sessionKey struct {
	client uint64
	seq    uint64
}

type invariants struct {
	leaders      map[raft.Term]raft.NodeID
	maxTerm      map[raft.NodeID]raft.Term
	maxApplied   map[raft.NodeID]raft.Index
	prevCommit   map[raft.NodeID]raft.Index
	firstApplied map[raft.Index]raft.Entry
	committed    map[raft.Index]raft.Entry
	grants       map[grantKey]map[raft.NodeID]bool
	executed     map[raft.NodeID]map[sessionKey]bool
	lastLeader   raft.NodeID
	leaderSince  int64
	reported     map[string]bool
}

func newInvariants() invariants {
	return invariants{
		leaders:      map[raft.Term]raft.NodeID{},
		maxTerm:      map[raft.NodeID]raft.Term{},
		maxApplied:   map[raft.NodeID]raft.Index{},
		prevCommit:   map[raft.NodeID]raft.Index{},
		firstApplied: map[raft.Index]raft.Entry{},
		committed:    map[raft.Index]raft.Entry{},
		grants:       map[grantKey]map[raft.NodeID]bool{},
		executed:     map[raft.NodeID]map[sessionKey]bool{},
		reported:     map[string]bool{},
	}
}

func (v *invariants) recordGrant(term raft.Term, to, from raft.NodeID) {
	k := grantKey{term: term, to: to}
	m := v.grants[k]
	if m == nil {
		m = map[raft.NodeID]bool{}
		v.grants[k] = m
	}
	m[from] = true
}

// recordExecuted enforces exactly-once execution per client session on each
// replica: a repeated (client, seq) must be answered from the session cache,
// not executed again.
func (v *invariants) recordExecuted(s *Simulator, id raft.NodeID, cmd kv.Command, res kv.Result) {
	if cmd.Seq == 0 || cmd.Kind == kv.KindGet || cmd.Kind == kv.KindScan {
		return
	}
	m := v.executed[id]
	if m == nil {
		m = map[sessionKey]bool{}
		v.executed[id] = m
	}
	k := sessionKey{client: cmd.Client, seq: cmd.Seq}
	if m[k] && !res.Duplicate {
		v.report(s, "exactly-once violated: client %d seq %d executed twice on node %d", cmd.Client, cmd.Seq, id)
	}
	m[k] = true
}

func (v *invariants) report(s *Simulator, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	if v.reported[msg] {
		return
	}
	v.reported[msg] = true
	s.addErr(fmt.Errorf("%s", msg))
}

func (v *invariants) recordApply(idx raft.Index, e raft.Entry) {
	if old, ok := v.firstApplied[idx]; ok {
		if old.Term != e.Term || old.Type != e.Type || string(old.Data) != string(e.Data) {
			// Signalled through a sentinel; checked in checkStep via this map.
			v.firstApplied[idx] = raft.Entry{Term: 1<<63 - 1}
			return
		}
	}
	if _, ok := v.firstApplied[idx]; !ok {
		v.firstApplied[idx] = cloneEntry(e)
	}
	if old, ok := v.committed[idx]; ok {
		if old.Term != e.Term || old.Type != e.Type || string(old.Data) != string(e.Data) {
			v.committed[idx] = raft.Entry{Term: 1<<63 - 1}
		}
	}
}

func cloneEntry(e raft.Entry) raft.Entry {
	return raft.Entry{Term: e.Term, Type: e.Type, Data: append([]byte(nil), e.Data...)}
}

func sameEntry(a, b raft.Entry) bool {
	return a.Term == b.Term && a.Type == b.Type && string(a.Data) == string(b.Data)
}

func sortedNodeIDs(s *Simulator) []raft.NodeID {
	ids := make([]raft.NodeID, 0, len(s.nodes))
	for id := range s.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func sortedIndexKeys(m map[raft.Index]raft.Entry) []raft.Index {
	keys := make([]raft.Index, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	return keys
}

func (v *invariants) checkStep(s *Simulator) {
	for _, id := range sortedIndexKeys(v.firstApplied) {
		if v.firstApplied[id].Term == 1<<63-1 {
			v.report(s, "state machine safety violation: conflicting entries applied at index %d", id)
		}
	}
	for _, id := range sortedIndexKeys(v.committed) {
		if v.committed[id].Term == 1<<63-1 {
			v.report(s, "committed entry overwritten at index %d", id)
		}
	}

	for _, nid := range sortedNodeIDs(s) {
		n := s.nodes[nid]
		if !n.alive {
			continue
		}
		r := n.r
		term := r.Term()
		if term < v.maxTerm[n.id] {
			v.report(s, "monotonic terms violated: node %d went from term %d to %d", n.id, v.maxTerm[n.id], term)
		}
		v.maxTerm[n.id] = term

		applied := r.AppliedIndex()
		if applied < v.maxApplied[n.id] {
			v.report(s, "applied index regressed on node %d: %d -> %d", n.id, v.maxApplied[n.id], applied)
		}
		v.maxApplied[n.id] = applied

		if applied > r.CommitIndex() {
			v.report(s, "node %d applied index %d exceeds commit index %d", n.id, applied, r.CommitIndex())
		}
		lg := r.Log()
		if applied > lg.LastIndex() && applied != lg.BaseIndex() {
			v.report(s, "node %d applied index %d beyond its log (last %d, base %d)", n.id, applied, lg.LastIndex(), lg.BaseIndex())
		}
		if lg.LastIndex() < lg.BaseIndex() {
			v.report(s, "node %d log last index %d is before snapshot base %d", n.id, lg.LastIndex(), lg.BaseIndex())
		}
		for idx := lg.BaseIndex() + 1; idx <= lg.LastIndex(); idx++ {
			e, ok := lg.At(idx)
			if !ok {
				v.report(s, "node %d has a hole in its log at index %d", n.id, idx)
				break
			}
			if e.Term == 0 {
				v.report(s, "node %d has a zero-term entry at index %d", n.id, idx)
				break
			}
			if idx > lg.BaseIndex()+1 {
				if prev, ok := lg.At(idx - 1); ok && e.Term < prev.Term {
					v.report(s, "node %d log terms decrease at index %d", n.id, idx)
					break
				}
			}
		}

		// Committed entries are immutable.
		commit := r.CommitIndex()
		if r.State() == raft.StateLeader && commit > v.prevCommit[n.id] && lg.TermAt(commit) != term {
			v.report(s, "leader %d advanced commit to index %d from term %d, not its own term %d", n.id, commit, lg.TermAt(commit), term)
		}
		start := v.prevCommit[n.id] + 1
		if start <= lg.BaseIndex() {
			start = lg.BaseIndex() + 1
		}
		for idx := start; idx <= commit; idx++ {
			e, ok := lg.At(idx)
			if !ok {
				continue
			}
			if old, ok := v.committed[idx]; ok && old.Term != 1<<63-1 {
				if !sameEntry(old, e) {
					v.committed[idx] = raft.Entry{Term: 1<<63 - 1}
					v.report(s, "committed entry at index %d was replaced on node %d", idx, n.id)
				}
			} else if !ok {
				v.committed[idx] = cloneEntry(e)
			}
		}
		if commit > v.prevCommit[n.id] {
			v.prevCommit[n.id] = commit
		}

		if r.State() == raft.StateLeader {
			if prev, ok := v.leaders[term]; ok && prev != n.id {
				v.report(s, "election safety violated: nodes %d and %d both led term %d", prev, n.id, term)
			}
			v.leaders[term] = n.id

			// A leader must have won a real election in this term: a majority
			// of voting members (including itself) must have granted it a vote
			// after the term began.
			if !r.InJointConsensus() {
				voters := r.Membership().Voters
				granted := 1
				for _, id := range voters {
					if id == n.id {
						continue
					}
					if v.grants[grantKey{term: term, to: n.id}][id] {
						granted++
					}
				}
				if granted < len(voters)/2+1 {
					v.report(s, "leader %d in term %d lacks a majority of votes in that term (%d/%d)", n.id, term, granted, len(voters))
				}
			}

			// Leader completeness: every entry committed in an earlier term
			// must be present in the new leader's log.
			for _, idx := range sortedIndexKeys(v.committed) {
				ce := v.committed[idx]
				if ce.Term == 1<<63-1 || ce.Term >= term || idx <= lg.BaseIndex() {
					continue
				}
				if idx > lg.LastIndex() || lg.TermAt(idx) != ce.Term {
					v.report(s, "leader completeness violated: leader %d (term %d) lacks committed entry %d (term %d)", n.id, term, idx, ce.Term)
					break
				}
			}

			if v.lastLeader != n.id {
				v.lastLeader = n.id
				v.leaderSince = s.clock
			}
		}
	}
	v.checkLogMatching(s)
	if v.lastLeader != 0 {
		l := s.nodes[v.lastLeader]
		if l == nil || !l.alive || l.r.State() != raft.StateLeader {
			v.lastLeader = 0
		}
	}
}

// checkLogMatching verifies the Raft log matching property: if two logs contain
// an entry with the same index and term, then every preceding entry is
// identical. A rolling hash over the comparable suffix makes this linear in log
// length per pair.
func (v *invariants) checkLogMatching(s *Simulator) {
	ids := make([]raft.NodeID, 0, len(s.nodes))
	for id := range s.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for i := 0; i < len(ids); i++ {
		a := s.nodes[ids[i]]
		if !a.alive {
			continue
		}
		for j := i + 1; j < len(ids); j++ {
			b := s.nodes[ids[j]]
			if !b.alive {
				continue
			}
			la, lb := a.r.Log(), b.r.Log()
			start := la.BaseIndex()
			if lb.BaseIndex() > start {
				start = lb.BaseIndex()
			}
			start++
			last := la.LastIndex()
			if lb.LastIndex() < last {
				last = lb.LastIndex()
			}
			var ha, hb uint64 = 1469598103934665603, 1469598103934665603
			for idx := start; idx <= last; idx++ {
				ea, oka := la.At(idx)
				eb, okb := lb.At(idx)
				if !oka || !okb {
					break
				}
				ha = hashEntry(ha, ea)
				hb = hashEntry(hb, eb)
				if ea.Term == eb.Term {
					if !sameEntry(ea, eb) {
						v.report(s, "log matching violated: nodes %d and %d differ at index %d with the same term %d", a.id, b.id, idx, ea.Term)
						break
					}
					if ha != hb {
						v.report(s, "log matching violated: nodes %d and %d have different prefixes at index %d", a.id, b.id, idx)
						break
					}
				}
			}
		}
	}
}

func hashEntry(h uint64, e raft.Entry) uint64 {
	const prime = 1099511628211
	step := func(x uint64) uint64 {
		h ^= x
		return h * prime
	}
	h = step(uint64(e.Term))
	h = step(uint64(e.Type))
	for _, b := range e.Data {
		h = step(uint64(b))
	}
	return h
}

func (v *invariants) checkFinal(s *Simulator) []error {
	if s.clock-s.lastFault < int64(s.cfg.Options.ElectionTick*4) {
		return nil
	}
	leader := s.findLeader()
	if leader == nil {
		return nil
	}
	// All voters reachable and alive: they must converge.
	for _, nid := range sortedNodeIDs(s) {
		n := s.nodes[nid]
		if !n.alive || n.learner || !n.r.IsVoter(n.id) {
			continue
		}
		if leader.id != n.id && (!s.canReach(leader.id, n.id) || !s.canReach(n.id, leader.id)) {
			return nil
		}
	}
	var errs []error
	for _, nid := range sortedNodeIDs(s) {
		n := s.nodes[nid]
		if !n.alive || n.learner || !n.r.IsVoter(n.id) {
			continue
		}
		min := leader.r.CommitIndex()
		if n.r.CommitIndex() < min {
			min = n.r.CommitIndex()
		}
		ll := leader.r.Log()
		nl := n.r.Log()
		for idx := raft.Index(1); idx <= min; idx++ {
			if idx <= ll.BaseIndex() || idx <= nl.BaseIndex() {
				continue
			}
			if ll.TermAt(idx) != nl.TermAt(idx) {
				errs = append(errs, fmt.Errorf("nodes %d and %d disagree at committed index %d (terms %d vs %d)", leader.id, n.id, idx, ll.TermAt(idx), nl.TermAt(idx)))
				break
			}
		}
		if leader.r.CommitIndex() >= 20 && n.r.CommitIndex()+20 < leader.r.CommitIndex() {
			errs = append(errs, fmt.Errorf("no progress: node %d commit %d lags leader %d commit %d", n.id, n.r.CommitIndex(), leader.id, leader.r.CommitIndex()))
		}
	}
	return errs
}
