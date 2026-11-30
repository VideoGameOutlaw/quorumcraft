package sim

import (
	"fmt"
	"slices"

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

// committedEntry is what the simulator knows about one committed log position.
type committedEntry struct {
	entry raft.Entry
	term  raft.Term // term of the server on which the commit was first seen
	state string    // state machine image after applying it, "" until applied
}

// invariants watches every server from outside. It never asks the code under
// test whether something is safe: quorums, for example, are counted here.
type invariants struct {
	leaders     map[raft.Term]raft.NodeID
	maxTerm     map[raft.NodeID]raft.Term
	seenApplied map[raft.NodeID]raft.Index
	seenCommit  map[raft.NodeID]raft.Index
	logVersion  map[raft.NodeID]uint64
	leaderTerm  map[raft.NodeID]raft.Term // term it led at the previous step, 0 if none
	committed   []committedEntry          // committed[i] is index i+1
	grants      map[grantKey]map[raft.NodeID]bool
	executed    map[raft.NodeID]map[sessionKey]bool
	reported    map[string]bool
}

func newInvariants() invariants {
	return invariants{
		leaders:     map[raft.Term]raft.NodeID{},
		maxTerm:     map[raft.NodeID]raft.Term{},
		seenApplied: map[raft.NodeID]raft.Index{},
		seenCommit:  map[raft.NodeID]raft.Index{},
		logVersion:  map[raft.NodeID]uint64{},
		leaderTerm:  map[raft.NodeID]raft.Term{},
		grants:      map[grantKey]map[raft.NodeID]bool{},
		executed:    map[raft.NodeID]map[sessionKey]bool{},
		reported:    map[string]bool{},
	}
}

func (v *invariants) report(s *Simulator, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	if v.reported[msg] {
		return
	}
	v.reported[msg] = true
	s.addErr(fmt.Errorf("%s", msg))
}

func (v *invariants) recordGrant(term raft.Term, to, from raft.NodeID) {
	k := grantKey{term: term, to: to}
	if v.grants[k] == nil {
		v.grants[k] = map[raft.NodeID]bool{}
	}
	v.grants[k][from] = true
}

// restarted forgets what is volatile. Terms and votes must not go backwards, but
// the commit and applied indices restart at the snapshot.
func (v *invariants) restarted(n *node) {
	v.seenApplied[n.id] = n.applied
	v.seenCommit[n.id] = n.applied
	v.leaderTerm[n.id] = 0
	delete(v.logVersion, n.id)
	delete(v.executed, n.id)
}

// installed checks a state machine that was replaced by a snapshot.
func (v *invariants) installed(s *Simulator, n *node) {
	delete(v.executed, n.id)
	v.checkState(s, n, n.applied)
}

// checkPromise verifies, as a message leaves, that the promise in it is already
// on the sender's disk.
func (v *invariants) checkPromise(s *Simulator, n *node, m raft.Message) {
	switch {
	case m.Kind == raft.MsgVoteResp && m.VoteGrant:
		if n.dur.hard.Term != m.Term || n.dur.hard.VotedFor != m.To {
			v.report(s, "node %d sent a vote for %d in term %d before it was durable", n.id, m.To, m.Term)
		}
	case m.Kind == raft.MsgVote:
		if n.dur.hard.Term != m.Term || n.dur.hard.VotedFor != n.id {
			v.report(s, "candidate %d asked for votes in term %d before its own vote was durable", n.id, m.Term)
		}
		if n.campaigned != m.Term {
			n.campaigned = m.Term
			if !m.Transfer && !n.preGranted {
				v.report(s, "candidate %d raised its term to %d without winning a pre-vote", n.id, m.Term)
			}
			n.preGranted = false
		}
	case m.Kind == raft.MsgAppResp && m.Success:
		if m.LastIndex > n.dur.last() {
			v.report(s, "node %d acknowledged index %d, its disk ends at %d", n.id, m.LastIndex, n.dur.last())
		}
	}
}

// recordExecuted enforces exactly-once execution per client session on each
// replica: a repeated (client, seq) must be answered from the session cache,
// not executed again.
func (v *invariants) recordExecuted(s *Simulator, id raft.NodeID, cmd kv.Command, res kv.Result) {
	if cmd.Seq == 0 {
		return
	}
	if v.executed[id] == nil {
		v.executed[id] = map[sessionKey]bool{}
	}
	k := sessionKey{client: cmd.Client, seq: cmd.Seq}
	if v.executed[id][k] && !res.Duplicate {
		v.report(s, "exactly-once violated: client %d seq %d executed twice on node %d", cmd.Client, cmd.Seq, id)
	}
	v.executed[id][k] = true
}

// recordApply checks that every server applies the same entry at an index and
// arrives at the same state.
func (v *invariants) recordApply(s *Simulator, n *node, idx raft.Index, e raft.Entry) {
	v.recordCommitted(s, n, idx, e)
	v.checkState(s, n, idx)
}

func (v *invariants) checkState(s *Simulator, n *node, idx raft.Index) {
	if idx == 0 || idx > raft.Index(len(v.committed)) {
		return
	}
	ce := &v.committed[idx-1]
	state := string(n.store.Fingerprint())
	if ce.state == "" {
		ce.state = state
	} else if ce.state != state {
		v.report(s, "state machine safety violated: node %d holds a different state after index %d", n.id, idx)
	}
}

// recordCommitted notes the first commit of an index and compares later ones.
func (v *invariants) recordCommitted(s *Simulator, n *node, idx raft.Index, e raft.Entry) {
	if idx <= raft.Index(len(v.committed)) {
		if !sameEntry(v.committed[idx-1].entry, e) {
			v.report(s, "state machine safety violated: node %d committed a different entry at index %d", n.id, idx)
		}
		return
	}
	if idx != raft.Index(len(v.committed))+1 {
		v.report(s, "node %d committed index %d, the next one is %d", n.id, idx, len(v.committed)+1)
		return
	}
	// The rule of the protocol, counted independently: at the moment of commit
	// the entry is on the disks of a majority of the voters.
	if conf, _ := n.r.Conf(); n.r.State() == raft.StateLeader {
		if !s.onQuorum(conf, func(m *node) bool { return m.dur.has(idx, e.Term) }) {
			v.report(s, "leader %d committed index %d without a durable quorum", n.id, idx)
		}
	}
	v.committed = append(v.committed, committedEntry{entry: cloneEntry(e), term: n.r.Term()})
}

// onQuorum evaluates a predicate over the voters of conf, both halves if joint.
func (s *Simulator) onQuorum(conf raft.ConfState, ok func(*node) bool) bool {
	holds := func(set []raft.NodeID) bool {
		got := 0
		for _, id := range set {
			if m := s.nodes[id]; m != nil && ok(m) {
				got++
			}
		}
		return got*2 > len(set)
	}
	return holds(conf.Voters) && (len(conf.OldVoters) == 0 || holds(conf.OldVoters))
}

func sameConf(a, b raft.ConfState) bool {
	return slices.Equal(a.OldVoters, b.OldVoters) && slices.Equal(a.Voters, b.Voters) && slices.Equal(a.Learners, b.Learners)
}

func cloneEntry(e raft.Entry) raft.Entry {
	return raft.Entry{Term: e.Term, Type: e.Type, Data: append([]byte(nil), e.Data...)}
}

func sameEntry(a, b raft.Entry) bool {
	return a.Term == b.Term && a.Type == b.Type && string(a.Data) == string(b.Data)
}

func (v *invariants) checkStep(s *Simulator) {
	logsChanged := false
	for _, id := range s.ids {
		n := s.nodes[id]
		if !n.alive {
			continue
		}
		v.checkNode(s, n)
		if ver, ok := v.logVersion[id]; !ok || ver != n.r.Log().Version() {
			v.logVersion[id] = n.r.Log().Version()
			v.checkLog(s, n)
			logsChanged = true
		}
	}
	if logsChanged {
		v.checkLogMatching(s)
	}
	if s.cfg.LeaseRead {
		v.checkLeases(s)
	}
}

func (v *invariants) checkNode(s *Simulator, n *node) {
	r := n.r
	term := r.Term()
	if term < v.maxTerm[n.id] {
		v.report(s, "monotonic terms violated: node %d went from term %d to %d", n.id, v.maxTerm[n.id], term)
	}
	v.maxTerm[n.id] = term

	if n.applied < v.seenApplied[n.id] {
		v.report(s, "applied index regressed on node %d: %d -> %d", n.id, v.seenApplied[n.id], n.applied)
	}
	v.seenApplied[n.id] = n.applied
	commit := r.CommitIndex()
	if n.applied > commit {
		v.report(s, "node %d applied index %d exceeds commit index %d", n.id, n.applied, commit)
	}
	if commit > r.Log().LastIndex() {
		v.report(s, "node %d commit index %d is beyond its log (%d)", n.id, commit, r.Log().LastIndex())
	}

	leading := r.State() == raft.StateLeader
	was := v.leaderTerm[n.id]
	v.leaderTerm[n.id] = 0
	if leading {
		v.leaderTerm[n.id] = term
		if was != term {
			v.checkNewLeader(s, n)
		} else if commit > v.seenCommit[n.id] && r.Log().TermAt(commit) != term {
			// Raft 5.4.2, seen from outside.
			v.report(s, "leader %d advanced commit to index %d from term %d, not its own term %d", n.id, commit, r.Log().TermAt(commit), term)
		}
		if conf, committed := r.Conf(); committed && r.CommitIndex() > 0 && len(conf.OldVoters) == 0 &&
			r.Log().TermAt(commit) == term && !r.IsVoter(n.id) {
			v.report(s, "node %d still leads although it was removed from the cluster", n.id)
		}
	}
	for idx := v.seenCommit[n.id] + 1; idx <= commit; idx++ {
		if e, ok := r.Log().At(idx); ok {
			v.recordCommitted(s, n, idx, e)
		}
	}
	if commit > v.seenCommit[n.id] {
		v.seenCommit[n.id] = commit
	}
}

// checkNewLeader runs once per leader and term.
func (v *invariants) checkNewLeader(s *Simulator, n *node) {
	term, lg := n.r.Term(), n.r.Log()
	s.cov["election won"]++
	if prev, ok := v.leaders[term]; ok && prev != n.id {
		v.report(s, "election safety violated: nodes %d and %d both led term %d", prev, n.id, term)
	}
	v.leaders[term] = n.id
	conf, _ := n.r.Conf()
	if len(conf.OldVoters) > 0 {
		s.cov["election won in joint configuration"]++
	}
	if len(conf.Voters) == 1 && len(conf.OldVoters) == 0 {
		s.cov["election won by a lone voter"]++
	}
	granted := v.grants[grantKey{term: term, to: n.id}]
	if !s.onQuorum(conf, func(m *node) bool { return m.id == n.id || granted[m.id] }) {
		v.report(s, "leader %d in term %d lacks a majority of votes in that term", n.id, term)
	}
	// Leader completeness: everything committed in an earlier term is in the
	// new leader's log.
	for i := len(v.committed) - 1; i >= 0; i-- {
		idx, ce := raft.Index(i+1), v.committed[i]
		if idx <= lg.BaseIndex() {
			break
		}
		if ce.term < term && (idx > lg.LastIndex() || lg.TermAt(idx) != ce.entry.Term) {
			v.report(s, "leader completeness violated: leader %d (term %d) lacks committed entry %d (term %d)", n.id, term, idx, ce.entry.Term)
			break
		}
	}
}

func (v *invariants) checkLog(s *Simulator, n *node) {
	lg := n.r.Log()
	if n.dur.last() != lg.LastIndex() || n.dur.base != lg.BaseIndex() {
		v.report(s, "node %d disk holds (%d,%d], memory (%d,%d]", n.id, n.dur.base, n.dur.last(), lg.BaseIndex(), lg.LastIndex())
	}
	if got, _ := n.r.Conf(); !sameConf(got, n.dur.conf(n.bootstrap)) {
		v.report(s, "node %d uses configuration %v, the latest in its log is %v", n.id, got, n.dur.conf(n.bootstrap))
	}
	prev := lg.BaseTerm()
	for idx := lg.BaseIndex() + 1; idx <= lg.LastIndex(); idx++ {
		t := lg.TermAt(idx)
		if t == 0 || t < prev {
			v.report(s, "node %d log terms decrease at index %d", n.id, idx)
			return
		}
		prev = t
	}
}

// checkLogMatching verifies the Raft log matching property: if two logs contain
// an entry with the same index and term, then every preceding entry is
// identical.
func (v *invariants) checkLogMatching(s *Simulator) {
	for i, ida := range s.ids {
		a := s.nodes[ida]
		if !a.alive {
			continue
		}
		for _, idb := range s.ids[i+1:] {
			b := s.nodes[idb]
			if !b.alive {
				continue
			}
			la, lb := a.r.Log(), b.r.Log()
			lo, hi := la.BaseIndex(), la.LastIndex()
			if lb.BaseIndex() > lo {
				lo = lb.BaseIndex()
			}
			if lb.LastIndex() < hi {
				hi = lb.LastIndex()
			}
			differ := raft.Index(0)
			for idx := lo + 1; idx <= hi; idx++ {
				ea, _ := la.At(idx)
				eb, _ := lb.At(idx)
				if !sameEntry(ea, eb) && differ == 0 {
					differ = idx
				}
				if ea.Term == eb.Term && differ != 0 {
					v.report(s, "log matching violated: nodes %d and %d agree on the term at index %d but differ at %d", a.id, b.id, idx, differ)
					break
				}
			}
		}
	}
}

// checkLeases looks for a lease that outlived its leader, whether or not a
// client happens to read at that moment.
func (v *invariants) checkLeases(s *Simulator) {
	newest := s.newestLeader()
	for _, n := range s.leaders() {
		if idx, ok := n.r.ReadLease(s.cfg.LeaseSkew); ok && idx < raft.Index(len(v.committed)) {
			v.report(s, "unsafe lease: node %d would read at index %d, but %d is committed", n.id, idx, len(v.committed))
		}
		if n.r.Term() < newest.r.Term() {
			s.cov["deposed leader not yet aware"]++
			if _, ok := n.r.ReadLease(s.cfg.LeaseSkew); ok {
				v.report(s, "unsafe lease: node %d holds a lease in term %d while node %d leads term %d", n.id, n.r.Term(), newest.id, newest.r.Term())
			}
		}
	}
}

// checkConverged runs after the calm phase. With no faults left the cluster must
// have a leader, a settled configuration, equal replicas and no waiting client.
func (v *invariants) checkConverged(s *Simulator) {
	l := s.newestLeader()
	if l == nil {
		v.report(s, "no progress: no leader after %d calm ticks", s.cfg.Calm)
		return
	}
	conf, committed := l.r.Conf()
	if len(conf.OldVoters) > 0 || !committed {
		v.report(s, "no progress: leader %d is still changing its configuration", l.id)
	}
	if l.r.CommitIndex() != l.r.Log().LastIndex() {
		v.report(s, "no progress: leader %d committed %d of %d", l.id, l.r.CommitIndex(), l.r.Log().LastIndex())
	}
	for _, id := range append(append([]raft.NodeID(nil), conf.Voters...), conf.Learners...) {
		if n := s.nodes[id]; n.applied != l.applied {
			v.report(s, "no progress: node %d applied %d, leader %d applied %d", id, n.applied, l.id, l.applied)
		}
	}
	for _, c := range s.clients {
		if c.out != nil {
			v.report(s, "no progress: client %d has waited since tick %d", c.id, c.out.invoke)
		}
	}
}
