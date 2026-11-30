package sim

import (
	"sort"

	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
)

type inflight struct {
	deliver int64
	seq     int64
	msg     raft.Message
}

type partitionState struct {
	active bool
	oneWay bool
	a, b   []int
}

func (s *Simulator) canReach(from, to raft.NodeID) bool {
	if !s.part.active {
		return true
	}
	inA := func(id raft.NodeID) bool { return intIn(s.part.a, int(id)) }
	inB := func(id raft.NodeID) bool { return intIn(s.part.b, int(id)) }
	if inA(from) && inA(to) || inB(from) && inB(to) {
		return true
	}
	if !inA(from) && !inB(from) || !inA(to) && !inB(to) {
		return true
	}
	if s.part.oneWay && inB(from) && inA(to) {
		return true
	}
	return false
}

func intIn(list []int, v int) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func (s *Simulator) record(m raft.Message, deliver int64, note string) {
	if !s.cfg.Trace {
		return
	}
	s.trace.Messages = append(s.trace.Messages, MsgEvent{
		T: s.clock, Deliver: deliver, From: int(m.From), To: int(m.To), Kind: m.Kind.String(),
		Term: int64(m.Term), Entries: len(m.Entries), Dropped: note == "partition" || note == "drop", Note: note,
	})
}

func (s *Simulator) post(m raft.Message, deliver int64, note string) {
	s.seq++
	s.net = append(s.net, inflight{deliver: deliver, seq: s.seq, msg: m})
	s.record(m, deliver, note)
}

func (s *Simulator) enqueue(from, to raft.NodeID, m raft.Message) {
	if m.Kind == raft.MsgTimeoutNow {
		s.cov["leadership transfer: target told to campaign"]++
	}
	if s.nodes[to] == nil {
		return
	}
	if !s.canReach(from, to) {
		s.record(m, s.clock, "partition")
		return
	}
	spread := s.cfg.MaxDelay - s.cfg.MinDelay + 1
	if s.calm && spread > 3 {
		// Raft promises progress only while a round trip is well below the
		// election timeout, so the calm phase keeps to that.
		spread = 3
	}
	delay := int64(s.cfg.MinDelay + s.rng.Intn(spread))
	if s.calm {
		s.post(m, s.clock+delay, "")
		return
	}
	if s.rng.Intn(100) < s.cfg.LateRate {
		// A copy that the network holds back for several election timeouts. The
		// ordinary copy below may still be lost.
		s.post(m, s.clock+15+s.rng.Int63n(60), "late duplicate")
	}
	if s.rng.Intn(100) < s.cfg.DropRate {
		s.record(m, s.clock, "drop")
		return
	}
	s.post(m, s.clock+delay, "")
	if s.rng.Intn(100) < s.cfg.DupRate {
		s.post(m, s.clock+delay+1, "duplicate")
	}
}

func (s *Simulator) deliver() {
	if len(s.net) == 0 {
		return
	}
	var due, rest []inflight
	for _, m := range s.net {
		if m.deliver <= s.clock {
			due = append(due, m)
		} else {
			rest = append(rest, m)
		}
	}
	s.net = rest
	sort.Slice(due, func(i, j int) bool {
		if due[i].deliver != due[j].deliver {
			return due[i].deliver < due[j].deliver
		}
		return due[i].seq < due[j].seq
	})
	for _, f := range due {
		n := s.nodes[f.msg.To]
		if !n.alive {
			continue
		}
		s.observe(n, f.msg)
		s.process(n, n.r.Step(f.msg))
	}
}

// observe counts and checks a message as it arrives, before the node acts on it.
func (s *Simulator) observe(n *node, m raft.Message) {
	switch m.Kind {
	case raft.MsgVoteResp:
		if m.VoteGrant {
			s.inv.recordGrant(m.Term, m.To, m.From)
		}
	case raft.MsgPreVoteResp:
		n.preGranted = n.preGranted || m.VoteGrant
	case raft.MsgVote:
		if m.Term > n.r.Term() && n.r.RecentLeaderContact() && !m.Transfer {
			s.cov["vote request refused for a live leader"]++
		}
	case raft.MsgSnap:
		if m.Term < n.r.Term() || m.Snapshot.Index <= n.r.CommitIndex() {
			s.cov["stale snapshot chunk"]++
		} else {
			if m.Snapshot.Index <= n.r.Log().LastIndex() {
				s.cov["snapshot offered to a longer log"]++
			}
			n.receiving = !m.Done
		}
	case raft.MsgSnapAck:
		if p, ok := n.r.Progress()[m.From]; ok && p.Snapping && p.SnapIndex == m.Snapshot.Index && m.SnapAck < p.SnapAcked {
			s.cov["snapshot transfer moved back"]++
		}
	case raft.MsgTimeoutNow:
		if m.Term < n.r.Term() {
			s.cov["leadership transfer: stale message"]++
		}
	}
}
