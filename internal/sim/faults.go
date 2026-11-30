package sim

import (
	"fmt"
	"math/rand"
	"sort"

	"github.com/VideoGameOutlaw/quorumcraft/internal/kv"
	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
)

func (s *Simulator) processNemesis() {
	for len(s.cfg.Nemesis) > 0 && s.cfg.Nemesis[0].Time <= s.clock {
		a := s.cfg.Nemesis[0]
		s.cfg.Nemesis = s.cfg.Nemesis[1:]
		s.applyNemesis(a)
	}
}

func (s *Simulator) crash(n *node) {
	if !n.alive {
		return
	}
	n.alive = false
	n.crashIn = 0
	s.cov["crash"]++
	if n.r.State() == raft.StateLeader {
		s.cov["leader crash"]++
	}
	if n.r.InJointConsensus() {
		s.cov["crash in joint configuration"]++
		if n.r.State() == raft.StateLeader {
			s.cov["leader crash in joint configuration"]++
		}
	}
	if n.receiving {
		n.receiving = false
		s.cov["crash while receiving a snapshot"]++
	}
	if s.cfg.Trace {
		s.fault(NemesisAction{}, "crash", int(n.id))
	}
}

// schedule adds an action while the run is under way.
func (s *Simulator) schedule(after int64, a NemesisAction) {
	a.Time = s.clock + after
	at := sort.Search(len(s.cfg.Nemesis), func(i int) bool { return s.cfg.Nemesis[i].Time > a.Time })
	s.cfg.Nemesis = append(s.cfg.Nemesis, NemesisAction{})
	copy(s.cfg.Nemesis[at+1:], s.cfg.Nemesis[at:])
	s.cfg.Nemesis[at] = a
}

// restartLater schedules a restart after a crash that was not scripted.
func (s *Simulator) restartLater(n *node) {
	s.schedule(8+s.rng.Int63n(30), NemesisAction{Action: "restart", Node: int(n.id)})
}

// triggerArmed fires the faults that wait for a rare state instead of a time.
func (s *Simulator) triggerArmed() {
	for _, id := range s.ids {
		n := s.nodes[id]
		if !n.alive {
			continue
		}
		leading := n.r.State() == raft.StateLeader
		switch {
		case s.armed["crash_in_joint"] > 0 && leading && n.r.InJointConsensus():
			s.armed["crash_in_joint"]--
		case s.armed["crash_in_snapshot"] > 0 && n.receiving:
			s.armed["crash_in_snapshot"]--
		default:
			continue
		}
		s.crash(n)
		s.restartLater(n)
	}
	if l := s.findLeader(); l != nil && s.armed["split_in_joint"] > 0 && l.r.InJointConsensus() {
		s.armed["split_in_joint"]--
		s.cov["partition in joint configuration"]++
		conf, _ := l.r.Conf()
		var a, b []int
		for _, id := range s.ids {
			inOld := false
			for _, o := range conf.OldVoters {
				inOld = inOld || o == id
			}
			if inOld {
				a = append(a, int(id))
			} else {
				b = append(b, int(id))
			}
		}
		if len(b) > 0 {
			s.part = partitionState{active: true, a: a, b: b}
			s.fault(NemesisAction{GroupA: a, GroupB: b}, "partition", 0)
		}
	}
}

func (s *Simulator) applyNemesis(a NemesisAction) {
	switch a.Action {
	case "crash":
		if n := s.nodes[raft.NodeID(a.Node)]; n != nil {
			s.crash(n)
		}
	case "crash_leader":
		if l := s.findLeader(); l != nil {
			s.crash(l)
			s.restartLater(l)
		}
	case "slow_leader":
		// The worst case for leases: the leader's clock at the slow end of the
		// allowed range, everyone else's at the fast end.
		if l := s.findLeader(); l != nil {
			for _, id := range s.ids {
				s.nodes[id].rate = 1000 + 10*maxDrift
			}
			l.rate = 1000 - 10*maxDrift
		}
	case "bounce":
		if n := s.nodes[raft.NodeID(a.Node)]; n != nil && n.alive {
			s.crash(n)
			s.schedule(1, NemesisAction{Action: "restart", Node: a.Node})
		}
	case "bridge":
		// The leader and one voter cannot hear each other; everyone else hears
		// both. The one that is cut off keeps trying to be elected, and the
		// bridge must keep its promise to the leader (thesis 4.2.3, 6.4.1), even
		// if it restarts. Amount is how many times it does.
		if l := s.findLeader(); l != nil {
			others := withoutID(l.r.Membership().Voters, l.id)
			if len(others) < 2 {
				return
			}
			cut := others[s.rng.Intn(len(others))]
			s.part = partitionState{active: true, a: []int{int(l.id)}, b: []int{int(cut)}}
			s.fault(NemesisAction{GroupA: s.part.a, GroupB: s.part.b}, "partition", int(l.id))
			s.cov["bridged partition"]++
			at := int64(0)
			for i := int64(0); i < a.Amount; i++ {
				at += 7 + s.rng.Int63n(8)
				for _, id := range withoutID(others, cut) {
					s.schedule(at, NemesisAction{Action: "bounce", Node: int(id)})
				}
			}
		}
	case "leader_with_learners":
		if l := s.findLeader(); l != nil {
			a := []int{int(l.id)}
			var b []int
			for _, id := range s.ids {
				switch {
				case id == l.id:
				case l.r.IsVoter(id):
					b = append(b, int(id))
				default:
					a = append(a, int(id))
				}
			}
			if len(b) > 0 {
				s.part = partitionState{active: true, a: a, b: b}
				s.fault(NemesisAction{GroupA: a, GroupB: b}, "partition", int(l.id))
			}
		}
	case "disk_error":
		if n := s.nodes[raft.NodeID(a.Node)]; n != nil && n.alive {
			n.dur.fs.KillAfter(s.rng.Intn(6))
		}
	case "disk_error_truncate":
		s.armed[a.Action]++
	case "crash_mid":
		if n := s.nodes[raft.NodeID(a.Node)]; n != nil && n.alive {
			n.crashIn = 2 + s.rng.Intn(8)
		}
	case "crash_in_joint", "crash_in_snapshot", "split_in_joint":
		s.armed[a.Action]++
	case "transfer":
		l, to := s.findLeader(), s.nodes[raft.NodeID(a.Node)]
		if l != nil && to != nil && l != to {
			if eff := l.r.TransferLeader(to.id); eff != nil {
				s.cov["leadership transfer: started"]++
				s.process(l, eff)
			}
		}
	case "reconfig":
		if l := s.findLeader(); l != nil {
			s.reconfigure(l, raft.Membership{Voters: nodeIDs(a.GroupA), Learners: nodeIDs(a.GroupB)})
		}
	case "restart":
		if n := s.nodes[raft.NodeID(a.Node)]; n != nil && !n.alive {
			s.restart(n)
			s.fault(a, "restart", a.Node)
		}
	case "partition":
		s.part = partitionState{active: true, a: a.GroupA, b: a.GroupB}
		s.fault(a, "partition", 0)
	case "isolate_leader":
		if l := s.findLeader(); l != nil {
			var rest []int
			for _, id := range s.ids {
				if id != l.id {
					rest = append(rest, int(id))
				}
			}
			sort.Ints(rest)
			s.part = partitionState{active: true, a: []int{int(l.id)}, b: rest}
			s.fault(NemesisAction{Action: "partition", GroupA: []int{int(l.id)}, GroupB: rest}, "partition", int(l.id))
		}
	case "minority_leader":
		// Put the current leader and one other voter on the wrong side of a
		// partition: a majority remains on the other side.
		if l := s.findLeader(); l != nil {
			var voters []int
			for _, id := range s.ids {
				if id != l.id {
					voters = append(voters, int(id))
				}
			}
			sort.Ints(voters)
			other := 0
			if len(voters) > 0 {
				other = voters[0]
			}
			var rest []int
			for _, id := range voters {
				if id != other {
					rest = append(rest, id)
				}
			}
			groupA := []int{int(l.id)}
			if other != 0 {
				groupA = append(groupA, other)
			}
			s.part = partitionState{active: true, a: groupA, b: rest}
			s.fault(NemesisAction{Action: "partition", GroupA: groupA, GroupB: rest}, "partition", int(l.id))
		}
	case "stuff_leader":
		// Append entries to the current leader that cannot commit while it is
		// isolated. This makes uncommitted-tail truncation visible in the trace.
		if l := s.findLeader(); l != nil {
			for i := 0; i < 3; i++ {
				cmd := kv.Command{
					Kind: kv.KindPut, Key: "phantom", Value: fmt.Sprintf("x%d-%d", s.clock, i),
				}
				s.process(l, l.r.Propose(cmd.Encode()))
			}
			s.fault(a, "stuff", int(l.id))
		}
	case "oneway":
		s.part = partitionState{active: true, oneWay: true, a: a.GroupA, b: a.GroupB}
		s.fault(a, "partition", 0)
	case "heal":
		s.part = partitionState{}
		s.fault(a, "heal", 0)
	case "disk_stall":
		if n := s.nodes[raft.NodeID(a.Node)]; n != nil {
			n.stalling = true
			s.fault(a, "disk_stall", a.Node)
		}
	case "disk_heal":
		if n := s.nodes[raft.NodeID(a.Node)]; n != nil && n.stalling {
			n.stalling = false
			if !n.alive {
				s.restart(n)
			}
			s.fault(a, "disk_heal", a.Node)
		}
	case "skew":
		if n := s.nodes[raft.NodeID(a.Node)]; n != nil {
			n.rate = 1000 + 10*a.Amount
			s.fault(a, "skew", a.Node)
		}
	case "add_learner", "add_voter", "remove_learner", "remove_voter":
		s.membership(a)
	}
}

func (s *Simulator) fault(a NemesisAction, kind string, id int) {
	if !s.cfg.Trace {
		return
	}
	s.trace.Faults = append(s.trace.Faults, FaultEvent{T: s.clock, Kind: kind, Node: id, Nodes: append(append([]int{}, a.GroupA...), a.GroupB...)})
}

func (s *Simulator) membership(a NemesisAction) {
	target := s.nodes[raft.NodeID(a.Node)]
	if target == nil {
		return
	}
	leader := s.findLeader()
	if leader == nil {
		return
	}
	mem := leader.r.Membership()
	isVoter := func(id raft.NodeID) bool {
		for _, x := range mem.Voters {
			if x == id {
				return true
			}
		}
		return false
	}
	isLearner := func(id raft.NodeID) bool {
		for _, x := range mem.Learners {
			if x == id {
				return true
			}
		}
		return false
	}
	voter := isVoter(target.id)
	learner := isLearner(target.id)

	switch a.Action {
	case "add_learner":
		if learner {
			return
		}
		// Demote if necessary.
		mem.Voters = withoutID(mem.Voters, target.id)
		mem.Learners = append(mem.Learners, target.id)
	case "add_voter":
		if voter {
			return
		}
		mem.Learners = withoutID(mem.Learners, target.id)
		mem.Voters = append(mem.Voters, target.id)
	case "remove_learner":
		if !learner {
			return
		}
		mem.Learners = withoutID(mem.Learners, target.id)
	case "remove_voter":
		if !voter {
			return
		}
		// Demote rather than drop: it keeps the cluster size stable while still
		// exercising the joint configuration.
		mem.Voters = withoutID(mem.Voters, target.id)
		mem.Learners = append(mem.Learners, target.id)
	default:
		return
	}
	mem.Voters = uniqSorted(mem.Voters)
	mem.Learners = uniqSorted(mem.Learners)
	if len(mem.Voters) == 0 {
		return
	}
	s.reconfigure(leader, mem)
}

func (s *Simulator) reconfigure(l *node, mem raft.Membership) {
	before := l.r.Membership()
	eff := l.r.ProposeConfChange(mem)
	if eff == nil {
		return
	}
	s.cov["joint configuration proposed"]++
	for _, id := range mem.Voters {
		for _, old := range before.Learners {
			if id == old {
				s.cov["learner promoted"]++
			}
		}
	}
	s.process(l, eff)
}

func nodeIDs(in []int) []raft.NodeID {
	var out []raft.NodeID
	for _, v := range in {
		out = append(out, raft.NodeID(v))
	}
	return uniqSorted(out)
}

func withoutID(ids []raft.NodeID, id raft.NodeID) []raft.NodeID {
	out := ids[:0]
	for _, x := range ids {
		if x != id {
			out = append(out, x)
		}
	}
	return out
}

func uniqSorted(ids []raft.NodeID) []raft.NodeID {
	seen := map[raft.NodeID]bool{}
	var out []raft.NodeID
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// restart rebuilds a node from its disk. The state machine starts at the
// snapshot and replays the log as the commit index is learned again.
func (s *Simulator) restart(n *node) {
	n.alive = true
	n.restarts++
	n.phase = 0
	n.preGranted = false
	n.store = s.newStore()
	if len(n.dur.snap.Data) > 0 {
		if err := n.store.Restore(n.dur.snap.Data); err != nil {
			s.addErr(fmt.Errorf("node %d: corrupt snapshot: %w", n.id, err))
		}
	}
	n.applied = n.dur.snap.Index
	power := s.rng.Intn(2) == 0
	if power {
		s.cov["power loss"]++
	}
	n.dur.fs.Reboot(power, func(unsynced int) int { return s.rng.Intn(unsynced + 1) })
	if err := n.dur.recover(s.cfg.Bug); err != nil {
		s.inv.report(s, "node %d could not recover its log: %v", n.id, err)
		n.alive = false
		return
	}
	rng := rand.New(rand.NewSource(s.cfg.Seed*131 + int64(n.id)*977 + int64(n.restarts)*13))
	n.r = raft.Restore(n.id, n.bootstrap, s.cfg.Options, rng, n.dur.hard, n.dur.snap, n.dur.entries)
	s.inv.restarted(n)
}
