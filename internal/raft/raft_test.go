package raft

import (
	"math/rand"
	"testing"
)

type wireMsg struct {
	from, to NodeID
	m        Message
}

type cluster struct {
	nodes   map[NodeID]*Raft
	order   []NodeID
	queue   []wireMsg
	applied map[NodeID][]Entry
	down    map[NodeID]bool
}

func newCluster(n int) *cluster {
	c := &cluster{nodes: map[NodeID]*Raft{}, applied: map[NodeID][]Entry{}, down: map[NodeID]bool{}}
	voters := make([]NodeID, n)
	for i := 0; i < n; i++ {
		voters[i] = NodeID(i + 1)
	}
	for i := 0; i < n; i++ {
		id := NodeID(i + 1)
		c.nodes[id] = New(id, Membership{Voters: voters}, Options{ElectionTick: 6, HeartbeatTick: 2, MaxBatch: 8, SnapshotChunk: 16}, rand.New(rand.NewSource(int64(id)*17+3)))
		c.order = append(c.order, id)
	}
	return c
}

func (c *cluster) effects(id NodeID, effs []Effect) {
	for _, e := range effs {
		switch e.Kind {
		case EffectSend:
			if !c.down[e.Target] && !c.down[id] {
				c.queue = append(c.queue, wireMsg{from: id, to: e.Target, m: e.Message})
			}
		case EffectApply:
			c.applied[id] = append(c.applied[id], e.Entry)
		}
	}
}

func (c *cluster) step() {
	q := c.queue
	c.queue = nil
	for _, w := range q {
		if c.down[w.to] {
			continue
		}
		c.effects(w.to, c.nodes[w.to].Step(w.m))
	}
	for _, id := range c.order {
		if c.down[id] {
			continue
		}
		c.effects(id, c.nodes[id].Tick())
	}
}

func (c *cluster) run(n int) {
	for i := 0; i < n; i++ {
		c.step()
	}
}

func (c *cluster) leader() *Raft {
	for _, id := range c.order {
		if !c.down[id] && c.nodes[id].State() == StateLeader {
			return c.nodes[id]
		}
	}
	return nil
}

func TestElectionAndReplication(t *testing.T) {
	c := newCluster(3)
	c.run(60)
	l := c.leader()
	if l == nil {
		t.Fatal("no leader")
	}
	c.effects(l.ID(), l.Propose([]byte("hello")))
	c.run(40)
	for _, id := range c.order {
		if c.nodes[id].State() != StateLeader {
			continue
		}
		if c.nodes[id].CommitIndex() < 2 {
			t.Fatalf("leader commit index %d", c.nodes[id].CommitIndex())
		}
	}
	// Every node must have applied the same prefix.
	for _, id := range c.order {
		app := c.applied[id]
		if len(app) == 0 {
			t.Fatalf("node %d applied nothing", id)
		}
		for i := 1; i < len(app); i++ {
			if app[i].Term == 0 {
				t.Fatalf("node %d applied zero term", id)
			}
		}
	}
}

func TestCommitOnlyCurrentTermByCounting(t *testing.T) {
	voters := []NodeID{1, 2, 3}
	r := New(1, Membership{Voters: voters}, Options{ElectionTick: 10}, rand.New(rand.NewSource(1)))
	r.state = StateLeader
	r.term = 4
	r.log.Append(Entry{Term: 2}, Entry{Term: 2})
	r.progress = map[NodeID]*Progress{
		1: {Next: 3, Match: 2},
		2: {Next: 3, Match: 2},
		3: {Next: 1, Match: 0},
	}
	r.commit = 0
	r.maybeCommit()
	if r.commit != 0 {
		t.Fatalf("committed a previous-term entry by counting: commit=%d", r.commit)
	}

	// A current-term entry on a majority commits it and everything before it.
	r.log.Append(Entry{Term: 4})
	r.progress[1].Match = 3
	r.progress[2].Match = 3
	r.maybeCommit()
	if r.commit != 3 {
		t.Fatalf("expected commit 3, got %d", r.commit)
	}
	if r.log.TermAt(2) != 2 {
		t.Fatalf("entry 2 term changed")
	}
}

func TestPreVotePreventsDisruption(t *testing.T) {
	c := newCluster(3)
	c.run(40)
	l := c.leader()
	if l == nil {
		t.Fatal("no leader")
	}
	term := l.Term()
	// Isolate one follower for several election timeouts.
	var victim NodeID
	for _, id := range c.order {
		if id != l.ID() {
			victim = id
			break
		}
	}
	c.down[victim] = true
	c.run(60)
	c.down[victim] = false
	c.run(30)
	l2 := c.leader()
	if l2 == nil {
		t.Fatal("no leader after heal")
	}
	if l2.Term() != term {
		t.Fatalf("term moved from %d to %d after heal", term, l2.Term())
	}
}

func TestSnapshotCatchUp(t *testing.T) {
	c := newCluster(3)
	c.run(40)
	l := c.leader()
	if l == nil {
		t.Fatal("no leader")
	}
	// Take one follower offline.
	var victim NodeID
	for _, id := range c.order {
		if id != l.ID() {
			victim = id
			break
		}
	}
	c.down[victim] = true
	// Advance the log and snapshot the leader.
	for i := 0; i < 30; i++ {
		c.effects(l.ID(), l.Propose([]byte{byte(i)}))
		c.run(6)
	}
	applied := l.AppliedIndex()
	if applied < 20 {
		t.Fatalf("leader applied only %d", applied)
	}
	snap := Snapshot{Index: applied, Term: l.Log().TermAt(applied), Data: []byte("state-image")}
	r := c.nodes[l.ID()]
	r.snapshot = snap
	r.log.Compact(snap.Index, snap.Term)

	c.down[victim] = false
	c.run(200)
	v := c.nodes[victim]
	if v.Log().BaseIndex() < snap.Index {
		t.Fatalf("node %d did not install snapshot: base=%d want>=%d", victim, v.Log().BaseIndex(), snap.Index)
	}
	if v.CommitIndex() < snap.Index {
		t.Fatalf("node %d commit %d after snapshot", victim, v.CommitIndex())
	}
}

func TestLeadershipTransfer(t *testing.T) {
	c := newCluster(3)
	c.run(40)
	l := c.leader()
	if l == nil {
		t.Fatal("no leader")
	}
	var target NodeID
	for _, id := range c.order {
		if id != l.ID() {
			target = id
			break
		}
	}
	c.effects(l.ID(), l.TransferLeader(target))
	c.run(80)
	l2 := c.leader()
	if l2 == nil {
		t.Fatal("no leader after transfer")
	}
	if l2.ID() != target {
		t.Fatalf("leader is %d, wanted %d", l2.ID(), target)
	}
}

func TestJointQuorumMath(t *testing.T) {
	r := New(1, Membership{Voters: []NodeID{1, 2, 3}}, Options{}, rand.New(rand.NewSource(1)))
	r.joint = &jointMembership{OldVoters: []NodeID{1, 2, 3}, NewVoters: []NodeID{3, 4, 5}}
	if r.hasQuorum(map[NodeID]bool{1: true, 2: true, 3: true}) {
		t.Fatal("old majority alone must not satisfy joint quorum")
	}
	if !r.hasQuorum(map[NodeID]bool{1: true, 3: true, 4: true}) {
		t.Fatal("majorities in both configs should be sufficient")
	}
	if r.hasQuorum(map[NodeID]bool{1: true, 2: true}) {
		t.Fatal("missing new majority")
	}
}

func TestReadLeaseHonoursSkew(t *testing.T) {
	r := New(1, Membership{Voters: []NodeID{1, 2, 3}}, Options{ElectionTick: 10}, rand.New(rand.NewSource(1)))
	r.state = StateLeader
	r.term = 2
	r.log.Append(Entry{Term: 2})
	r.commit = 1
	r.tick = 100
	r.lastAck[1] = 100
	r.lastAck[2] = 99
	r.lastAck[3] = 99
	if _, ok := r.ReadLease(2); !ok {
		t.Fatal("lease should be valid with small skew")
	}
	if _, ok := r.ReadLease(9); ok {
		t.Fatal("lease must be refused when skew consumes the lease")
	}
	r.opts.BugLeaseNoClock = true
	if _, ok := r.ReadLease(9); !ok {
		t.Fatal("planted bug should ignore skew")
	}
}

func TestReadIndexNeedsCurrentTermCommit(t *testing.T) {
	r := New(1, Membership{Voters: []NodeID{1, 2, 3}}, Options{ElectionTick: 10}, rand.New(rand.NewSource(1)))
	r.state = StateLeader
	r.term = 3
	r.log.Append(Entry{Term: 2})
	r.commit = 1
	if eff := r.ReadIndex(1); eff != nil {
		t.Fatal("ReadIndex must wait until an entry in the current term commits")
	}
	r.log.Append(Entry{Term: 3})
	r.commit = 2
	if eff := r.ReadIndex(2); len(eff) == 0 {
		t.Fatal("ReadIndex should start after a current-term commit")
	}
}

func TestFigure8FromThesis(t *testing.T) {
	// Raft thesis section 5.4.2, figure 8. In (c) S1 is leader for term 4
	// with its term-2 entry at index 2 already on S1, S2 and S3. Counting
	// replicas alone would commit index 2; the current-term rule must refuse.
	r := New(1, Membership{Voters: []NodeID{1, 2, 3, 4, 5}}, Options{ElectionTick: 10}, rand.New(rand.NewSource(1)))
	r.state = StateLeader
	r.term = 4
	r.leader = 1
	r.log.Append(Entry{Term: 1}, Entry{Term: 2})
	r.progress = map[NodeID]*Progress{
		1: {Next: 3, Match: 2},
		2: {Next: 3, Match: 2},
		3: {Next: 3, Match: 2},
		4: {Next: 1, Match: 0},
		5: {Next: 1, Match: 0},
	}
	r.commit = 0
	r.maybeCommit()
	if r.commit != 0 {
		t.Fatalf("current-term rule was not applied: commit=%d", r.commit)
	}

	// The planted bug demonstrates the unsafe outcome: counting alone commits
	// the term-2 entry, which the term-5 leader below can replace.
	r.opts.BugCommitPrevTerm = true
	r.maybeCommit()
	if r.commit != 2 {
		t.Fatalf("planted bug should have committed index 2, commit=%d", r.commit)
	}

	// In (d) S5 wins term 5 with index 2 at term 3 and appends a term-5 entry
	// at index 3. A majority acknowledges index 3, so it commits; index 2 is
	// now term 3 on S5. That is why committing the term-2 entry by counting in
	// term 4 would have been unsafe.
	s5 := New(5, Membership{Voters: []NodeID{1, 2, 3, 4, 5}}, Options{ElectionTick: 10}, rand.New(rand.NewSource(5)))
	s5.state = StateLeader
	s5.term = 5
	s5.log.Append(Entry{Term: 1}, Entry{Term: 3}, Entry{Term: 5})
	s5.progress = map[NodeID]*Progress{
		1: {Next: 1, Match: 0},
		2: {Next: 4, Match: 3},
		3: {Next: 4, Match: 3},
		4: {Next: 4, Match: 3},
		5: {Next: 4, Match: 3},
	}
	s5.commit = 0
	s5.maybeCommit()
	if s5.commit != 3 {
		t.Fatalf("term-5 leader should commit index 3, got %d", s5.commit)
	}
	if s5.log.TermAt(2) != 3 {
		t.Fatalf("index 2 should be term 3 in the term-5 leader's log")
	}
}
