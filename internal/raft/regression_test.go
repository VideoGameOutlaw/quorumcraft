package raft

import (
	"math/rand"
	"testing"
)

// Each test here pins down one defect that an audit against the Raft thesis
// found in an earlier version.

func opts() Options {
	return Options{ElectionTick: 10, HeartbeatTick: 3, MaxBatch: 8, SnapshotChunk: 4}
}

func newNode(id NodeID, voters ...NodeID) *Raft {
	return New(id, Membership{Voters: voters}, opts(), rand.New(rand.NewSource(int64(id))))
}

// leaderAt makes r the leader of term, with its no-op committed.
func leaderAt(t *testing.T, r *Raft, term Term) {
	t.Helper()
	r.term, r.vote = term, r.id
	r.becomeLeader()
	for _, id := range r.voters() {
		r.Step(Message{Kind: MsgAppResp, From: id, To: r.id, Term: term, Success: true, LastIndex: r.log.LastIndex()})
	}
	if r.state != StateLeader || !r.committedInTerm() {
		t.Fatalf("setup: state %v commit %d", r.state, r.commit)
	}
}

func sends(eff []Effect, kind MessageKind) []Message {
	var out []Message
	for _, e := range eff {
		if e.Kind == EffectSend && e.Message.Kind == kind {
			out = append(out, e.Message)
		}
	}
	return out
}

func hasEffect(eff []Effect, kind EffectKind) bool {
	for _, e := range eff {
		if e.Kind == kind {
			return true
		}
	}
	return false
}

func TestVoteIsPersistedBeforeItIsSent(t *testing.T) {
	r := newNode(1, 1, 2, 3)
	persisted := false
	for _, e := range r.Step(Message{Kind: MsgVote, From: 2, To: 1, Term: 1}) {
		switch {
		case e.Kind == EffectPersistHardState && e.HardState.VotedFor == 2:
			persisted = true
		case e.Kind == EffectSend && !persisted:
			t.Fatal("the vote left before it was durable")
		}
	}
	if !persisted || r.vote != 2 {
		t.Fatal("no vote")
	}
}

func TestVoteIsRefusedWhilePromisedToALeader(t *testing.T) {
	r := newNode(1, 1, 2, 3)
	r.Step(Message{Kind: MsgHeartbeat, From: 2, To: 1, Term: 1})
	ask := Message{Kind: MsgVote, From: 3, To: 1, Term: 2, LogIndex: 9, LogTerm: 1}
	for i := 0; i < 9; i++ {
		if eff := r.Step(ask); len(eff) != 0 || r.term != 1 {
			t.Fatalf("voted %d ticks after the heartbeat", i)
		}
		r.Tick()
	}
	// The promise outlives a step to a higher term caused by some other message.
	r.Step(Message{Kind: MsgAppResp, From: 3, To: 1, Term: 2})
	if eff := r.Step(ask); len(eff) != 0 {
		t.Fatal("a term change erased the promise")
	}
	r.Tick()
	if got := sends(r.Step(ask), MsgVoteResp); len(got) != 1 || !got[0].VoteGrant {
		t.Fatalf("vote not granted after the promise expired: %+v", got)
	}

	// A leadership transfer is the exception.
	r = newNode(1, 1, 2, 3)
	r.Step(Message{Kind: MsgHeartbeat, From: 2, To: 1, Term: 1})
	ask.Transfer = true
	if got := sends(r.Step(ask), MsgVoteResp); len(got) != 1 || !got[0].VoteGrant {
		t.Fatal("transfer election refused")
	}
}

func TestRestartedServerSitsOutOneElectionTimeout(t *testing.T) {
	r := Restore(1, Membership{Voters: []NodeID{1, 2, 3}}, opts(), rand.New(rand.NewSource(1)), HardState{Term: 1}, Snapshot{}, nil)
	ask := Message{Kind: MsgVote, From: 3, To: 1, Term: 2}
	if eff := r.Step(ask); len(eff) != 0 {
		t.Fatal("voted right after a restart; it may have acknowledged a lease before the crash")
	}
	for i := 0; i < 10; i++ {
		r.Tick()
	}
	if got := sends(r.Step(ask), MsgVoteResp); len(got) != 1 || !got[0].VoteGrant {
		t.Fatal("never votes again")
	}
}

func TestStalePreVoteReplyIsNotCounted(t *testing.T) {
	r := newNode(1, 1, 2, 3)
	r.term = 5
	r.campaign(true, false)
	r.Step(Message{Kind: MsgPreVoteResp, From: 2, To: 1, Term: 3, VoteGrant: true})
	if r.state != StatePreCandidate {
		t.Fatal("a grant for an older term started an election")
	}
	r.Step(Message{Kind: MsgPreVoteResp, From: 2, To: 1, Term: 6, VoteGrant: true})
	if r.state != StateCandidate || r.term != 6 {
		t.Fatalf("state %v term %d", r.state, r.term)
	}
}

func TestLoneVoterElectsItselfCommitsAndReads(t *testing.T) {
	r := newNode(1, 1)
	var eff []Effect
	for i := 0; i < 30; i++ {
		eff = append(eff, r.Tick()...)
	}
	if r.state != StateLeader || r.commit != 1 {
		t.Fatalf("state %v commit %d", r.state, r.commit)
	}
	if !hasEffect(r.Propose([]byte("x")), EffectApply) {
		t.Fatal("proposal did not commit")
	}
	if !hasEffect(r.ReadIndex(7), EffectReadReady) {
		t.Fatal("read did not complete")
	}
}

func TestConfigurationIsUsedFromTheLogAndRolledBack(t *testing.T) {
	r := newNode(3, 1, 2, 3)
	joint := Entry{Term: 1, Type: EntryConfChange, Data: encodeConfChange(confChange{Joint: true, Old: []NodeID{1, 2, 3}, New: []NodeID{1, 4, 5}})}
	r.Step(Message{Kind: MsgApp, From: 1, To: 3, Term: 1, Entries: []Entry{joint}})
	if !r.InJointConsensus() {
		t.Fatal("an uncommitted joint configuration must already be in force (thesis 4.1)")
	}
	if r.hasQuorum(map[NodeID]bool{2: true, 3: true}) {
		t.Fatal("C_old alone must not be a quorum")
	}
	// Leader 2 of a later term never saw it: the entry is replaced.
	r.Step(Message{Kind: MsgApp, From: 2, To: 3, Term: 2, Entries: []Entry{{Term: 2, Type: EntryNoop}}})
	if r.InJointConsensus() || !r.hasQuorum(map[NodeID]bool{2: true, 3: true}) {
		t.Fatal("the truncated configuration is still in force")
	}
	// It also has to survive a restart.
	r = Restore(3, Membership{Voters: []NodeID{1, 2, 3}}, opts(), rand.New(rand.NewSource(1)), HardState{Term: 1}, Snapshot{}, []Entry{joint})
	if !r.InJointConsensus() {
		t.Fatal("restart forgot the configuration")
	}
}

func TestNewLeaderFinishesAJointChange(t *testing.T) {
	r := newNode(2, 1, 2, 3)
	r.appendLog(Entry{Term: 1, Type: EntryConfChange, Data: encodeConfChange(confChange{Joint: true, Old: []NodeID{1, 2, 3}, New: []NodeID{2, 3, 4}})})
	r.term = 2
	r.becomeLeader()
	for _, id := range []NodeID{1, 3, 4} {
		r.Step(Message{Kind: MsgAppResp, From: id, To: 2, Term: 2, Success: true, LastIndex: 2})
	}
	if r.InJointConsensus() {
		t.Fatal("the new leader left the cluster in the joint configuration")
	}
	if r.isVoter(1) || !r.isVoter(4) {
		t.Fatalf("configuration %+v", r.cfg)
	}
}

func TestLeaderOutsideTheNewConfigurationStepsDown(t *testing.T) {
	r := newNode(1, 1, 2, 3)
	leaderAt(t, r, 1)
	r.ProposeConfChange(Membership{Voters: []NodeID{2, 3}})
	ack := func(ids ...NodeID) {
		for _, id := range ids {
			r.Step(Message{Kind: MsgAppResp, From: id, To: 1, Term: 1, Success: true, LastIndex: r.log.LastIndex()})
		}
	}
	ack(2, 3) // commits the joint entry, appends the final one
	if r.state != StateLeader || r.InJointConsensus() {
		t.Fatalf("state %v joint %v", r.state, r.InJointConsensus())
	}
	// The final entry needs both of 2 and 3; the leader's own copy is no vote.
	ack(2)
	if r.state != StateLeader {
		t.Fatal("stepped down before C_new was committed")
	}
	final := r.log.LastIndex()
	ack(3)
	if r.commit != final || r.state == StateLeader {
		t.Fatalf("commit %d of %d, state %v", r.commit, final, r.state)
	}
}

// Found by the simulator: a server with the longest log, removed by a
// configuration that nobody else holds, refused to stand. Nobody else could win.
func TestRemovedServerCampaignsUntilTheRemovalCommits(t *testing.T) {
	r := newNode(4, 4)
	r.appendLog(
		Entry{Term: 1, Type: EntryConfChange, Data: encodeConfChange(confChange{Joint: true, Old: []NodeID{4}, New: []NodeID{1}})},
		Entry{Term: 1, Type: EntryConfChange, Data: encodeConfChange(confChange{Joint: true, Final: true, New: []NodeID{1}})})
	r.term = 1
	if !r.canCampaign() {
		t.Fatal("thesis 4.2.2: it must keep starting elections")
	}
	r.campaign(true, false)
	if r.state != StatePreCandidate {
		t.Fatalf("its own vote counted: %v", r.state)
	}
	r.commit = 2
	if r.canCampaign() {
		t.Fatal("campaigns after its removal committed")
	}
}

func TestLearnerNeverCampaigns(t *testing.T) {
	r := New(4, Membership{Voters: []NodeID{1, 2, 3}, Learners: []NodeID{4}}, opts(), rand.New(rand.NewSource(1)))
	for i := 0; i < 100; i++ {
		if eff := r.Tick(); len(eff) != 0 {
			t.Fatal("learner acted on a timeout")
		}
	}
	if eff := r.Step(Message{Kind: MsgTimeoutNow, From: 1, To: 4, Term: 1}); len(sends(eff, MsgVote)) != 0 {
		t.Fatal("learner obeyed TimeoutNow")
	}
}

func TestReadIndexCountsVotersOfBothConfigurations(t *testing.T) {
	r := New(1, Membership{Voters: []NodeID{1, 2, 3}, Learners: []NodeID{4, 5}}, opts(), rand.New(rand.NewSource(1)))
	leaderAt(t, r, 1)
	r.ReadIndex(1)
	ack := func(id NodeID) bool {
		return hasEffect(r.Step(Message{Kind: MsgHeartbeatResp, From: id, To: 1, Term: 1, Success: true, ReadRound: r.readRound}), EffectReadReady)
	}
	if ack(4) || ack(5) {
		t.Fatal("learners confirmed leadership")
	}
	if !ack(2) {
		t.Fatal("a voter majority did not")
	}
	r.ProposeConfChange(Membership{Voters: []NodeID{1, 4, 5}})
	r.ReadIndex(2)
	if ack(2) || ack(3) {
		t.Fatal("C_old alone confirmed a read in the joint configuration")
	}
	if !ack(4) {
		t.Fatal("both majorities did not")
	}
}

func TestReadsDieWithLeadershipAndSurviveALostRound(t *testing.T) {
	r := newNode(1, 1, 2, 3)
	leaderAt(t, r, 1)
	r.ReadIndex(1) // every heartbeat of this round is lost
	var later []Message
	for i := 0; i < 3; i++ {
		later = append(later, sends(r.Tick(), MsgHeartbeat)...)
	}
	if len(later) == 0 {
		t.Fatal("no heartbeat")
	}
	eff := r.Step(Message{Kind: MsgHeartbeatResp, From: 2, To: 1, Term: 1, Success: true, ReadRound: later[0].ReadRound})
	if !hasEffect(eff, EffectReadReady) {
		t.Fatal("the read was not retried")
	}
	r.ReadIndex(2)
	r.Step(Message{Kind: MsgHeartbeat, From: 2, To: 1, Term: 2})
	if len(r.reads) != 0 {
		t.Fatal("a read outlived its leadership")
	}
}

func TestLeaseRunsFromTheSendTime(t *testing.T) {
	r := newNode(1, 1, 2, 3)
	leaderAt(t, r, 1)
	if _, ok := r.ReadLease(0); ok {
		t.Fatal("lease without any heartbeat reply")
	}
	sent := r.tick
	for i := 0; i < 9; i++ {
		r.Tick()
	}
	// The reply to an old heartbeat arrives late.
	r.Step(Message{Kind: MsgHeartbeatResp, From: 2, To: 1, Term: 1, Success: true, SentTick: sent})
	if _, ok := r.ReadLease(0); !ok {
		t.Fatal("9 of 10 ticks have passed: still valid")
	}
	if _, ok := r.ReadLease(2); ok {
		t.Fatal("the drift bound was ignored")
	}
	r.Tick()
	if _, ok := r.ReadLease(0); ok {
		t.Fatal("the lease was counted from the arrival of the reply")
	}
}

func TestTransferRevokesTheLease(t *testing.T) {
	r := newNode(1, 1, 2, 3)
	leaderAt(t, r, 1)
	r.Step(Message{Kind: MsgHeartbeatResp, From: 2, To: 1, Term: 1, Success: true, SentTick: r.tick})
	if _, ok := r.ReadLease(1); !ok {
		t.Fatal("setup")
	}
	if len(sends(r.TransferLeader(2), MsgTimeoutNow)) != 1 {
		t.Fatal("no TimeoutNow")
	}
	if _, ok := r.ReadLease(1); ok {
		t.Fatal("lease survives the transfer, whose election ignores it")
	}
	if r.Propose([]byte("x")) != nil {
		t.Fatal("proposals continue during the transfer")
	}
	for i := 0; i < 25; i++ {
		r.Tick()
		r.Step(Message{Kind: MsgHeartbeatResp, From: 2, To: 1, Term: 1, Success: true, SentTick: r.tick})
	}
	if r.Propose([]byte("x")) == nil {
		t.Fatal("a failed transfer blocks proposals for ever")
	}
	if _, ok := r.ReadLease(1); ok {
		t.Fatal("the TimeoutNow may still be in flight")
	}
}

func TestSnapshotKeepsAcknowledgedSuffix(t *testing.T) {
	r := newNode(2, 1, 2, 3)
	var es []Entry
	for i := 0; i < 8; i++ {
		es = append(es, Entry{Term: 1, Data: []byte{byte(i)}})
	}
	r.Step(Message{Kind: MsgApp, From: 1, To: 2, Term: 1, Entries: es}) // acknowledges 8
	// A late snapshot of the first 5 arrives while the commit index is still 0.
	r.Step(Message{Kind: MsgSnap, From: 1, To: 2, Term: 1, Snapshot: Snapshot{Index: 5, Term: 1}, Data: []byte("img"), Done: true})
	if r.log.LastIndex() != 8 {
		t.Fatalf("acknowledged entries were dropped: last index %d", r.log.LastIndex())
	}
	if r.commit != 5 || r.applied != 5 {
		t.Fatalf("commit %d applied %d", r.commit, r.applied)
	}
}

func TestSnapshotReplacesAConflictingSuffixOnDiskFirst(t *testing.T) {
	r := newNode(2, 1, 2, 3)
	r.appendLog(Entry{Term: 1}, Entry{Term: 1}, Entry{Term: 1})
	r.term = 1
	eff := r.Step(Message{Kind: MsgSnap, From: 1, To: 2, Term: 3, Snapshot: Snapshot{Index: 2, Term: 2, Conf: ConfState{Voters: []NodeID{1, 2, 4}}}, Data: []byte("img"), Done: true})
	order := ""
	for _, e := range eff {
		switch e.Kind {
		case EffectPersistTruncate:
			order += "T"
		case EffectPersistSnapshot:
			order += "S"
		case EffectInstallSnapshot:
			order += "I"
		}
	}
	if order != "TSI" || r.log.LastIndex() != 2 {
		t.Fatalf("effects %q, last index %d", order, r.log.LastIndex())
	}
	if !r.isVoter(4) || r.isVoter(3) {
		t.Fatal("the configuration inside the snapshot was ignored")
	}
}

func TestSnapshotCarriesTheConfigurationAtItsIndex(t *testing.T) {
	r := newNode(1, 1, 2, 3)
	leaderAt(t, r, 1)
	r.ProposeConfChange(Membership{Voters: []NodeID{1, 2}}) // uncommitted, at index 2
	r.CreateSnapshot(1, []byte("img"))
	if c := r.snapshot.Conf; len(c.OldVoters) != 0 || len(c.Voters) != 3 {
		t.Fatalf("snapshot at 1 holds the later configuration: %+v", c)
	}
	if !r.InJointConsensus() {
		t.Fatal("compaction lost the configuration after the snapshot")
	}
}

func snapshotLeader(t *testing.T) *Raft {
	t.Helper()
	r := newNode(1, 1, 2, 3)
	leaderAt(t, r, 1)
	r.CreateSnapshot(1, []byte("0123456789"))
	r.progress[3].Next = 1
	r.progress[3].Match = 0
	if got := sends(r.maybeSendAppend(3), MsgSnap); len(got) != 1 || got[0].Offset != 0 {
		t.Fatalf("setup: %+v", got)
	}
	return r
}

func TestSnapshotTransferRestartsWithTheFollower(t *testing.T) {
	r := snapshotLeader(t)
	ack := func(n int64) []Message {
		return sends(r.Step(Message{Kind: MsgSnapAck, From: 3, To: 1, Term: 1, Snapshot: Snapshot{Index: 1}, SnapAck: n}), MsgSnap)
	}
	if got := ack(8); len(got) != 1 || got[0].Offset != 8 {
		t.Fatalf("%+v", got)
	}
	// The follower crashed and has nothing. The leader used to insist on 8.
	if got := ack(0); len(got) != 1 || got[0].Offset != 0 {
		t.Fatalf("transfer is stuck: %+v", got)
	}
	if got := ack(0); len(got) != 0 {
		t.Fatal("a duplicate acknowledgement must not start a second stream")
	}
}

func TestAckForAnOlderSnapshotIsIgnored(t *testing.T) {
	r := snapshotLeader(t)
	eff := r.Step(Message{Kind: MsgSnapAck, From: 3, To: 1, Term: 1, Snapshot: Snapshot{Index: 99}, SnapAck: 8})
	if len(eff) != 0 || r.progress[3].SnapAcked != 0 {
		t.Fatal("an acknowledgement for another image moved this transfer")
	}
}

func TestLateChunkOfAnOlderSnapshotIsIgnored(t *testing.T) {
	r := newNode(3, 1, 2, 3)
	chunk := func(idx Index, off int64, data string, done bool) []Effect {
		return r.Step(Message{Kind: MsgSnap, From: 1, To: 3, Term: 1, Snapshot: Snapshot{Index: idx, Term: 1, Conf: ConfState{Voters: []NodeID{1, 2, 3}}}, Offset: off, Data: []byte(data), Done: done})
	}
	chunk(20, 0, "new-", false)
	chunk(10, 0, "old-", false)
	chunk(20, 4, "image", true)
	if r.snapshot.Index != 20 || string(r.snapshot.Data) != "new-image" {
		t.Fatalf("installed %d %q", r.snapshot.Index, r.snapshot.Data)
	}
}

func TestLateRejectionDoesNotUndoProgress(t *testing.T) {
	r := newNode(1, 1, 2, 3)
	leaderAt(t, r, 1)
	r.Propose([]byte("a"))
	r.Step(Message{Kind: MsgAppResp, From: 2, To: 1, Term: 1, Success: true, LastIndex: 2})
	r.Step(Message{Kind: MsgAppResp, From: 2, To: 1, Term: 1, ConflictIdx: 1})
	if p := r.progress[2]; p.Match != 2 || p.Next != 3 {
		t.Fatalf("progress went back to %+v", *p)
	}
}

func TestAppendsArePipelinedAndAGapIsRepaired(t *testing.T) {
	r := newNode(1, 1, 2, 3)
	leaderAt(t, r, 1)
	first := sends(r.Propose([]byte("a")), MsgApp)
	second := sends(r.Propose([]byte("b")), MsgApp)
	if len(first) != 2 || len(second) != 2 || second[0].PrevLogIndex != first[0].PrevLogIndex+1 || len(second[0].Entries) != 1 {
		t.Fatalf("the second proposal resent the first: %+v %+v", first, second)
	}
	// The first message is lost; the second is rejected and probed.
	got := sends(r.Step(Message{Kind: MsgAppResp, From: 2, To: 1, Term: 1, PrevLogIndex: second[0].PrevLogIndex, ConflictIdx: 2}), MsgApp)
	if len(got) != 1 || got[0].PrevLogIndex != 1 || len(got[0].Entries) != 2 {
		t.Fatalf("repair: %+v", got)
	}
	// Both are lost and nothing else is sent: heartbeats find out.
	hb := Message{Kind: MsgHeartbeatResp, From: 3, To: 1, Term: 1, Success: true}
	got = append(sends(r.Step(hb), MsgApp), sends(r.Step(hb), MsgApp)...)
	if len(got) == 0 || got[0].PrevLogIndex != 1 {
		t.Fatalf("a lost tail was never resent: %+v", got)
	}
}
