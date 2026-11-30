package raft

import "math/rand"

// Options tunes timeouts and can deliberately plant a bug, which the
// mutation tests in the simulator use.
type Options struct {
	ElectionTick  int
	HeartbeatTick int
	MaxBatch      int
	SnapshotChunk int

	// Bug plants one of the named bugs; production code leaves it empty.
	Bug string
}

func (o Options) withDefaults() Options {
	if o.ElectionTick <= 0 {
		o.ElectionTick = 10
	}
	if o.HeartbeatTick <= 0 {
		o.HeartbeatTick = 3
	}
	if o.MaxBatch <= 0 {
		o.MaxBatch = 128
	}
	if o.SnapshotChunk <= 0 {
		o.SnapshotChunk = 64
	}
	return o
}

// Progress tracks a leader's view of one follower.
type Progress struct {
	Next       Index
	Match      Index
	Probing    bool  // agreement point unknown: one request at a time, Next not advanced
	LastProbe  Index // Match at the previous heartbeat reply
	SnapIndex  Index
	SnapOffset int64
	SnapAcked  int64
	Snapping   bool
}

// Raft is the pure consensus state machine.
type Raft struct {
	id   NodeID
	opts Options
	rng  *rand.Rand

	// Durable (logically) state.
	term Term
	vote NodeID
	log  Log

	// Volatile state.
	state          State
	leader         NodeID
	commit         Index
	applied        Index
	cfg            Membership
	joint          *jointMembership
	baseConf       ConfState // configuration at the log base
	confs          []confAt  // configurations introduced by entries after it
	jointTerm      Term
	snapshot       Snapshot
	tick           uint64
	electionTicks  int
	heartbeatTicks int
	electionDue    int
	sinceLeader    int // ticks since the last contact from a leader

	votes      map[NodeID]bool
	preVotes   map[NodeID]bool
	progress   map[NodeID]*Progress
	active     map[NodeID]bool
	lastAck    map[NodeID]uint64 // send time of the newest answered heartbeat
	reads      []pendingRead
	readRound  uint64
	transferTo NodeID
	transferEl int
	// leaseRevoked is set once this leader has told another server to campaign.
	leaseRevoked bool

	snapPending map[NodeID]*incomingSnapshot
}

// New creates a server with an empty log. rng must be non-nil.
func New(id NodeID, cfg Membership, opts Options, rng *rand.Rand) *Raft {
	r := &Raft{
		id:          id,
		opts:        opts.withDefaults(),
		rng:         rng,
		state:       StateFollower,
		baseConf:    ConfState{Voters: sortedIDs(cfg.Voters), Learners: sortedIDs(cfg.Learners)},
		votes:       map[NodeID]bool{},
		preVotes:    map[NodeID]bool{},
		progress:    map[NodeID]*Progress{},
		active:      map[NodeID]bool{},
		lastAck:     map[NodeID]uint64{},
		snapPending: map[NodeID]*incomingSnapshot{},
	}
	r.sinceLeader = r.opts.ElectionTick // no leader has been promised anything
	r.refreshConf()
	r.resetElectionTimer()
	return r
}

// Restore rebuilds a server from durable state after a crash. cfg is the
// bootstrap configuration; a snapshot and then the log override it. The state
// machine must be at snap.Index: later entries are applied again once the server
// learns that they are committed.
func Restore(id NodeID, cfg Membership, opts Options, rng *rand.Rand, hard HardState, snap Snapshot, entries []Entry) *Raft {
	r := New(id, cfg, opts, rng)
	r.term = hard.Term
	r.vote = hard.VotedFor
	r.log.Restore(snap)
	r.snapshot = snap
	r.applied = snap.Index
	r.commit = snap.Index
	if len(snap.Conf.Voters) > 0 && !r.bug(BugSnapNoConf) {
		r.rebaseConf(snap.Index, snap.Conf)
	}
	r.appendLog(entries...)
	// The server may have acknowledged a leader just before it crashed, so it
	// must sit out one election timeout before it helps elect another.
	if !r.bug(BugRestartVotesAtOnce) {
		r.sinceLeader = 0
	}
	r.resetElectionTimer()
	return r
}

func (r *Raft) resetElectionTimer() {
	span := r.opts.ElectionTick
	r.electionDue = r.opts.ElectionTick + r.rng.Intn(span)
	r.electionTicks = 0
}

// ID returns the node id.
func (r *Raft) ID() NodeID { return r.id }

// State returns the current role.
func (r *Raft) State() State { return r.state }

// Term returns the current term.
func (r *Raft) Term() Term { return r.term }

// Leader returns the believed leader.
func (r *Raft) Leader() NodeID { return r.leader }

// CommitIndex returns the highest committed index.
func (r *Raft) CommitIndex() Index { return r.commit }

// AppliedIndex returns the highest applied index.
func (r *Raft) AppliedIndex() Index { return r.applied }

// Log returns a pointer to the log (read-only for callers).
func (r *Raft) Log() *Log { return &r.log }

// HardState returns the durable state to persist.
func (r *Raft) HardState() HardState { return HardState{Term: r.term, VotedFor: r.vote} }

// Membership returns the effective membership; in a joint configuration Voters
// is the union of both halves.
func (r *Raft) Membership() Membership {
	return Membership{Voters: append([]NodeID(nil), r.voters()...), Learners: append([]NodeID(nil), r.learners()...)}
}

// Conf returns the configuration in force and whether its entry is committed.
func (r *Raft) Conf() (ConfState, bool) {
	cs := ConfState{Voters: r.cfg.Voters, Learners: r.cfg.Learners}
	if r.joint != nil {
		cs.OldVoters = r.joint.OldVoters
	}
	return cs, r.confIndex() <= r.commit
}

// InJointConsensus reports whether a configuration transition is in flight.
func (r *Raft) InJointConsensus() bool { return r.joint != nil }

// Progress returns a copy of the leader progress map.
func (r *Raft) Progress() map[NodeID]Progress {
	out := make(map[NodeID]Progress, len(r.progress))
	for id, p := range r.progress {
		out[id] = *p
	}
	return out
}

func (r *Raft) persistHard() []Effect {
	if r.bug(BugSkipFsyncVote) && r.vote != 0 {
		// Planted bug: omit the durable vote record.
		return nil
	}
	return []Effect{{Kind: EffectPersistHardState, HardState: r.HardState()}}
}

func (r *Raft) send(to NodeID, m Message) []Effect {
	if to == 0 || to == r.id {
		return nil
	}
	m.From = r.id
	m.To = to
	m.Term = r.term
	return []Effect{{Kind: EffectSend, Target: to, Message: m}}
}

// Tick advances the logical clock by one tick.
func (r *Raft) Tick() []Effect {
	r.tick++
	if r.sinceLeader < r.opts.ElectionTick {
		r.sinceLeader++
	}
	r.electionTicks++
	if r.state != StateLeader {
		if r.electionTicks >= r.electionDue && r.canCampaign() {
			return r.startElection()
		}
		return nil
	}
	var eff []Effect
	r.heartbeatTicks++
	if r.heartbeatTicks >= r.opts.HeartbeatTick {
		r.heartbeatTicks = 0
		eff = append(eff, r.broadcastHeartbeat()...)
	}
	if r.transferTo != 0 {
		r.transferEl++
		if r.transferEl > r.opts.ElectionTick*2 {
			r.transferTo = 0
		}
	}
	if r.electionTicks >= r.opts.ElectionTick {
		// Check-quorum: a leader cut off from a majority stops leading.
		if !r.hasQuorum(r.active) {
			return append(eff, r.becomeFollower(r.term, 0)...)
		}
		r.electionTicks = 0
		r.active = map[NodeID]bool{r.id: true}
	}
	return eff
}

// Step processes one inbound message.
func (r *Raft) Step(m Message) []Effect {
	if m.Kind == MsgVote && !m.Transfer && r.promisedLeader() && !r.bug(BugVoteIgnoresLease) {
		// Ignore the request entirely, term included, so a removed or isolated
		// server cannot depose a working leader (thesis 4.2.3).
		return nil
	}
	var eff []Effect
	// A PreVote carries a prospective term and must not advance ours.
	isPreVote := m.Kind == MsgPreVote || m.Kind == MsgPreVoteResp
	if m.Term > r.term && !isPreVote {
		eff = r.becomeFollower(m.Term, 0)
	}
	switch m.Kind {
	case MsgPreVote:
		eff = append(eff, r.handlePreVote(m)...)
	case MsgPreVoteResp:
		eff = append(eff, r.handlePreVoteResp(m)...)
	case MsgVote:
		eff = append(eff, r.handleVote(m)...)
	case MsgVoteResp:
		eff = append(eff, r.handleVoteResp(m)...)
	case MsgApp:
		eff = append(eff, r.handleAppend(m)...)
	case MsgAppResp:
		eff = append(eff, r.handleAppendResp(m)...)
	case MsgHeartbeat:
		eff = append(eff, r.handleHeartbeat(m)...)
	case MsgHeartbeatResp:
		eff = append(eff, r.handleHeartbeatResp(m)...)
	case MsgSnap:
		eff = append(eff, r.handleSnapshot(m)...)
	case MsgSnapAck:
		eff = append(eff, r.handleSnapAck(m)...)
	case MsgTimeoutNow:
		eff = append(eff, r.handleTimeoutNow(m)...)
	}
	return eff
}

// IsVoter reports whether id votes in the current configuration.
func (r *Raft) IsVoter(id NodeID) bool { return r.isVoter(id) }

// HasQuorum reports whether the leader has heard from a voting majority within
// the current election window.
func (r *Raft) HasQuorum() bool { return r.hasQuorum(r.active) }

// RecentLeaderContact reports whether this node has heard from a leader within
// the current election window.
func (r *Raft) RecentLeaderContact() bool {
	return r.leader != 0 && r.sinceLeader < r.opts.ElectionTick
}

func minIndex(a, b Index) Index {
	if a < b {
		return a
	}
	return b
}
