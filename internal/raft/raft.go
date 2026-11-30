// Package raft implements the Raft consensus protocol as a pure state machine.
//
// The core API is Step(message) and Tick(); both return a slice of Effect values
// instead of performing I/O. There are no goroutines, wall clocks or file
// handles inside this package, so every run is deterministic and every failure
// is reproducible from its seed.
package raft

import (
	"fmt"
	"math/rand"
	"sort"
)

// NodeID identifies a Raft peer. Zero means "none".
type NodeID uint64

// Term is a monotonically increasing election term.
type Term uint64

// Index is a 1-based position in the Raft log. Index 0 means "empty".
type Index uint64

// State is the role a server currently plays.
type State uint8

const (
	StateFollower State = iota
	StatePreCandidate
	StateCandidate
	StateLeader
)

func (s State) String() string {
	switch s {
	case StateFollower:
		return "follower"
	case StatePreCandidate:
		return "pre-candidate"
	case StateCandidate:
		return "candidate"
	case StateLeader:
		return "leader"
	}
	return "unknown"
}

// HardState is the durable state that must survive a crash.
type HardState struct {
	Term     Term
	VotedFor NodeID
}

// Snapshot is a compacted state-machine image and the log position it covers.
type Snapshot struct {
	Index Index
	Term  Term
	Data  []byte
}

// MessageKind enumerates wire message types.
type MessageKind uint8

const (
	MsgPreVote MessageKind = iota
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnap
	MsgSnapAck
	MsgTimeoutNow
	MsgReadIndex
	MsgReadIndexResp
)

func (k MessageKind) String() string {
	names := [...]string{
		"PreVote", "PreVoteResp", "Vote", "VoteResp", "App", "AppResp",
		"Heartbeat", "HeartbeatResp", "Snap", "SnapAck", "TimeoutNow", "ReadIndex", "ReadIndexResp",
	}
	if int(k) < len(names) {
		return names[k]
	}
	return fmt.Sprintf("MsgKind(%d)", k)
}

// Message is a Raft protocol message. It carries every field any RPC needs;
// unused fields are zero.
type Message struct {
	Kind MessageKind
	From NodeID
	To   NodeID
	Term Term

	// Votes.
	LogIndex  Index
	LogTerm   Term
	VoteGrant bool

	// AppendEntries / Heartbeat.
	PrevLogIndex Index
	PrevLogTerm  Term
	Entries      []Entry
	LeaderCommit Index
	Success      bool
	LastIndex    Index
	ConflictIdx  Index
	ConflictTerm Term

	// InstallSnapshot.
	Snapshot Snapshot
	Offset   int64
	Data     []byte
	Done     bool
	SnapAck  int64

	// ReadIndex.
	ReadRound uint64
	ReadID    uint64
	ReadIndex Index
}

// EffectKind enumerates side effects produced by the state machine.
type EffectKind uint8

const (
	EffectPersistHardState EffectKind = iota
	EffectPersistEntries
	EffectPersistTruncate
	EffectPersistSnapshot
	EffectSend
	EffectApply
	EffectInstallSnapshot
	EffectReadReady
)

// Effect is one side effect. Persistence effects must be applied before any
// later send effect in the same slice is delivered.
type Effect struct {
	Kind      EffectKind
	HardState HardState
	From      Index // first index for EffectPersistEntries
	Entries   []Entry
	Index     Index // truncate-from or applied index
	Entry     Entry // applied entry
	Target    NodeID
	Message   Message
	Snapshot  Snapshot
	ReadID    uint64
}

// Options tunes timeouts and can deliberately plant a bug (used by the
// mutation-testing harness in the simulator). Every Bug* field defaults to
// false; production code never sets them.
type Options struct {
	ElectionTick  int
	HeartbeatTick int
	MaxBatch      int
	SnapshotChunk int

	BugCommitPrevTerm      bool
	BugSkipFsyncVote       bool
	BugForgetResetVotes    bool
	BugWrongConflict       bool
	BugAcceptStaleSnapshot bool
	BugLeaseNoClock        bool
	BugNoPreVote           bool
	BugCommitNoQuorum      bool
	BugDoubleVote          bool
	BugTruncateFuture      bool
	BugApplyUncommitted    bool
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
	SnapIndex  Index
	SnapOffset int64
	SnapAcked  int64
	Snapping   bool
	LastAck    uint64
}

type pendingRead struct {
	id    uint64
	index Index
	round uint64
	acks  map[NodeID]bool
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
	pendingFinal   *Membership
	finalIndex     Index
	finalProposed  bool
	snapshot       Snapshot
	tick           uint64
	electionTicks  int
	heartbeatTicks int
	electionDue    int

	votes      map[NodeID]bool
	preVotes   map[NodeID]bool
	progress   map[NodeID]*Progress
	active     map[NodeID]bool
	lastAck    map[NodeID]uint64
	reads      []pendingRead
	readRound  uint64
	transferTo NodeID
	transferEl int

	snapPending map[NodeID]*incomingSnapshot
}

type incomingSnapshot struct {
	meta Snapshot
	data []byte
}

// New creates a server. rng must be non-nil.
func New(id NodeID, cfg Membership, opts Options, rng *rand.Rand) *Raft {
	r := &Raft{
		id:          id,
		opts:        opts.withDefaults(),
		rng:         rng,
		state:       StateFollower,
		cfg:         Membership{Voters: sortedIDs(cfg.Voters), Learners: sortedIDs(cfg.Learners)},
		votes:       map[NodeID]bool{},
		preVotes:    map[NodeID]bool{},
		progress:    map[NodeID]*Progress{},
		active:      map[NodeID]bool{},
		lastAck:     map[NodeID]uint64{},
		snapPending: map[NodeID]*incomingSnapshot{},
	}
	r.resetElectionTimer()
	return r
}

// Restore rebuilds a server from durable state after a crash.
func Restore(id NodeID, cfg Membership, opts Options, rng *rand.Rand, hard HardState, entries []Entry, base Index, baseTerm Term, applied Index) *Raft {
	r := New(id, cfg, opts, rng)
	r.term = hard.Term
	r.vote = hard.VotedFor
	r.log.baseIndex = base
	r.log.baseTerm = baseTerm
	r.log.entries = append([]Entry(nil), entries...)
	if applied > r.log.LastIndex() {
		applied = r.log.LastIndex()
	}
	r.applied = applied
	r.commit = applied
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

// CurrentSnapshot returns the snapshot this node can serve.
func (r *Raft) CurrentSnapshot() Snapshot { return r.snapshot }

// SetSnapshot installs the state-machine image that belongs with the already
// restored log base, so a restarted leader can serve InstallSnapshot.
func (r *Raft) SetSnapshot(s Snapshot) {
	if s.Index != 0 && s.Index == r.log.BaseIndex() {
		r.snapshot = s
	}
}

// Membership returns the effective membership.
func (r *Raft) Membership() Membership {
	if r.joint != nil {
		return Membership{Voters: r.voters(), Learners: r.joint.Learners}
	}
	return Membership{Voters: append([]NodeID(nil), r.cfg.Voters...), Learners: append([]NodeID(nil), r.cfg.Learners...)}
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
	if r.opts.BugSkipFsyncVote && r.vote != 0 {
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

func (r *Raft) allPeers() []NodeID {
	seen := map[NodeID]bool{}
	var out []NodeID
	for _, id := range r.voters() {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	for _, id := range r.learners() {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

func (r *Raft) becomeFollower(term Term, leader NodeID) []Effect {
	var eff []Effect
	if term > r.term {
		r.term = term
		r.vote = 0
	}
	r.state = StateFollower
	r.leader = leader
	r.progress = map[NodeID]*Progress{}
	r.votes = map[NodeID]bool{}
	r.preVotes = map[NodeID]bool{}
	r.transferTo = 0
	r.resetElectionTimer()
	if term > 0 {
		eff = append(eff, r.persistHard()...)
	}
	return eff
}

func (r *Raft) campaign(preVote bool) []Effect {
	var eff []Effect
	if preVote {
		r.state = StatePreCandidate
		r.preVotes = map[NodeID]bool{r.id: true}
	} else {
		r.state = StateCandidate
		r.term++
		r.vote = r.id
		if !r.opts.BugForgetResetVotes {
			r.votes = map[NodeID]bool{r.id: true}
		} else if r.votes == nil {
			r.votes = map[NodeID]bool{}
		}
		r.votes[r.id] = true
		r.leader = 0
		eff = append(eff, r.persistHard()...)
	}
	r.resetElectionTimer()

	lastIdx := r.log.LastIndex()
	lastTerm := r.log.LastTerm()
	for _, id := range r.voters() {
		if id == r.id {
			continue
		}
		kind := MsgVote
		term := r.term
		if preVote {
			kind = MsgPreVote
			term = r.term + 1
		}
		eff = append(eff, Effect{Kind: EffectSend, Target: id, Message: Message{
			Kind: kind, From: r.id, To: id, Term: term,
			LogIndex: lastIdx, LogTerm: lastTerm,
		}})
	}
	return eff
}

func (r *Raft) startElection() []Effect {
	if r.opts.BugNoPreVote {
		return r.campaign(false)
	}
	return r.campaign(true)
}

func (r *Raft) becomeLeader() []Effect {
	r.state = StateLeader
	r.leader = r.id
	r.transferTo = 0
	r.progress = map[NodeID]*Progress{}
	r.active = map[NodeID]bool{r.id: true}
	r.lastAck = map[NodeID]uint64{r.id: r.tick}
	last := r.log.LastIndex()
	for _, id := range r.allPeers() {
		if id == r.id {
			continue
		}
		r.progress[id] = &Progress{Next: last + 1, Match: 0}
	}
	// A no-op commits the new leader's term, which is required before it can
	// commit entries left over from earlier terms.
	noop := Entry{Term: r.term, Type: EntryNoop}
	r.log.Append(noop)
	r.progress[r.id] = &Progress{Next: r.log.LastIndex() + 1, Match: r.log.LastIndex()}

	eff := []Effect{{Kind: EffectPersistEntries, From: r.log.LastIndex(), Entries: []Entry{noop}}}
	eff = append(eff, r.broadcastAppend()...)
	r.heartbeatTicks = 0
	r.electionTicks = 0
	return eff
}

// Tick advances the logical clock by one tick.
func (r *Raft) Tick() []Effect {
	r.tick++
	var eff []Effect
	switch r.state {
	case StateLeader:
		r.heartbeatTicks++
		if r.heartbeatTicks >= r.opts.HeartbeatTick {
			r.heartbeatTicks = 0
			eff = append(eff, r.broadcastHeartbeat(0)...)
		}
		r.electionTicks++
		if r.electionTicks >= r.opts.ElectionTick {
			if !r.checkQuorumActive() {
				eff = append(eff, r.becomeFollower(r.term, 0)...)
			}
			r.electionTicks = 0
			r.active = map[NodeID]bool{r.id: true}
		}
		if r.transferTo != 0 {
			r.transferEl++
			if r.transferEl > r.opts.ElectionTick*2 {
				r.transferTo = 0
			}
		}
	default:
		if !r.isVoter(r.id) {
			return nil
		}
		r.electionTicks++
		if r.electionTicks >= r.electionDue {
			eff = append(eff, r.startElection()...)
		}
	}
	return eff
}

func (r *Raft) checkQuorumActive() bool {
	if r.joint != nil {
		old := countTrue(r.active, r.joint.OldVoters)
		new := countTrue(r.active, r.joint.NewVoters)
		return old >= majority(len(r.joint.OldVoters)) && new >= majority(len(r.joint.NewVoters))
	}
	return countTrue(r.active, r.cfg.Voters) >= majority(len(r.cfg.Voters))
}

// Step processes one inbound message.
func (r *Raft) Step(m Message) []Effect {
	var eff []Effect

	// A PreVote carries a prospective term and must not advance ours.
	isPreVote := m.Kind == MsgPreVote || m.Kind == MsgPreVoteResp
	if m.Term > r.term && !isPreVote {
		eff = append(eff, r.becomeFollower(m.Term, 0)...)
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
	case MsgReadIndex:
		eff = append(eff, r.handleReadIndex(m)...)
	case MsgReadIndexResp:
		// Accepted by the requesting node; surfaced as EffectReadReady.
	}
	return eff
}

func (r *Raft) handlePreVote(m Message) []Effect {
	grant := false
	if m.Term > r.term && r.isVoter(r.id) && r.state != StateLeader {
		// Grant only if we have not heard from a leader within an election
		// timeout; this is what stops a partitioned node disrupting a healthy
		// leader when it rejoins.
		inLease := r.leader != 0 && r.electionTicks < r.opts.ElectionTick
		if !inLease && r.log.UpToDate(m.LogIndex, m.LogTerm) {
			grant = true
		}
	}
	return []Effect{{Kind: EffectSend, Target: m.From, Message: Message{
		Kind: MsgPreVoteResp, From: r.id, To: m.From, Term: r.term, VoteGrant: grant,
	}}}
}

func (r *Raft) handlePreVoteResp(m Message) []Effect {
	if m.Term > r.term {
		return r.becomeFollower(m.Term, 0)
	}
	if r.state != StatePreCandidate {
		return nil
	}
	r.preVotes[m.From] = m.VoteGrant
	if r.hasQuorum(r.preVotes) {
		return r.campaign(false)
	}
	return nil
}

func (r *Raft) handleVote(m Message) []Effect {
	canVote := r.isVoter(r.id)
	if r.opts.BugDoubleVote {
		canVote = true
	}
	grant := false
	if canVote && m.Term >= r.term {
		alreadyVoted := r.vote != 0 && r.vote != m.From
		if r.opts.BugDoubleVote {
			alreadyVoted = false
		}
		if !alreadyVoted && r.log.UpToDate(m.LogIndex, m.LogTerm) {
			grant = true
			r.vote = m.From
			r.state = StateFollower
			r.leader = 0
			r.resetElectionTimer()
		}
	}
	eff := []Effect{{Kind: EffectSend, Target: m.From, Message: Message{
		Kind: MsgVoteResp, From: r.id, To: m.From, Term: r.term, VoteGrant: grant,
	}}}
	if grant {
		eff = append(eff, r.persistHard()...)
	}
	return eff
}

func (r *Raft) handleVoteResp(m Message) []Effect {
	if r.state != StateCandidate || m.Term != r.term {
		return nil
	}
	r.votes[m.From] = m.VoteGrant
	if r.hasQuorum(r.votes) {
		return r.becomeLeader()
	}
	return nil
}

func (r *Raft) handleTimeoutNow(m Message) []Effect {
	if m.Term < r.term {
		return nil
	}
	// Transfer target bypasses pre-vote and campaigns immediately.
	return r.campaign(false)
}

func (r *Raft) handleAppend(m Message) []Effect {
	if m.Term < r.term {
		return []Effect{{Kind: EffectSend, Target: m.From, Message: Message{
			Kind: MsgAppResp, From: r.id, To: m.From, Term: r.term,
			Success: false, ConflictIdx: r.log.LastIndex() + 1,
		}}}
	}
	if m.Term > r.term {
		return r.becomeFollower(m.Term, m.From)
	}
	r.state = StateFollower
	r.leader = m.From
	r.resetElectionTimer()

	// Consistency check at PrevLogIndex.
	if m.PrevLogIndex > r.log.LastIndex() {
		return []Effect{{Kind: EffectSend, Target: m.From, Message: Message{
			Kind: MsgAppResp, From: r.id, To: m.From, Term: r.term,
			Success: false, ConflictIdx: r.log.LastIndex() + 1,
		}}}
	}
	if m.PrevLogIndex < r.log.BaseIndex() {
		// We compacted past the leader's position. Tell it where our log now
		// starts; if it cannot serve that index it will fall back to a snapshot.
		return []Effect{{Kind: EffectSend, Target: m.From, Message: Message{
			Kind: MsgAppResp, From: r.id, To: m.From, Term: r.term,
			Success: false, ConflictIdx: r.log.BaseIndex() + 1,
		}}}
	}
	if term := r.log.TermAt(m.PrevLogIndex); term != m.PrevLogTerm {
		ci := m.PrevLogIndex
		if r.opts.BugWrongConflict {
			// Planted bug: claim we're current up to prev+1.
			ci = m.PrevLogIndex + 1
		} else {
			for ci > r.log.BaseIndex()+1 && r.log.TermAt(ci-1) == term {
				ci--
			}
		}
		return []Effect{{Kind: EffectSend, Target: m.From, Message: Message{
			Kind: MsgAppResp, From: r.id, To: m.From, Term: r.term,
			Success: false, ConflictIdx: ci, ConflictTerm: term,
		}}}
	}

	var eff []Effect
	var appended []Index

	// Find the first entry that conflicts, if any.
	conflict := -1
	for i, e := range m.Entries {
		idx := m.PrevLogIndex + Index(i) + 1
		if idx > r.log.LastIndex() {
			break
		}
		if r.log.TermAt(idx) != e.Term {
			conflict = i
			break
		}
	}
	if conflict >= 0 {
		from := m.PrevLogIndex + Index(conflict) + 1
		r.log.Truncate(from)
		eff = append(eff, Effect{Kind: EffectPersistTruncate, Index: from})
		first := from
		r.log.Append(m.Entries[conflict:]...)
		for idx := first; idx <= r.log.LastIndex(); idx++ {
			appended = append(appended, idx)
		}
		eff = append(eff, Effect{Kind: EffectPersistEntries, From: first, Entries: append([]Entry(nil), m.Entries[conflict:]...)})
	} else {
		// No conflict: only the tail beyond our last index is new.
		existing := int(r.log.LastIndex() - m.PrevLogIndex)
		if existing < 0 {
			existing = 0
		}
		if existing < len(m.Entries) {
			first := r.log.LastIndex() + 1
			tail := append([]Entry(nil), m.Entries[existing:]...)
			r.log.Append(tail...)
			for idx := first; idx <= r.log.LastIndex(); idx++ {
				appended = append(appended, idx)
			}
			eff = append(eff, Effect{Kind: EffectPersistEntries, From: first, Entries: tail})
		}
	}

	if r.opts.BugTruncateFuture {
		// Planted bug: drop the suffix beyond what the leader sent, even when it
		// was already present and possibly committed.
		cut := m.PrevLogIndex + Index(len(m.Entries)) + 1
		if cut <= r.log.LastIndex() {
			r.log.Truncate(cut)
			eff = append(eff, Effect{Kind: EffectPersistTruncate, Index: cut})
		}
	}

	if r.opts.BugApplyUncommitted {
		// Planted bug: apply appended entries immediately.
		for _, idx := range appended {
			e, _ := r.log.At(idx)
			eff = append(eff, Effect{Kind: EffectApply, Index: idx, Entry: e})
			if idx > r.applied {
				r.applied = idx
			}
		}
	}

	if m.LeaderCommit > r.commit {
		// Only advance commit through the range this RPC proved matches; a
		// divergent suffix must never be applied.
		matched := m.PrevLogIndex + Index(len(m.Entries))
		newCommit := m.LeaderCommit
		if newCommit > matched {
			newCommit = matched
		}
		if newCommit > r.commit {
			r.commit = newCommit
			eff = append(eff, r.applyCommitted()...)
		}
	}

	eff = append(eff, Effect{Kind: EffectSend, Target: m.From, Message: Message{
		Kind: MsgAppResp, From: r.id, To: m.From, Term: r.term,
		// Only acknowledge the range this RPC covered; any divergent suffix
		// beyond it is not known to match the leader.
		Success: true, LastIndex: m.PrevLogIndex + Index(len(m.Entries)),
	}})
	return eff
}

func (r *Raft) handleHeartbeat(m Message) []Effect {
	if m.Term < r.term {
		return []Effect{{Kind: EffectSend, Target: m.From, Message: Message{
			Kind: MsgHeartbeatResp, From: r.id, To: m.From, Term: r.term,
			Success: false, ReadRound: m.ReadRound,
		}}}
	}
	if m.Term > r.term {
		eff := r.becomeFollower(m.Term, m.From)
		return append(eff, r.heartbeatAck(m)...)
	}
	r.state = StateFollower
	r.leader = m.From
	r.resetElectionTimer()
	var eff []Effect
	if m.LeaderCommit > r.commit && m.PrevLogIndex <= r.log.LastIndex() &&
		r.log.TermAt(m.PrevLogIndex) == m.PrevLogTerm {
		newCommit := m.LeaderCommit
		if newCommit > m.PrevLogIndex {
			newCommit = m.PrevLogIndex
		}
		if newCommit > r.commit {
			r.commit = newCommit
			eff = append(eff, r.applyCommitted()...)
		}
	}
	return append(eff, r.heartbeatAck(m)...)
}

func (r *Raft) heartbeatAck(m Message) []Effect {
	return []Effect{{Kind: EffectSend, Target: m.From, Message: Message{
		Kind: MsgHeartbeatResp, From: r.id, To: m.From, Term: r.term,
		Success: true, ReadRound: m.ReadRound, LastIndex: r.log.LastIndex(),
	}}}
}

func (r *Raft) handleHeartbeatResp(m Message) []Effect {
	if r.state != StateLeader || m.Term != r.term {
		return nil
	}
	if !r.isVoter(m.From) && !r.isLearner(m.From) {
		return nil
	}
	r.active[m.From] = true
	if r.isVoter(m.From) {
		r.lastAck[m.From] = r.tick
	}
	// A heartbeat reply is not an acknowledgement of log content: a follower
	// may hold a divergent suffix. Only shrink our belief when it reports a
	// shorter log (for example after restarting from stale storage).
	p := r.progress[m.From]
	if p != nil && m.LastIndex < p.Match {
		p.Match = m.LastIndex
		p.Next = m.LastIndex + 1
	}
	// Satisfy ReadIndex requests tied to this round.
	eff := r.advanceReads(m)
	// A follower behind on the log needs entries (or the next snapshot chunk).
	if p != nil {
		eff = append(eff, r.maybeSendAppend(m.From)...)
	}
	return eff
}

func (r *Raft) advanceReads(m Message) []Effect {
	if m.ReadRound == 0 {
		return nil
	}
	var eff []Effect
	remaining := r.reads[:0]
	for _, rd := range r.reads {
		if rd.round != m.ReadRound {
			remaining = append(remaining, rd)
			continue
		}
		rd.acks[m.From] = true
		if len(rd.acks)+1 >= r.quorumForRead() && rd.acks != nil {
			eff = append(eff, Effect{Kind: EffectReadReady, ReadID: rd.id, Index: rd.index})
		} else {
			remaining = append(remaining, rd)
		}
	}
	r.reads = remaining
	return eff
}

func (r *Raft) quorumForRead() int {
	if r.joint != nil {
		// Conservative: the larger of the two majorities.
		a := majority(len(r.joint.OldVoters))
		b := majority(len(r.joint.NewVoters))
		if a > b {
			return a
		}
		return b
	}
	return majority(len(r.cfg.Voters))
}

func (r *Raft) handleAppendResp(m Message) []Effect {
	if r.state != StateLeader || m.Term != r.term {
		return nil
	}
	p := r.progress[m.From]
	if p == nil {
		return nil
	}
	r.active[m.From] = true
	if r.isVoter(m.From) {
		r.lastAck[m.From] = r.tick
	}
	if m.Success {
		if p.Snapping {
			p.Snapping = false
			p.SnapOffset = 0
			p.SnapAcked = 0
			p.SnapIndex = 0
		}
		if m.LastIndex > p.Match {
			p.Match = m.LastIndex
		}
		if p.Next <= p.Match {
			p.Next = p.Match + 1
		}
		eff := r.maybeCommit()
		if p.Next <= r.log.LastIndex() {
			eff = append(eff, r.maybeSendAppend(m.From)...)
		}
		if r.transferTo == m.From && p.Match == r.log.LastIndex() {
			eff = append(eff, r.timeoutNow(m.From)...)
		}
		return eff
	}
	// Failure: fast backtrack.
	next := m.ConflictIdx
	if r.opts.BugWrongConflict {
		// Planted bug: always step forward by one, never truly backtrack.
		next = p.Next + 1
	}
	if next < 1 {
		next = 1
	}
	if next > r.log.LastIndex()+1 {
		next = r.log.LastIndex() + 1
	}
	p.Next = next
	if p.Next <= r.log.BaseIndex() && r.snapshot.Index >= r.log.BaseIndex() && r.snapshot.Index > 0 {
		p.Snapping = true
		p.SnapOffset = 0
	}
	return r.maybeSendAppend(m.From)
}

func (r *Raft) maybeSendAppend(to NodeID) []Effect {
	p := r.progress[to]
	if p == nil {
		return nil
	}
	if p.Snapping {
		return r.sendSnapshot(to)
	}
	last := r.log.LastIndex()
	if p.Next > last {
		return nil
	}
	if p.Next <= r.log.BaseIndex() {
		p.Snapping = true
		p.SnapOffset = 0
		return r.sendSnapshot(to)
	}
	prev := p.Next - 1
	entries := r.log.Slice(p.Next, minIndex(last, p.Next+Index(r.opts.MaxBatch)-1))
	m := Message{
		Kind: MsgApp, PrevLogIndex: prev, PrevLogTerm: r.log.TermAt(prev),
		Entries: entries, LeaderCommit: r.commit,
	}
	return r.send(to, m)
}

func (r *Raft) sendSnapshot(to NodeID) []Effect {
	p := r.progress[to]
	if p == nil {
		return nil
	}
	snap := r.snapshot
	if snap.Index == 0 {
		return nil
	}
	if p.SnapIndex != snap.Index {
		p.SnapIndex = snap.Index
		p.SnapOffset = 0
		p.SnapAcked = 0
	}
	// Retransmit from the last acknowledged byte; this makes chunk transfer
	// robust to dropped or duplicated packets.
	if p.SnapAcked < p.SnapOffset {
		p.SnapOffset = p.SnapAcked
	}
	if p.SnapOffset < 0 || p.SnapOffset > int64(len(snap.Data)) {
		p.SnapOffset = 0
		p.SnapAcked = 0
	}
	start := p.SnapOffset
	end := start + int64(r.opts.SnapshotChunk)
	if end > int64(len(snap.Data)) {
		end = int64(len(snap.Data))
	}
	chunk := append([]byte(nil), snap.Data[start:end]...)
	done := end == int64(len(snap.Data))
	p.SnapOffset = end
	meta := Snapshot{Index: snap.Index, Term: snap.Term}
	m := Message{Kind: MsgSnap, Snapshot: meta, Offset: start, Data: chunk, Done: done}
	return r.send(to, m)
}

func (r *Raft) snapAck(to NodeID, acked int64) []Effect {
	return r.send(to, Message{Kind: MsgSnapAck, SnapAck: acked})
}

func (r *Raft) handleSnapAck(m Message) []Effect {
	if r.state != StateLeader || m.Term != r.term {
		return nil
	}
	p := r.progress[m.From]
	if p == nil {
		return nil
	}
	if m.SnapAck > p.SnapAcked {
		p.SnapAcked = m.SnapAck
	}
	if p.SnapAcked < p.SnapOffset {
		p.SnapOffset = p.SnapAcked
	}
	return r.maybeSendAppend(m.From)
}

func (r *Raft) handleSnapshot(m Message) []Effect {
	if m.Term < r.term {
		return []Effect{{Kind: EffectSend, Target: m.From, Message: Message{
			Kind: MsgAppResp, From: r.id, To: m.From, Term: r.term, Success: false,
			ConflictIdx: r.log.LastIndex() + 1,
		}}}
	}
	if m.Term > r.term {
		eff := r.becomeFollower(m.Term, m.From)
		return append(eff, r.handleSnapshot(m)...)
	}
	r.state = StateFollower
	r.leader = m.From
	r.resetElectionTimer()

	if r.opts.BugAcceptStaleSnapshot {
		// Planted bug: ignore the commit check below.
	} else if m.Snapshot.Index <= r.commit {
		// Already have everything this snapshot covers; tell the leader so it
		// can leave snapshot mode.
		return []Effect{{Kind: EffectSend, Target: m.From, Message: Message{
			Kind: MsgAppResp, From: r.id, To: m.From, Term: r.term,
			Success: true, LastIndex: m.Snapshot.Index,
		}}}
	}

	st := r.snapPending[m.From]
	if st == nil || st.meta.Index != m.Snapshot.Index {
		st = &incomingSnapshot{meta: m.Snapshot, data: []byte{}}
		r.snapPending[m.From] = st
	}
	if m.Offset > int64(len(st.data)) {
		// Gap: ask the leader to resume from our acknowledged length.
		return r.snapAck(m.From, int64(len(st.data)))
	}
	if m.Offset < int64(len(st.data)) {
		return r.snapAck(m.From, int64(len(st.data)))
	}
	st.data = append(st.data, m.Data...)
	if !m.Done {
		return r.snapAck(m.From, int64(len(st.data)))
	}
	delete(r.snapPending, m.From)

	snap := Snapshot{Index: m.Snapshot.Index, Term: m.Snapshot.Term, Data: append([]byte(nil), st.data...)}
	r.log.Restore(snap)
	r.snapshot = snap
	r.commit = snap.Index
	r.applied = snap.Index
	eff := []Effect{
		{Kind: EffectPersistSnapshot, Snapshot: snap},
		{Kind: EffectInstallSnapshot, Snapshot: snap},
		{Kind: EffectSend, Target: m.From, Message: Message{
			Kind: MsgAppResp, From: r.id, To: m.From, Term: r.term,
			Success: true, LastIndex: r.log.LastIndex(),
		}},
	}
	return eff
}

func (r *Raft) maybeCommit() []Effect {
	if r.state != StateLeader {
		return nil
	}
	match := map[NodeID]Index{r.id: r.log.LastIndex()}
	for id, p := range r.progress {
		match[id] = p.Match
	}
	var n Index
	if r.opts.BugCommitNoQuorum {
		// Planted bug: commit as soon as any single follower acknowledges.
		for id, idx := range match {
			if id != r.id && idx > n {
				n = idx
			}
		}
		if n == 0 {
			n = match[r.id]
		}
	} else {
		n = r.quorumIndex(match)
	}
	if n <= r.commit {
		return nil
	}
	if !r.opts.BugCommitPrevTerm && r.log.TermAt(n) != r.term {
		// Raft section 5.4.2: only current-term entries are committed by
		// counting replicas; earlier ones commit indirectly.
		return nil
	}
	r.commit = n
	eff := r.applyCommitted()
	eff = append(eff, r.maybeAdvanceConfig()...)
	return eff
}

func (r *Raft) applyCommitted() []Effect {
	var eff []Effect
	for r.applied < r.commit {
		r.applied++
		e, ok := r.log.At(r.applied)
		if !ok {
			continue
		}
		if e.Type == EntryConfChange {
			if cc, ok := decodeConfChange(e.Data); ok {
				r.applyConfChange(cc)
				eff = append(eff, r.maybeAdvanceConfig()...)
			}
		}
		eff = append(eff, Effect{Kind: EffectApply, Index: r.applied, Entry: e})
	}
	return eff
}

func (r *Raft) applyConfChange(cc confChange) {
	if cc.Joint && !cc.Final {
		r.joint = &jointMembership{
			OldVoters: sortedIDs(cc.Old),
			NewVoters: sortedIDs(cc.New),
			Learners:  sortedIDs(cc.Learn),
		}
		if r.state == StateLeader {
			r.ensureProgressFor(r.allPeers())
		}
		return
	}
	r.cfg = Membership{Voters: sortedIDs(cc.New), Learners: sortedIDs(cc.Learn)}
	r.joint = nil
	if r.state == StateLeader {
		r.ensureProgressFor(r.allPeers())
	}
}

func (r *Raft) ensureProgressFor(ids []NodeID) {
	last := r.log.LastIndex()
	for _, id := range ids {
		if id == r.id {
			continue
		}
		if r.progress[id] == nil {
			r.progress[id] = &Progress{Next: last + 1, Match: 0}
		}
	}
}

// maybeAdvanceConfig lets the leader finish a joint transition once the joint
// entry has been committed, by appending the final configuration.
func (r *Raft) maybeAdvanceConfig() []Effect {
	if r.state != StateLeader || r.joint == nil || r.finalProposed {
		return nil
	}
	if r.finalIndex == 0 || r.commit < r.finalIndex {
		return nil
	}
	learners := r.joint.Learners
	voters := r.joint.NewVoters
	cc := confChange{Joint: true, Final: true, New: voters, Learn: learners}
	e := Entry{Term: r.term, Type: EntryConfChange, Data: encodeConfChange(cc)}
	idx := r.log.LastIndex() + 1
	r.log.Append(e)
	r.finalProposed = true
	r.progress[r.id].Match = r.log.LastIndex()
	r.progress[r.id].Next = r.log.LastIndex() + 1
	eff := []Effect{{Kind: EffectPersistEntries, From: idx, Entries: []Entry{e}}}
	eff = append(eff, r.broadcastAppend()...)
	return eff
}

// Propose appends a client command to the log. It is a no-op on non-leaders.
func (r *Raft) Propose(data []byte) []Effect {
	return r.propose(EntryNormal, data)
}

func (r *Raft) propose(t EntryType, data []byte) []Effect {
	if r.state != StateLeader {
		return nil
	}
	e := Entry{Term: r.term, Type: t, Data: data}
	idx := r.log.LastIndex() + 1
	r.log.Append(e)
	if p := r.progress[r.id]; p != nil {
		p.Match = idx
		p.Next = idx + 1
	} else {
		r.progress[r.id] = &Progress{Next: idx + 1, Match: idx}
	}
	eff := []Effect{{Kind: EffectPersistEntries, From: idx, Entries: []Entry{e}}}
	if r.opts.BugApplyUncommitted {
		r.applied = idx
		eff = append(eff, Effect{Kind: EffectApply, Index: idx, Entry: e})
	}
	eff = append(eff, r.broadcastAppend()...)
	return eff
}

// ProposeConfChange begins a joint-consensus transition to target. The current
// voters become C_old and target becomes C_new. The leader automatically
// appends the final configuration once the joint entry commits.
func (r *Raft) ProposeConfChange(target Membership) []Effect {
	if r.state != StateLeader || r.joint != nil {
		return nil
	}
	cc := confChange{Joint: true, Old: r.cfg.Voters, New: sortedIDs(target.Voters), Learn: sortedIDs(target.Learners)}
	e := Entry{Term: r.term, Type: EntryConfChange, Data: encodeConfChange(cc)}
	idx := r.log.LastIndex() + 1
	r.log.Append(e)
	r.joint = &jointMembership{
		OldVoters: sortedIDs(r.cfg.Voters),
		NewVoters: sortedIDs(target.Voters),
		Learners:  sortedIDs(target.Learners),
	}
	r.finalIndex = idx
	r.finalProposed = false
	r.ensureProgressFor(r.allPeers())
	if p := r.progress[r.id]; p != nil {
		p.Match = idx
		p.Next = idx + 1
	}
	eff := []Effect{{Kind: EffectPersistEntries, From: idx, Entries: []Entry{e}}}
	eff = append(eff, r.broadcastAppend()...)
	return eff
}

// transferLeader starts a leadership transfer to to.
func (r *Raft) TransferLeader(to NodeID) []Effect {
	if r.state != StateLeader || to == r.id {
		return nil
	}
	p := r.progress[to]
	if p == nil {
		return nil
	}
	if p.Match == r.log.LastIndex() {
		return r.timeoutNow(to)
	}
	r.transferTo = to
	r.transferEl = 0
	return r.maybeSendAppend(to)
}

func (r *Raft) timeoutNow(to NodeID) []Effect {
	return r.send(to, Message{Kind: MsgTimeoutNow})
}

// ReadIndex starts a read-index round. When a quorum acknowledges, a
// EffectReadReady is emitted carrying the index the reader must catch up to.
func (r *Raft) ReadIndex(id uint64) []Effect {
	if r.state != StateLeader || !r.committedInTerm() {
		// A new leader must commit an entry in its own term before its commit
		// index can be trusted to include everything committed earlier.
		return nil
	}
	r.readRound++
	rd := pendingRead{id: id, index: r.commit, round: r.readRound, acks: map[NodeID]bool{}}
	r.reads = append(r.reads, rd)
	return r.broadcastHeartbeat(r.readRound)
}

func (r *Raft) broadcastHeartbeat(round uint64) []Effect {
	var eff []Effect
	for _, id := range r.allPeers() {
		if id == r.id {
			continue
		}
		eff = append(eff, r.send(id, Message{
			Kind:         MsgHeartbeat,
			LeaderCommit: r.commit,
			PrevLogIndex: r.log.LastIndex(),
			PrevLogTerm:  r.log.LastTerm(),
			ReadRound:    round,
		})...)
	}
	return eff
}

func (r *Raft) broadcastAppend() []Effect {
	var eff []Effect
	for _, id := range r.allPeers() {
		if id == r.id {
			continue
		}
		eff = append(eff, r.maybeSendAppend(id)...)
	}
	return eff
}

func (r *Raft) handleReadIndex(m Message) []Effect {
	// Forwarded reads are handled locally by the leader.
	if r.state != StateLeader {
		return nil
	}
	return r.ReadIndex(m.ReadID)
}

// ReadLease reports whether a lease read at index is safe. skew is the maximum
// clock drift, expressed in ticks, between this leader and any follower. The
// caller must pass its measured skew; a leader cannot verify it alone.
func (r *Raft) ReadLease(skew int) (Index, bool) {
	if r.state != StateLeader || !r.committedInTerm() {
		return 0, false
	}
	bound := r.opts.ElectionTick
	if r.opts.BugLeaseNoClock {
		// Planted bug: ignore the drift entirely. With a slow local clock that
		// effectively stretches the lease by the drift amount.
		bound += skew
	} else {
		bound -= skew
		if bound <= 0 {
			return 0, false
		}
	}
	acks := make([]uint64, 0, len(r.cfg.Voters))
	for _, id := range r.cfg.Voters {
		if id == r.id {
			acks = append(acks, r.tick)
		} else {
			acks = append(acks, r.lastAck[id])
		}
	}
	sort.Slice(acks, func(i, j int) bool { return acks[i] > acks[j] })
	q := majority(len(acks))
	if q-1 >= len(acks) {
		return 0, false
	}
	oldest := acks[q-1]
	if r.tick-oldest >= uint64(bound) {
		return 0, false
	}
	return r.commit, true
}

// CreateSnapshot compacts the log through index. The caller supplies the state
// machine image. index must not exceed the applied index.
func (r *Raft) CreateSnapshot(index Index, data []byte) []Effect {
	if index <= r.log.BaseIndex() || index > r.applied {
		return nil
	}
	term := r.log.TermAt(index)
	snap := Snapshot{Index: index, Term: term, Data: append([]byte(nil), data...)}
	// Compact only through the snapshot index; entries beyond it may still be
	// uncommitted and needed for replication.
	r.log.Compact(index, term)
	r.snapshot = snap
	return []Effect{{Kind: EffectPersistSnapshot, Snapshot: snap}}
}

// IsVoter reports whether id votes in the current configuration.
func (r *Raft) IsVoter(id NodeID) bool { return r.isVoter(id) }

// committedInTerm reports whether the leader has committed an entry from its
// own term. ReadIndex and lease reads require it.
func (r *Raft) committedInTerm() bool {
	return r.commit > 0 && r.log.TermAt(r.commit) == r.term
}

// HasQuorum reports whether the leader has heard from a voting majority within
// the current election window.
func (r *Raft) HasQuorum() bool { return r.checkQuorumActive() }

// RecentLeaderContact reports whether this node has heard from a leader within
// the current election window.
func (r *Raft) RecentLeaderContact() bool {
	return r.leader != 0 && r.electionTicks < r.opts.ElectionTick
}

func minIndex(a, b Index) Index {
	if a < b {
		return a
	}
	return b
}
