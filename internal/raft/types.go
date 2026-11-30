// Package raft implements the Raft consensus protocol as a pure state machine.
//
// The core API is Step(message) and Tick(); both return a slice of Effect values
// instead of performing I/O. There are no goroutines, wall clocks or file
// handles inside this package, so every run is deterministic and every failure
// is reproducible from its seed.
package raft

import "fmt"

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
//
// Conf is the cluster configuration as of Index. It has to travel with the
// image: once the prefix is compacted, the configuration entries in it are gone.
type Snapshot struct {
	Index Index
	Term  Term
	Conf  ConfState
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
)

func (k MessageKind) String() string {
	names := [...]string{
		"PreVote", "PreVoteResp", "Vote", "VoteResp", "App", "AppResp",
		"Heartbeat", "HeartbeatResp", "Snap", "SnapAck", "TimeoutNow",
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
	Transfer  bool // the candidate was told to campaign by the current leader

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

	// SentTick is the leader's clock when it sent a heartbeat. The follower
	// echoes it, so a lease is measured from the send and not from the reply.
	SentTick uint64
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
