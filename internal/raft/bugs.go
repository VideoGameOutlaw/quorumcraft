package raft

// Names of the plantable bugs. Options.Bug selects one; production code leaves
// it empty. They exist so the simulator can prove that it would notice.
const (
	BugCommitPrevTerm      = "commit-prev-term"
	BugSkipFsyncVote       = "skip-fsync-vote"
	BugForgetResetVotes    = "forget-reset-votes"
	BugWrongConflict       = "wrong-conflict"
	BugAcceptStaleSnapshot = "accept-stale-snapshot"
	BugLeaseNoClock        = "lease-no-clock"
	BugNoPreVote           = "no-prevote"
	BugCommitNoQuorum      = "commit-no-quorum"
	BugDoubleVote          = "double-vote"
	BugTruncateFuture      = "truncate-future"
	BugApplyUncommitted    = "apply-uncommitted"

	BugVoteSendFirst      = "vote-send-before-persist" // reply to a vote before it is durable
	BugAppendSendFirst    = "append-ack-before-persist"
	BugVoteAnyLog         = "vote-ignores-log" // skip the 5.4.1 up-to-date check
	BugVoteIgnoresLease   = "vote-ignores-lease"
	BugRestartVotesAtOnce = "restart-forgets-lease"
	BugLeaseFromReply     = "lease-from-reply" // start the lease when the ack arrives
	BugLeaseAfterTransfer = "lease-after-transfer"
	BugReadNoQuorum       = "read-no-quorum"
	BugReadLearnerAck     = "read-learner-ack"
	BugReadOldTerm        = "read-before-term-commit"
	BugConfOnCommit       = "conf-on-commit"     // adopt a configuration only once committed
	BugConfNoRollback     = "conf-no-rollback"   // keep a configuration whose entry was truncated
	BugJointOldOnly       = "joint-one-majority" // joint decisions need only C_new
	BugLearnerCounts      = "learner-counts"     // learners count towards commit
	BugSnapNoConf         = "snapshot-drops-conf"
	BugSnapDropSuffix     = "snapshot-drops-suffix" // discard acknowledged entries past the snapshot
	BugSnapAckSticky      = "snapshot-ack-sticky"   // never move the resume point back
	BugJointStuck         = "joint-never-left"      // a new leader does not finish a joint change
	BugRemovedLeaderStays = "removed-leader-stays"
	BugRemovedNeverRuns   = "removed-never-campaigns"
	BugHeartbeatCommit    = "heartbeat-commit" // take LeaderCommit without a matching prefix
	BugAckWholeLog        = "ack-whole-log"    // acknowledge entries the RPC did not cover
	BugNoTruncate         = "no-truncate"      // keep conflicting entries
)

// Bugs lists every bug the state machine can plant.
var Bugs = []string{
	BugCommitPrevTerm, BugSkipFsyncVote, BugForgetResetVotes, BugWrongConflict,
	BugAcceptStaleSnapshot, BugLeaseNoClock, BugNoPreVote, BugCommitNoQuorum,
	BugDoubleVote, BugTruncateFuture, BugApplyUncommitted,
	BugVoteSendFirst, BugAppendSendFirst, BugVoteAnyLog, BugVoteIgnoresLease,
	BugRestartVotesAtOnce, BugLeaseFromReply, BugLeaseAfterTransfer,
	BugReadNoQuorum, BugReadLearnerAck, BugReadOldTerm,
	BugConfOnCommit, BugConfNoRollback, BugJointOldOnly, BugLearnerCounts,
	BugSnapNoConf, BugSnapDropSuffix, BugSnapAckSticky, BugJointStuck,
	BugRemovedLeaderStays, BugRemovedNeverRuns, BugHeartbeatCommit, BugAckWholeLog, BugNoTruncate,
}

func (r *Raft) bug(name string) bool { return r.opts.Bug == name }
