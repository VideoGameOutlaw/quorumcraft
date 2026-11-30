package raft

// becomeFollower steps down, adopting term if it is newer.
func (r *Raft) becomeFollower(term Term, leader NodeID) []Effect {
	var eff []Effect
	if term > r.term {
		r.term = term
		r.vote = 0
		r.snapPending = map[NodeID]*incomingSnapshot{}
		eff = r.persistHard()
	}
	r.state = StateFollower
	r.leader = leader
	r.progress = map[NodeID]*Progress{}
	r.votes = map[NodeID]bool{}
	r.preVotes = map[NodeID]bool{}
	r.reads = nil
	r.transferTo = 0
	r.refreshConf()
	r.resetElectionTimer()
	return eff
}

// followLeader records contact from the leader of the current term.
func (r *Raft) followLeader(id NodeID) {
	r.state = StateFollower
	r.leader = id
	r.sinceLeader = 0
	r.resetElectionTimer()
}

func (r *Raft) campaign(preVote, transfer bool) []Effect {
	var eff []Effect
	r.leader = 0
	if preVote {
		r.state = StatePreCandidate
		r.preVotes = map[NodeID]bool{r.id: true}
	} else {
		r.state = StateCandidate
		r.term++
		r.vote = r.id
		r.snapPending = map[NodeID]*incomingSnapshot{}
		if !r.bug(BugForgetResetVotes) {
			r.votes = map[NodeID]bool{}
		}
		r.votes[r.id] = true
		eff = append(eff, r.persistHard()...)
	}
	r.resetElectionTimer()

	// A lone voter is its own quorum.
	if preVote && r.hasQuorum(r.preVotes) {
		return append(eff, r.campaign(false, false)...)
	}
	if !preVote && r.hasQuorum(r.votes) {
		return append(eff, r.becomeLeader()...)
	}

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
			LogIndex: lastIdx, LogTerm: lastTerm, Transfer: transfer,
		}})
	}
	return eff
}

// canCampaign reports whether this server may stand for election. A server that
// its latest configuration removes must still do so until that configuration is
// committed (thesis 4.2.2): it may be the only one with a log that is complete
// enough to win. It does not count its own vote.
func (r *Raft) canCampaign() bool {
	if r.isVoter(r.id) {
		return true
	}
	ci := r.confIndex()
	if ci <= r.commit || r.bug(BugRemovedNeverRuns) {
		return false
	}
	prev := r.confAsOf(ci - 1)
	return containsID(prev.Voters, r.id) || containsID(prev.OldVoters, r.id)
}

func (r *Raft) startElection() []Effect {
	return r.campaign(!r.bug(BugNoPreVote), false)
}

func (r *Raft) becomeLeader() []Effect {
	r.state = StateLeader
	r.leader = r.id
	r.transferTo = 0
	r.leaseRevoked = false
	r.reads = nil
	r.progress = map[NodeID]*Progress{}
	r.active = map[NodeID]bool{r.id: true}
	r.lastAck = map[NodeID]uint64{}
	r.heartbeatTicks = 0
	r.electionTicks = 0
	r.refreshConf()
	// A no-op commits the new leader's term, which is required before it can
	// commit entries left over from earlier terms.
	return r.appendAsLeader(Entry{Term: r.term, Type: EntryNoop})
}

// promisedLeader reports whether this server has promised a leader, by
// acknowledging it within the last minimum election timeout, not to help elect
// another one (thesis 6.4.1). The lease read path depends on this promise, so it
// is tracked separately from the election timer, which other events reset.
func (r *Raft) promisedLeader() bool {
	return r.state == StateLeader || r.sinceLeader < r.opts.ElectionTick
}

func (r *Raft) handlePreVote(m Message) []Effect {
	grant := m.Term > r.term &&
		(!r.promisedLeader() || r.bug(BugVoteIgnoresLease)) &&
		(r.bug(BugVoteAnyLog) || r.log.UpToDate(m.LogIndex, m.LogTerm))
	// A grant echoes the prospective term so that a reply to an earlier round
	// cannot be counted in a later one.
	term := r.term
	if grant {
		term = m.Term
	}
	return []Effect{{Kind: EffectSend, Target: m.From, Message: Message{
		Kind: MsgPreVoteResp, From: r.id, To: m.From, Term: term, VoteGrant: grant,
	}}}
}

func (r *Raft) handlePreVoteResp(m Message) []Effect {
	if !m.VoteGrant {
		if m.Term > r.term {
			return r.becomeFollower(m.Term, 0)
		}
		return nil
	}
	if r.state != StatePreCandidate || m.Term != r.term+1 {
		return nil
	}
	r.preVotes[m.From] = true
	if r.hasQuorum(r.preVotes) {
		return r.campaign(false, false)
	}
	return nil
}

// handleVote decides a real vote. Membership is not consulted: a server may be
// needed to vote before it has received the configuration that contains it
// (thesis 4.1), and candidates only count the voters they know.
func (r *Raft) handleVote(m Message) []Effect {
	grant := false
	if m.Term >= r.term {
		alreadyVoted := r.vote != 0 && r.vote != m.From && !r.bug(BugDoubleVote)
		if !alreadyVoted && (r.bug(BugVoteAnyLog) || r.log.UpToDate(m.LogIndex, m.LogTerm)) {
			grant = true
			r.vote = m.From
			r.state = StateFollower
			r.leader = 0
			r.resetElectionTimer()
		}
	}
	reply := Effect{Kind: EffectSend, Target: m.From, Message: Message{
		Kind: MsgVoteResp, From: r.id, To: m.From, Term: r.term, VoteGrant: grant,
	}}
	if !grant {
		return []Effect{reply}
	}
	if r.bug(BugVoteSendFirst) {
		return append([]Effect{reply}, r.persistHard()...)
	}
	// The vote must be durable before anyone can count it.
	return append(r.persistHard(), reply)
}

func (r *Raft) handleVoteResp(m Message) []Effect {
	if r.state != StateCandidate || m.Term != r.term || !m.VoteGrant {
		return nil
	}
	r.votes[m.From] = true
	if r.hasQuorum(r.votes) {
		return r.becomeLeader()
	}
	return nil
}

// TransferLeader starts a leadership transfer (thesis 3.10): stop taking
// proposals, bring the target up to date, then tell it to campaign.
func (r *Raft) TransferLeader(to NodeID) []Effect {
	if r.state != StateLeader || to == r.id || !r.isVoter(to) || r.transferTo != 0 {
		return nil
	}
	p := r.progress[to]
	if p == nil {
		return nil
	}
	r.transferTo = to
	r.transferEl = 0
	if p.Match == r.log.LastIndex() {
		return r.timeoutNow(to)
	}
	return r.maybeSendAppend(to)
}

func (r *Raft) timeoutNow(to NodeID) []Effect {
	// The target's election ignores the followers' promise to this leader, and
	// the message may be delayed past the end of the transfer. This leader
	// therefore gives up lease reads for the rest of its term.
	r.leaseRevoked = true
	return r.send(to, Message{Kind: MsgTimeoutNow})
}

func (r *Raft) handleTimeoutNow(m Message) []Effect {
	if m.Term < r.term || r.state == StateLeader || !r.canCampaign() {
		return nil
	}
	// The transfer target bypasses pre-vote and campaigns immediately.
	return r.campaign(false, true)
}
