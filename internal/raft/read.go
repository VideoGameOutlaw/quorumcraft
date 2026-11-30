package raft

type pendingRead struct {
	id    uint64
	index Index
	round uint64
	acks  map[NodeID]bool
}

// ReadIndex starts a read-index round (thesis 6.4). When a quorum acknowledges,
// an EffectReadReady is emitted carrying the index the reader must catch up to.
// A lost round is retried by the ordinary heartbeats, which carry the latest
// round number. Reads still open when leadership is lost are dropped.
func (r *Raft) ReadIndex(id uint64) []Effect {
	if r.state != StateLeader || (!r.committedInTerm() && !r.bug(BugReadOldTerm)) {
		// A new leader must commit an entry in its own term before its commit
		// index can be trusted to include everything committed earlier.
		return nil
	}
	if r.bug(BugReadNoQuorum) {
		return []Effect{{Kind: EffectReadReady, ReadID: id, Index: r.commit}}
	}
	r.readRound++
	r.reads = append(r.reads, pendingRead{id: id, index: r.commit, round: r.readRound, acks: map[NodeID]bool{r.id: true}})
	eff := r.finishReads()
	return append(eff, r.broadcastHeartbeat()...)
}

// ackReads credits a heartbeat reply to every read started at or before the
// round it answers. Only voters count, and a joint configuration needs both
// majorities; hasQuorum ignores everyone else.
func (r *Raft) ackReads(m Message) []Effect {
	for _, rd := range r.reads {
		if m.ReadRound >= rd.round {
			rd.acks[m.From] = true
		}
	}
	return r.finishReads()
}

func (r *Raft) finishReads() []Effect {
	var eff []Effect
	remaining := r.reads[:0]
	for _, rd := range r.reads {
		if r.hasQuorum(rd.acks) || (r.bug(BugReadLearnerAck) && len(rd.acks) >= majority(len(r.cfg.Voters))) {
			eff = append(eff, Effect{Kind: EffectReadReady, ReadID: rd.id, Index: rd.index})
		} else {
			remaining = append(remaining, rd)
		}
	}
	r.reads = remaining
	return eff
}

// ReadLease reports whether the leader may answer a read at its commit index
// without a network round (thesis 6.4.1).
//
// The lease runs from the moment the leader sent the oldest heartbeat that a
// quorum has answered, for ElectionTick minus skew ticks of the leader's own
// clock. skew is the largest difference, in ticks, that can build up between the
// leader's clock and any follower's over one election timeout. The caller must
// supply a true bound; a leader cannot verify it alone.
func (r *Raft) ReadLease(skew int) (Index, bool) {
	if r.state != StateLeader || skew < 0 || !r.committedInTerm() {
		return 0, false
	}
	if r.leaseRevoked && !r.bug(BugLeaseAfterTransfer) {
		return 0, false
	}
	bound := r.opts.ElectionTick - skew
	if r.bug(BugLeaseNoClock) {
		// Planted bug: let the drift stretch the lease instead of shortening it.
		bound = r.opts.ElectionTick + skew
	}
	if bound <= 0 {
		return 0, false
	}
	// Stored as tick+1 so that zero means "never acknowledged".
	acks := make(map[NodeID]uint64, len(r.lastAck)+1)
	for id, t := range r.lastAck {
		acks[id] = t + 1
	}
	acks[r.id] = r.tick + 1
	oldest := r.quorumValue(acks)
	if oldest == 0 || r.tick+1-oldest >= uint64(bound) {
		return 0, false
	}
	return r.commit, true
}

// committedInTerm reports whether the leader has committed an entry from its
// own term. ReadIndex and lease reads require it.
func (r *Raft) committedInTerm() bool {
	return r.commit > 0 && r.log.TermAt(r.commit) == r.term
}

// handleHeartbeat resets the election timer, advances commit through the prefix
// the leader proved to match, and answers the read round.
func (r *Raft) handleHeartbeat(m Message) []Effect {
	if m.Term < r.term {
		return r.send(m.From, Message{Kind: MsgHeartbeatResp})
	}
	r.followLeader(m.From)
	var eff []Effect
	if m.LeaderCommit > r.commit {
		newCommit := r.commit
		if r.bug(BugHeartbeatCommit) {
			newCommit = minIndex(m.LeaderCommit, r.log.LastIndex())
		} else if m.PrevLogIndex <= r.log.LastIndex() && r.log.TermAt(m.PrevLogIndex) == m.PrevLogTerm {
			newCommit = minIndex(m.LeaderCommit, m.PrevLogIndex)
		}
		eff = r.commitTo(newCommit)
	}
	return append(eff, r.send(m.From, Message{
		Kind: MsgHeartbeatResp, Success: true, ReadRound: m.ReadRound, SentTick: m.SentTick,
	})...)
}

func (r *Raft) handleHeartbeatResp(m Message) []Effect {
	if r.state != StateLeader || m.Term != r.term || !r.isMember(m.From) {
		return nil
	}
	r.active[m.From] = true
	if r.bug(BugLeaseFromReply) {
		r.lastAck[m.From] = r.tick
	} else if t, ok := r.lastAck[m.From]; !ok || m.SentTick > t {
		r.lastAck[m.From] = m.SentTick
	}
	// A heartbeat reply says nothing about log content, so Match is untouched.
	eff := r.ackReads(m)
	// A follower behind on the log needs entries (or the next snapshot chunk). If
	// it has not advanced for a whole heartbeat, something was lost.
	if p := r.progress[m.From]; p != nil {
		if !p.Probing && p.Match < r.log.LastIndex() && p.Match == p.LastProbe {
			p.Probing = true
			p.Next = p.Match + 1
		}
		p.LastProbe = p.Match
	}
	return append(eff, r.maybeSendAppend(m.From)...)
}

func (r *Raft) broadcastHeartbeat() []Effect {
	var eff []Effect
	for _, id := range r.allPeers() {
		eff = append(eff, r.send(id, Message{
			Kind:         MsgHeartbeat,
			LeaderCommit: r.commit,
			PrevLogIndex: r.log.LastIndex(),
			PrevLogTerm:  r.log.LastTerm(),
			ReadRound:    r.readRound,
			SentTick:     r.tick,
		})...)
	}
	return eff
}
