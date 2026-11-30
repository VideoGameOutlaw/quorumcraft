package raft

// Propose appends a client command to the log. It returns nil on a server that
// is not leading or is handing leadership over.
func (r *Raft) Propose(data []byte) []Effect {
	if r.state != StateLeader || r.transferTo != 0 {
		return nil
	}
	return r.appendAsLeader(Entry{Term: r.term, Type: EntryNormal, Data: data})
}

// appendAsLeader appends one entry to the leader's own log, replicates it, and
// commits at once if the leader alone is a quorum.
func (r *Raft) appendAsLeader(e Entry) []Effect {
	r.appendLog(e)
	idx := r.log.LastIndex()
	r.progress[r.id] = &Progress{Next: idx + 1, Match: idx}
	eff := []Effect{{Kind: EffectPersistEntries, From: idx, Entries: []Entry{e}}}
	if r.bug(BugApplyUncommitted) && e.Type == EntryNormal {
		r.applied = idx
		eff = append(eff, Effect{Kind: EffectApply, Index: idx, Entry: e})
	}
	eff = append(eff, r.broadcastAppend()...)
	return append(eff, r.maybeCommit()...)
}

func (r *Raft) broadcastAppend() []Effect {
	var eff []Effect
	for _, id := range r.allPeers() {
		if id != r.id {
			eff = append(eff, r.maybeSendAppend(id)...)
		}
	}
	return eff
}

func (r *Raft) maybeSendAppend(to NodeID) []Effect {
	p := r.progress[to]
	if p == nil || to == r.id {
		return nil
	}
	if p.Next <= r.log.BaseIndex() {
		p.Snapping = true
	}
	if p.Snapping {
		return r.sendSnapshot(to)
	}
	last := r.log.LastIndex()
	if p.Next > last || p.Next > p.Match+Index(r.opts.MaxBatch*maxInflight) && !p.Probing {
		return nil
	}
	prev := p.Next - 1
	hi := minIndex(last, p.Next+Index(r.opts.MaxBatch)-1)
	entries := r.log.Slice(p.Next, hi)
	// Bound the batch by size too, but always make progress.
	for i, size := 0, 0; i < len(entries); i++ {
		if size += len(entries[i].Data); i > 0 && size > maxBatchBytes {
			entries = entries[:i]
			hi = p.Next + Index(i) - 1
			break
		}
	}
	m := Message{
		Kind: MsgApp, PrevLogIndex: prev, PrevLogTerm: r.log.TermAt(prev),
		Entries: entries, LeaderCommit: r.commit,
	}
	if !p.Probing {
		// The logs agree up to Match, so assume this batch arrives and send the
		// next one without waiting. A gap is rejected and probed again.
		p.Next = hi + 1
	}
	return r.send(to, m)
}

// maxInflight bounds how many unacknowledged batches are pipelined.
const maxInflight = 8

// maxBatchBytes bounds the commands in one AppendEntries message.
const maxBatchBytes = 1 << 20

func (r *Raft) handleAppend(m Message) []Effect {
	reject := func(conflict Index, term Term) []Effect {
		// PrevLogIndex echoes the rejected request.
		return r.send(m.From, Message{Kind: MsgAppResp, PrevLogIndex: m.PrevLogIndex, ConflictIdx: conflict, ConflictTerm: term})
	}
	if m.Term < r.term {
		return reject(r.log.LastIndex()+1, 0)
	}
	r.followLeader(m.From)

	// Consistency check at PrevLogIndex.
	if m.PrevLogIndex > r.log.LastIndex() {
		return reject(r.log.LastIndex()+1, 0)
	}
	if m.PrevLogIndex < r.log.BaseIndex() {
		// We compacted past the leader's position. Tell it where our log now
		// starts; if it cannot serve that index it will fall back to a snapshot.
		return reject(r.log.BaseIndex()+1, 0)
	}
	if term := r.log.TermAt(m.PrevLogIndex); term != m.PrevLogTerm {
		ci := m.PrevLogIndex
		for ci > r.log.BaseIndex()+1 && r.log.TermAt(ci-1) == term {
			ci--
		}
		return reject(ci, term)
	}

	var eff []Effect
	covered := m.PrevLogIndex + Index(len(m.Entries))

	// Skip what we already hold; stop at the first missing or conflicting entry.
	fresh := len(m.Entries)
	for i, e := range m.Entries {
		idx := m.PrevLogIndex + Index(i) + 1
		if idx > r.log.LastIndex() {
			fresh = i
			break
		}
		if r.log.TermAt(idx) != e.Term {
			if r.bug(BugNoTruncate) {
				continue
			}
			r.truncateLog(idx)
			eff = append(eff, Effect{Kind: EffectPersistTruncate, Index: idx})
			fresh = i
			break
		}
	}
	if fresh < len(m.Entries) {
		first := r.log.LastIndex() + 1
		tail := append([]Entry(nil), m.Entries[fresh:]...)
		r.appendLog(tail...)
		eff = append(eff, Effect{Kind: EffectPersistEntries, From: first, Entries: tail})
		if r.bug(BugApplyUncommitted) {
			for i, e := range tail {
				r.applied = first + Index(i)
				eff = append(eff, Effect{Kind: EffectApply, Index: r.applied, Entry: e})
			}
		}
	}
	if r.bug(BugTruncateFuture) && covered < r.log.LastIndex() {
		// Planted bug: drop the suffix beyond what the leader sent, even when it
		// was already present and possibly committed.
		r.truncateLog(covered + 1)
		eff = append(eff, Effect{Kind: EffectPersistTruncate, Index: covered + 1})
	}

	// Only acknowledge, and only commit, the range this RPC proved to match; a
	// divergent suffix beyond it is not known to match the leader.
	acked := covered
	if r.bug(BugAckWholeLog) {
		acked = r.log.LastIndex()
	}
	ack := r.send(m.From, Message{Kind: MsgAppResp, Success: true, LastIndex: acked})
	if r.bug(BugAppendSendFirst) {
		eff = append(ack, eff...)
		ack = nil
	}
	if m.LeaderCommit > r.commit {
		eff = append(eff, r.commitTo(minIndex(m.LeaderCommit, covered))...)
	}
	return append(eff, ack...)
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
	if m.Success {
		if m.LastIndex > p.Match {
			p.Match = m.LastIndex
		}
		if p.Next <= p.Match {
			p.Next = p.Match + 1
		}
		p.Probing = false
		if p.Snapping && p.Next > r.log.BaseIndex() {
			p.Snapping = false
			p.SnapIndex = 0
			p.SnapAcked = 0
		}
		eff := r.maybeCommit()
		if r.state != StateLeader {
			return eff // the commit removed this server from the cluster
		}
		if p.Next <= r.log.LastIndex() && !p.Snapping {
			eff = append(eff, r.maybeSendAppend(m.From)...)
		}
		if r.transferTo == m.From && p.Match == r.log.LastIndex() {
			eff = append(eff, r.timeoutNow(m.From)...)
		}
		return eff
	}
	// Failure: fast backtrack, but never below what is known to match. A late
	// rejection must not undo progress.
	if m.PrevLogIndex >= p.Next {
		return nil // Next has already moved below the rejected request
	}
	next := m.ConflictIdx
	if r.bug(BugWrongConflict) {
		// Planted bug: always step forward by one, never truly backtrack.
		next = p.Next + 1
	} else if next <= p.Match {
		next = p.Match + 1
	}
	if next < 1 {
		next = 1
	}
	if next > r.log.LastIndex()+1 {
		next = r.log.LastIndex() + 1
	}
	p.Next = next
	p.Probing = true
	return r.maybeSendAppend(m.From)
}

func (r *Raft) maybeCommit() []Effect {
	if r.state != StateLeader {
		return nil
	}
	match := make(map[NodeID]uint64, len(r.progress))
	for id, p := range r.progress {
		match[id] = uint64(p.Match)
	}
	n := Index(r.quorumValue(match))
	if r.bug(BugCommitNoQuorum) {
		// Planted bug: commit as soon as any single follower acknowledges.
		for id, p := range r.progress {
			if id != r.id && p.Match > n {
				n = p.Match
			}
		}
	}
	if n <= r.commit {
		return nil
	}
	if !r.bug(BugCommitPrevTerm) && r.log.TermAt(n) != r.term {
		// Raft section 5.4.2: only current-term entries are committed by
		// counting replicas; earlier ones commit indirectly.
		return nil
	}
	eff := r.commitTo(n)
	return append(eff, r.maybeAdvanceConfig()...)
}

// commitTo advances the commit index and emits the newly committed entries.
func (r *Raft) commitTo(index Index) []Effect {
	if index <= r.commit {
		return nil
	}
	r.commit = index
	if r.bug(BugConfOnCommit) {
		r.refreshConf()
	}
	var eff []Effect
	for r.applied < r.commit {
		e, ok := r.log.At(r.applied + 1)
		if !ok {
			break
		}
		r.applied++
		eff = append(eff, Effect{Kind: EffectApply, Index: r.applied, Entry: e})
	}
	return eff
}
