package raft

type incomingSnapshot struct {
	meta Snapshot
	data []byte
}

// sendSnapshot sends the next chunk, from the last byte the follower
// acknowledged. Loss is repaired by the heartbeat replies, which call it again.
func (r *Raft) sendSnapshot(to NodeID) []Effect {
	p := r.progress[to]
	snap := r.snapshot
	if p == nil || snap.Index == 0 {
		return nil
	}
	size := int64(len(snap.Data))
	if p.SnapIndex != snap.Index {
		p.SnapIndex = snap.Index
		p.SnapAcked = 0
	}
	if p.SnapAcked < 0 || p.SnapAcked > size {
		p.SnapAcked = 0
	}
	start := p.SnapAcked
	end := start + int64(r.opts.SnapshotChunk)
	if end > size {
		end = size
	}
	p.SnapOffset = end
	return r.send(to, Message{
		Kind: MsgSnap, Snapshot: Snapshot{Index: snap.Index, Term: snap.Term, Conf: snap.Conf},
		Offset: start, Data: append([]byte(nil), snap.Data[start:end]...), Done: end == size,
	})
}

func (r *Raft) snapAck(to NodeID, index Index, acked int64) []Effect {
	return r.send(to, Message{Kind: MsgSnapAck, Snapshot: Snapshot{Index: index}, SnapAck: acked})
}

// handleSnapAck moves the resume point to where the follower says it is. That
// may be backwards: a follower that restarted has lost its partial transfer.
// The ack names the snapshot it belongs to, so a late ack for an older image
// cannot move the resume point of the current one.
func (r *Raft) handleSnapAck(m Message) []Effect {
	if r.state != StateLeader || m.Term != r.term {
		return nil
	}
	p := r.progress[m.From]
	if p == nil {
		return nil
	}
	r.active[m.From] = true
	if r.bug(BugSnapAckSticky) {
		if m.SnapAck > p.SnapAcked {
			p.SnapAcked = m.SnapAck
		}
		return r.maybeSendAppend(m.From)
	}
	if !p.Snapping || m.Snapshot.Index != p.SnapIndex || m.SnapAck == p.SnapAcked {
		return nil // stale or duplicate; heartbeats drive retransmission
	}
	p.SnapAcked = m.SnapAck
	return r.sendSnapshot(m.From)
}

func (r *Raft) handleSnapshot(m Message) []Effect {
	if m.Term < r.term {
		return r.send(m.From, Message{Kind: MsgAppResp, ConflictIdx: r.log.LastIndex() + 1})
	}
	r.followLeader(m.From)
	ok := r.send(m.From, Message{Kind: MsgAppResp, Success: true, LastIndex: m.Snapshot.Index})

	if !r.bug(BugAcceptStaleSnapshot) {
		if m.Snapshot.Index <= r.commit {
			// Already have everything this snapshot covers; tell the leader so
			// it can leave snapshot mode.
			return ok
		}
		if !r.bug(BugSnapDropSuffix) && r.log.TermAt(m.Snapshot.Index) == m.Snapshot.Term {
			// The log already holds the snapshot's last entry, so by log
			// matching it holds the whole prefix. Keep the suffix: some of it
			// may be acknowledged and counted towards a commit.
			return append(r.commitTo(m.Snapshot.Index), ok...)
		}
	}

	st := r.snapPending[m.From]
	if st != nil && m.Snapshot.Index < st.meta.Index {
		return nil // a late chunk of an older image
	}
	if st == nil || st.meta.Index != m.Snapshot.Index || st.meta.Term != m.Snapshot.Term {
		st = &incomingSnapshot{meta: m.Snapshot}
		r.snapPending[m.From] = st
	}
	if m.Offset != int64(len(st.data)) {
		// A gap or a duplicate: report how far this transfer has got.
		return r.snapAck(m.From, st.meta.Index, int64(len(st.data)))
	}
	st.data = append(st.data, m.Data...)
	if !m.Done {
		return r.snapAck(m.From, st.meta.Index, int64(len(st.data)))
	}
	delete(r.snapPending, m.From)

	snap := Snapshot{Index: m.Snapshot.Index, Term: m.Snapshot.Term, Conf: m.Snapshot.Conf, Data: st.data}
	var eff []Effect
	if r.log.LastIndex() >= snap.Index {
		// Everything from here on conflicts with the committed prefix. Remove
		// it from stable storage before the snapshot is recorded, or a crash in
		// between would leave a stale suffix on top of the new base.
		eff = append(eff, Effect{Kind: EffectPersistTruncate, Index: snap.Index})
	}
	r.log.Restore(snap)
	r.snapshot = snap
	r.commit = snap.Index
	r.applied = snap.Index
	r.confs = nil
	if r.bug(BugSnapNoConf) {
		r.refreshConf()
	} else {
		r.rebaseConf(snap.Index, snap.Conf)
	}
	eff = append(eff,
		Effect{Kind: EffectPersistSnapshot, Snapshot: snap},
		Effect{Kind: EffectInstallSnapshot, Snapshot: snap})
	return append(eff, ok...)
}

// CreateSnapshot compacts the log through index. The caller supplies the state
// machine image at exactly that index, which must not exceed the applied index.
func (r *Raft) CreateSnapshot(index Index, data []byte) []Effect {
	if index <= r.log.BaseIndex() || index > r.applied {
		return nil
	}
	snap := Snapshot{Index: index, Term: r.log.TermAt(index), Conf: r.confAsOf(index), Data: append([]byte(nil), data...)}
	// Compact only through the snapshot index; entries beyond it may still be
	// uncommitted and needed for replication.
	r.log.Compact(index, snap.Term)
	r.rebaseConf(index, snap.Conf)
	r.snapshot = snap
	return []Effect{{Kind: EffectPersistSnapshot, Snapshot: snap}}
}

// CurrentSnapshot returns the snapshot this node can serve.
func (r *Raft) CurrentSnapshot() Snapshot { return r.snapshot }
