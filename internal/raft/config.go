package raft

import (
	"encoding/json"
	"sort"
)

// Membership is a non-joint server configuration.
type Membership struct {
	Voters   []NodeID `json:"voters"`
	Learners []NodeID `json:"learners,omitempty"`
}

// ConfState is a complete configuration, joint or not. OldVoters is non-empty
// exactly while a joint configuration C_old,new is in force; Voters is then
// C_new.
type ConfState struct {
	OldVoters []NodeID `json:"old_voters,omitempty"`
	Voters    []NodeID `json:"voters"`
	Learners  []NodeID `json:"learners,omitempty"`
}

// jointMembership is the transient C_old,new configuration from the joint
// consensus protocol. A decision needs a majority in both voter sets.
type jointMembership struct {
	OldVoters []NodeID
	NewVoters []NodeID
	Learners  []NodeID
}

type confChange struct {
	Joint bool     `json:"joint"`
	Final bool     `json:"final,omitempty"`
	Old   []NodeID `json:"old,omitempty"`
	New   []NodeID `json:"new"`
	Learn []NodeID `json:"learn,omitempty"`
}

func (cc confChange) state() ConfState {
	cs := ConfState{Voters: sortedIDs(cc.New), Learners: sortedIDs(cc.Learn)}
	if cc.Joint && !cc.Final {
		cs.OldVoters = sortedIDs(cc.Old)
	}
	return cs
}

// confAt is the configuration introduced by the log entry at index.
type confAt struct {
	index Index
	state ConfState
}

func encodeConfChange(cc confChange) []byte {
	b, _ := json.Marshal(cc)
	return b
}

func decodeConfChange(b []byte) (confChange, bool) {
	var cc confChange
	if err := json.Unmarshal(b, &cc); err != nil {
		return confChange{}, false
	}
	return cc, true
}

func sortedIDs(in []NodeID) []NodeID {
	out := make([]NodeID, len(in))
	copy(out, in)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	// de-duplicate
	dst := out[:0]
	for _, id := range out {
		if len(dst) == 0 || dst[len(dst)-1] != id {
			dst = append(dst, id)
		}
	}
	return dst
}

func containsID(list []NodeID, id NodeID) bool {
	for _, x := range list {
		if x == id {
			return true
		}
	}
	return false
}

func majority(n int) int { return n/2 + 1 }

// A server uses the latest configuration in its log, committed or not (thesis
// 4.1). The functions below keep confs in step with the log: an append adopts,
// a truncation rolls back, and compaction folds the prefix into baseConf.

func (r *Raft) appendLog(entries ...Entry) {
	idx := r.log.LastIndex()
	r.log.Append(entries...)
	for i, e := range entries {
		if e.Type == EntryConfChange {
			if cc, ok := decodeConfChange(e.Data); ok && len(cc.New) > 0 {
				r.confs = append(r.confs, confAt{index: idx + Index(i) + 1, state: cc.state()})
			}
		}
	}
	r.refreshConf()
}

func (r *Raft) truncateLog(from Index) {
	r.log.Truncate(from)
	if r.bug(BugConfNoRollback) {
		return
	}
	for len(r.confs) > 0 && r.confs[len(r.confs)-1].index >= from {
		r.confs = r.confs[:len(r.confs)-1]
	}
	r.refreshConf()
}

// confAsOf returns the configuration in force at index.
func (r *Raft) confAsOf(index Index) ConfState {
	cs := r.baseConf
	for _, c := range r.confs {
		if c.index > index {
			break
		}
		cs = c.state
	}
	return cs
}

// rebaseConf folds every configuration at or before index into the base.
func (r *Raft) rebaseConf(index Index, cs ConfState) {
	r.baseConf = cs
	kept := r.confs[:0]
	for _, c := range r.confs {
		if c.index > index {
			kept = append(kept, c)
		}
	}
	r.confs = kept
	r.refreshConf()
}

// confIndex is the log index of the configuration in force (0 if it came from
// the bootstrap or a snapshot, which are committed by definition).
func (r *Raft) confIndex() Index {
	if len(r.confs) == 0 {
		return 0
	}
	return r.confs[len(r.confs)-1].index
}

func (r *Raft) refreshConf() {
	cs := r.baseConf
	for _, c := range r.confs {
		if r.bug(BugConfOnCommit) && r.state != StateLeader && c.index > r.commit {
			// Planted bug: wait for the commit before using a configuration.
			break
		}
		cs = c.state
	}
	r.cfg = Membership{Voters: cs.Voters, Learners: cs.Learners}
	r.joint = nil
	if len(cs.OldVoters) > 0 {
		r.joint = &jointMembership{OldVoters: cs.OldVoters, NewVoters: cs.Voters, Learners: cs.Learners}
	}
	if r.state == StateLeader {
		r.syncProgress()
	}
}

// syncProgress tracks exactly the members of the current configuration.
func (r *Raft) syncProgress() {
	peers := r.allPeers()
	for _, id := range peers {
		if id != r.id && r.progress[id] == nil {
			r.progress[id] = &Progress{Next: r.log.LastIndex() + 1, Probing: true}
		}
	}
	for id := range r.progress {
		if id != r.id && !containsID(peers, id) {
			delete(r.progress, id)
			delete(r.lastAck, id)
			delete(r.active, id)
		}
	}
}

// hasQuorum reports whether the granted set forms a majority. During joint
// consensus it requires majorities of both C_old and C_new.
func (r *Raft) hasQuorum(granted map[NodeID]bool) bool {
	if r.joint != nil {
		return (r.bug(BugJointOldOnly) || isMajority(granted, r.joint.OldVoters)) &&
			isMajority(granted, r.joint.NewVoters)
	}
	return isMajority(granted, r.cfg.Voters)
}

func isMajority(granted map[NodeID]bool, set []NodeID) bool {
	n := 0
	for _, id := range set {
		if granted[id] {
			n++
		}
	}
	return n >= majority(len(set))
}

// voters returns every voting member, including both halves of a joint config.
func (r *Raft) voters() []NodeID {
	if r.joint != nil {
		return sortedIDs(append(append([]NodeID(nil), r.joint.OldVoters...), r.joint.NewVoters...))
	}
	return r.cfg.Voters
}

func (r *Raft) learners() []NodeID {
	if r.joint != nil {
		return r.joint.Learners
	}
	return r.cfg.Learners
}

func (r *Raft) isVoter(id NodeID) bool {
	return containsID(r.voters(), id)
}

func (r *Raft) isMember(id NodeID) bool {
	return r.isVoter(id) || containsID(r.learners(), id)
}

// allPeers returns every member, voters first.
func (r *Raft) allPeers() []NodeID {
	out := append([]NodeID(nil), r.voters()...)
	for _, id := range r.learners() {
		if !containsID(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// quorumValue returns the highest value that a quorum has reached, honouring
// both halves of a joint configuration. It serves for log indices and for lease
// timestamps alike; members missing from the map count as zero.
func (r *Raft) quorumValue(have map[NodeID]uint64) uint64 {
	pick := func(set []NodeID) uint64 {
		if len(set) == 0 {
			return 0
		}
		v := make([]uint64, 0, len(set))
		for _, id := range set {
			v = append(v, have[id])
		}
		sort.Slice(v, func(i, j int) bool { return v[i] > v[j] })
		return v[majority(len(v))-1]
	}
	if r.joint != nil {
		a, b := pick(r.joint.OldVoters), pick(r.joint.NewVoters)
		if a < b && !r.bug(BugJointOldOnly) {
			return a
		}
		return b
	}
	if r.bug(BugLearnerCounts) {
		return pick(r.allPeers())
	}
	return pick(r.cfg.Voters)
}

// ProposeConfChange begins a joint-consensus transition to target. The current
// voters become C_old and target becomes C_new. The leader automatically
// appends the final configuration once the joint entry commits.
//
// It is refused while another change is in flight, and before the leader has
// committed an entry of its own term.
func (r *Raft) ProposeConfChange(target Membership) []Effect {
	if r.state != StateLeader || r.joint != nil || r.transferTo != 0 || len(target.Voters) == 0 {
		return nil
	}
	if r.confIndex() > r.commit || !r.committedInTerm() {
		return nil
	}
	cc := confChange{Joint: true, Old: r.cfg.Voters, New: sortedIDs(target.Voters)}
	for _, id := range sortedIDs(target.Learners) {
		if !containsID(cc.New, id) {
			cc.Learn = append(cc.Learn, id)
		}
	}
	r.jointTerm = r.term
	return r.appendAsLeader(Entry{Term: r.term, Type: EntryConfChange, Data: encodeConfChange(cc)})
}

// maybeAdvanceConfig moves a configuration change along once the entry that
// introduced the current configuration has committed: from joint to final, and
// from final to stepping down if this leader is no longer a voter (thesis
// 4.2.2). Any leader does this, not only the one that proposed the change.
func (r *Raft) maybeAdvanceConfig() []Effect {
	if r.state != StateLeader || r.confIndex() > r.commit || !r.committedInTerm() {
		return nil
	}
	if r.joint != nil {
		if r.bug(BugJointStuck) && r.jointTerm != r.term {
			return nil
		}
		cc := confChange{Joint: true, Final: true, New: r.joint.NewVoters, Learn: r.joint.Learners}
		return r.appendAsLeader(Entry{Term: r.term, Type: EntryConfChange, Data: encodeConfChange(cc)})
	}
	if !r.isVoter(r.id) && !r.bug(BugRemovedLeaderStays) {
		// Let the others learn the commit index, then stop leading.
		eff := r.broadcastHeartbeat()
		return append(eff, r.becomeFollower(r.term, 0)...)
	}
	return nil
}
