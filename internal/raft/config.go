package raft

import (
	"encoding/json"
	"sort"
)

// Membership is a committed, non-joint server configuration.
type Membership struct {
	Voters   []NodeID `json:"voters"`
	Learners []NodeID `json:"learners,omitempty"`
}

// jointMembership is the transient C_old,new configuration from the joint
// consensus protocol. A decision needs a majority in both voter sets.
type jointMembership struct {
	OldVoters []NodeID `json:"old_voters"`
	NewVoters []NodeID `json:"new_voters"`
	Learners  []NodeID `json:"learners,omitempty"`
}

type confChange struct {
	Joint bool     `json:"joint"`
	Final bool     `json:"final,omitempty"`
	Old   []NodeID `json:"old,omitempty"`
	New   []NodeID `json:"new"`
	Learn []NodeID `json:"learn,omitempty"`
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

// hasQuorum reports whether the granted set forms a majority. During joint
// consensus it requires majorities of both C_old and C_new.
func (r *Raft) hasQuorum(granted map[NodeID]bool) bool {
	if r.joint != nil {
		return countTrue(granted, r.joint.OldVoters) >= majority(len(r.joint.OldVoters)) &&
			countTrue(granted, r.joint.NewVoters) >= majority(len(r.joint.NewVoters))
	}
	return countTrue(granted, r.cfg.Voters) >= majority(len(r.cfg.Voters))
}

func countTrue(granted map[NodeID]bool, set []NodeID) int {
	n := 0
	for _, id := range set {
		if granted[id] {
			n++
		}
	}
	return n
}

// voters returns every voting member, including both halves of a joint config.
func (r *Raft) voters() []NodeID {
	if r.joint != nil {
		seen := map[NodeID]bool{}
		var out []NodeID
		for _, id := range r.joint.OldVoters {
			if !seen[id] {
				seen[id] = true
				out = append(out, id)
			}
		}
		for _, id := range r.joint.NewVoters {
			if !seen[id] {
				seen[id] = true
				out = append(out, id)
			}
		}
		return sortedIDs(out)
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

func (r *Raft) isLearner(id NodeID) bool {
	return containsID(r.learners(), id)
}

// quorumIndex returns the highest index replicated on a quorum, honouring both
// halves of a joint configuration. It only considers committed-config voters.
func (r *Raft) quorumIndex(match map[NodeID]Index) Index {
	pick := func(set []NodeID) Index {
		idx := make([]Index, 0, len(set))
		for _, id := range set {
			idx = append(idx, match[id])
		}
		sort.Slice(idx, func(i, j int) bool { return idx[i] > idx[j] })
		q := majority(len(idx))
		if q-1 < len(idx) {
			return idx[q-1]
		}
		return 0
	}
	if r.joint != nil {
		a := pick(r.joint.OldVoters)
		b := pick(r.joint.NewVoters)
		if a < b {
			return a
		}
		return b
	}
	return pick(r.cfg.Voters)
}
