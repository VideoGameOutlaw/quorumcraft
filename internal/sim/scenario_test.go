package sim

import (
	"strings"
	"testing"
)

func frameNode(f Frame, id int) (NodeView, bool) {
	for _, n := range f.Nodes {
		if n.ID == id {
			return n, true
		}
	}
	return NodeView{}, false
}

func lastIndex(n NodeView) int64 { return n.Base + int64(len(n.Log)) }

func entryMap(n NodeView) map[int64]string {
	out := map[int64]string{}
	for i, e := range n.Log {
		idx := n.Base + int64(i) + 1
		out[idx] = e.Type + "|" + e.Data
	}
	return out
}

func TestCuratedScenariosMatchTheirCaptions(t *testing.T) {
	clean := CleanElectionTrace()
	t.Run("clean election", func(t *testing.T) {
		if len(clean.Violations) != 0 {
			t.Fatalf("clean scenario has violations: %v", clean.Violations)
		}
		last := clean.Frames[len(clean.Frames)-1]
		leaders := 0
		for _, n := range last.Nodes {
			if n.Role == "leader" && n.Alive {
				leaders++
			}
		}
		if leaders != 1 {
			t.Fatalf("clean scenario ends with %d leaders", leaders)
		}
		// The caption claims a no-op and then a client workload.
		sawNoop := false
		sawClient := false
		for _, n := range last.Nodes {
			for _, e := range n.Log {
				if e.Type == "noop" {
					sawNoop = true
				}
				if e.Type == "cmd" {
					sawClient = true
				}
			}
		}
		if !sawNoop || !sawClient {
			t.Fatalf("clean caption mentions a no-op and workload; noop=%v client=%v", sawNoop, sawClient)
		}
		if last.Nodes[0].Commit == 0 {
			t.Fatal("clean scenario committed nothing")
		}
	})

	part := PartitionedLeaderTrace()
	t.Run("partitioned leader", func(t *testing.T) {
		if len(part.Violations) != 0 {
			t.Fatalf("a correct run must not violate invariants: %v", part.Violations)
		}
		var initial NodeView
		for _, f := range part.Frames {
			if f.T > 39 {
				break
			}
			for _, n := range f.Nodes {
				if n.Role == "leader" {
					initial = n
				}
			}
		}
		if initial.ID == 0 {
			t.Fatal("no leader before the isolation")
		}
		sawNewLeader := false
		sawHigherTerm := false
		for _, f := range part.Frames {
			if f.T < 40 {
				continue
			}
			for _, n := range f.Nodes {
				if n.Role == "leader" && n.ID != initial.ID {
					sawNewLeader = true
					if n.Term > initial.Term {
						sawHigherTerm = true
					}
				}
			}
		}
		if !sawNewLeader || !sawHigherTerm {
			t.Fatalf("caption claims a new leader in a higher term; leader=%d term=%d new=%v higher=%v",
				initial.ID, initial.Term, sawNewLeader, sawHigherTerm)
		}
		// The isolated leader's uncommitted tail must be discarded after the
		// heal. Comparing entry content catches truncation even when the new
		// leader's log is longer than the old one's.
		var before NodeView
		for _, f := range part.Frames {
			if f.T > 149 {
				break
			}
			if n, ok := frameNode(f, initial.ID); ok {
				before = n
			}
		}
		after, ok := frameNode(part.Frames[len(part.Frames)-1], initial.ID)
		if !ok {
			t.Fatal("isolated leader vanished")
		}
		sawPhantom := false
		for _, e := range before.Log {
			if strings.Contains(e.Data, "phantom") {
				sawPhantom = true
			}
		}
		if !sawPhantom {
			t.Fatal("caption claims the isolated leader appended entries; no phantom entry in its log")
		}
		for _, e := range after.Log {
			if strings.Contains(e.Data, "phantom") {
				t.Fatal("uncommitted phantom entry survived the heal")
			}
		}
		pre := entryMap(before)
		post := entryMap(after)
		truncated := false
		for idx, e := range pre {
			if pe, ok := post[idx]; ok && pe != e {
				truncated = true
				break
			}
			if _, ok := post[idx]; !ok && idx <= lastIndex(after) {
				truncated = true
				break
			}
		}
		if !truncated {
			t.Fatalf("caption claims the uncommitted tail is truncated; before=%d after=%d", lastIndex(before), lastIndex(after))
		}
	})

	snap := SnapshotCatchupTrace()
	t.Run("snapshot catch-up", func(t *testing.T) {
		if len(snap.Violations) != 0 {
			t.Fatalf("correct run must not violate invariants: %v", snap.Violations)
		}
		sawBase := false
		snapMsgs := 0
		for _, f := range snap.Frames {
			for _, n := range f.Nodes {
				if n.Base > 0 {
					sawBase = true
				}
			}
		}
		for _, m := range snap.Messages {
			if m.Kind == "Snap" && m.To == 3 {
				snapMsgs++
			}
		}
		if !sawBase {
			t.Fatal("caption claims a compacted log; no frame has a snapshot base")
		}
		if snapMsgs < 2 {
			t.Fatalf("caption claims chunked InstallSnapshot; got %d Snap messages", snapMsgs)
		}
		last := snap.Frames[len(snap.Frames)-1]
		var maxCommit int64
		for _, n := range last.Nodes {
			if n.Commit > maxCommit {
				maxCommit = n.Commit
			}
		}
		n3, ok := frameNode(last, 3)
		if !ok || n3.Commit < maxCommit {
			t.Fatalf("node 3 did not catch up: commit=%d max=%d", n3.Commit, maxCommit)
		}
	})

	bug := PlantedCommitBugTrace()
	t.Run("planted commit bug", func(t *testing.T) {
		if len(bug.Violations) == 0 {
			t.Fatal("planted bug scenario must carry a violation")
		}
		if !strings.Contains(bug.Description, "Shrunk to seed") {
			t.Fatalf("caption claims the reproduction was minimised: %q", bug.Description)
		}
		if len(bug.Frames) >= 500 {
			t.Fatalf("reproduction was not reduced from the original 500 ticks: %d", len(bug.Frames))
		}
		if !strings.Contains(bug.Description, "minority_leader") {
			t.Fatalf("shrunk script missing from the caption: %q", bug.Description)
		}
		joined := strings.Join(bug.Violations, "\n")
		if !strings.Contains(joined, "leader completeness") {
			t.Fatalf("caption claims leader completeness rejects the history:\n%s", joined)
		}
		if !strings.Contains(joined, "state machine safety") {
			t.Fatalf("caption claims state-machine safety rejects the history:\n%s", joined)
		}
	})
}
