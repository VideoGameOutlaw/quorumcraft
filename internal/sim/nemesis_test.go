package sim

import (
	"strings"
	"testing"

	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
)

func TestParseNemesisScript(t *testing.T) {
	script := `
# comment
crash(1)@50
restart(1)@80
partition(1,2;3)@100
oneway(1;2,3)@120
heal@150
skew(2,-10)@160
disk_stall(3)@170
disk_heal(3)@180
add_learner(4)@190
remove_learner(4)@200
minority_leader@210
isolate_leader@220
`
	actions, err := ParseNemesis(script)
	if err != nil {
		t.Fatal(err)
	}
	if len(actions) != 12 {
		t.Fatalf("got %d actions: %v", len(actions), actions)
	}
	if actions[0].Action != "crash" || actions[0].Node != 1 || actions[0].Time != 50 {
		t.Fatalf("first action %+v", actions[0])
	}
	if actions[3].Action != "oneway" || len(actions[3].GroupA) != 1 || len(actions[3].GroupB) != 2 {
		t.Fatalf("oneway action %+v", actions[3])
	}
	// Sorting is stable by time.
	for i := 1; i < len(actions); i++ {
		if actions[i].Time < actions[i-1].Time {
			t.Fatalf("actions not sorted at %d", i)
		}
	}
	// Script rendering round-trips through the parser.
	again, err := ParseNemesis(strings.Join(func() []string {
		var out []string
		for _, a := range actions {
			out = append(out, a.String())
		}
		return out
	}(), "\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(again) != len(actions) {
		t.Fatalf("round trip lost actions: %d != %d", len(again), len(actions))
	}
}

func TestParseNemesisRejectsGarbage(t *testing.T) {
	for _, s := range []string{"crash(1)", "nonsense@10", "partition(1)@10", "skew(x,1)@2"} {
		if _, err := ParseNemesis(s); err == nil {
			t.Fatalf("expected error for %q", s)
		}
	}
}

func TestOneWayPartitionDirection(t *testing.T) {
	s := New(Config{Seed: 1, Nodes: 3, Ticks: 10})
	s.part = partitionState{active: true, oneWay: true, a: []int{1}, b: []int{2, 3}}
	if s.canReach(1, 2) {
		t.Fatal("1 must not reach 2 in a one-way partition")
	}
	if !s.canReach(2, 1) {
		t.Fatal("2 must still reach 1")
	}
	if !s.canReach(2, 3) {
		t.Fatal("nodes in the same group must reach each other")
	}
	_ = raft.NodeID(1)
}
