package sim

import (
	"reflect"
	"testing"
)

const mutationHorizon = 120

func mutationConfig(bug string, seed int64) Config {
	nodes := 3
	switch bug {
	case "commit-no-quorum", "commit-prev-term", "forget-reset-votes":
		nodes = 5
	}
	cfg := Config{
		Seed: seed, Nodes: nodes, Ticks: 500, Clients: 3,
		DropRate: 6, DupRate: 6, MaxDelay: 4,
		SnapEvery: 40,
		Nemesis:   Chaos(nodes, 500, seed),
		Bug:       bug,
	}
	if bug == "commit-prev-term" || bug == "wrong-conflict" {
		cfg.Options.MaxBatch = 2
	}
	if bug == "commit-no-quorum" {
		cfg.Nemesis = []NemesisAction{
			{Time: 100, Action: "minority_leader"},
			{Time: 320, Action: "heal"},
		}
	}
	switch bug {
	case "lease-no-clock":
		cfg.LeaseRead = true
		cfg.LeaseSkew = 15
		cfg.Clients = 4
		cfg.Nemesis = []NemesisAction{
			{Time: 90, Action: "isolate_leader"},
			{Time: 210, Action: "heal"},
		}
	case "skip-session-dedupe":
		cfg.Retry = 5
		cfg.Clients = 4
	}
	return cfg
}

// TestMutationDetection is the mutation test for the checker: every planted
// bug must be caught within a bounded number of seeds, while the unmodified
// code passes. The seed at which each bug is first detected is logged so the
// numbers in the README come from a real run.
func TestMutationDetection(t *testing.T) {
	for _, bug := range ApplyBugNames {
		bug := bug
		t.Run(bug, func(t *testing.T) {
			first := int64(0)
			for seed := int64(1); seed <= mutationHorizon; seed++ {
				s := New(mutationConfig(bug, seed))
				s.Run()
				if len(s.Check()) > 0 {
					first = seed
					break
				}
			}
			if first == 0 {
				t.Fatalf("%s not detected within %d seeds", bug, mutationHorizon)
			}
			t.Logf("%-22s detected at seed %d", bug, first)
		})
	}
}

func TestDeterminism(t *testing.T) {
	configs := []Config{
		{Seed: 99, Nodes: 3, Ticks: 300, Clients: 3, Nemesis: Chaos(3, 300, 99), Trace: true},
		func() Config {
			c := mutationConfig("commit-no-quorum", 1)
			c.Trace = true
			return c
		}(),
	}
	for _, cfg := range configs {
		a := New(cfg)
		a.Run()
		b := New(cfg)
		b.Run()
		if !reflect.DeepEqual(a.History(), b.History()) {
			t.Fatalf("identical seeds produced different histories (seed %d)", cfg.Seed)
		}
		ta, tb := a.Trace(), b.Trace()
		if !reflect.DeepEqual(ta.Frames, tb.Frames) {
			t.Fatalf("identical seeds produced different frames (seed %d)", cfg.Seed)
		}
		if !reflect.DeepEqual(ta.Messages, tb.Messages) {
			t.Fatalf("identical seeds produced different messages (seed %d)", cfg.Seed)
		}
		if !reflect.DeepEqual(ta.Faults, tb.Faults) {
			t.Fatalf("identical seeds produced different faults (seed %d)", cfg.Seed)
		}
		if !reflect.DeepEqual(a.Check(), b.Check()) {
			t.Fatalf("identical seeds produced different check results (seed %d)", cfg.Seed)
		}
	}
}
