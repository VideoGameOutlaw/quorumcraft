package sim

import "testing"

func TestMembershipLearnerChurn(t *testing.T) {
	s := New(Config{
		Seed: 5, Nodes: 3, Spare: 1, Ticks: 420, Clients: 2,
		SnapEvery: 40,
		Nemesis: []NemesisAction{
			{Time: 100, Action: "add_learner", Node: 4},
			{Time: 220, Action: "add_voter", Node: 4},
			{Time: 340, Action: "remove_voter", Node: 4},
		},
	})
	s.Run()
	for _, err := range s.Check() {
		t.Errorf("%v", err)
	}
	if s.nodes[4] == nil {
		t.Fatal("spare node missing")
	}
	leader := s.findLeader()
	if leader == nil {
		t.Fatal("no leader at the end")
	}
	if leader.r.CommitIndex() < 10 {
		t.Fatalf("leader commit %d after membership churn", leader.r.CommitIndex())
	}
}

func TestMembershipPromotesLearnerToVoter(t *testing.T) {
	s := New(Config{
		Seed: 9, Nodes: 3, Spare: 1, Ticks: 360, Clients: 2,
		SnapEvery: 40,
		Nemesis: []NemesisAction{
			{Time: 80, Action: "add_learner", Node: 4},
			{Time: 200, Action: "add_voter", Node: 4},
		},
	})
	s.Run()
	for _, err := range s.Check() {
		t.Errorf("%v", err)
	}
	leader := s.findLeader()
	if leader == nil {
		t.Fatal("no leader")
	}
	found := false
	for _, id := range leader.r.Membership().Voters {
		if id == 4 {
			found = true
		}
	}
	if !found {
		t.Fatalf("node 4 was not promoted: %+v", leader.r.Membership())
	}
}

func TestBasicClusterElectsAndCommits(t *testing.T) {
	s := New(Config{Seed: 1, Nodes: 3, Ticks: 200, Clients: 2})
	s.Run()
	if errs := s.Check(); len(errs) > 0 {
		for _, err := range errs {
			t.Errorf("invariant: %v", err)
		}
	}
	leader := s.findLeader()
	if leader == nil {
		t.Fatal("no leader elected")
	}
	if leader.r.CommitIndex() == 0 {
		t.Fatalf("leader committed nothing")
	}
	done := 0
	for _, op := range s.history {
		if op.Response >= 0 {
			done++
		}
	}
	if done == 0 {
		t.Fatal("no client operation completed")
	}
}

func TestChaosSweep(t *testing.T) {
	for seed := int64(1); seed <= 200; seed++ {
		cfg := Config{
			Seed: seed, Nodes: 3, Ticks: 400, Clients: 3,
			DropRate: 5, DupRate: 5, MaxDelay: 4,
			Nemesis: Chaos(3, 400, seed),
		}
		s := New(cfg)
		s.Run()
		for _, err := range s.Check() {
			t.Errorf("seed %d: %v", seed, err)
		}
	}
}

func TestChaosFiveNodes(t *testing.T) {
	for seed := int64(1); seed <= 100; seed++ {
		cfg := Config{
			Seed: seed, Nodes: 5, Ticks: 450, Clients: 4,
			DropRate: 5, DupRate: 5, MaxDelay: 4,
			Nemesis: Chaos(5, 450, seed),
		}
		s := New(cfg)
		s.Run()
		for _, err := range s.Check() {
			t.Errorf("seed %d: %v", seed, err)
		}
	}
}

// TestManySeeds is the long soak. Run it with -short to skip in a hurry.
func TestManySeeds(t *testing.T) {
	if testing.Short() {
		t.Skip("long soak")
	}
	// The race detector is roughly an order of magnitude slower; sample fewer
	// seeds there so `go test -race ./...` still finishes in a reasonable time.
	limit := int64(5000)
	if raceEnabled {
		limit = 300
	}
	t.Logf("soak: %d seeds (race=%v)", limit, raceEnabled)
	for seed := int64(1); seed <= limit; seed++ {
		cfg := Config{
			Seed: seed, Nodes: 3, Ticks: 400, Clients: 3,
			DropRate: 5, DupRate: 5, MaxDelay: 4,
			Nemesis: Chaos(3, 400, seed),
		}
		s := New(cfg)
		s.Run()
		if errs := s.Check(); len(errs) > 0 {
			t.Fatalf("seed %d: %v", seed, errs[0])
		}
	}
}
