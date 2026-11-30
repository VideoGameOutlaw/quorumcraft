package sim

import (
	"sync"
	"testing"
)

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
	for _, op := range s.History().Ops {
		if op.Response >= 0 {
			done++
		}
	}
	if done == 0 {
		t.Fatal("no client operation completed")
	}
}

// TestChaosSoak is the long run. With -short it samples the same seeds.
func TestChaosSoak(t *testing.T) {
	limit := int64(5000)
	switch {
	case testing.Short():
		limit = 400
	case raceEnabled: // roughly an order of magnitude slower
		limit = 300
	}
	var mu sync.Mutex
	cov := Coverage{}
	seed, err := firstFailureObserved(limit, ChaosConfig, func(s *Simulator) {
		mu.Lock()
		cov.Add(s.Coverage())
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("seed %d: %v", seed, err)
	}
	t.Logf("%d seeds\n%s", limit, cov.Table())
	// Each of these is a state whose handling the suite claims to test.
	for _, k := range RareStates {
		if cov[k] == 0 {
			t.Errorf("no run reached: %s", k)
		}
	}
}
