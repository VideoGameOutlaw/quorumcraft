package sim

import (
	"fmt"
	"strings"

	"github.com/VideoGameOutlaw/quorumcraft/internal/checker"
)

// BuildScenarios returns the four curated traces embedded in docs/index.html.
func BuildScenarios() []Trace {
	return []Trace{
		CleanElectionTrace(),
		PartitionedLeaderTrace(),
		SnapshotCatchupTrace(),
		PlantedCommitBugTrace(),
	}
}

// CleanElectionTrace shows a quiet three-node election and replication.
func CleanElectionTrace() Trace {
	s := New(Config{
		Seed: 7, Nodes: 3, Ticks: 150, Clients: 2, Trace: true,
		Name:      "Clean election",
		Desc:      "Three voters elect a leader, append a no-op to commit the new term, then replicate a short client workload. Everything is healthy; the point of reference for the other runs.",
		SnapEvery: 60,
	})
	s.Run()
	t := *s.Trace()
	t.DefaultTick = 78
	return t
}

// PartitionedLeaderTrace isolates the leader, lets the majority elect a new
// one, then heals the partition.
func PartitionedLeaderTrace() Trace {
	ticks := int64(270)
	s := New(Config{
		Seed: 11, Nodes: 3, Ticks: ticks, Clients: 3, Trace: true,
		Name: "Partitioned leader",
		Desc: "At tick 40 the current leader is isolated and appends three entries that can never commit. The other two servers elect a new leader in a higher term. At the heal the old leader steps down and truncates its uncommitted tail.",
		Nemesis: []NemesisAction{
			{Time: 40, Action: "isolate_leader"},
			{Time: 45, Action: "stuff_leader"},
			{Time: 150, Action: "heal"},
		},
		SnapEvery: 60,
	})
	s.Run()
	t := *s.Trace()
	t.DefaultTick = 130
	return t
}

// SnapshotCatchupTrace keeps a follower down long enough for the leader to
// compact its log, forcing a chunked InstallSnapshot on restart.
func SnapshotCatchupTrace() Trace {
	ticks := int64(340)
	s := New(Config{
		Seed: 3, Nodes: 3, Ticks: ticks, Clients: 3, Trace: true,
		Name:      "Snapshot catch-up",
		Desc:      "Server 3 is down while the cluster commits enough entries to compact past it. On restart its next index is below the leader's snapshot, so the leader ships a snapshot in fixed-size chunks before normal replication resumes.",
		Nemesis:   SnapshotCatchup(ticks),
		SnapEvery: 24,
	})
	s.Run()
	t := *s.Trace()
	t.DefaultTick = 235
	return t
}

// PlantedCommitBugTrace runs a deliberately broken commit rule and embeds the
// shrunk reproducing scenario. The checker catches a leader that committed
// without a quorum.
func PlantedCommitBugTrace() Trace {
	cfg := Config{
		Seed: 1, Nodes: 5, Ticks: 500, Clients: 3, Trace: true,
		Name:     "Commit without quorum",
		Bug:      "commit-no-quorum",
		DropRate: 5, DupRate: 5, MaxDelay: 4, SnapEvery: 40,
		Nemesis: []NemesisAction{
			{Time: 100, Action: "minority_leader"},
			{Time: 200, Action: "heal"},
		},
	}
	desc := "A planted bug lets the leader commit after a single follower acknowledges. The simulator counts durable copies itself and rejects that commit at once. The run then continues to show why: the minority leader's entry is committed, the other side of the partition elects a leader that never saw it, and the two histories collide."
	if shrunk, ok := Shrink(cfg); ok {
		script := strings.Join(strings.Fields(shrunk.Script()), " ")
		if script == "" {
			script = "no scripted fault, only lost messages"
		}
		desc += fmt.Sprintf(" The first violation shrunk to seed %d, %d ticks, %d clients, nemesis: %s.", shrunk.Seed, shrunk.Ticks, shrunk.Clients, script)
	}
	cfg.Ticks = collisionTick(cfg) + 30
	cfg.Desc = desc
	s := New(cfg)
	s.Run()
	t := *s.Trace()
	if err := checker.Check(s.History()); err != nil {
		t.Violations = append(t.Violations, "linearizability: "+err.Error())
	}
	t.DefaultTick = cfg.Ticks * 3 / 5
	return t
}

// collisionTick is when two servers first commit different entries.
func collisionTick(cfg Config) int64 {
	cfg.Trace = true
	s := New(cfg)
	for s.clock < cfg.Ticks {
		s.Step()
		for _, err := range s.errs {
			if strings.Contains(err.Error(), "different entry") {
				return s.clock
			}
		}
	}
	return cfg.Ticks
}
