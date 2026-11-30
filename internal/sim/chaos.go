package sim

import (
	"math/rand"
	"sort"

	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
)

// maxDrift is the largest clock error chaos injects, in percent. While a follower
// at 125% counts an election timeout of E ticks, a leader at 75% counts 0.6 E, so
// a lease must end 0.4 E early; that is the LeaseSkew of every chaos run.
const maxDrift = 25

// ChaosConfig draws a whole run from a seed: cluster size, workload, network
// quality, snapshot frequency, read mode and fault schedule. Every run ends with
// a calm phase in which the cluster has to converge.
func ChaosConfig(seed int64) Config {
	rng := rand.New(rand.NewSource(seed ^ 0x5bf03635))
	pick := func(v ...int) int { return v[rng.Intn(len(v))] }
	cfg := Config{
		Seed:      seed,
		Nodes:     pick(3, 3, 3, 4, 5),
		Spare:     pick(0, 1, 2),
		Ticks:     400,
		Calm:      240,
		Clients:   2 + rng.Intn(3),
		Retry:     int64(pick(8, 20, 35)),
		DropRate:  pick(0, 3, 5, 12),
		DupRate:   pick(0, 5, 10),
		LateRate:  pick(0, 1, 4),
		MaxDelay:  pick(1, 2, 3, 4, 6),
		LossyAcks: rng.Intn(2) == 0,
		SnapEvery: raft.Index(pick(6, 12, 25, 60)),
		LeaseRead: rng.Intn(2) == 0,
	}
	// A long heartbeat interval leaves followers silent for most of the lease.
	cfg.Options.ElectionTick, cfg.Options.HeartbeatTick = 10, 3
	if rng.Intn(3) == 0 {
		cfg.Options.ElectionTick, cfg.Options.HeartbeatTick = 20, 8
	}
	cfg.LeaseSkew = cfg.Options.ElectionTick * 2 / 5
	cfg.Options.MaxBatch = pick(2, 8, 8)
	cfg.Options.SnapshotChunk = pick(16, 48, 48, 200)
	cfg.Nemesis = Chaos(cfg.Nodes, cfg.Spare, cfg.Ticks, seed)
	if rng.Intn(8) == 0 {
		leaseFocus(&cfg, rng)
	}
	return cfg
}

// leaseFocus narrows a run to the lease promise: three voters, a fast network, a
// slow leader, and one follower in the middle that keeps restarting. The window
// in which a broken promise shows is a few ticks wide, so mixed chaos rarely
// hits it.
func leaseFocus(cfg *Config, rng *rand.Rand) {
	cfg.Nodes, cfg.Spare, cfg.LeaseRead = 3, 0, true
	cfg.MaxDelay, cfg.DropRate, cfg.LateRate = 1+rng.Intn(2), 0, 0
	cfg.Options.ElectionTick, cfg.Options.HeartbeatTick = 20, 8
	cfg.LeaseSkew = 8
	cfg.Nemesis = nil
	for t := 45 + rng.Int63n(20); t < cfg.Ticks-70; t += 85 + rng.Int63n(20) {
		cfg.Nemesis = append(cfg.Nemesis,
			NemesisAction{Time: t, Action: "slow_leader"},
			NemesisAction{Time: t + 1, Action: "bridge", Amount: 5},
			NemesisAction{Time: t + 60, Action: "heal"})
	}
}

// Chaos generates a deterministic fault schedule for a seed. Faults overlap
// freely and may cost the quorum for a while.
func Chaos(nodes, spare int, ticks, seed int64) []NemesisAction {
	rng := rand.New(rand.NewSource(seed ^ 0x2f6b1a9d))
	var out []NemesisAction
	var now int64
	add := func(after int64, a NemesisAction) {
		if a.Time = now + after; a.Time < ticks {
			out = append(out, a)
		}
	}
	total := nodes + spare
	anyNode := func() int { return 1 + rng.Intn(total) }
	split := func(k int) (a, b []int) {
		for i, p := range rng.Perm(total) {
			if i < k {
				a = append(a, p+1)
			} else {
				b = append(b, p+1)
			}
		}
		sort.Ints(a)
		sort.Ints(b)
		return a, b
	}
	faults := []struct {
		weight int
		inject func()
	}{
		{12, func() {
			n := anyNode()
			add(0, NemesisAction{Action: "crash", Node: n})
			add(5+rng.Int63n(60), NemesisAction{Action: "restart", Node: n})
		}},
		{10, func() { add(0, NemesisAction{Action: "crash_leader"}) }},
		{14, func() { add(0, NemesisAction{Action: "crash_mid", Node: anyNode()}) }},
		{10, func() {
			a, b := split(1 + rng.Intn(total-1))
			add(0, NemesisAction{Action: "partition", GroupA: a, GroupB: b})
			add(10+rng.Int63n(50), NemesisAction{Action: "heal"})
		}},
		{8, func() {
			a, b := split(1 + rng.Intn(total-1))
			add(0, NemesisAction{Action: "oneway", GroupA: a, GroupB: b})
			add(10+rng.Int63n(40), NemesisAction{Action: "heal"})
		}},
		{9, func() {
			add(0, NemesisAction{Action: "isolate_leader"})
			if rng.Intn(2) == 0 {
				add(2+rng.Int63n(8), NemesisAction{Action: "stuff_leader"})
			}
			add(15+rng.Int63n(50), NemesisAction{Action: "heal"})
		}},
		{9, func() {
			add(0, NemesisAction{Action: "slow_leader"})
			if rng.Intn(2) == 0 {
				add(1+rng.Int63n(6), NemesisAction{Action: "isolate_leader"})
			} else {
				add(1, NemesisAction{Action: "bridge", Amount: rng.Int63n(4)})
			}
			add(25+rng.Int63n(30), NemesisAction{Action: "heal"})
		}},
		{5, func() {
			add(0, NemesisAction{Action: "bridge", Amount: rng.Int63n(4)})
			add(25+rng.Int63n(30), NemesisAction{Action: "heal"})
		}},
		{5, func() {
			add(0, NemesisAction{Action: "leader_with_learners"})
			add(20+rng.Int63n(40), NemesisAction{Action: "heal"})
		}},
		{5, func() {
			add(0, NemesisAction{Action: "minority_leader"})
			add(15+rng.Int63n(50), NemesisAction{Action: "heal"})
		}},
		{4, func() {
			n := anyNode()
			add(0, NemesisAction{Action: "disk_stall", Node: n})
			add(5+rng.Int63n(30), NemesisAction{Action: "disk_heal", Node: n})
		}},
		{8, func() {
			add(0, NemesisAction{Action: "skew", Node: anyNode(), Amount: int64(rng.Intn(2*maxDrift+1) - maxDrift)})
		}},
		{12, func() {
			add(0, NemesisAction{Action: "transfer", Node: anyNode()})
			if rng.Intn(3) == 0 {
				add(1+rng.Int63n(4), NemesisAction{Action: "crash_leader"})
			}
		}},
		{20, func() {
			voters, rest := split(1 + rng.Intn(total))
			a := NemesisAction{Action: "reconfig", GroupA: voters}
			if len(rest) > 0 {
				a.GroupB = rest[:rng.Intn(len(rest)+1)]
			}
			if len(a.GroupB) == 0 {
				a.GroupB = nil
			}
			switch rng.Intn(5) {
			case 0:
				add(0, NemesisAction{Action: "crash_in_joint"})
			case 1:
				add(0, NemesisAction{Action: "split_in_joint"})
				add(20+rng.Int63n(40), NemesisAction{Action: "heal"})
			}
			add(0, a)
		}},
		{6, func() { add(0, NemesisAction{Action: "crash_in_snapshot"}) }},
		{8, func() { add(0, NemesisAction{Action: "disk_error", Node: anyNode()}) }},
		{5, func() { add(0, NemesisAction{Action: "disk_error_truncate"}) }},
	}
	sum := 0
	for _, f := range faults {
		sum += f.weight
	}
	for now = 35 + rng.Int63n(20); now < ticks-10; now += 4 + rng.Int63n(28) {
		w := rng.Intn(sum)
		for _, f := range faults {
			if w -= f.weight; w < 0 {
				f.inject()
				break
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Time < out[j].Time })
	return out
}
