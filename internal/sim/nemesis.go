package sim

import (
	"fmt"
	"math/rand"
	"sort"
	"strconv"
	"strings"
)

// NemesisAction is one scheduled fault. Time is a tick number.
type NemesisAction struct {
	Time   int64
	Action string
	Node   int
	Target int
	GroupA []int
	GroupB []int
	Amount int64
}

func (a NemesisAction) String() string {
	switch a.Action {
	case "crash", "restart", "disk_stall", "disk_heal", "add_learner", "remove_learner", "add_voter", "remove_voter":
		if a.Node == 0 {
			return fmt.Sprintf("%s@%d", a.Action, a.Time)
		}
		return fmt.Sprintf("%s(%d)@%d", a.Action, a.Node, a.Time)
	case "partition", "oneway":
		return fmt.Sprintf("%s(%s;%s)@%d", a.Action, joinIDs(a.GroupA), joinIDs(a.GroupB), a.Time)
	case "skew":
		return fmt.Sprintf("skew(%d,%d)@%d", a.Node, a.Amount, a.Time)
	default:
		return fmt.Sprintf("%s@%d", a.Action, a.Time)
	}
}

func joinIDs(ids []int) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.Itoa(id)
	}
	return strings.Join(parts, ",")
}

// ParseNemesis parses a newline-separated nemesis script. Blank lines and lines
// starting with # are ignored. Invalid lines are reported rather than silently
// skipped.
func ParseNemesis(script string) ([]NemesisAction, error) {
	var out []NemesisAction
	for i, raw := range strings.Split(script, "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		a, err := parseAction(line)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", i+1, err)
		}
		out = append(out, a)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Time < out[j].Time })
	return out, nil
}

func parseAction(line string) (NemesisAction, error) {
	var a NemesisAction
	at := strings.LastIndex(line, "@")
	if at < 0 {
		return a, fmt.Errorf("missing @time in %q", line)
	}
	cmd := strings.TrimSpace(line[:at])
	t, err := strconv.ParseInt(strings.TrimSpace(line[at+1:]), 10, 64)
	if err != nil || t < 0 {
		return a, fmt.Errorf("bad time in %q", line)
	}
	a.Time = t

	if !strings.Contains(cmd, "(") {
		switch cmd {
		case "heal", "drop", "duplicate", "reorder", "isolate_leader", "minority_leader", "stuff_leader":
			a.Action = cmd
			return a, nil
		}
		return a, fmt.Errorf("unknown action %q", cmd)
	}
	name := cmd[:strings.Index(cmd, "(")]
	args := cmd[strings.Index(cmd, "(")+1:]
	if !strings.HasSuffix(args, ")") {
		return a, fmt.Errorf("unclosed parentheses in %q", line)
	}
	args = args[:len(args)-1]

	switch name {
	case "crash", "restart", "disk_stall", "disk_heal", "add_learner", "remove_learner", "add_voter", "remove_voter":
		n, err := strconv.Atoi(strings.TrimSpace(args))
		if err != nil || n <= 0 {
			return a, fmt.Errorf("%s needs a node id", name)
		}
		a.Action = name
		a.Node = n
	case "partition", "oneway":
		groups := strings.Split(args, ";")
		if len(groups) != 2 {
			return a, fmt.Errorf("%s needs groupA;groupB", name)
		}
		for i, g := range groups {
			ids, err := parseIDList(g)
			if err != nil {
				return a, err
			}
			if i == 0 {
				a.GroupA = ids
			} else {
				a.GroupB = ids
			}
		}
		a.Action = name
	case "skew":
		parts := strings.Split(args, ",")
		if len(parts) != 2 {
			return a, fmt.Errorf("skew needs node,ticks")
		}
		n, err1 := strconv.Atoi(strings.TrimSpace(parts[0]))
		amt, err2 := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
		if err1 != nil || err2 != nil || n <= 0 {
			return a, fmt.Errorf("bad skew arguments")
		}
		a.Action = name
		a.Node = n
		a.Amount = amt
	default:
		return a, fmt.Errorf("unknown action %q", name)
	}
	return a, nil
}

func parseIDList(s string) ([]int, error) {
	var ids []int
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := strconv.Atoi(part)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("bad node id %q", part)
		}
		ids = append(ids, n)
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("empty node list")
	}
	return ids, nil
}

// Chaos generates a deterministic fault schedule for a seed.
func Chaos(nodes int, ticks int64, seed int64) []NemesisAction {
	rng := rand.New(rand.NewSource(seed ^ 0x5bf03635))
	var out []NemesisAction
	add := func(a NemesisAction) { out = append(out, a) }

	early := ticks / 6
	if early < 20 {
		early = 20
	}
	// A crash and restart to exercise recovery.
	crashNode := 1 + rng.Intn(nodes)
	crashAt := early + rng.Int63n(early)
	add(NemesisAction{Time: crashAt, Action: "crash", Node: crashNode})
	add(NemesisAction{Time: crashAt + int64(10+rng.Intn(30)), Action: "restart", Node: crashNode})

	// A symmetric partition isolating one node.
	iso := 1 + rng.Intn(nodes)
	var others []int
	for i := 1; i <= nodes; i++ {
		if i != iso {
			others = append(others, i)
		}
	}
	pAt := ticks/3 + rng.Int63n(ticks/6+1)
	add(NemesisAction{Time: pAt, Action: "partition", GroupA: []int{iso}, GroupB: others})
	add(NemesisAction{Time: pAt + int64(30+rng.Intn(60)), Action: "heal"})

	// Optionally a one-way partition: group A cannot reach group B.
	if nodes >= 3 && rng.Intn(2) == 0 {
		a := 1 + rng.Intn(nodes)
		var b []int
		for i := 1; i <= nodes; i++ {
			if i != a {
				b = append(b, i)
			}
		}
		at := ticks/2 + rng.Int63n(ticks/5+1)
		add(NemesisAction{Time: at, Action: "partition", GroupA: []int{a}, GroupB: b})
		add(NemesisAction{Time: at + int64(20+rng.Intn(40)), Action: "heal"})
	}

	// Disk stall on a random node.
	if rng.Intn(2) == 0 {
		n := 1 + rng.Intn(nodes)
		at := ticks/4 + rng.Int63n(ticks/4+1)
		add(NemesisAction{Time: at, Action: "disk_stall", Node: n})
		add(NemesisAction{Time: at + int64(5+rng.Intn(15)), Action: "disk_heal", Node: n})
	}

	// Clock skew used by lease-read scenarios.
	if rng.Intn(3) == 0 {
		n := 1 + rng.Intn(nodes)
		add(NemesisAction{Time: ticks / 5, Action: "skew", Node: n, Amount: int64(5 + rng.Intn(20))})
	}

	sort.SliceStable(out, func(i, j int) bool { return out[i].Time < out[j].Time })
	return out
}

// CleanElection is a fault-free schedule used by the first curated scenario.
func CleanElection() []NemesisAction { return nil }

// PartitionedLeader crashes the leader's opponents and partitions one node so
// the remaining minority sees a stuck election, then heals.
func PartitionedLeader(ticks int64) []NemesisAction {
	t := ticks / 5
	return []NemesisAction{
		{Time: t, Action: "partition", GroupA: []int{1}, GroupB: []int{2, 3}},
		{Time: t + ticks/5, Action: "partition", GroupA: []int{1, 2}, GroupB: []int{3}},
		{Time: t + 2*ticks/5, Action: "heal"},
	}
}

// SnapshotCatchup crashes node 3 long enough for the leader to compact its log,
// forcing a chunked InstallSnapshot on restart.
func SnapshotCatchup(ticks int64) []NemesisAction {
	return []NemesisAction{
		{Time: ticks / 6, Action: "crash", Node: 3},
		{Time: ticks * 3 / 5, Action: "restart", Node: 3},
	}
}
