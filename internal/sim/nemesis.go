package sim

import (
	"fmt"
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
	case "crash", "restart", "crash_mid", "bounce", "disk_error", "transfer", "disk_stall", "disk_heal", "add_learner", "remove_learner", "add_voter", "remove_voter":
		if a.Node == 0 {
			return fmt.Sprintf("%s@%d", a.Action, a.Time)
		}
		return fmt.Sprintf("%s(%d)@%d", a.Action, a.Node, a.Time)
	case "reconfig":
		if len(a.GroupB) == 0 {
			return fmt.Sprintf("reconfig(%s)@%d", joinIDs(a.GroupA), a.Time)
		}
		return fmt.Sprintf("reconfig(%s;%s)@%d", joinIDs(a.GroupA), joinIDs(a.GroupB), a.Time)
	case "partition", "oneway":
		return fmt.Sprintf("%s(%s;%s)@%d", a.Action, joinIDs(a.GroupA), joinIDs(a.GroupB), a.Time)
	case "bridge":
		return fmt.Sprintf("bridge(%d)@%d", a.Amount, a.Time)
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
		case "heal", "isolate_leader", "minority_leader", "stuff_leader", "crash_leader",
			"crash_in_joint", "crash_in_snapshot", "split_in_joint",
			"slow_leader", "disk_error_truncate", "leader_with_learners":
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
	case "crash", "restart", "crash_mid", "bounce", "disk_error", "transfer", "disk_stall", "disk_heal", "add_learner", "remove_learner", "add_voter", "remove_voter":
		n, err := strconv.Atoi(strings.TrimSpace(args))
		if err != nil || n <= 0 {
			return a, fmt.Errorf("%s needs a node id", name)
		}
		a.Action = name
		a.Node = n
	case "partition", "oneway", "reconfig":
		groups := strings.Split(args, ";")
		if len(groups) != 2 && !(name == "reconfig" && len(groups) == 1) {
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
	case "bridge":
		n, err := strconv.ParseInt(strings.TrimSpace(args), 10, 64)
		if err != nil || n < 0 || n > 20 {
			return a, fmt.Errorf("bridge needs a number of restarts")
		}
		a.Action = name
		a.Amount = n
	case "skew":
		parts := strings.Split(args, ",")
		if len(parts) != 2 {
			return a, fmt.Errorf("skew needs node,percent")
		}
		n, err1 := strconv.Atoi(strings.TrimSpace(parts[0]))
		amt, err2 := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
		if err1 != nil || err2 != nil || n <= 0 || amt < -90 || amt > 900 {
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
