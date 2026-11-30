package sim

import (
	"fmt"
	"sort"
	"strings"
)

// Coverage counts how often a run reached states that random testing easily
// misses. A test that never reaches a state proves nothing about it.
type Coverage map[string]int

// Add accumulates another run. Keys ending in " (runs)" count runs, not events.
func (c Coverage) Add(o Coverage) {
	for k, v := range o {
		c[k] += v
		c[k+" (runs)"]++
	}
}

// Table renders event and run counts.
func (c Coverage) Table() string {
	var keys []string
	for k := range c {
		if !strings.HasSuffix(k, " (runs)") {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "%-44s %9d events in %7d runs\n", k, c[k], c[k+" (runs)"])
	}
	return b.String()
}

// RareStates are the counters that a soak must not leave at zero.
var RareStates = []string{
	"bridged partition",
	"crash between effects",
	"crash in joint configuration",
	"crash while receiving a snapshot",
	"deposed leader not yet aware",
	"duplicate answered from the session",
	"election won by a lone voter",
	"election won in joint configuration",
	"joint configuration proposed",
	"leader crash in joint configuration",
	"leadership transfer: stale message",
	"leadership transfer: target told to campaign",
	"learner promoted",
	"lease read refused",
	"lease read served",
	"log suffix truncated",
	"partition in joint configuration",
	"read index confirmed",
	"power loss",
	"storage error",
	"storage error while truncating",
	"snapshot installed",
	"snapshot offered to a longer log",
	"snapshot transfer moved back",
	"stale snapshot chunk",
	"vote request refused for a live leader",
}
