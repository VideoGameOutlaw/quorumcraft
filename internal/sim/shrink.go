package sim

import (
	"fmt"
	"strings"
)

// Scenario is a self-contained, replayable simulation configuration produced by
// shrinking.
type Scenario struct {
	Seed      int64           `json:"seed"`
	Nodes     int             `json:"nodes"`
	Clients   int             `json:"clients"`
	Ticks     int64           `json:"ticks"`
	Nemesis   []NemesisAction `json:"nemesis"`
	Bug       string          `json:"bug,omitempty"`
	Violation string          `json:"violation"`

	base Config
}

// Script renders the nemesis as the textual script language.
func (s Scenario) Script() string {
	var b strings.Builder
	for _, a := range s.Nemesis {
		fmt.Fprintln(&b, a.String())
	}
	return b.String()
}

// Config returns the run this scenario describes.
func (s Scenario) Config() Config {
	cfg := s.base
	cfg.Seed, cfg.Nodes, cfg.Clients, cfg.Ticks, cfg.Bug = s.Seed, s.Nodes, s.Clients, s.Ticks, s.Bug
	cfg.Nemesis = s.Nemesis
	cfg.Trace = false
	return cfg
}

// Fails reports whether the scenario reproduces a failure.
func (s Scenario) Fails() bool { return len(s.run()) > 0 }

func (s Scenario) run() []error {
	sim := New(s.Config())
	sim.Run()
	return sim.Check()
}

// Shrink takes a failing configuration and greedily minimises the nemesis
// script, tick count and client count while preserving the failure. The result
// is deterministic and replays exactly.
func Shrink(cfg Config) (*Scenario, bool) {
	cfg = cfg.withDefaults()
	s := Scenario{
		Seed: cfg.Seed, Nodes: cfg.Nodes, Clients: cfg.Clients, Ticks: cfg.Ticks,
		Nemesis: cfg.Nemesis, Bug: cfg.Bug, base: cfg,
	}
	errs := s.run()
	if len(errs) == 0 {
		return nil, false
	}
	s.Violation = errs[0].Error()

	// Delta-debug the nemesis list: repeatedly try to drop one action.
	changed := true
	for changed {
		changed = false
		for i := 0; i < len(s.Nemesis); i++ {
			cand := append([]NemesisAction(nil), s.Nemesis[:i]...)
			cand = append(cand, s.Nemesis[i+1:]...)
			trial := s
			trial.Nemesis = cand
			if trial.Fails() {
				s = trial
				changed = true
				break
			}
		}
	}

	// Shrink the tick count with a binary search on the last failing tick.
	lo, hi := int64(1), s.Ticks
	for lo < hi {
		mid := (lo + hi) / 2
		trial := s
		trial.Ticks = mid
		if trial.Fails() {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	// Failing is not strictly monotonic in the length of the run, so keep the
	// result of the search only if it reproduces.
	shorter := s
	shorter.Ticks = lo
	if shorter.Fails() {
		s = shorter
	}

	// Shrink client count.
	for n := 1; n < s.Clients; n++ {
		trial := s
		trial.Clients = n
		if trial.Fails() {
			s.Clients = n
			break
		}
	}
	s.Violation = s.run()[0].Error()
	return &s, true
}
