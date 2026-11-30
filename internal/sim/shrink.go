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
}

// Script renders the nemesis as the textual script language.
func (s Scenario) Script() string {
	var b strings.Builder
	for _, a := range s.Nemesis {
		fmt.Fprintln(&b, a.String())
	}
	return b.String()
}

// Fails reports whether the scenario reproduces a failure.
func (s Scenario) Fails() bool {
	cfg := Config{
		Seed: s.Seed, Nodes: s.Nodes, Clients: s.Clients, Ticks: s.Ticks,
		Nemesis:  append([]NemesisAction(nil), s.Nemesis...),
		Bug:      s.Bug,
		DropRate: 5, DupRate: 5, MaxDelay: 4, SnapEvery: 40,
	}
	sim := New(cfg)
	sim.Run()
	return len(sim.Check()) > 0
}

func (s Scenario) run() []error {
	cfg := Config{
		Seed: s.Seed, Nodes: s.Nodes, Clients: s.Clients, Ticks: s.Ticks,
		Nemesis:  append([]NemesisAction(nil), s.Nemesis...),
		Bug:      s.Bug,
		DropRate: 5, DupRate: 5, MaxDelay: 4, SnapEvery: 40,
	}
	sim := New(cfg)
	sim.Run()
	return sim.Check()
}

// Shrink takes a failing configuration and greedily minimises the nemesis
// script, tick count and client count while preserving the failure. The result
// is deterministic and replays exactly.
func Shrink(cfg Config) (*Scenario, bool) {
	base := Config{
		Seed: cfg.Seed, Nodes: cfg.Nodes, Clients: cfg.Clients, Ticks: cfg.Ticks,
		Nemesis:  append([]NemesisAction(nil), cfg.Nemesis...),
		Bug:      cfg.Bug,
		DropRate: cfg.DropRate, DupRate: cfg.DupRate,
		MinDelay: cfg.MinDelay, MaxDelay: cfg.MaxDelay, SnapEvery: cfg.SnapEvery,
	}
	if base.Clients == 0 {
		base.Clients = 3
	}
	if base.DropRate == 0 {
		base.DropRate = 5
	}
	if base.DupRate == 0 {
		base.DupRate = 5
	}
	if base.MaxDelay == 0 {
		base.MaxDelay = 4
	}
	if base.SnapEvery == 0 {
		base.SnapEvery = 40
	}
	s := Scenario{
		Seed: base.Seed, Nodes: base.Nodes, Clients: base.Clients, Ticks: base.Ticks,
		Nemesis: base.Nemesis, Bug: base.Bug,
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
	if !s.Fails() {
		// Should not happen, but avoid returning a non-reproducing scenario.
		return &s, true
	}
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
	s.Ticks = lo

	// Shrink client count.
	for n := 1; n < s.Clients; n++ {
		trial := s
		trial.Clients = n
		if trial.Fails() {
			s.Clients = n
			break
		}
	}
	return &s, true
}
