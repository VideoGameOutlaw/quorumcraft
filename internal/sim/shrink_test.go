package sim

import "testing"

func TestShrinkKeepsFailureAndShrinks(t *testing.T) {
	cfg := mutationConfig("wrong-conflict", 5)
	sc, ok := Shrink(cfg)
	if !ok {
		t.Fatal("expected a reproducible failure")
	}
	if !sc.Fails() {
		t.Fatalf("shrunk scenario does not reproduce: %s", sc.Script())
	}
	if sc.Ticks > cfg.Ticks {
		t.Fatalf("shrink grew ticks: %d", sc.Ticks)
	}
	if len(sc.Nemesis) > len(cfg.Nemesis) {
		t.Fatalf("shrink grew nemesis")
	}
	t.Logf("shrunk to ticks=%d clients=%d nemesis=%d script=%q violation=%s",
		sc.Ticks, sc.Clients, len(sc.Nemesis), sc.Script(), sc.Violation)
}
