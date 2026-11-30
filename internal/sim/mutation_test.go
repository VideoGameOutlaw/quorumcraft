package sim

import (
	"reflect"
	"runtime"
	"sync"
	"testing"
)

// mutationHorizon bounds the search. Every planted bug has to be found by the
// same chaos runs the correct code passes, with no tailored schedule.
const mutationHorizon = 1500

func mutationConfig(bug string, seed int64) Config {
	cfg := ChaosConfig(seed)
	cfg.Bug = bug
	return cfg
}

// firstFailure runs seeds 1..limit in parallel and returns the lowest one that
// fails, with its first error.
func firstFailure(limit int64, config func(seed int64) Config) (int64, error) {
	return firstFailureObserved(limit, config, func(*Simulator) {})
}

func firstFailureObserved(limit int64, config func(seed int64) Config, observe func(*Simulator)) (int64, error) {
	var mu sync.Mutex
	var wg sync.WaitGroup
	next, best := int64(1), limit+1
	var bestErr error
	for w := 0; w < runtime.GOMAXPROCS(0); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				mu.Lock()
				seed := next
				next++
				stop := seed > limit || seed > best
				mu.Unlock()
				if stop {
					return
				}
				s := New(config(seed))
				s.Run()
				observe(s)
				if errs := s.Check(); len(errs) > 0 {
					mu.Lock()
					if seed < best {
						best, bestErr = seed, errs[0]
					}
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if bestErr == nil {
		return 0, nil
	}
	return best, bestErr
}

// TestMutationDetection is the test of the tests: every planted bug must be
// rejected within a bounded number of seeds. The seeds and the violations are
// logged so that the table in the README comes from a real run.
func TestMutationDetection(t *testing.T) {
	if raceEnabled {
		t.Skip("single-threaded per seed; run without -race")
	}
	for _, bug := range BugNames {
		t.Run(bug, func(t *testing.T) {
			seed, err := firstFailure(mutationHorizon, func(seed int64) Config { return mutationConfig(bug, seed) })
			if err == nil {
				t.Fatalf("not detected within %d seeds", mutationHorizon)
			}
			t.Logf("| %s | %d | %.110s |", bug, seed, err)
		})
	}
}

func TestDeterminism(t *testing.T) {
	for _, cfg := range []Config{ChaosConfig(99), ChaosConfig(7), mutationConfig("commit-no-quorum", 1)} {
		cfg.Trace = true
		a, b := New(cfg), New(cfg)
		a.Run()
		b.Run()
		if !reflect.DeepEqual(a.History(), b.History()) {
			t.Fatalf("identical seeds produced different histories (seed %d)", cfg.Seed)
		}
		if !reflect.DeepEqual(a.Trace(), b.Trace()) {
			t.Fatalf("identical seeds produced different traces (seed %d)", cfg.Seed)
		}
		if !reflect.DeepEqual(a.Check(), b.Check()) {
			t.Fatalf("identical seeds produced different check results (seed %d)", cfg.Seed)
		}
	}
}
