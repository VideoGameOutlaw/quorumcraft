//go:build race

package sim

// raceEnabled shortens the soak when the race detector is active. The full
// multi-thousand-seed soak still runs in normal test builds and in CI; the race
// build uses a smaller sample so the package stays within Go's default timeout.
const raceEnabled = true
