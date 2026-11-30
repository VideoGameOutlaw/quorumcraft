// Command quorumcraft runs a Raft key-value cluster and a deterministic
// simulator. It has no third-party dependencies.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/VideoGameOutlaw/quorumcraft/internal/debugger"
	"github.com/VideoGameOutlaw/quorumcraft/internal/kv"
	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
	"github.com/VideoGameOutlaw/quorumcraft/internal/server"
	"github.com/VideoGameOutlaw/quorumcraft/internal/sim"
)

const version = "1.0.0"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "serve":
		serve(os.Args[2:])
	case "ctl":
		ctl(os.Args[2:])
	case "sim":
		runSim(os.Args[2:])
	case "version", "--version", "-v":
		fmt.Printf("quorumcraft %s (%s %s/%s)\n", version, runtime.Version(), runtime.GOOS, runtime.GOARCH)
	case "help", "--help", "-h":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `Quorumcraft — Raft consensus, deterministic simulation, visual debugging.

Usage:
  quorumcraft serve  [flags]   Run one node of a real TCP cluster
  quorumcraft ctl    [flags]   Read or write through a node
  quorumcraft sim    [flags]   Run deterministic simulations
  quorumcraft version

serve flags:
  --id N                 node id (default 1)
  --addr host:port       listen address (default 127.0.0.1:7001)
  --peers id=addr,...    every node in the cluster, including this one
  --data DIR             data directory (default ./data-<id>)
  --metrics host:port    Prometheus-style text metrics endpoint
  --learners id,...      nodes that do not vote (same list on every node)

ctl flags:
  --server host:port     any node (followers forward) (default 127.0.0.1:7001)
  --op get|put|cas|delete|scan|watch
  --key K --value V --old V --limit N
  --session N --seq N    client session for exactly-once retries

sim flags:
  --seeds 1..100         seed or inclusive range
  --nodes N --clients N --ticks N
  --nemesis chaos|FILE|SCRIPT
  --planted BUG          plant a bug (see README)
  --workers N
  --trace FILE           write the trace as JSON
  --html FILE            write a single-trace HTML debugger
  --docs DIR             generate the curated page (docs/index.html)
  --coverage             print how often rare states were reached
  --shrink               shrink the first failing seed
  --no-linearize         skip the linearizability check

Examples:
  quorumcraft sim --seeds 1..1000 --nemesis chaos
  quorumcraft sim --seeds 42 --trace out.json --html out.html
  quorumcraft sim --docs docs
`)
}

func serve(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	id := fs.Uint64("id", 1, "node id")
	addr := fs.String("addr", "127.0.0.1:7001", "listen address")
	peers := fs.String("peers", "1=127.0.0.1:7001", "comma-separated id=host:port")
	data := fs.String("data", "", "data directory")
	metrics := fs.String("metrics", "", "metrics listen address")
	learnerIDs := fs.String("learners", "", "comma-separated ids that do not vote; must be the same on every node")
	election := fs.Int("election-ticks", 20, "election timeout in ticks (15ms each)")
	heartbeat := fs.Int("heartbeat-ticks", 5, "heartbeat interval in ticks")
	snap := fs.Int64("snap-entries", 512, "snapshot after this many applied entries")
	fs.Parse(args)

	pid := raft.NodeID(*id)
	if pid == 0 {
		fmt.Fprintln(os.Stderr, "--id must be positive")
		os.Exit(2)
	}
	pm, err := server.PeerMap(strings.Split(*peers, ","))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if _, ok := pm[pid]; !ok {
		fmt.Fprintf(os.Stderr, "--peers must include this node (%d)\n", pid)
		os.Exit(2)
	}
	voters := make([]raft.NodeID, 0, len(pm))
	var learners []raft.NodeID
	isLearner := map[string]bool{}
	for _, f := range strings.Split(*learnerIDs, ",") {
		if f = strings.TrimSpace(f); f != "" {
			isLearner[f] = true
		}
	}
	for pid2 := range pm {
		if isLearner[fmt.Sprint(uint64(pid2))] {
			learners = append(learners, pid2)
		} else {
			voters = append(voters, pid2)
		}
	}
	if len(learners) != len(isLearner) || len(voters) == 0 {
		fmt.Fprintln(os.Stderr, "--learners must name nodes from --peers and leave at least one voter")
		os.Exit(2)
	}
	sort.Slice(voters, func(i, j int) bool { return voters[i] < voters[j] })
	if *data == "" {
		*data = fmt.Sprintf("./data-%d", pid)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	node, err := server.New(server.Config{
		ID: pid, Addr: *addr, Peers: pm, Voters: voters, Learners: learners,
		DataDir: *data, MetricsAddr: *metrics, SnapThreshold: raft.Index(*snap),
		ElectionTick: *election, HeartbeatTick: *heartbeat, Logger: logger,
	})
	if err != nil {
		logger.Error("start failed", "err", err)
		os.Exit(1)
	}
	if err := node.Start(); err != nil {
		logger.Error("listen failed", "err", err)
		os.Exit(1)
	}
	fmt.Printf("quorumcraft node %d listening on %s\n", pid, node.Addr())
	if *metrics != "" {
		fmt.Printf("metrics at http://%s/metrics\n", *metrics)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	fmt.Println("shutting down")
	node.Stop()
}

func ctl(args []string) {
	fs := flag.NewFlagSet("ctl", flag.ExitOnError)
	srv := fs.String("server", "127.0.0.1:7001", "server address")
	op := fs.String("op", "get", "get|put|cas|delete|scan|watch")
	key := fs.String("key", "", "key or prefix")
	value := fs.String("value", "", "value")
	old := fs.String("old", "", "old value for cas")
	limit := fs.Int("limit", 0, "scan limit")
	session := fs.Uint64("session", 0, "client session id (default random)")
	seq := fs.Uint64("seq", 1, "session sequence number")
	fs.Parse(args)

	if *op == "put" && *key == "" {
		fmt.Fprintln(os.Stderr, "--key is required")
		os.Exit(2)
	}
	sid := *session
	if sid == 0 {
		sid = rand.New(rand.NewSource(time.Now().UnixNano())).Uint64() | 1
	}
	cmd := kv.Command{Client: sid, Seq: *seq, Key: *key, Value: *value, Old: *old, Limit: *limit}
	var kind kv.Kind
	switch *op {
	case "get":
		kind = kv.KindGet
	case "put":
		kind = kv.KindPut
	case "cas":
		kind = kv.KindCAS
	case "delete":
		kind = kv.KindDelete
	case "scan":
		kind = kv.KindScan
	case "watch":
		kind = kv.KindWatch
	default:
		fmt.Fprintf(os.Stderr, "unknown op %q\n", *op)
		os.Exit(2)
	}
	cmd.Kind = kind

	c, err := server.Dial(*srv)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer c.Close()

	if kind == kv.KindWatch {
		fmt.Printf("watching %q on %s (ctrl-c to stop)\n", *key, *srv)
		err := c.Watch(cmd, func(r kv.Result) bool {
			for _, p := range r.Pairs {
				fmt.Printf("%s=%s\n", p.Key, p.Value)
			}
			return true
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	deadline := time.Now().Add(6 * time.Second)
	var res kv.Result
	for {
		res, err = c.Do(cmd)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		// Both errors are safe to retry: the session makes the command run once.
		retry := res.Err == server.ErrNotLeader.Error() || res.Err == server.ErrOutcomeUnknown.Error()
		if !retry || time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if res.Err != "" {
		fmt.Fprintf(os.Stderr, "error: %s\n", res.Err)
		os.Exit(1)
	}
	switch kind {
	case kv.KindGet:
		if !res.Found {
			fmt.Println("(not found)")
		} else {
			fmt.Println(res.Value)
		}
	case kv.KindCAS:
		if res.OK {
			fmt.Println("ok")
		} else if res.Found {
			fmt.Printf("failed (current=%s)\n", res.Value)
		} else {
			fmt.Println("failed (key absent)")
		}
	case kv.KindScan:
		for _, p := range res.Pairs {
			fmt.Printf("%s=%s\n", p.Key, p.Value)
		}
	default:
		fmt.Println("ok")
	}
}

func runSim(args []string) {
	fs := flag.NewFlagSet("sim", flag.ExitOnError)
	seeds := fs.String("seeds", "1..100", "seed or inclusive range")
	nodes := fs.Int("nodes", 0, "number of voters (default 3; chaos draws it from the seed)")
	clients := fs.Int("clients", 0, "concurrent clients (default 3; chaos draws it from the seed)")
	ticks := fs.Int64("ticks", 400, "ticks per run, before the calm phase of a chaos run")
	coverage := fs.Bool("coverage", false, "print how often rare states were reached")
	workers := fs.Int("workers", runtime.NumCPU(), "parallel workers")
	nemesis := fs.String("nemesis", "", "chaos, a script file, or inline script")
	planted := fs.String("planted", "", "plant a bug (see README)")
	tracePath := fs.String("trace", "", "write trace JSON")
	htmlPath := fs.String("html", "", "write single-trace HTML")
	docsDir := fs.String("docs", "", "write curated docs/index.html")
	shrink := fs.Bool("shrink", true, "shrink the first failure (default true)")
	noLin := fs.Bool("no-linearize", false, "skip linearizability")
	drop := fs.Int("drop", 5, "message drop percent")
	dup := fs.Int("dup", 5, "message duplicate percent")
	maxDelay := fs.Int("max-delay", 4, "maximum message delay in ticks")
	lease := fs.Bool("lease-reads", false, "use lease reads")
	fs.Parse(args)
	given := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { given[f.Name] = true })

	if *docsDir != "" {
		if err := os.MkdirAll(*docsDir, 0o755); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		traces := sim.BuildScenarios()
		path := filepath.Join(*docsDir, "index.html")
		if err := debugger.WritePage(path, traces); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Printf("wrote %s (%d scenarios)\n", path, len(traces))
		return
	}

	if *htmlPath != "" && *tracePath == "" {
		fmt.Fprintln(os.Stderr, "--html needs --trace")
		os.Exit(2)
	}
	seedList, err := parseSeeds(*seeds)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if *planted != "" && *planted != "none" {
		if !contains(sim.BugNames, *planted) {
			fmt.Fprintf(os.Stderr, "unknown planted bug %q\n", *planted)
			os.Exit(2)
		}
	}
	base := sim.Config{
		Nodes: *nodes, Clients: *clients, Ticks: *ticks,
		DropRate: *drop, DupRate: *dup, MaxDelay: *maxDelay,
		Bug: *planted, LeaseRead: *lease, LeaseSkew: 3,
	}
	if base.Bug == "none" {
		base.Bug = ""
	}
	// A chaos run draws everything from its seed; explicit flags override.
	configFor := func(seed int64) sim.Config {
		if *nemesis != "chaos" {
			cfg := base
			cfg.Seed = seed
			return cfg
		}
		cfg := sim.ChaosConfig(seed)
		cfg.Bug = base.Bug
		cfg.Ticks = *ticks
		if *nodes > 0 {
			cfg.Nodes = *nodes
		}
		if *clients > 0 {
			cfg.Clients = *clients
		}
		if given["drop"] {
			cfg.DropRate = *drop
		}
		if given["dup"] {
			cfg.DupRate = *dup
		}
		if given["max-delay"] {
			cfg.MaxDelay = *maxDelay
		}
		if given["lease-reads"] {
			cfg.LeaseRead = *lease
		}
		cfg.Nemesis = sim.Chaos(cfg.Nodes, cfg.Spare, cfg.Ticks, seed)
		return cfg
	}
	if *nemesis != "" {
		if *nemesis == "chaos" {
			// generated per seed below
		} else if b, err := os.ReadFile(*nemesis); err == nil {
			actions, err := sim.ParseNemesis(string(b))
			if err != nil {
				fmt.Fprintln(os.Stderr, "nemesis:", err)
				os.Exit(2)
			}
			base.Nemesis = actions
		} else {
			actions, err := sim.ParseNemesis(*nemesis)
			if err != nil {
				fmt.Fprintln(os.Stderr, "nemesis:", err)
				os.Exit(2)
			}
			base.Nemesis = actions
		}
	}

	if *tracePath != "" {
		if len(seedList) != 1 {
			fmt.Fprintln(os.Stderr, "--trace needs exactly one seed")
			os.Exit(2)
		}
		cfg := configFor(seedList[0])
		cfg.Trace = true
		cfg.Name = fmt.Sprintf("seed %d", cfg.Seed)
		s := sim.New(cfg)
		s.Run()
		errs := s.Check()
		tr := *s.Trace()
		for _, e := range errs[len(s.Errors()):] { // the trace has the others
			tr.Violations = append(tr.Violations, e.Error())
		}
		tr.DefaultTick = cfg.Ticks * 3 / 5
		if err := sim.SaveTrace(&tr, *tracePath); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Printf("wrote %s\n", *tracePath)
		if *htmlPath != "" {
			if err := debugger.WriteTrace(*htmlPath, tr); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			fmt.Printf("wrote %s\n", *htmlPath)
		}
		if len(errs) > 0 {
			for _, e := range errs {
				fmt.Println("violation:", e)
			}
			if *shrink {
				if sc, ok := sim.Shrink(cfg); ok {
					fmt.Printf("shrunk: seed=%d ticks=%d clients=%d\n%s", sc.Seed, sc.Ticks, sc.Clients, indent(sc.Script(), "  "))
				}
			}
			os.Exit(1)
		}
		return
	}

	if *workers < 1 {
		*workers = 1
	}
	start := time.Now()
	type result struct {
		seed int64
		errs []error
		sc   *sim.Scenario
	}
	jobs := make(chan int64)
	results := make(chan result, 64)
	var wg sync.WaitGroup
	var covMu sync.Mutex
	cov := sim.Coverage{}
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seed := range jobs {
				cfg := configFor(seed)
				s := sim.New(cfg)
				s.Run()
				errs := s.Check()
				if *coverage {
					covMu.Lock()
					cov.Add(s.Coverage())
					covMu.Unlock()
				}
				if *noLin {
					errs = invariantsOnly(errs)
				}
				var sc *sim.Scenario
				if len(errs) > 0 && *shrink {
					if shrunk, ok := sim.Shrink(cfg); ok {
						sc = shrunk
					}
				}
				results <- result{seed: seed, errs: errs, sc: sc}
			}
		}()
	}
	go func() {
		for _, seed := range seedList {
			jobs <- seed
		}
		close(jobs)
		wg.Wait()
		close(results)
	}()

	passed := 0
	var all []result
	for r := range results {
		if len(r.errs) > 0 {
			all = append(all, r)
		} else {
			passed++
		}
	}
	sort.Slice(all, func(i, j int) bool { return all[i].seed < all[j].seed })
	failures := 0
	for _, r := range all {
		if len(r.errs) == 0 {
			continue
		}
		failures++
		fmt.Printf("seed %d:\n", r.seed)
		for _, e := range r.errs {
			fmt.Printf("  %v\n", e)
		}
		if r.sc != nil {
			fmt.Printf("  shrunk: seed=%d ticks=%d clients=%d\n", r.sc.Seed, r.sc.Ticks, r.sc.Clients)
			fmt.Printf("  nemesis:\n%s", indent(r.sc.Script(), "    "))
		}
	}
	elapsed := time.Since(start).Round(time.Millisecond)
	fmt.Printf("\n%d seeds: %d passed, %d failed in %s\n", passed+failures, passed, failures, elapsed)
	if *coverage {
		fmt.Print(cov.Table())
	}
	if failures > 0 {
		os.Exit(1)
	}
}

func invariantsOnly(errs []error) []error {
	var out []error
	for _, e := range errs {
		if !strings.Contains(e.Error(), "linearizability") {
			out = append(out, e)
		}
	}
	return out
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

func indent(s, prefix string) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	for i := range lines {
		lines[i] = prefix + lines[i]
	}
	if len(lines) == 1 && lines[0] == prefix {
		return ""
	}
	return strings.Join(lines, "\n") + "\n"
}

func parseSeeds(s string) ([]int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, fmt.Errorf("empty seed range")
	}
	if strings.Contains(s, "..") {
		parts := strings.Split(s, "..")
		if len(parts) != 2 {
			return nil, fmt.Errorf("bad seed range %q", s)
		}
		var lo, hi int64
		if _, err := fmt.Sscanf(strings.TrimSpace(parts[0]), "%d", &lo); err != nil {
			return nil, fmt.Errorf("bad seed range %q", s)
		}
		if _, err := fmt.Sscanf(strings.TrimSpace(parts[1]), "%d", &hi); err != nil {
			return nil, fmt.Errorf("bad seed range %q", s)
		}
		if lo < 1 || hi < lo || hi-lo > 1_000_000 {
			return nil, fmt.Errorf("bad seed range %q", s)
		}
		out := make([]int64, 0, hi-lo+1)
		for i := lo; i <= hi; i++ {
			out = append(out, i)
		}
		return out, nil
	}
	var v int64
	if _, err := fmt.Sscanf(s, "%d", &v); err != nil || v < 1 {
		return nil, fmt.Errorf("bad seed %q", s)
	}
	return []int64{v}, nil
}
