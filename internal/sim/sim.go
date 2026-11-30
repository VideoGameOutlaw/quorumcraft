package sim

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"sort"

	"github.com/VideoGameOutlaw/quorumcraft/internal/checker"
	"github.com/VideoGameOutlaw/quorumcraft/internal/kv"
	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
)

// Config describes a deterministic simulation run.
type Config struct {
	Nodes     int
	Spare     int // extra non-voting nodes that membership churn can add
	Ticks     int64
	Seed      int64
	Options   raft.Options
	Nemesis   []NemesisAction
	Clients   int
	Retry     int64
	MinDelay  int
	MaxDelay  int
	DropRate  int // percent
	DupRate   int // percent
	SnapEvery raft.Index
	LeaseRead bool
	LeaseSkew int
	Trace     bool
	Name      string
	Desc      string
	Bug       string
}

func (c Config) withDefaults() Config {
	if c.Nodes <= 0 {
		c.Nodes = 3
	}
	if c.Ticks <= 0 {
		c.Ticks = 300
	}
	if c.Clients <= 0 {
		c.Clients = 3
	}
	if c.Retry <= 0 {
		c.Retry = 20
	}
	if c.MinDelay <= 0 {
		c.MinDelay = 1
	}
	if c.MaxDelay < c.MinDelay {
		c.MaxDelay = c.MinDelay + 2
	}
	if c.MaxDelay > 6 {
		c.MaxDelay = 6
	}
	if c.SnapEvery <= 0 {
		c.SnapEvery = 60
	}
	if c.Options.ElectionTick == 0 {
		c.Options.ElectionTick = 10
	}
	if c.Options.HeartbeatTick == 0 {
		c.Options.HeartbeatTick = 3
	}
	if c.Options.MaxBatch == 0 {
		c.Options.MaxBatch = 8
	}
	if c.Options.SnapshotChunk == 0 {
		c.Options.SnapshotChunk = 48
	}
	return c
}

type durable struct {
	hard     raft.HardState
	entries  []raft.Entry
	base     raft.Index
	baseTerm raft.Term
	snap     raft.Snapshot
	applied  raft.Index
	cfg      raft.Membership
}

func (d *durable) append(from raft.Index, entries []raft.Entry) {
	if len(entries) == 0 {
		return
	}
	last := d.base + raft.Index(len(d.entries))
	if from > last+1 {
		// Gap: ignore, storage would reject this write.
		return
	}
	if from <= last {
		cut := from - d.base - 1
		if cut < 0 {
			cut = 0
		}
		d.entries = d.entries[:cut]
	}
	d.entries = append(d.entries, entries...)
}

func (d *durable) compact(idx raft.Index, term raft.Term) {
	if idx <= d.base {
		return
	}
	if idx >= d.base+raft.Index(len(d.entries)) {
		d.base = idx
		d.baseTerm = term
		d.entries = nil
		return
	}
	drop := int(idx - d.base)
	d.entries = append([]raft.Entry(nil), d.entries[drop:]...)
	d.base = idx
	d.baseTerm = term
}

func (d *durable) truncate(from raft.Index) {
	if from <= d.base {
		d.entries = nil
		return
	}
	keep := int(from - d.base - 1)
	if keep < len(d.entries) {
		d.entries = d.entries[:keep]
	}
}

type node struct {
	id           raft.NodeID
	r            *raft.Raft
	alive        bool
	learner      bool
	spare        bool
	cfg          raft.Membership
	store        *kv.Store
	dur          durable
	restarts     int
	skew         int64
	stallUntil   int64
	stalling     bool
	prevApplied  raft.Index
	prevCommit   raft.Index
	lastLogIndex raft.Index
}

type inflight struct {
	deliver int64
	seq     int64
	from    raft.NodeID
	to      raft.NodeID
	msg     raft.Message
}

type partitionState struct {
	active bool
	oneWay bool
	a, b   []int
}

type clientOp struct {
	client   int
	seq      uint64
	cmd      kv.Command
	invoke   int64
	lastTry  int64
	leader   raft.NodeID
	readID   uint64
	readNode raft.NodeID
	readIdx  raft.Index
	waitRead bool
	done     bool
	res      kv.Result
}

type clientState struct {
	id     int
	seq    uint64
	nextAt int64
	out    *clientOp
	keyVal map[string]string
}

// Simulator runs a deterministic Raft simulation.
type Simulator struct {
	cfg       Config
	rng       *rand.Rand
	clock     int64
	nodes     map[raft.NodeID]*node
	net       []inflight
	seq       int64
	part      partitionState
	clients   []*clientState
	ops       []*clientOp
	history   []checker.Op
	trace     *Trace
	inv       invariants
	errs      []error
	lastFault int64
}

// New constructs a simulator. It does not run it.
func New(cfg Config) *Simulator {
	cfg = cfg.withDefaults()
	cfg = bugOptions(cfg)
	rng := rand.New(rand.NewSource(cfg.Seed))
	s := &Simulator{
		cfg:   cfg,
		rng:   rng,
		nodes: map[raft.NodeID]*node{},
		inv:   newInvariants(),
	}
	s.trace = &Trace{Name: cfg.Name, Description: cfg.Desc, Seed: cfg.Seed}
	voters := make([]raft.NodeID, cfg.Nodes)
	for i := 0; i < cfg.Nodes; i++ {
		voters[i] = raft.NodeID(i + 1)
	}
	for i := 0; i < cfg.Nodes+cfg.Spare; i++ {
		id := raft.NodeID(i + 1)
		isSpare := i >= cfg.Nodes
		mem := raft.Membership{Voters: append([]raft.NodeID(nil), voters...)}
		if isSpare {
			mem = raft.Membership{Voters: append([]raft.NodeID(nil), voters...), Learners: []raft.NodeID{id}}
		}
		st := kv.New()
		if cfg.Bug == "skip-session-dedupe" {
			st.DisableDedupe()
		}
		n := &node{id: id, alive: true, learner: isSpare, spare: isSpare, cfg: mem, store: st}
		n.dur.cfg = mem
		n.r = raft.New(id, mem, cfg.Options, rand.New(rand.NewSource(cfg.Seed*7919+int64(id)*104729)))
		s.nodes[id] = n
		s.trace.Nodes = append(s.trace.Nodes, NodeInfo{ID: int(id), Learner: isSpare})
	}
	for i := 0; i < cfg.Clients; i++ {
		s.clients = append(s.clients, &clientState{id: i, keyVal: map[string]string{}, nextAt: int64(5 + i*3)})
	}
	return s
}

// NewSeeded is a convenience constructor.
func NewSeeded(seed int64, nodes int) *Simulator {
	return New(Config{Seed: seed, Nodes: nodes})
}

// Time returns the current logical tick.
func (s *Simulator) Time() int64 { return s.clock }

// Trace returns the recorded trace.
func (s *Simulator) Trace() *Trace { return s.trace }

// History returns the client history observed so far.
func (s *Simulator) History() checker.History { return checker.History{Ops: s.history} }

// Errors returns invariant violations found so far.
func (s *Simulator) Errors() []error { return s.errs }

func (s *Simulator) addErr(err error) {
	if err == nil {
		return
	}
	s.errs = append(s.errs, err)
	if s.trace != nil && len(s.trace.Violations) < 20 {
		s.trace.Violations = append(s.trace.Violations, err.Error())
	}
}

// Run executes the whole simulation and returns the trace.
func (s *Simulator) Run() *Trace {
	for s.clock < s.cfg.Ticks {
		s.Step()
	}
	s.finish()
	return s.trace
}

// Step advances the simulation by one tick.
func (s *Simulator) Step() {
	s.clock++
	s.processNemesis()
	s.deliver()
	s.tickNodes()
	s.advanceClients()
	s.maybeSnapshots()
	s.recordFrame()
	s.checkStep()
}

// maybeSnapshots compacts logs once they grow past SnapEvery entries. This is
// what forces the leader to fall back to chunked InstallSnapshot for a follower
// that has been down for a long time.
func (s *Simulator) maybeSnapshots() {
	for _, n := range s.nodes {
		if !n.alive {
			continue
		}
		applied := n.r.AppliedIndex()
		if applied == 0 || applied-n.r.Log().BaseIndex() < s.cfg.SnapEvery {
			continue
		}
		eff := n.r.CreateSnapshot(applied, n.store.Snapshot())
		s.process(n, eff)
	}
}

func (s *Simulator) processNemesis() {
	for len(s.cfg.Nemesis) > 0 && s.cfg.Nemesis[0].Time <= s.clock {
		a := s.cfg.Nemesis[0]
		s.cfg.Nemesis = s.cfg.Nemesis[1:]
		s.applyNemesis(a)
	}
}

func (s *Simulator) applyNemesis(a NemesisAction) {
	switch a.Action {
	case "crash":
		if n := s.nodes[raft.NodeID(a.Node)]; n != nil && n.alive {
			n.alive = false
			s.fault(a, "crash", a.Node)
		}
	case "restart":
		if n := s.nodes[raft.NodeID(a.Node)]; n != nil && !n.alive {
			s.restart(n)
			s.fault(a, "restart", a.Node)
		}
	case "partition":
		s.part = partitionState{active: true, a: a.GroupA, b: a.GroupB}
		s.fault(a, "partition", 0)
	case "isolate_leader":
		if l := s.findLeader(); l != nil {
			var rest []int
			for id := range s.nodes {
				if id != l.id && !s.nodes[id].learner {
					rest = append(rest, int(id))
				}
			}
			sort.Ints(rest)
			s.part = partitionState{active: true, a: []int{int(l.id)}, b: rest}
			s.fault(NemesisAction{Action: "partition", GroupA: []int{int(l.id)}, GroupB: rest}, "partition", int(l.id))
		}
	case "minority_leader":
		// Put the current leader and one other voter on the wrong side of a
		// partition: a majority remains on the other side.
		if l := s.findLeader(); l != nil {
			var voters []int
			for id := range s.nodes {
				if id != l.id && !s.nodes[id].learner {
					voters = append(voters, int(id))
				}
			}
			sort.Ints(voters)
			other := 0
			if len(voters) > 0 {
				other = voters[0]
			}
			var rest []int
			for _, id := range voters {
				if id != other {
					rest = append(rest, id)
				}
			}
			groupA := []int{int(l.id)}
			if other != 0 {
				groupA = append(groupA, other)
			}
			s.part = partitionState{active: true, a: groupA, b: rest}
			s.fault(NemesisAction{Action: "partition", GroupA: groupA, GroupB: rest}, "partition", int(l.id))
		}
	case "stuff_leader":
		// Append entries to the current leader that cannot commit while it is
		// isolated. This makes uncommitted-tail truncation visible in the trace.
		if l := s.findLeader(); l != nil {
			for i := 0; i < 3; i++ {
				cmd := kv.Command{
					Client: 999, Seq: uint64(s.clock)*10 + uint64(i),
					Kind: kv.KindPut, Key: "phantom", Value: fmt.Sprintf("x%d", i),
				}
				s.process(l, l.r.Propose(cmd.Encode()))
			}
			s.fault(a, "stuff", int(l.id))
		}
	case "oneway":
		s.part = partitionState{active: true, oneWay: true, a: a.GroupA, b: a.GroupB}
		s.fault(a, "partition", 0)
	case "heal":
		s.part = partitionState{}
		s.fault(a, "heal", 0)
	case "disk_stall":
		if n := s.nodes[raft.NodeID(a.Node)]; n != nil {
			n.stalling = true
			n.stallUntil = s.clock + 40
			n.alive = false
			s.fault(a, "disk_stall", a.Node)
		}
	case "disk_heal":
		if n := s.nodes[raft.NodeID(a.Node)]; n != nil && n.stalling {
			n.stalling = false
			s.restart(n)
			s.fault(a, "disk_heal", a.Node)
		}
	case "skew":
		if n := s.nodes[raft.NodeID(a.Node)]; n != nil {
			n.skew = a.Amount
			s.fault(a, "skew", a.Node)
		}
	case "add_learner", "add_voter":
		s.membership(a, true)
	case "remove_learner", "remove_voter":
		s.membership(a, false)
	}
}

func (s *Simulator) fault(a NemesisAction, kind string, id int) {
	s.lastFault = s.clock
	if s.trace == nil {
		return
	}
	s.trace.Faults = append(s.trace.Faults, FaultEvent{T: s.clock, Kind: kind, Node: id, Nodes: append(append([]int{}, a.GroupA...), a.GroupB...)})
}

func (s *Simulator) membership(a NemesisAction, _ bool) {
	target := s.nodes[raft.NodeID(a.Node)]
	if target == nil {
		return
	}
	leader := s.findLeader()
	if leader == nil {
		return
	}
	mem := leader.r.Membership()
	isVoter := func(id raft.NodeID) bool {
		for _, x := range mem.Voters {
			if x == id {
				return true
			}
		}
		return false
	}
	isLearner := func(id raft.NodeID) bool {
		for _, x := range mem.Learners {
			if x == id {
				return true
			}
		}
		return false
	}
	voter := isVoter(target.id)
	learner := isLearner(target.id)

	switch a.Action {
	case "add_learner":
		if learner {
			return
		}
		// Demote if necessary.
		mem.Voters = withoutID(mem.Voters, target.id)
		mem.Learners = append(mem.Learners, target.id)
	case "add_voter":
		if voter {
			return
		}
		mem.Learners = withoutID(mem.Learners, target.id)
		mem.Voters = append(mem.Voters, target.id)
	case "remove_learner":
		if !learner {
			return
		}
		mem.Learners = withoutID(mem.Learners, target.id)
	case "remove_voter":
		if !voter {
			return
		}
		// Demote rather than drop: it keeps the cluster size stable while still
		// exercising the joint configuration.
		mem.Voters = withoutID(mem.Voters, target.id)
		mem.Learners = append(mem.Learners, target.id)
	default:
		return
	}
	mem.Voters = uniqSorted(mem.Voters)
	mem.Learners = uniqSorted(mem.Learners)
	if len(mem.Voters) == 0 {
		return
	}
	eff := leader.r.ProposeConfChange(mem)
	s.process(leader, eff)
}

func withoutID(ids []raft.NodeID, id raft.NodeID) []raft.NodeID {
	out := ids[:0]
	for _, x := range ids {
		if x != id {
			out = append(out, x)
		}
	}
	return out
}

func uniqSorted(ids []raft.NodeID) []raft.NodeID {
	seen := map[raft.NodeID]bool{}
	var out []raft.NodeID
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (s *Simulator) restart(n *node) {
	n.alive = true
	n.restarts++
	n.store = kv.New()
	snap := n.dur.snap
	if len(snap.Data) > 0 {
		if err := n.store.Restore(snap.Data); err != nil {
			s.addErr(fmt.Errorf("node %d: corrupt snapshot: %w", n.id, err))
		}
	}
	for idx := snap.Index + 1; idx <= n.dur.applied; idx++ {
		if e, ok := entryAt(n.dur, idx); ok && e.Type == raft.EntryNormal {
			cmd, err := kv.DecodeCommand(e.Data)
			if err == nil {
				n.store.Apply(cmd)
			}
		}
	}
	cfg := n.dur.cfg
	if len(cfg.Voters) == 0 {
		cfg = n.cfg
	}
	n.cfg = cfg
	rng := rand.New(rand.NewSource(s.cfg.Seed*131 + int64(n.id)*977 + int64(n.restarts)*13))
	n.r = raft.Restore(n.id, cfg, s.cfg.Options, rng, n.dur.hard, n.dur.entries, n.dur.base, n.dur.baseTerm, n.dur.applied)
	if n.dur.snap.Index != 0 {
		n.r.SetSnapshot(n.dur.snap)
	}
	n.prevApplied = n.dur.applied
	n.prevCommit = n.dur.applied
}

func entryAt(d durable, idx raft.Index) (raft.Entry, bool) {
	if idx <= d.base || idx > d.base+raft.Index(len(d.entries)) {
		return raft.Entry{}, false
	}
	return d.entries[idx-d.base-1], true
}

func (s *Simulator) findLeader() *node {
	// Iterate in id order: map order must never influence a decision that
	// changes the simulated run.
	ids := make([]raft.NodeID, 0, len(s.nodes))
	for id := range s.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		n := s.nodes[id]
		if n.alive && !n.learner && n.r.State() == raft.StateLeader {
			return n
		}
	}
	return nil
}

func (s *Simulator) leaders() []*node {
	var out []*node
	for _, n := range s.nodes {
		if n.alive && n.r.State() == raft.StateLeader {
			out = append(out, n)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
	return out
}

func (s *Simulator) canReach(from, to raft.NodeID) bool {
	if !s.part.active {
		return true
	}
	inA := func(id raft.NodeID) bool { return intIn(s.part.a, int(id)) }
	inB := func(id raft.NodeID) bool { return intIn(s.part.b, int(id)) }
	if inA(from) && inA(to) || inB(from) && inB(to) {
		return true
	}
	if !inA(from) && !inB(from) || !inA(to) && !inB(to) {
		return true
	}
	if s.part.oneWay && inB(from) && inA(to) {
		return true
	}
	return false
}

func intIn(list []int, v int) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func (s *Simulator) enqueue(from, to raft.NodeID, msg raft.Message) {
	if !s.canReach(from, to) {
		s.trace.Messages = append(s.trace.Messages, MsgEvent{T: s.clock, Deliver: s.clock, From: int(from), To: int(to), Kind: msg.Kind.String(), Term: int64(msg.Term), Entries: len(msg.Entries), Dropped: true, Note: "partition"})
		return
	}
	delay := int64(s.cfg.MinDelay + s.rng.Intn(s.cfg.MaxDelay-s.cfg.MinDelay+1))
	if s.rng.Intn(100) < s.cfg.DropRate {
		s.trace.Messages = append(s.trace.Messages, MsgEvent{T: s.clock, Deliver: s.clock, From: int(from), To: int(to), Kind: msg.Kind.String(), Term: int64(msg.Term), Entries: len(msg.Entries), Dropped: true, Note: "drop"})
		return
	}
	s.seq++
	s.net = append(s.net, inflight{deliver: s.clock + delay, seq: s.seq, from: from, to: to, msg: msg})
	s.trace.Messages = append(s.trace.Messages, MsgEvent{T: s.clock, Deliver: s.clock + delay, From: int(from), To: int(to), Kind: msg.Kind.String(), Term: int64(msg.Term), Entries: len(msg.Entries)})
	if s.rng.Intn(100) < s.cfg.DupRate {
		s.seq++
		s.net = append(s.net, inflight{deliver: s.clock + delay + 1, seq: s.seq, from: from, to: to, msg: msg})
		s.trace.Messages = append(s.trace.Messages, MsgEvent{T: s.clock, Deliver: s.clock + delay + 1, From: int(from), To: int(to), Kind: msg.Kind.String(), Term: int64(msg.Term), Entries: len(msg.Entries), Note: "duplicate"})
	}
}

func (s *Simulator) deliver() {
	if len(s.net) == 0 {
		return
	}
	sort.SliceStable(s.net, func(i, j int) bool {
		if s.net[i].deliver != s.net[j].deliver {
			return s.net[i].deliver < s.net[j].deliver
		}
		return s.net[i].seq < s.net[j].seq
	})
	var due []inflight
	var rest []inflight
	for _, m := range s.net {
		if m.deliver <= s.clock {
			due = append(due, m)
		} else {
			rest = append(rest, m)
		}
	}
	s.net = rest
	for _, m := range due {
		n := s.nodes[m.to]
		if n == nil || !n.alive {
			continue
		}
		if m.msg.Kind == raft.MsgVoteResp && m.msg.VoteGrant {
			s.inv.recordGrant(m.msg.Term, m.msg.To, m.msg.From)
		}
		s.checkDisruption(n, m.msg)
		eff := n.r.Step(m.msg)
		s.process(n, eff)
	}
}

// checkDisruption flags the failure mode pre-vote exists to prevent: a healthy
// leader (or a follower still in contact with one) being forced to a higher
// term by a candidate whose log cannot win.
func (s *Simulator) checkDisruption(n *node, m raft.Message) {
	if m.Kind.String() != "Vote" || m.Term <= n.r.Term() {
		return
	}
	if n.r.Log().UpToDate(m.LogIndex, m.LogTerm) {
		return
	}
	healthy := (n.r.State() == raft.StateLeader && n.r.HasQuorum()) ||
		(n.r.State() == raft.StateFollower && n.r.RecentLeaderContact())
	if healthy {
		s.inv.report(s, "disruption: healthy node %d forced to term %d by stale candidate %d", n.id, m.Term, m.From)
	}
}

func (s *Simulator) tickNodes() {
	ids := make([]raft.NodeID, 0, len(s.nodes))
	for id := range s.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		n := s.nodes[id]
		if !n.alive || !n.r.IsVoter(id) && !n.learner {
			continue
		}
		eff := n.r.Tick()
		s.process(n, eff)
	}
}

func (s *Simulator) process(n *node, effects []raft.Effect) {
	for _, e := range effects {
		switch e.Kind {
		case raft.EffectPersistHardState:
			if n.stalling {
				n.alive = false
				return
			}
			n.dur.hard = e.HardState
		case raft.EffectPersistEntries:
			if n.stalling {
				n.alive = false
				return
			}
			n.dur.append(e.From, e.Entries)
		case raft.EffectPersistTruncate:
			n.dur.truncate(e.Index)
		case raft.EffectPersistSnapshot:
			n.dur.snap = e.Snapshot
			n.dur.compact(e.Snapshot.Index, e.Snapshot.Term)
			if n.dur.applied < e.Snapshot.Index {
				n.dur.applied = e.Snapshot.Index
			}
		case raft.EffectInstallSnapshot:
			if len(e.Snapshot.Data) > 0 {
				if err := n.store.Restore(e.Snapshot.Data); err != nil {
					s.addErr(fmt.Errorf("node %d: bad snapshot: %w", n.id, err))
				}
			}
			n.dur.snap = e.Snapshot
			n.dur.applied = e.Snapshot.Index
			s.traceEvent(EventSnapshot, n.id, e.Snapshot.Index, "")
		case raft.EffectApply:
			s.apply(n, e)
		case raft.EffectSend:
			s.enqueue(n.id, e.Target, e.Message)
		case raft.EffectReadReady:
			s.readReady(n, e)
		}
	}
}

type evKind int

const (
	EventSnapshot evKind = iota
)

func (s *Simulator) traceEvent(kind evKind, id raft.NodeID, idx raft.Index, note string) {
	// Snapshot install is already visible through frames; faults are recorded
	// separately. This hook exists for future event types.
}

func (s *Simulator) apply(n *node, e raft.Effect) {
	if e.Index <= n.dur.base && e.Index <= n.dur.applied {
		return
	}
	if e.Entry.Type == raft.EntryNormal {
		cmd, err := kv.DecodeCommand(e.Entry.Data)
		if err != nil {
			s.addErr(fmt.Errorf("node %d: undecodable entry at %d: %w", n.id, e.Index, err))
			return
		}
		res := n.store.Apply(cmd)
		s.inv.recordExecuted(s, n.id, cmd, res)
		n.dur.applied = e.Index
		n.prevApplied = e.Index
		s.inv.recordApply(e.Index, e.Entry)
		s.completeWrite(n, cmd, res, e.Index)
		return
	}
	n.dur.applied = e.Index
	n.prevApplied = e.Index
	s.inv.recordApply(e.Index, e.Entry)
}

func (s *Simulator) completeWrite(n *node, cmd kv.Command, res kv.Result, idx raft.Index) {
	for _, c := range s.clients {
		op := c.out
		if op == nil || op.done || op.cmd.Kind == kv.KindGet {
			continue
		}
		if op.cmd.Client == cmd.Client && op.cmd.Seq == cmd.Seq {
			op.done = true
			op.res = res
			s.finishOp(c, op)
		}
	}
}

func (s *Simulator) readReady(n *node, e raft.Effect) {
	for _, c := range s.clients {
		op := c.out
		if op == nil || op.done || !op.waitRead {
			continue
		}
		if op.readID == e.ReadID {
			op.readIdx = e.Index
			op.readNode = n.id
		}
	}
}

func (s *Simulator) advanceClients() {
	for _, c := range s.clients {
		if c.out == nil {
			if s.clock >= c.nextAt {
				s.issue(c)
			}
			continue
		}
		op := c.out
		if op.done {
			continue
		}
		// A read that has a read index can complete once the node has applied it.
		if op.waitRead && op.readIdx > 0 {
			rn := s.nodes[op.readNode]
			if rn != nil && rn.alive && rn.r.AppliedIndex() >= op.readIdx {
				val, found := rn.store.Get(op.cmd.Key)
				op.res = kv.Result{OK: true, Found: found, Value: val}
				op.done = true
				s.finishOp(c, op)
				continue
			}
		}
		if s.clock-op.lastTry >= s.cfg.Retry {
			s.attempt(c, op)
		}
	}
}

func (s *Simulator) issue(c *clientState) {
	c.seq++
	cmd := s.makeCommand(c)
	op := &clientOp{client: c.id, seq: c.seq, cmd: cmd, invoke: s.clock, lastTry: -1 << 62}
	c.out = op
	s.ops = append(s.ops, op)
	s.trace.Ops = append(s.trace.Ops, OpEvent{T: s.clock, Client: c.id, Kind: cmd.Kind.String(), Key: cmd.Key, Value: cmd.Value})
	s.attempt(c, op)
}

func (s *Simulator) makeCommand(c *clientState) kv.Command {
	r := s.rng
	kind := kv.KindPut
	switch r.Intn(10) {
	case 0, 1, 2, 3:
		kind = kv.KindGet
	case 4, 5, 6:
		kind = kv.KindPut
	case 7, 8:
		kind = kv.KindCAS
	case 9:
		kind = kv.KindDelete
	}
	keys := []string{"alpha", "beta", "gamma"}
	key := keys[r.Intn(len(keys))]
	cmd := kv.Command{Client: uint64(c.id + 1), Seq: c.seq, Kind: kind, Key: key}
	switch kind {
	case kv.KindPut:
		cmd.Value = fmt.Sprintf("v%d-%d", c.id, c.seq)
		c.keyVal[key] = cmd.Value
	case kv.KindCAS:
		cmd.Old = c.keyVal[key]
		cmd.Value = fmt.Sprintf("v%d-%d", c.id, c.seq)
		c.keyVal[key] = cmd.Value
	case kv.KindDelete:
		delete(c.keyVal, key)
	}
	return cmd
}

func (s *Simulator) attempt(c *clientState, op *clientOp) {
	op.lastTry = s.clock
	if op.cmd.Kind == kv.KindGet {
		s.attemptRead(op)
		return
	}
	leaders := s.leaders()
	if len(leaders) == 0 {
		return
	}
	// Prefer a leader that has the entry already if retrying.
	target := leaders[s.rng.Intn(len(leaders))]
	op.leader = target.id
	eff := target.r.Propose(op.cmd.Encode())
	s.process(target, eff)
}

func (s *Simulator) attemptRead(op *clientOp) {
	leaders := s.leaders()
	if len(leaders) == 0 {
		return
	}
	if s.cfg.LeaseRead {
		// Try the oldest term first: this is exactly where a stale lease shows
		// up. A lease read from any node that is not the highest-term leader is
		// unsafe, so record it as a violation and fall back to ReadIndex.
		sort.Slice(leaders, func(i, j int) bool { return leaders[i].r.Term() < leaders[j].r.Term() })
		maxTerm := leaders[len(leaders)-1].r.Term()
		for _, n := range leaders {
			if idx, ok := n.r.ReadLease(s.cfg.LeaseSkew + int(n.skew)); ok {
				if n.r.Term() < maxTerm {
					s.inv.report(s, "unsafe lease read: node %d term %d served a lease while a higher-term leader %d exists", n.id, n.r.Term(), maxTerm)
					continue
				}
				if n.r.AppliedIndex() >= idx {
					val, found := n.store.Get(op.cmd.Key)
					op.res = kv.Result{OK: true, Found: found, Value: val}
					op.done = true
					for _, c := range s.clients {
						if c.out == op {
							s.finishOp(c, op)
						}
					}
					return
				}
			}
		}
	}
	sort.Slice(leaders, func(i, j int) bool { return leaders[i].r.Term() > leaders[j].r.Term() })
	n := leaders[s.rng.Intn(len(leaders))]
	op.readID = uint64(s.clock)*1_000_000 + uint64(op.client)*1000 + op.seq
	op.readNode = n.id
	op.waitRead = true
	op.readIdx = 0
	eff := n.r.ReadIndex(op.readID)
	s.process(n, eff)
}

func (s *Simulator) finishOp(c *clientState, op *clientOp) {
	op.done = true
	c.out = nil
	c.nextAt = s.clock + int64(2+s.rng.Intn(4))
	co := checker.Op{
		Client:   op.client,
		Key:      op.cmd.Key,
		Invoke:   op.invoke,
		Response: s.clock,
	}
	switch op.cmd.Kind {
	case kv.KindGet:
		co.Kind = checker.Get
		co.Found = op.res.Found
		co.Result = op.res.Value
	case kv.KindPut:
		co.Kind = checker.Put
		co.Value = op.cmd.Value
		co.OK = true
	case kv.KindCAS:
		co.Kind = checker.CAS
		co.Old = op.cmd.Old
		co.Value = op.cmd.Value
		co.OK = op.res.OK
	case kv.KindDelete:
		co.Kind = checker.Delete
		co.OK = true
	}
	s.history = append(s.history, co)
	s.trace.Ops = append(s.trace.Ops, OpEvent{T: s.clock, Client: op.client, Kind: op.cmd.Kind.String(), Key: op.cmd.Key, Done: true, OK: co.OK, Result: op.res.Value})
}

func (s *Simulator) recordFrame() {
	if !s.cfg.Trace {
		return
	}
	fr := Frame{T: s.clock}
	ids := make([]raft.NodeID, 0, len(s.nodes))
	for id := range s.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		n := s.nodes[id]
		nv := NodeView{
			ID: int(n.id), Role: n.r.State().String(), Term: int64(n.r.Term()),
			Commit: int64(n.r.CommitIndex()), Applied: int64(n.r.AppliedIndex()),
			VotedFor: int(n.r.HardState().VotedFor), Leader: int(n.r.Leader()),
			Alive: n.alive, Base: int64(n.r.Log().BaseIndex()),
		}
		lg := n.r.Log()
		base := lg.BaseIndex()
		for idx := base + 1; idx <= lg.LastIndex(); idx++ {
			e, ok := lg.At(idx)
			if !ok {
				continue
			}
			nv.Log = append(nv.Log, EntryView{Term: int64(e.Term), Type: entryTypeName(e.Type), Data: summarize(e)})
		}
		fr.Nodes = append(fr.Nodes, nv)
	}
	s.trace.Frames = append(s.trace.Frames, fr)
}

func entryTypeName(t raft.EntryType) string {
	switch t {
	case raft.EntryNoop:
		return "noop"
	case raft.EntryConfChange:
		return "conf"
	default:
		return "cmd"
	}
}

func summarize(e raft.Entry) string {
	if e.Type != raft.EntryNormal {
		return entryTypeName(e.Type)
	}
	cmd, err := kv.DecodeCommand(e.Data)
	if err != nil {
		return "?"
	}
	switch cmd.Kind {
	case kv.KindGet:
		return "get " + cmd.Key
	case kv.KindPut:
		return "put " + cmd.Key + "=" + cmd.Value
	case kv.KindCAS:
		return "cas " + cmd.Key
	case kv.KindDelete:
		return "del " + cmd.Key
	}
	return "?"
}

// Check runs all invariant and linearizability checks and returns every error.
func (s *Simulator) Check() []error {
	errs := append([]error(nil), s.errs...)
	errs = append(errs, s.inv.checkFinal(s)...)
	if err := checker.Check(s.History()); err != nil {
		errs = append(errs, fmt.Errorf("linearizability: %w", err))
	}
	return errs
}

func (s *Simulator) finish() {
	s.checkStep()
}

func (s *Simulator) checkStep() {
	s.inv.checkStep(s)
}

// ApplyBugNames lists every planted bug understood by the simulator.
var ApplyBugNames = []string{
	"commit-prev-term", "skip-fsync-vote", "forget-reset-votes", "wrong-conflict",
	"accept-stale-snapshot", "lease-no-clock", "no-prevote", "commit-no-quorum",
	"double-vote", "truncate-future", "apply-uncommitted", "skip-session-dedupe",
}

func bugOptions(cfg Config) Config {
	switch cfg.Bug {
	case "commit-prev-term":
		cfg.Options.BugCommitPrevTerm = true
	case "skip-fsync-vote":
		cfg.Options.BugSkipFsyncVote = true
	case "forget-reset-votes":
		cfg.Options.BugForgetResetVotes = true
	case "wrong-conflict":
		cfg.Options.BugWrongConflict = true
	case "accept-stale-snapshot":
		cfg.Options.BugAcceptStaleSnapshot = true
	case "lease-no-clock":
		cfg.Options.BugLeaseNoClock = true
	case "no-prevote":
		cfg.Options.BugNoPreVote = true
	case "commit-no-quorum":
		cfg.Options.BugCommitNoQuorum = true
	case "double-vote":
		cfg.Options.BugDoubleVote = true
	case "truncate-future":
		cfg.Options.BugTruncateFuture = true
	case "apply-uncommitted":
		cfg.Options.BugApplyUncommitted = true
	}
	return cfg
}

// MarshalHistory serialises the history for debugging.
func (s *Simulator) MarshalHistory() []byte {
	b, _ := json.Marshal(s.history)
	return b
}
