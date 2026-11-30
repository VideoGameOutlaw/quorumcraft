package sim

import (
	"fmt"

	"github.com/VideoGameOutlaw/quorumcraft/internal/checker"
	"github.com/VideoGameOutlaw/quorumcraft/internal/kv"
	"github.com/VideoGameOutlaw/quorumcraft/internal/raft"
)

type clientOp struct {
	client    int
	seq       uint64
	cmd       kv.Command
	invoke    int64
	lastTry   int64
	leader    raft.NodeID
	readID    uint64
	readNode  raft.NodeID
	readIdx   raft.Index
	confirmed bool
	reads     uint64
	floor     raft.Index // highest commit anywhere when the read began
	waitRead  bool
	res       kv.Result
}

type clientState struct {
	id     int
	seq    uint64 // operations issued
	wseq   uint64 // session sequence, advanced by writes only
	nextAt int64
	out    *clientOp
	keyVal map[string]string
}

// completeWrite answers the client waiting for cmd. Normally the first apply
// anywhere counts as the reply, which gives the checker the tightest interval.
// With LossyAcks only the server the client contacted can answer and the reply
// may be lost, so retries have to be answered from the session.
func (s *Simulator) completeWrite(n *node, cmd kv.Command, res kv.Result) {
	if cmd.Client == 0 || cmd.Client > uint64(len(s.clients)) {
		return
	}
	c := s.clients[cmd.Client-1]
	op := c.out
	if op == nil || op.cmd.Kind == kv.KindGet || op.cmd.Seq != cmd.Seq {
		return
	}
	if s.cfg.LossyAcks && (op.leader != n.id || (!s.calm && s.rng.Intn(4) == 0)) {
		return
	}
	op.res = res
	s.finishOp(c, op)
}

// probeDeposed starts a read on every leader that a newer one has replaced. That
// is the only place a stale read can come from, and clients are there too rarely.
func (s *Simulator) probeDeposed() {
	newest := s.newestLeader()
	for _, n := range s.leaders() {
		if n.r.Term() < newest.r.Term() {
			id := uint64(1)<<63 | uint64(s.clock)<<8 | uint64(n.id)
			s.probes[id] = raft.Index(len(s.inv.committed))
			s.process(n, n.r.ReadIndex(id))
		}
	}
}

func (s *Simulator) readReady(n *node, e raft.Effect) {
	if floor, ok := s.probes[e.ReadID]; ok && e.Index < floor {
		s.inv.report(s, "stale read: node %d confirmed index %d, but %d was committed before the read began", n.id, e.Index, floor)
	}
	for _, c := range s.clients {
		if op := c.out; op != nil && op.waitRead && op.readID == e.ReadID && op.readNode == n.id {
			s.cov["read index confirmed"]++
			if e.Index < op.floor {
				s.inv.report(s, "stale read: node %d confirmed index %d, but %d was committed before the read began", n.id, e.Index, op.floor)
			}
			op.readIdx = e.Index
			op.confirmed = true
		}
	}
}

func (s *Simulator) advanceClients() {
	for _, c := range s.clients {
		op := c.out
		if op == nil {
			// Leave the end of the calm phase quiet so replicas can converge.
			quiet := s.calm && s.clock > s.cfg.Ticks+s.cfg.Calm*2/3
			if s.clock >= c.nextAt && !quiet {
				s.issue(c)
			}
			continue
		}
		// A confirmed read completes once the node has applied its index.
		if op.waitRead && op.confirmed {
			rn := s.nodes[op.readNode]
			if rn.alive && rn.applied >= op.readIdx {
				val, found := rn.store.Get(op.cmd.Key)
				op.res = kv.Result{OK: true, Found: found, Value: val}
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
	if kind != kv.KindGet {
		c.wseq++
	}
	cmd := kv.Command{Client: uint64(c.id + 1), Seq: c.wseq, Kind: kind, Key: key}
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
	// Any server that believes it leads may be asked; a deposed leader is where
	// a stale read would come from.
	n := leaders[s.rng.Intn(len(leaders))]
	if s.cfg.LeaseRead {
		if idx, ok := n.r.ReadLease(s.cfg.LeaseSkew); ok && n.applied >= idx {
			s.cov["lease read served"]++
			val, found := n.store.Get(op.cmd.Key)
			op.res = kv.Result{OK: true, Found: found, Value: val}
			s.finishOp(s.clients[op.client], op)
			return
		}
		s.cov["lease read refused"]++
	}
	op.reads++
	op.readID = uint64(op.client)<<40 | op.seq<<16 | op.reads
	op.readNode = n.id
	op.waitRead = true
	op.confirmed = false
	op.floor = raft.Index(len(s.inv.committed))
	s.process(n, n.r.ReadIndex(op.readID))
}

// record turns the operation into a checker record; resp < 0 means no reply.
func (op *clientOp) record(resp int64) checker.Op {
	co := checker.Op{Client: op.client, Key: op.cmd.Key, Invoke: op.invoke, Response: resp}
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
		co.Observed = !op.res.OK
		co.Found = op.res.Found
		co.Result = op.res.Value
	case kv.KindDelete:
		co.Kind = checker.Delete
		co.OK = true
	}
	return co
}

func (s *Simulator) finishOp(c *clientState, op *clientOp) {
	if op.res.Err != "" {
		s.inv.report(s, "client %d seq %d was answered with an error: %s", op.client, op.cmd.Seq, op.res.Err)
	}
	c.out = nil
	c.nextAt = s.clock + int64(2+s.rng.Intn(4))
	co := op.record(s.clock)
	s.history = append(s.history, co)
	if s.cfg.Trace {
		s.trace.Ops = append(s.trace.Ops, OpEvent{T: s.clock, Client: op.client, Kind: op.cmd.Kind.String(), Key: op.cmd.Key, Done: true, OK: co.OK, Result: op.res.Value})
	}
}
