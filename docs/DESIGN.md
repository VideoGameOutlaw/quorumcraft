# Quorumcraft: design notes

This document explains what is actually implemented, why the safety rules look
the way they do, and where the boundaries are.

## 1. Raft as a pure state machine

`internal/raft` contains no goroutines, sockets, timers or file handles. The
only entry points are:

```go
Step(msg raft.Message) []raft.Effect
Tick() []raft.Effect
Propose(data []byte) []raft.Effect
ReadIndex(id uint64) []raft.Effect
```

An `Effect` is one of: persist hard state, append log entries, truncate a log
suffix, persist a snapshot, send a message, apply an entry, install a snapshot,
or report that a read index is ready. Persistence effects are emitted before the
send that depends on them. The caller (simulator or TCP daemon) owns time,
storage and the network, which is what makes replay exact.

The log is anchored on a snapshot: `entries[0]` is `baseIndex+1`, and the term
at `baseIndex` is stored separately. This keeps compaction O(1) at the base and
still allows predecessor checks at the snapshot boundary.

## 2. Elections

- Followers and candidates use a randomized election timeout (10–20 ticks in
  the simulator, configurable in the daemon).
- A node first campaigns for a **pre-vote** using term `T+1` without changing
  its own term. A peer grants only when it has an up-to-date log and has not
  acknowledged a leader within an election timeout. A partitioned node therefore
  cannot force a healthy leader to step down by returning with a larger term. A
  grant echoes the prospective term, so a late grant does not count later.
- Only after winning the pre-vote does the node increment its term, vote for
  itself, persist the vote, and send `Vote` requests.
- A real vote request is ignored, term included, while the server is bound by
  that same promise (thesis 4.2.3), unless the current leader started the
  election by a transfer. The promise is tracked apart from the election timer,
  survives term changes, and is assumed after a restart.
- Votes do not depend on the voter's own idea of the membership (4.1).
- The log comparison is the Raft 5.4.1 rule: higher last term wins; on a tie,
  the longer log wins.
- A leader runs **check-quorum**: if it has not heard from a voting majority
  within an election window it steps down to follower without incrementing the
  term. This prevents a stale leader from continuing to serve.

`MsgTimeoutNow` lets a leader hand leadership to a follower that is fully caught
up; the target campaigns immediately and bypasses pre-vote.

## 3. Replication and commit

Each peer has a `Progress` with `Next`, `Match` and snapshot-transfer state.
AppendEntries carries `PrevLogIndex`, `PrevLogTerm`, entries (bounded by
`MaxBatch`), and `LeaderCommit`. A follower accepts entries only when the prefix
matches; otherwise it returns a conflict hint.

The follower's fast backtracking uses the first index of the conflicting term,
or `lastIndex+1` when the leader is ahead, or `baseIndex+1` when the follower
compacted past the leader's position. The leader sets `Next` from the hint and
retries, one probe at a time. Once a probe succeeds the leader pipelines: it
advances `Next` as it sends. A rejection, or a heartbeat interval without any
progress, returns it to probing. A late rejection never moves `Next` below what
is known to match. A successful reply acknowledges only the range the RPC covered
(`prev + len(entries)`), never a possibly divergent suffix.

The commit rule is deliberately conservative:

1. Take the highest index replicated on a majority (median match index).
2. Commit it only if its term is the leader's current term.

Rule 2 is the fix for the figure-8 scenario in the Raft thesis (§5.4.2). A
previous-term entry commits indirectly when a later current-term entry commits.
A test constructs a leader with a previous-term entry on a majority and asserts
that `maybeCommit` refuses to advance to it.

Heartbeats also carry the leader's last index and term. A follower advances its
commit only through a prefix it has proved matches, so an old divergent suffix
can never be applied.

## 4. Membership

`ProposeConfChange` implements joint consensus (thesis 4.3). The configuration
is derived from the log: `appendLog` adopts a configuration entry at once,
`truncateLog` rolls it back, compaction folds it into the base, and a snapshot
carries the configuration at its index.

- The leader appends `C_old,new`. From then on every decision (election, commit,
  read, lease, check-quorum) needs majorities of both sets.
- Once the joint entry commits, the leader appends `C_new`. Any leader does this
  for a joint configuration it finds in its log.
- A leader outside `C_new` does not count itself and steps down when `C_new`
  commits (4.2.2).
- A server that `C_new` removes keeps standing for election, without its own
  vote, until the removal is committed. The simulator found the deadlock that
  follows otherwise: the removed server had the only complete log.
- A change is refused while another is uncommitted, during a transfer, before
  the leader has committed in its term, or with no voters.
- Learners receive log entries but never count toward any quorum.
- The core does not check that a new voter has caught up. Adding it as a learner
  first (4.2.1) is the caller's decision.

## 5. Snapshots

`CreateSnapshot(index, data)` compacts entries **through** `index` and retains
the suffix, which may still contain uncommitted entries.

InstallSnapshot is chunked and stop-and-wait. Each acknowledgement names the
snapshot and the number of contiguous bytes held, and the leader resumes exactly
there, backwards too, because a restarted follower has lost its partial
transfer. Duplicate acknowledgements start nothing; heartbeat replies drive
retransmission. A late chunk of an older image is ignored.

If the follower's log already holds the snapshot's last entry, it advances its
commit index and keeps its log: entries beyond may be acknowledged and counted.
Otherwise it installs. The conflicting suffix is removed from disk **before** the
snapshot is recorded; in the other order a crash would leave stale entries above
the new base.

## 6. Reads and client sessions

`ReadIndex` first requires that the leader has committed an entry in its own
term. Without that gate a fresh leader could serve a read at a commit index that
does not yet include everything committed by the previous leader. The leader
then runs a heartbeat round and answers when a quorum acknowledges the round.
The caller waits until its applied index reaches the read index before reading
the state machine.

A lost round is repaired by the ordinary heartbeats, which carry the newest round
number; a reply to a later round confirms earlier reads. Only voters count. Open
reads are dropped when leadership is lost.

`ReadLease` is the lease fast path (6.4.1). Heartbeats carry the leader's clock
and followers echo it, so the lease runs from the **send** of the oldest
heartbeat that a quorum has answered, for `election timeout - skew` ticks. It is
safe because of the voting promise in section 2. `skew` is the most that the
leader's clock and a follower's can drift apart over one election timeout; the
caller must supply a true bound.

Exactly-once is implemented in the replicated state machine, not in Raft. A
command carries `(client, seq)`. The store keeps the last sequence and cached
result per client. A repeat of the latest sequence returns that result and does
not re-execute; an older one is refused, since its result is gone. Snapshots are
binary and include the session table. The table is bounded: the session idle
longest, in applied commands, is expired, at the same index on every replica, and
later commands of an expired session are refused. The simulator also checks the property directly: a repeated
`(client, seq)` applied without the `Duplicate` marker is an invariant
violation.

## 7. Deterministic simulator

The simulator is single-threaded per seed. Time is an integer tick. Every random
choice (timeouts, delays, drops, duplicates, crashed-disk windows) comes from a
seeded PRNG, so a seed reproduces a run byte for byte.

Faults:

- crashes at tick boundaries, between any two effects of a step, in a joint
  configuration, or during a snapshot transfer; recovery is from hard state,
  snapshot and log only, and the commit index is learned again;
- the daemon's WAL on `wal.MemFS`, with storage errors at a chosen operation,
  half-finished writes, and power loss that reverts unsynced data and directory
  changes;
- symmetric, one-way and bridged partitions, leaders isolated alone, in a
  minority, or with the learners only;
- drop, duplication, reordering, and copies delivered up to 75 ticks late;
- per-server clock rates between 75% and 125%;
- reconfiguration to arbitrary sets, leadership transfer, lossy client replies.

Checks, made from outside the code under test: election safety with votes counted
by the simulator, monotonic terms, leader completeness, log matching, the 5.4.2
rule, promises durable before they are sent, commits on a durable quorum, equal
state on every replica at every index, the configuration in use equal to the
latest on disk, no removed leader, no real election without a pre-vote,
exactly-once execution, no lease or ReadIndex that misses a commit, and recovery
that loses nothing promised. After the calm phase the cluster must have a leader, a
settled configuration, equal replicas and no waiting client.

`Coverage` counts rare states, and the soak fails if one of them is never
reached.

The linearizability check runs against the recorded client history.

## 8. Linearizability checker

`internal/checker` implements the Wing & Gong / Lowe search:

1. Group operations by key. Operations on different keys commute, so checking
   each key independently is equivalent for this specification.
2. Build the real-time happens-before relation: `a` precedes `b` when
   `a.response < b.invoke`. An operation without a reply precedes nothing.
3. Search for a total order extending that relation in which each operation's
   observed result matches the sequential key-value semantics (get, put, CAS,
   delete). A pending operation may take effect at any point, or never.
4. Memoise failures on `(remaining set, current value)`, encoded as a compact
   string. The state of a single key is just "absent" or a string, so the state
   space stays small.

A deliberately naive exponential implementation (`BruteForce`) is used in tests
to cross-check the memoised version on 20,000 random overlapping histories. A 2,000-history generator also checks that histories produced by a real
sequential execution are always accepted.

## 9. Mutation testing and shrinking

Thirty-eight bugs can be planted, in the core, the state machine, the WAL and the
driver. Each has to be rejected by the same chaos runs that the correct code
passes. The README lists the first seed for each.

Shrinking is greedy delta debugging: remove nemesis actions one at a time while
the failure persists, binary-search the tick count, then reduce the client
count. The result is a `Scenario` with an exact seed, tick count and textual
nemesis script. The fourth curated page scenario is generated from a shrunk
reproduction.

## 10. WAL and the daemon

The WAL is segmented. Each record is
`len(4) | crc32c(4) | index(8) | synced(8) | data`; the checksum covers all but
itself. `synced` is the prefix of the segment that was durable when the record
was written. A bad record at the tail is an interrupted write and is cut off. A
bad record which a later one names as synced, or one in an earlier segment, means
that acknowledged entries are damaged, and the server refuses to start.

Truncation removes whole segments newest first, then shortens one file, and
rewrites nothing. A segment is synced before its successor exists, and directory
changes are synced. Hard state and snapshots are written to a temporary file,
synced, renamed, and the directory synced. Any storage error stops the server
before the next message is sent.

A single TCP port carries framed Raft messages and client requests. Followers
forward client requests to the leader and relay the reply. The driver goroutine
owns the Raft object; network goroutines only enqueue messages or requests.
Metrics are exposed as Prometheus-style text counters. Shutdown stops the
listener, closes peer connections, stops the driver, syncs and closes the WAL.

## 11. Visual debugger

The trace schema is a sequence of frames (one per tick) plus message, fault and
operation events. The page is a single HTML file with embedded CSS, JavaScript,
a data-URI favicon and the traces, so it works from disk and from GitHub Pages.

- Canvas 2D with device-pixel-ratio capped at 2; resize only re-renders when the
  width changes, which avoids ResizeObserver feedback loops.
- Lanes are servers and the horizontal axis is logical time. The diagram is at
  least 480px tall on desktop and has a zoom/pan window centred on the scrubber
  (1x, 2x, 4x, 8x). Messages are thin curves with arrowheads; dropped messages
  end in a cross at the point where the arrow died. Partitions are ochre bands,
  crashes are tinted intervals. Thick coloured leader periods run per term,
  commit progress is marked with small ticks, and log cells use a muted
  ten-colour palette.
- Scrubbing, play/pause, step buttons, a message-type filter (key messages by
  default, heartbeats optional), an event inspector and a synchronised log
  table.
- The URL hash stores scenario, tick, play state, zoom, view start and filter.
  Every value is parsed and clamped; unknown filters fall back to the default.
- Keyboard: space toggles play, arrows step, shift+arrows step ten, home/end
  jump. Visible focus rings throughout.
- Under 900px the inspector becomes a bottom sheet; under 560px the layout
  stacks. Watch for horizontal overflow at 360–390px.
- `prefers-reduced-motion` disables transitions and slows playback; autoplay is
  disabled in that mode.
- If Canvas 2D is unavailable the page shows a clear message.

## 12. Limitations

- The daemon starts with the membership given on the command line. Joint
  consensus is implemented and tested in the state machine and simulator, but
  there is no `ctl` command that changes cluster membership in a running
  deployment.
- `watch` is served from the contacted node's applied state. It is useful for
  observation but is not a linearizable watch stream.
- Snapshot transfer is stop-and-wait per chunk (reliable, not maximally fast).
- The simulator does not inject silent bit rot; the WAL tests flip bits instead.
- The daemon has no TLS, authentication or multi-datacenter transport.
- Metrics are minimal and are not a full operational dashboard.
- The linearizability checker is per-key, which is sound for independent
  registers but would need extension for cross-key transactions.
