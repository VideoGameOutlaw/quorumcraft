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
  heard from a leader within an election timeout. A partitioned node therefore
  cannot force a healthy leader to step down by returning with a larger term.
- Only after winning the pre-vote does the node increment its term, vote for
  itself, persist the vote, and send `Vote` requests.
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
retries. A successful reply acknowledges only the range the RPC covered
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

`ProposeConfChange` implements joint consensus:

- The leader appends a `C_old,new` entry, where `C_old` is the current voter set
  and `C_new` is the target.
- Until the final entry is applied, quorum checks require a majority of both
  `C_old` and `C_new`.
- Once the joint entry commits, the leader automatically appends the final
  configuration. Applying it leaves joint mode.
- Learners receive log entries but never vote and never count toward quorum.

The simulator exposes add/remove learner and voter nemesis actions; the quorum
math has a dedicated unit test.

## 5. Snapshots

`CreateSnapshot(index, data)` compacts entries **through** `index` and retains
the suffix, which may still contain uncommitted entries. (`Log.Restore` is the
different operation used on a follower when a snapshot supersedes the whole
log.)

InstallSnapshot is chunked. The leader sends a metadata-only message plus a
chunk at byte offset `o`; the follower acknowledges the number of bytes it has
contiguously. The leader retransmits from the last acknowledged byte, so packet
loss and duplication are safe. The follower installs only when the whole image
is present and the snapshot index is greater than its commit index. On install
it replaces the log, advances commit and applied to the snapshot index, and
replays nothing below it.

## 6. Reads and client sessions

`ReadIndex` first requires that the leader has committed an entry in its own
term. Without that gate a fresh leader could serve a read at a commit index that
does not yet include everything committed by the previous leader. The leader
then runs a heartbeat round and answers when a quorum acknowledges the round.
The caller waits until its applied index reaches the read index before reading
the state machine.

`ReadLease` is the lease fast path. It checks that a quorum's last
acknowledgement is younger than `election timeout - clock skew`. The skew must
be supplied by the caller; a leader cannot measure a follower's clock. With a
large configured skew the function refuses, which is the safe behaviour. The
planted `lease-no-clock` bug ignores the skew and is caught by the mutation
harness.

Exactly-once is implemented in the replicated state machine, not in Raft. A
command carries `(client, seq)`. The store keeps the last sequence and cached
result per client. A repeated sequence returns the cached result and does not
re-execute. Snapshots include the session table, so a restarted node preserves
the semantics. The simulator also checks the property directly: a repeated
`(client, seq)` applied without the `Duplicate` marker is an invariant
violation.

## 7. Deterministic simulator

The simulator is single-threaded per seed. Time is an integer tick. Every random
choice (timeouts, delays, drops, duplicates, crashed-disk windows) comes from a
seeded PRNG, so a seed reproduces a run byte for byte.

Faults:

- crash / restart, rebuilt from the durable hard state, WAL records, snapshot
  and applied-entry replay;
- symmetric and one-way partitions (including isolating the current leader or
  putting it in a minority with one follower);
- message drop, duplication, reordering (random delay) and disk stalls
  (fail-stop);
- clock skew, modelled in lease validity;
- membership churn through the joint-consensus path.

Invariants are checked every tick: election safety (one leader per term),
monotonic terms, applied ≤ commit, no log holes, committed entries never
replaced, leader completeness, state-machine safety (same index ⇒ same entry
across nodes), a leader must have won votes in its term, a leader may only
advance commit to its own term, exactly-once execution, and no pre-vote-less
disruption. When faults stop for long enough, alive connected voters must
converge on the committed prefix.

The linearizability check runs against the recorded client history.

## 8. Linearizability checker

`internal/checker` implements the Wing & Gong / Lowe search:

1. Group operations by key. Operations on different keys commute, so checking
   each key independently is equivalent for this specification.
2. Build the real-time happens-before relation: `a` precedes `b` when
   `a.response < b.invoke`. Per-client program order is added for pending
   operations.
3. Search for a total order extending that relation in which each operation's
   observed result matches the sequential key-value semantics (get, put, CAS,
   delete). A pending operation may be dropped.
4. Memoise failures on `(remaining set, current value)`, encoded as a compact
   string. The state of a single key is just "absent" or a string, so the state
   space stays small.

A deliberately naive exponential implementation (`BruteForce`) is used in tests
to cross-check the memoised version on 3,000 random histories, including invalid
ones. A 2,000-history generator also checks that histories produced by a real
sequential execution are always accepted.

## 9. Mutation testing and shrinking

`raft.Options` and `sim.Config` can plant twelve bugs. The mutation test runs
each bug's adversarial schedule until a violation is found. Measured on this
machine with `mutationHorizon = 120`:

| bug | first seed |
| --- | ---: |
| commit-prev-term | 46 |
| skip-fsync-vote | 2 |
| forget-reset-votes | 9 |
| wrong-conflict | 5 |
| accept-stale-snapshot | 72 |
| lease-no-clock | 19 |
| no-prevote | 1 |
| commit-no-quorum | 1 |
| double-vote | 30 |
| truncate-future | 2 |
| apply-uncommitted | 1 |
| skip-session-dedupe | 1 |

The unmodified code is run over 5,000 chaos seeds (3 voters, 400 ticks, 5%
drops, 5% duplicates, crashes and partitions); all pass. A five-voter sweep adds
another 100 seeds.

Shrinking is greedy delta debugging: remove nemesis actions one at a time while
the failure persists, binary-search the tick count, then reduce the client
count. The result is a `Scenario` with an exact seed, tick count and textual
nemesis script. The fourth curated page scenario is generated from a shrunk
reproduction.

## 10. WAL and the daemon

The WAL is segmented and checksummed. Each record is
`len(4) | crc32c(4) | index(8) | data`. Recovery truncates a torn or corrupt
tail at the last valid record. Writes are group-appended and `Sync` calls
`fsync`. Hard state is written atomically (temp file, fsync, rename, directory
fsync). Snapshots are written the same way with their own checksum. On restart
the log is rebuilt from the snapshot plus contiguous WAL entries; the daemon
does not invent gaps.

A single TCP port carries framed Raft messages and client requests. Followers
forward client requests to the leader and relay the reply. The driver goroutine
owns the Raft object; network goroutines only enqueue messages or requests.
Metrics are exposed as Prometheus-style text counters. Shutdown stops the
listener, closes peer connections, drains the driver, syncs and closes the WAL.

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
- If Canvas 2D is unavailable the page shows a clear message and the log table
  still works.

## 12. Limitations

- The daemon starts with the membership given on the command line. Joint
  consensus is implemented and tested in the state machine and simulator, but
  there is no `ctl` command that changes cluster membership in a running
  deployment.
- `watch` is served from the contacted node's applied state. It is useful for
  observation but is not a linearizable watch stream.
- Snapshot transfer is stop-and-wait per chunk (reliable, not maximally fast).
- The simulator models disk failure as fail-stop plus a separate WAL corruption
  fuzzer. It does not simulate silent bit rot on a live disk.
- The daemon has no TLS, authentication or multi-datacenter transport.
- Metrics are minimal and are not a full operational dashboard.
- The linearizability checker is per-key, which is sound for independent
  registers but would need extension for cross-key transactions.
