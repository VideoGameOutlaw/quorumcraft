# Quorumcraft

[Open the visual debugger](https://videogameoutlaw.github.io/quorumcraft/)

Quorumcraft is a Raft implementation in Go, a deterministic failure simulator with a linearizability checker, and a visual debugger for what happened.

> Built by DeepSeek V4 Pro, DeepSeek V4.1 Flash and Claude Opus 5.5, published as an experiment.

![The Quorumcraft debugger showing a partitioned leader](docs/hero.png)

`internal/raft` is a pure state machine: `Step(message)` and `Tick()` return a list of effects, and nothing inside the package starts a goroutine, reads a clock, or touches a socket. The simulator controls time and the network, so a failing seed is a complete reproduction. The TCP daemon uses the same state machine with a checksummed WAL and fsync.

The screenshot is generated from `docs/index.html`, which embeds four curated traces and works as a static page.

## What is here

- Leader election with pre-vote and check-quorum.
- Log replication with batching, pipelining, and fast conflict backtracking.
- The Raft 5.4.2 commit rule: only entries from the current term are committed by counting, and earlier entries commit indirectly.
- Joint-consensus membership changes and learners, in the core: a server uses the latest configuration in its log, rolls it back with the log, and finds it in snapshots.
- Snapshots with local compaction and acknowledged, resumable, chunked InstallSnapshot.
- ReadIndex reads gated on a current-term commit, plus leases that run from the send time, with an explicit clock bound.
- Client sessions for exactly-once writes, carried in the replicated state machine and snapshots, with bounded, deterministic expiry.
- A segmented write-ahead log that tells a torn tail from damage to durable records, and a fail-stop daemon: after a storage error it says nothing more.
- A deterministic simulator that runs the real write-ahead log on a faulty disk. Faults: crashes between any two effects, storage errors at any file operation, power loss, partitions (symmetric, one-way, bridged), loss, duplication, very late delivery, drifting clocks, leadership transfer and reconfiguration at bad moments.
- Invariants checked every tick from outside the code under test, a convergence check after every run, and a Wing-Gong/Lowe linearizability checker partitioned by key with memoisation.
- Automatic shrinking of a failing seed to a minimal nemesis script and tick count.
- Thirty-eight plantable bugs and a mutation test that shows the simulator catches each one, plus counters that show how often the runs reach rare states.
- A real TCP key-value cluster: `serve`, `ctl`, forwarding from followers, a compact framed protocol, a text metrics endpoint, structured `log/slog` output and graceful shutdown.
- A self-contained visual debugger with a space-time diagram, message filters, scrubbing, keyboard controls and a log view at the scrubber.

## Run it

Requirements: Go 1.22 or newer. The library has no third-party dependencies.

```sh
# Build the command
go build ./cmd/quorumcraft

# Run 1,000 deterministic chaos seeds in parallel and count the rare states
go run ./cmd/quorumcraft sim --seeds 1..1000 --nemesis chaos --coverage

# One trace, as JSON and as a standalone page
go run ./cmd/quorumcraft sim --seeds 42 --nemesis chaos \
  --trace out.json --html out.html

# Regenerate the curated page
go run ./cmd/quorumcraft sim --docs docs

# Shrink the first failure in a range
go run ./cmd/quorumcraft sim --seeds 1..500 --nemesis chaos --shrink
```

### A local cluster

Start three nodes in three terminals, then use any node as the client entry point (followers forward to the leader):

```sh
P='1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003'
go run ./cmd/quorumcraft serve --id 1 --addr 127.0.0.1:7001 --peers "$P" --data ./data-1 --metrics 127.0.0.1:7101
go run ./cmd/quorumcraft serve --id 2 --addr 127.0.0.1:7002 --peers "$P" --data ./data-2 --metrics 127.0.0.1:7102
go run ./cmd/quorumcraft serve --id 3 --addr 127.0.0.1:7003 --peers "$P" --data ./data-3 --metrics 127.0.0.1:7103

go run ./cmd/quorumcraft ctl --server 127.0.0.1:7002 --op put --key greeting --value hello
go run ./cmd/quorumcraft ctl --server 127.0.0.1:7003 --op get --key greeting
go run ./cmd/quorumcraft ctl --server 127.0.0.1:7001 --op scan --key g
go run ./cmd/quorumcraft ctl --server 127.0.0.1:7001 --op watch --key g
```

`ctl` accepts get, put, cas, delete, scan and watch. Writes carry a client session (`--session`, `--seq`); retrying the same session and sequence is safe. Sequences start at 1. A server keeps the 4,096 most recently used sessions; a command of an expired session is refused rather than run twice. `serve` writes a checkpointed WAL under `--data`, snapshots after `--snap-entries` applied entries, exposes `/metrics` and `/healthz`, and shuts down on SIGINT/SIGTERM.

### Nemesis scripts

`--nemesis` accepts `chaos`, a file, or an inline newline-separated script. Times are ticks. Lines starting with `#` are comments.

```
crash(1)@50
restart(1)@80
partition(1,2;3)@100          # symmetric split
oneway(1;2,3)@120             # 1 cannot send to {2,3}; {2,3} can send to 1
heal@150
skew(2,15)@160                # node 2's clock runs 15% fast
disk_stall(3)@170
disk_heal(3)@180
add_learner(4)@190
remove_learner(4)@200
reconfig(1,2,4;3)@210         # joint change to voters 1,2,4 and learner 3
transfer(2)@215               # hand leadership to 2
minority_leader@220           # leaders plus one voter on the wrong side
isolate_leader@240            # leader alone against everyone
bridge(3)@250                 # leader and one voter cannot hear each other; the rest restart 3 times
crash_mid(1)@260              # crash between two effects
crash_in_joint@270            # crash the leader when it is next in a joint configuration
split_in_joint@280            # partition old from new members at that moment
crash_in_snapshot@290         # crash a server that is receiving a snapshot
disk_error(2)@300             # fail node 2's disk after a few more operations
disk_error_truncate@310       # fail a disk during the next truncation
slow_leader@320               # leader's clock 25% slow, the others 25% fast
leader_with_learners@330      # leave the leader only the non-voters
```

`chaos` draws the cluster size, workload, network quality, timing, snapshot interval, read mode and fault schedule from the seed, and ends with a calm phase in which the cluster has to converge and every client has to be answered.

## Controls in the debugger

- Scenario menu: four traces, including a planted commit bug that the checker catches.
- Start / −10 / −1 / Play / +1 / +10 / End, or drag the scrubber.
- Message filter: key messages by default, all messages, or one RPC type.
- Zoom (1x, 2x, 4x, 8x) and a pan slider choose the time window around the scrubber.
- Click an arrow, a crash band or an event button to inspect it.
- Keyboard: space plays/pauses, arrow keys step, shift+arrow steps ten, Home/End jump.
- The URL hash stores scenario, tick, play state, zoom, view start and filter. Values are validated and clamped.
- Below 900px the inspector is a bottom sheet; the layout is usable at 360px.

## How it works

The state machine is described in `docs/DESIGN.md`. The short version:

- **Election.** Pre-vote keeps a returning server from disrupting a healthy leader. The real election increments the term, persists the vote, and only then asks. A server that acknowledged a leader within the last election timeout ignores vote requests, and a restarted server behaves as if it just had. A leader steps down when it loses contact with a majority.
- **Replication.** The leader sends `PrevLogIndex`/`PrevLogTerm` and a batch of entries, and pipelines further batches once the logs are known to agree. A mismatch produces a conflict hint and a return to one probe at a time. Success acknowledges only the range the RPC covered, after it is on disk.
- **Commit.** The leader commits the highest index on a majority if its term is the leader's own. Followers advance commit only through the prefix they have proved matches.
- **Membership.** Every server uses the latest configuration in its log, committed or not. In a joint configuration, elections, commits, reads, leases and check-quorum need both majorities. Any leader finishes a joint change it finds. A leader outside the new configuration steps down once that commits; a removed server keeps standing for election until then, because it may be the only one that can win.
- **Snapshots.** An image carries its index, term and configuration. Chunks are resumed from where the follower says it is, which may be the start after a restart. A follower whose log already holds the snapshot's last entry keeps its log.
- **Reads.** ReadIndex needs a commit in the current term and a round of heartbeats answered by a voter quorum. A lease runs from the send time of the oldest heartbeat a quorum has answered, for an election timeout minus a drift bound supplied by the caller, and ends for good when the leader starts a transfer.
- **Exactly once.** Each write carries `(client, seq)`. The latest result per client is kept and replayed. An older sequence is refused, and so is a command whose session has expired.

The simulator is a single-threaded scheduler driven by one seed. Every server has its own clock rate, and its log is the daemon's write-ahead log on a directory in memory that can fail or lose power at any operation. A crash may fall between any two effects. From outside, the simulator checks that promises are durable before they are sent, that each commit is on the disks of a quorum, that every replica reaches the same state at each index, that no lease or read outlives its leader, and that the cluster converges once faults stop. The linearizability checker treats operations without a reply as open-ended and searches for a sequential witness per key.

## Test results measured here

Commands used: `go test ./...`, `go test -race ./...`, `gofmt -l cmd internal`, `go vet ./...`, `npm test`, `npm run test:browser`.

- 100,000 chaos seeds passed (`sim --seeds 1..100000 --nemesis chaos`, run in ten parts), each with 400 faulty and 240 calm ticks and 3 to 7 servers. How often they reached rare states:

| state | events | runs |
| --- | ---: | ---: |
| bridged partition | 66,211 | 46,107 |
| crash | 759,568 | 99,979 |
| crash between effects | 98,746 | 63,765 |
| crash in joint configuration | 106,339 | 49,944 |
| crash while receiving a snapshot | 35,417 | 24,244 |
| deposed leader not yet aware | 42,803 | 7,438 |
| duplicate answered from the session | 3,746,387 | 85,447 |
| election won | 544,667 | 100,000 |
| election won by a lone voter | 39,332 | 22,740 |
| election won in joint configuration | 71,159 | 46,177 |
| joint configuration proposed | 136,313 | 79,729 |
| leader crash | 244,555 | 94,858 |
| leader crash in joint configuration | 51,193 | 37,475 |
| leadership transfer: stale message | 28,330 | 12,831 |
| leadership transfer: started | 29,461 | 24,916 |
| leadership transfer: target told to campaign | 61,777 | 28,512 |
| learner promoted | 26,534 | 16,492 |
| lease read refused | 563,116 | 53,413 |
| lease read served | 2,975,355 | 56,233 |
| log suffix truncated | 103,438 | 56,291 |
| partition in joint configuration | 39,926 | 31,796 |
| power loss | 380,373 | 97,753 |
| read index confirmed | 2,550,594 | 93,947 |
| snapshot installed | 227,588 | 67,058 |
| snapshot offered to a longer log | 94,080 | 33,191 |
| snapshot transfer moved back | 26,730 | 12,712 |
| stale snapshot chunk | 674,188 | 68,322 |
| storage error | 97,266 | 62,765 |
| storage error while truncating | 15,017 | 13,197 |
| vote request refused for a live leader | 26,989 | 16,990 |

- `go test` repeats 5,000 of these seeds and fails if a state in the list is never reached. `go test -race -short ./...` is green.
- The checker agrees with a brute-force reference on 20,000 random overlapping histories, some without replies (8,939 accepted, 11,061 rejected), and rejects 15 named anomalies.
- The WAL is killed at each of 17,146 storage operations of random workloads, as a process kill and as a power loss; no synced entry is lost. Flipping a bit anywhere in a durable record makes recovery refuse to start.
- A test runs three processes over TCP and sends 12 SIGKILLs, including all three at once, while four clients advance counters by compare-and-swap. Every acknowledged step survives exactly once.
- The thesis figure-8 scenario is a unit test, and each defect found by the audit has one.
- The Playwright suite covers rendering, scrubbing, filtering, scenario switching, keyboard navigation, event inspection and a 390px viewport with no horizontal overflow.

Mutation campaign: every bug faces the same chaos runs the correct code passes, with no tailored schedule (`mutationHorizon = 1500`). The number is the first seed that is rejected.

| planted bug | | first seed |
| --- | --- | ---: |
| `commit-prev-term` | commit an earlier-term entry by counting | 2 |
| `skip-fsync-vote` | never persist the vote | 1 |
| `forget-reset-votes` | keep votes from an earlier term | 3 |
| `wrong-conflict` | move Next the wrong way after a rejection | 1 |
| `accept-stale-snapshot` | install a snapshot behind the commit index | 3 |
| `lease-no-clock` | let clock drift lengthen the lease | 39 |
| `no-prevote` | campaign without a pre-vote | 1 |
| `commit-no-quorum` | commit after one acknowledgement | 1 |
| `double-vote` | vote twice in a term | 145 |
| `truncate-future` | drop entries beyond the RPC | 1 |
| `apply-uncommitted` | apply on append | 1 |
| `vote-send-before-persist` | send the vote, then persist it | 1 |
| `append-ack-before-persist` | acknowledge, then persist | 1 |
| `vote-ignores-log` | skip the up-to-date check | 1 |
| `vote-ignores-lease` | vote while promised to a leader | 434 |
| `restart-forgets-lease` | vote right after a restart | 807 |
| `lease-from-reply` | start the lease when the reply arrives | 267 |
| `lease-after-transfer` | keep the lease during a transfer | 101 |
| `read-no-quorum` | skip the ReadIndex round | 20 |
| `read-learner-ack` | let learners confirm a read | 300 |
| `read-before-term-commit` | read before committing in the term | 1 |
| `conf-on-commit` | adopt a configuration only when committed | 1 |
| `conf-no-rollback` | keep a truncated configuration | 9 |
| `joint-one-majority` | need only the new majority | 2 |
| `learner-counts` | count learners towards commit | 1 |
| `snapshot-drops-conf` | leave the configuration out of snapshots | 1 |
| `snapshot-drops-suffix` | drop acknowledged entries on install | 460 |
| `snapshot-ack-sticky` | never move a transfer back | 435 |
| `joint-never-left` | new leader leaves the cluster joint | 1 |
| `removed-leader-stays` | removed leader keeps leading | 2 |
| `removed-never-campaigns` | removed server never stands | 79 |
| `heartbeat-commit` | commit on a heartbeat without a match | 13 |
| `ack-whole-log` | acknowledge entries not in the RPC | 42 |
| `no-truncate` | keep conflicting entries | 2 |
| `skip-session-dedupe` | run retries again | 1 |
| `snapshot-drops-sessions` | leave sessions out of snapshots | 1 |
| `wal-truncate-rewrites` | empty and rewrite a WAL segment to truncate | 23 |
| `ignore-storage-errors` | carry on after a failed write | 4 |

The mutation test is in `internal/sim/mutation_test.go`; it fails if any bug survives the horizon.

## Development

```sh
go test ./...                    # unit and simulator tests (the long soak is included)
go test -short ./...             # 400 soak seeds, no network tests
go test -race ./...                # race detector (300 soak seeds, no mutation test)
gofmt -l cmd internal
go vet ./...

npm ci
npm test                         # static checks on the generated page
npx playwright test              # browser tests (Chromium 1.65.0)
node scripts/shots.mjs           # regenerate docs/hero.png and docs/mobile.png
```

The browser tests use a local static server on port 5301. `@playwright/test` is pinned to 1.65.0 in `package.json`.

## Limitations

- The daemon takes its membership from `--peers` at startup. Joint consensus is implemented and tested in the state machine and simulator, but there is no live membership command in `ctl`.
- `watch` streams the contacted node's applied state; it is an observation aid, not a linearizable watch.
- Snapshot chunks are stop-and-wait, and a snapshot serialises the whole store on the driver goroutine.
- Session registration is implicit: the retry of a session's very first command, after that session has expired, runs as new.
- The bootstrap configuration is not recorded on disk; restarting the cluster with a different `--peers` is not detected.
- The WAL cannot tell bit rot in its very last record from a torn write, and drops that record.
- Requests above 1 MiB are refused. Raft messages are JSON with a checksum, and anyone who can reach the port can inject them.
- The simulator does not inject silent bit rot; the WAL tests do.
- Some planted lease and read bugs need hundreds of seeds. A real bug with a narrower window could still be missed.
- There is no TLS, authentication or WAN transport.
- Metrics are a small text endpoint, not a complete operational surface.
- The linearizability checker partitions by key. That is sound for this register store, but it is not a general transaction checker.

## License

MIT. See `LICENSE`.
