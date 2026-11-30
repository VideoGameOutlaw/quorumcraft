# Quorumcraft

[Open the visual debugger](https://videogameoutlaw.github.io/quorumcraft/)

Quorumcraft is a Raft implementation in Go, a deterministic failure simulator with a linearizability checker, and a visual debugger for what happened.

> Built by DeepSeek V4 Pro and DeepSeek V4.1 Flash, directed and reviewed by Claude Opus 5.5, published as an experiment.

![The Quorumcraft debugger showing a partitioned leader](docs/hero.png)

`internal/raft` is a pure state machine: `Step(message)` and `Tick()` return a list of effects, and nothing inside the package starts a goroutine, reads a clock, or touches a socket. The simulator controls time and the network, so a failing seed is a complete reproduction. The TCP daemon uses the same state machine with a checksummed WAL and fsync.

The screenshot is generated from `docs/index.html`, which embeds four curated traces and works as a static page.

## What is here

- Leader election with pre-vote and check-quorum.
- Log replication with batching, pipelining across proposals, and fast conflict backtracking.
- The Raft 5.4.2 commit rule: only entries from the current term are committed by counting, and earlier entries commit indirectly.
- Joint-consensus membership changes and learners.
- Snapshots with local compaction and acknowledged, retransmitting, chunked InstallSnapshot.
- ReadIndex reads gated on a current-term commit, plus leases with an explicit clock-skew bound.
- Client sessions for exactly-once writes, carried in the replicated state machine and snapshots.
- A deterministic simulator with crashes, torn/durable WAL recovery, symmetric and one-way partitions, drops, duplicates, reordering, disk stalls, clock skew and membership churn.
- Invariants checked every tick and a Wing-Gong/Lowe linearizability checker partitioned by key with memoisation.
- Automatic shrinking of a failing seed to a minimal nemesis script and tick count.
- Twelve plantable bugs and a mutation test that shows the simulator catches each one.
- A real TCP key-value cluster: `serve`, `ctl`, forwarding from followers, a compact framed protocol, a text metrics endpoint, structured `log/slog` output and graceful shutdown.
- A self-contained visual debugger with a space-time diagram, message filters, scrubbing, keyboard controls and a log view at the scrubber.

## Run it

Requirements: Go 1.22 or newer. The library has no third-party dependencies.

```sh
# Build the command
go build ./cmd/quorumcraft

# Run 1,000 deterministic chaos seeds in parallel
go run ./cmd/quorumcraft sim --seeds 1..1000 --nemesis chaos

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

`ctl` accepts get, put, cas, delete, scan and watch. Writes carry a client session (`--session`, `--seq`); retrying the same session and sequence is safe. `serve` writes a checkpointed WAL under `--data`, snapshots after `--snap-entries` applied entries, exposes `/metrics` and `/healthz`, and shuts down on SIGINT/SIGTERM.

### Nemesis scripts

`--nemesis` accepts `chaos`, a file, or an inline newline-separated script. Times are ticks. Lines starting with `#` are comments.

```
crash(1)@50
restart(1)@80
partition(1,2;3)@100          # symmetric split
oneway(1;2,3)@120             # 1 cannot send to {2,3}; {2,3} can send to 1
heal@150
skew(2,15)@160                # node 2's clock drifts by 15 ticks
disk_stall(3)@170
disk_heal(3)@180
add_learner(4)@190
remove_learner(4)@200
minority_leader@220           # leaders plus one voter on the wrong side
isolate_leader@240            # leader alone against everyone
```

`chaos` generates crashes, restarts, partitions in both directions, a disk stall and occasional clock skew from the seed.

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

- **Election.** Pre-vote keeps a returning partition from disrupting a healthy leader. The real election increments the term, persists the vote, and asks for votes. A leader checks quorum and steps down if it loses contact with a majority.
- **Replication.** The leader sends `PrevLogIndex`/`PrevLogTerm` and a batch of entries. A mismatch produces a conflict hint; the leader moves `Next` and retries. Success acknowledges only the RPC's covered range.
- **Commit.** The leader sorts match indices, takes the majority index, and commits it only if its term is the leader's term. Followers advance commit only through the prefix they have proved matches.
- **Snapshots.** Local snapshots compact a prefix and keep the suffix. A lagging follower gets a snapshot in chunks; every chunk is acknowledged, and the leader resends from the last acknowledged byte on loss.
- **Reads.** ReadIndex waits until the leader has committed something in its term, then confirms leadership with a quorum round and reads at the resulting index. Lease reads subtract the caller-supplied clock skew; with an unsafe skew they refuse.
- **Exactly once.** Each command carries `(client, seq)`. The state machine caches the last result per client, so a retry is answered, not re-executed. The simulator flags a repeated sequence that executes without the cache marker.

The simulator is a single-threaded seeded scheduler. Messages have random delay, may drop or duplicate, and partitions are explicit sets. A crash discards volatile state and rebuilds from the durable hard state, WAL entries and snapshot. The linearizability checker groups operations by key, builds the real-time order, and searches for a sequential witness with memoised failures.

## Test results measured here

Commands used: `go test ./...`, `go test -race ./...`, `gofmt -l cmd internal`, `go vet ./...`, `npm test`, `npm run test:browser`.

- The unmodified simulator passed 5,000 chaos seeds (3 voters, 400 ticks, 5% drops, 5% duplicates, crashes and partitions) and 100 five-voter seeds. Under `-race` the soak samples 300 seeds; both runs are green.
- The checker agrees with a brute-force reference on 3,000 random small histories and accepts 2,000 generated legal histories.
- The thesis figure-8 scenario is a unit test: a term-4 leader with its term-2 entry on a majority refuses to commit it, while the planted bug commits it and the term-5 leader then replaces that index.
- WAL tests cover round trips, torn tails, corrupt records, truncation, segment rotation and compaction; native fuzz targets cover WAL recovery and the command/result codec.
- The TCP integration tests start a real three-node cluster, survive a follower loss, restart a node from its WAL, copy the on-disk bytes right after an acknowledged write and boot a fresh cluster from that copy, exercise the forwarded watch stream, and fetch the metrics endpoint.
- The Playwright suite covers rendering, scrubbing, filtering, scenario switching, keyboard navigation, event inspection and a 390px viewport with no horizontal overflow.

Mutation campaign (`mutationHorizon = 120`; first seed that the simulator rejects the buggy build):

| planted bug | first seed |
| --- | ---: |
| commit a previous-term entry by counting | 46 |
| skip fsync of the vote | 2 |
| forget to reset votes | 9 |
| wrong conflict backtrack | 5 |
| accept a stale snapshot | 72 |
| lease read without the clock bound | 19 |
| no pre-vote disruption protection | 1 |
| commit without a quorum | 1 |
| vote twice in a term | 30 |
| truncate a future suffix | 2 |
| apply uncommitted entries | 1 |
| skip session de-duplication | 1 |

The mutation test is in `internal/sim/mutation_test.go`; it fails if any bug survives the horizon.

## Development

```sh
go test ./...                    # unit and simulator tests (the long soak is included)
go test -short ./...             # skip the 5,000-seed soak
go test -race ./...                # race detector (300-seed soak sample)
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
- Snapshot chunks are stop-and-wait. The transfer is reliable but not maximally aggressive.
- The simulator models disk failure as fail-stop and exercises WAL corruption separately; it does not inject silent bit rot into a live disk.
- There is no TLS, authentication or WAN transport.
- Metrics are a small text endpoint, not a complete operational surface.
- The linearizability checker partitions by key. That is sound for this register store, but it is not a general transaction checker.

## License

MIT. See `LICENSE`.
