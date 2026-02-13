# Raft

An implementation of the [Raft consensus algorithm](https://raft.github.io/raft.pdf) in .NET, with a
replicated key value store on top and a console that lets you break the cluster while you watch.

The scope is closed. Sections 5 and 7 of the paper are implemented and tested against the paper's own
figures. Everything outside them is [named rather than half built](docs/docfx/guide/design.md#what-is-deliberately-not-here).

**[dvdcst00.github.io/raft](https://dvdcst00.github.io/raft)** carries the guide and the
generated .NET API reference.

## The decision everything else follows from

**The algorithm owns no threads, no clock and no sockets.**

```csharp
public RaftOutput Tick();                       // one unit of logical time has passed
public RaftOutput Receive(RaftMessage message);  // a peer said something
public ProposeResult Propose(string command);    // a client wants something committed
```

`RaftNode` is a pure state machine. It reads its durable state through an interface, applies
committed entries to a state machine, and hands back the messages it would like sent. Something else
sends them.

That is not an aesthetic choice. Distributed bugs live in interleavings you cannot reproduce, so a
node that reads the clock and writes to a socket can only be tested by running it and hoping the bad
schedule happens. With the I/O lifted out, an entire cluster becomes a function of a seed:

```csharp
var cluster = new SimulatedCluster(new SimulationOptions { Seed = 31337 });
var safety = new SafetyMonitor(cluster);

cluster.RunChaos(4000, new FaultProfile(), _ => safety.Check());

safety.ThrowIfViolated();
```

That run crashes servers, splits the network, drops five percent of messages and checks Raft's five
safety properties **on every tick**. It takes about a second, it is deterministic, and a failure
comes with the seed that reproduces it. The same `RaftNode` then runs in production behind an HTTP
transport, so the thing under test is the thing being shipped.

## Architecture

```mermaid
flowchart LR
    Client -->|PUT /kv/colour| Node[Raft.Node]
    Node -->|not the leader, 307| Client
    Node --> Host[RaftHost: clock, lock, network]
    Host --> Core[RaftNode: the algorithm, no I/O]
    Core --> Store[(term, vote, log, snapshot)]
    Core --> KV[key value state machine]
    Host -->|AppendEntries| Peers[four other servers]
    Sim[SimulatedCluster] --> Core
```

| Project | Responsibility |
| ------- | -------------- |
| `Raft.Domain` | `LogEntry`, `HardState`, `Snapshot`, `RaftRole`. No dependencies. |
| `Raft.Consensus` | The algorithm, the RPC contracts, an in memory log and a key value state machine. |
| `Raft.Simulation` | A whole cluster on a logical clock, with the network modelled explicitly. |
| `Raft.Infrastructure` | File backed storage, the HTTP transport, and the host that supplies the clock and the concurrency. |
| `Raft.Node` | One server: peer routes, the key value API and fault injection. |
| `Raft.Dashboard` | A live view of the cluster, and the controls to break it. |
| `Raft.Benchmarks` | An in process cluster on a real clock, for measuring. |
| `Raft.Tests` | The paper's figures as unit tests, plus randomized simulation runs. |

## Quick start

```bash
docker compose up --build
```

Five servers on ports 8081 to 8085. Write to any of them and a follower will point you at the leader:

```bash
curl -X PUT http://localhost:8081/kv/colour \
  -H 'content-type: application/json' \
  -d '{ "value": "green" }'
```

```json
{ "message": "This server is not the leader. n2 is.", "leaderId": "n2", "leaderAddress": "http://localhost:8082/kv/colour" }
```

```bash
curl -X PUT http://localhost:8082/kv/colour \
  -H 'content-type: application/json' \
  -d '{ "value": "green" }'
```

```json
{ "key": "colour", "value": "green", "index": 2, "linearizable": true }
```

The call does not return until the entry is committed on a majority, so a `200` means the write
survives the loss of any minority of the cluster. The full HTTP surface is in
[docs/docfx/guide/api.md](docs/docfx/guide/api.md), and interactive Swagger is at `http://localhost:8081/swagger`.

## Watching it break

The console at `http://localhost:8090` polls every server directly and reconciles nothing, because
during a partition two servers genuinely disagree and that is the interesting part.

The log is drawn as a matrix, one row per server and one cell per index, coloured by the term the
entry was created in. That is Figure 6 of the paper, live: two servers holding the same index in the
same colour hold the same command, and a colour change down a column is a log about to be repaired.

The controls partition, stall and slow individual servers. Split two off from a five server cluster
and you can watch what the algorithm promises actually happen:

- the majority side keeps committing, and its term does not move
- the minority side elects candidate after candidate that can never win, and its term climbs into
  the hundreds while its commit index does not move at all
- healing the split makes the stale side adopt the newer log, and nothing committed is lost

That last point is Raft's Leader Completeness property, and it is also the third of the five
invariants the test suite asserts on every tick of every randomized run.

## Benchmarks

An in process cluster on a real clock, with the network taken out: every server runs in one process
over a loopback transport, so the numbers reflect fsyncs, the majority wait and the serialization
through each server's lock rather than the speed of a link. 20,000 writes per run.

**One writer at a time.** Nothing can batch, so every write pays a full majority round trip. The
message count is the headline: exactly `2 × (N − 1)` per commit, one request and one reply per
follower, which is the theoretical floor.

| Servers | Commits/s | p50 ms | p95 ms | p99 ms | Msgs/commit | Entries/append |
| ------- | --------- | ------ | ------ | ------ | ----------- | -------------- |
| 1       | 22,138    | 0.03   | 0.05   | 0.07   | 0.0         | 0.0            |
| 3       | 11,755    | 0.06   | 0.12   | 0.17   | 4.0         | 1.0            |
| 5       | 18,720    | 0.03   | 0.05   | 0.12   | 7.9         | 1.0            |

**Sixty four writers in flight.** The leader now has work waiting every time it sends, so one
AppendEntries carries twenty odd entries instead of one and the round trip is amortised across all
of them. Messages per commit falls to around one, from four and eight: the majority round trip is no
longer paid per write.

| Servers | Commits/s | p50 ms | p95 ms | p99 ms | Msgs/commit | Entries/append |
| ------- | --------- | ------ | ------ | ------ | ----------- | -------------- |
| 1       | 83,264    | 0.53   | 0.94   | 9.04   | 0.0         | 0.0            |
| 3       | 57,265    | 0.71   | 2.62   | 9.53   | 0.9         | 24.0           |
| 5       | 48,461    | 0.80   | 5.27   | 10.87  | 1.4         | 22.2           |

**What durability costs.** An fsync on the critical path is not optional: the paper requires the log
to be durable before the server replies to the RPC that changed it, or a restarted server could vote
twice in one term. It doubles the latency of a lone write and costs about a third of the throughput,
and under load, where every server is syncing, it costs closer to two thirds. This is the price of
the guarantee rather than an inefficiency to tune away.

| Log     | Writers | Commits/s | p50 ms | p95 ms | p99 ms | Entries/append |
| ------- | ------- | --------- | ------ | ------ | ------ | -------------- |
| memory  | 1       | 25,930    | 0.02   | 0.04   | 0.07   | 1.1            |
| on disk | 1       | 15,537    | 0.04   | 0.07   | 0.18   | 1.1            |
| memory  | 64      | 48,480    | 0.80   | 2.36   | 15.16  | 22.7           |
| on disk | 64      | 17,679    | 1.80   | 10.48  | 19.25  | 22.4           |

**The batch ceiling** is what the throughput actually rests on. Capping AppendEntries at one entry
also defeats the batching, so the leader is back to a round trip per entry per follower, and
throughput falls by nearly three orders of magnitude. Two thousand writes here rather than twenty
thousand, because the slow row would otherwise dominate the whole harness, which is itself the point.

| Batch | Commits/s | p50 ms | p95 ms | p99 ms | Msgs/commit | Entries/append |
| ----- | --------- | ------ | ------ | ------ | ----------- | -------------- |
| 1     | 95        | 427.14 | 1,778  | 2,136  | 2,107.1     | 1.0            |
| 16    | 33,247    | 1.14   | 9.76   | 15.16  | 1.7         | 15.8           |
| 256   | 72,958    | 0.66   | 0.99   | 6.85   | 0.5         | 23.8           |

Reproduce with:

```bash
dotnet run -c Release --project Raft.Benchmarks
```

### What the harness caught

The first version of these tables reported 381 messages per commit on a three server cluster, where
theory says four. The cause was in the algorithm, not the harness: `Propose` broadcast an
AppendEntries to every follower on every single proposal, so sixty four concurrent writers produced
sixty four overlapping batches per follower and the leader spent its round trips re-sending entries
instead of committing them.

The fix is one bit per follower. While an AppendEntries carrying entries is outstanding to a server,
new proposals do not send again: they accumulate in the log and ride along with the next send, and a
heartbeat clears the bit so a lost message cannot wedge a follower forever. Throughput on three servers went from
739 to over ten thousand commits per second, and the message count fell to the theoretical floor of
`2 × (N − 1)`.

The giveaway had been sitting in the table the whole time: the on disk run was *faster* than the in
memory one, because fsync slowed the leader enough to force the batching it should have been doing
anyway.

## Testing

```bash
dotnet test
```

Unit tests drive a leader and a follower by hand so each rule can be pinned down on its own, using
the paper's figures directly:

- **Figure 7**, every shape a follower's log can take when a new leader comes to power, and the
  requirement that all six converge. The test also asserts the repair costs at most one rejected
  AppendEntries per distinct term in the follower's log, which is what the conflict hint buys.
- **Figure 8**, the entry from an earlier term that sits on a majority and still must not be
  committed.
- **Figure 13**, a snapshot that is a prefix of the follower's log keeps the entries after it; one
  that contradicts it replaces the whole thing.

On top of that, `SafetyPropertyTests` runs randomized fault schedules and asserts all five properties
from Figure 3 on every tick, with and without snapshotting turned on. There is also a test that
corrupts a log on purpose and asserts the safety monitor catches it, because a checker that cannot
fail proves nothing.

## Design notes

The [documentation site](https://dvdcst00.github.io/raft/) has the guide and a reference for
every public type, generated from the XML doc comments that the build already treats as mandatory.

[docs/docfx/guide/design.md](docs/docfx/guide/design.md) covers the commit rule and why it needs the leader's blank entry,
the on disk format and how a torn write is recovered, the two kinds of read and which one can be
stale, and the list of things deliberately left out: membership changes, pre-vote, and client session
deduplication.

If you need a production key value store, use etcd or Consul. This one is worth reading if you want
to see the algorithm rather than an implementation of it.
