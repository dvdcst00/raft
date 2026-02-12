# Design notes

This is an implementation of the Raft consensus algorithm as described in
[*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf) by Diego
Ongaro and John Ousterhout, with a replicated key value store on top of it.

The scope is closed on purpose. Everything in the paper's core, sections 5 and 7, is implemented and
tested. Everything outside it is left out and named, at the bottom of this page, rather than half
built.

## The shape of it

The unusual decision is at the very centre: **the consensus algorithm owns no threads, no clock and
no sockets.**

```csharp
public RaftOutput Tick();                      // one unit of logical time has passed
public RaftOutput Receive(RaftMessage message); // a peer said something
public ProposeResult Propose(string command);   // a client wants something committed
```

`RaftNode` is a pure state machine. It reads its durable state through `IRaftStorage`, applies
committed entries to an `IStateMachine`, and hands back a list of messages it would like sent. It
never sends them. A host does that.

Everything else follows from this:

| Project | Responsibility |
| ------- | -------------- |
| `Raft.Domain` | `LogEntry`, `HardState`, `Snapshot`, `RaftRole`. No dependencies. |
| `Raft.Consensus` | The algorithm, the RPC contracts, an in memory log and a key value state machine. |
| `Raft.Simulation` | A whole cluster on a logical clock, with the network modelled explicitly. |
| `Raft.Infrastructure` | File backed storage, the HTTP transport, and the host that supplies the clock and the concurrency. |
| `Raft.Node` | One server: peer routes, the key value API and fault injection. |
| `Raft.Dashboard` | A live view of the cluster, and the controls to break it. |
| `Raft.Benchmarks` | An in process cluster on a real clock, for measuring. |
| `Raft.Tests` | Unit tests against the paper's figures, plus randomized simulation runs. |

### Why it is worth the indirection

A distributed algorithm is hard to test for the usual reason: the bugs live in interleavings you
cannot reproduce. A node that reads `DateTime.UtcNow` and writes to a socket can only be tested by
running it and hoping the bad schedule happens.

With the I/O lifted out, a cluster becomes a function of a seed:

```csharp
var cluster = new SimulatedCluster(new SimulationOptions { Seed = 31337 });
var safety = new SafetyMonitor(cluster);

cluster.RunChaos(4000, new FaultProfile(), _ => safety.Check());

safety.ThrowIfViolated();
```

That run crashes servers, splits the network, drops five percent of messages and checks Raft's five
safety properties on every tick. It takes about a second, it is deterministic, and a failure is
reported with the seed that produced it. The same `RaftNode` class then runs in production behind an
HTTP transport, so the thing being tested is the thing being shipped.

## Election

Standard, section 5.2, with the randomized timeout that makes split votes rare and self correcting:
each server draws a fresh timeout in `[ElectionTimeoutMinTicks, ElectionTimeoutMaxTicks)` every time
it resets its election timer, including at the start of each election attempt.

The one subtlety worth pointing at is the vote restriction from section 5.4.1. A voter grants its
vote only to a candidate whose log is at least as up to date as its own: the later last term wins,
and on a tie the longer log wins. Without it a candidate missing committed entries could take office
and overwrite them, and the Leader Completeness property would be false.

A new leader appends a blank entry for its own term, section 8. It looks like a curiosity until you
read the commit rule below: without an entry of its own, a leader cannot commit anything at all, and
so cannot learn which of its predecessors' entries are safe.

## Replication

`AppendEntries` carries `prevLogIndex` and `prevLogTerm`. A follower stores the new entries only if
it holds a matching entry there, which by induction means the two logs agree on everything before it:
the Log Matching Property.

Two details that are easy to get wrong, and are tested directly:

**Truncation is conditional.** A follower deletes entries only where they genuinely conflict, that
is where the same index holds a different term. Truncating on every append would let a delayed
retransmission of an older request silently delete entries the follower had since accepted.

**Rejections carry a hint.** A follower that rejects reports the term it holds at the conflicting
index and the first index of that term, so the leader can skip a whole term per round trip instead of
walking back one index at a time. Every follower log in Figure 7 of the paper is repaired in at most
one rejection per distinct term in it, and `LogReplicationTests` asserts that bound.

### The commit rule

A leader advances its commit index to the highest `N` such that a majority of `matchIndex` values
reach `N` **and** `log[N].term == currentTerm`.

That second clause is the whole of section 5.4.2, and Figure 8 is the counterexample it exists to
prevent: an entry from an earlier term can sit on a majority and still be overwritten by a future
leader. Committing an entry from the current term commits everything before it in one step, which is
why the blank entry a new leader appends matters.

## Storage and durability

`FileRaftStorage` keeps three files per server:

```
state.dat      the current term and the vote, rewritten in place
log.dat        an append only sequence of framed entries
snapshot.dat   the latest snapshot
```

Every write reaches the disk before the method returns. The paper's requirement, that persistent
state be durable before the server replies to the RPC that changed it, is not a performance
suggestion: a server that forgot the vote it cast could vote twice in one term and elect two leaders.

Each log record is a length, an FNV-1a checksum and a payload. A crash mid append leaves a partial
record at the tail of the file, and recovery stops at the first record that does not verify and cuts
the file back to that point. Discarding it is safe precisely because it was never acknowledged, so no
leader could have counted it toward a commit.

`state.dat` and `snapshot.dat` are written to a temporary file and renamed over the real one, so a
crash leaves either the old file or the new one and never a mixture.

The log is also held in memory. That caps how much log a server can hold, and the cap is exactly what
snapshotting exists to enforce: with a `SnapshotThreshold` set, the resident log stays bounded no
matter how long the cluster runs.

## Snapshotting

Section 7. Each server independently takes a snapshot once it has applied `SnapshotThreshold` entries
past its last one, and discards the entries the snapshot replaces. The snapshot keeps the index and
term of its last entry alive so the consistency check for the first entry after it still has
something to match against.

A leader that has discarded the next entry a follower needs cannot catch it up from the log, so it
sends `InstallSnapshot` instead. Snapshots are split into chunks. That is not an optimisation: each
chunk is a sign of life from the leader, so restoring a large snapshot does not cost the follower an
election timeout.

Figure 13, step 6 is implemented as written. A follower that already holds the entry the snapshot
ends at keeps everything after it; a follower whose log contradicts the snapshot throws all of it
away.

## Reads

`GET /kv/{key}` on the leader answers from its own state machine. This is one round trip cheaper and
it can be stale: a leader that has been deposed by a partition it has not noticed yet will keep
answering from state that is no longer current.

`GET /kv/{key}?linearizable=true` proposes the read as a log entry instead. It is ordered against
every write, and it cannot be served by a deposed leader, because a deposed leader cannot commit.

Section 8 describes a cheaper strict read: exchange heartbeats with a majority before answering,
rather than writing to the log. It is not implemented here, and the query parameter is the honest
alternative. It is slower and it is correct, which is the right way round for a default you have to
ask for.

## Concurrency

`RaftNode` is not thread safe, and `RaftHost` serializes every path into it through one mutex.

This is a correctness decision rather than a compromise. The ordering the paper requires, such as
persisting a vote before replying to the request that asked for it, only holds if nothing else is
mutating the server at the same time. Consensus is a serial problem: the throughput comes from
batching entries into one `AppendEntries`, not from concurrent state transitions. The benchmark table
in the [README](https://github.com/dvdcst00/raft#benchmarks) shows what batching buys and what
serialization costs.

Messages leave the lock before they are sent. Holding it across a network call would let one
unreachable follower stall the whole server, which is the failure Raft exists to survive.

## What is deliberately not here

Each of these is a real piece of work, and pretending otherwise by half implementing it would be
worse than leaving it out.

- **Membership changes (section 6).** The cluster is configured statically. Joint consensus is a
  second consensus problem layered on the first, and it deserves its own implementation rather than a
  sketch.
- **Pre-vote.** A server that was partitioned away comes back with an inflated term and forces an
  election it then loses, briefly disrupting a perfectly healthy leader. You can watch this happen in
  the dashboard: split two servers off, wait, and heal. The fix is in Ongaro's thesis rather than the
  paper, and it is not implemented.
- **Client session deduplication (section 8).** Raft gives at least once execution: a client whose
  request commits but whose response is lost will retry, and the command runs twice. The paper's
  answer is a serial number per client and a table of the last response per session. Until that
  exists, treat commands as needing to be idempotent.
- **Read-index reads.** See above.
- **Transport security.** Peers trust each other and the admin routes are unauthenticated. This
  belongs on a trusted network or behind something that is not this.

## When you should not use this

If you need a production key value store, use etcd or Consul: they have the membership changes, the
client sessions, the wire compatibility and the years of operational scar tissue.

This one is worth reading if you want to see the algorithm rather than an implementation of it: the
core is about a thousand lines with the paper's section numbers in the comments, and the tests are
the paper's own figures.
