# Raft in .NET

An implementation of the [Raft consensus algorithm](https://raft.github.io/raft.pdf),
with a replicated key value store on top of it.

The scope is closed. Sections 5 and 7 of the paper are implemented and tested against the paper's
own figures. Everything outside them is
[named rather than half built](guide/design.md#what-is-deliberately-not-here).

## The decision everything else follows from

The algorithm owns no threads, no clock and no sockets:

```csharp
public RaftOutput Tick();                        // one unit of logical time has passed
public RaftOutput Receive(RaftMessage message);  // a peer said something
public ProposeResult Propose(string command);    // a client wants something committed
```

<xref:Raft.Consensus.Node.RaftNode> is a pure state machine. It reads its durable state through
<xref:Raft.Consensus.Abstractions.IRaftStorage>, applies committed entries to an
<xref:Raft.Consensus.Abstractions.IStateMachine>, and hands back the messages it would like sent.
Something else sends them.

That is what makes an entire cluster a function of a seed, and it is why the safety properties can
be asserted on every tick of a randomized fault schedule rather than hoped for.

## Where to go

| | |
| --- | --- |
| [Getting started](guide/getting-started.md) | Run a five server cluster and write to it. |
| [The consensus core](guide/consensus.md) | Election, replication, the commit rule and compaction. |
| [Simulating a cluster](guide/simulation.md) | The deterministic scheduler and the safety monitor. |
| [Design notes](guide/design.md) | Trade offs, the on disk format, and what was left out. |
| [HTTP API](guide/api.md) | The key value store, cluster state and fault injection. |
| [.NET API](api/index.md) | Generated reference for the domain, consensus and simulation libraries. |
