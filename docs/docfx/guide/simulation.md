# Simulating a cluster

Distributed bugs live in interleavings you cannot reproduce. A node that reads the clock and writes
to a socket can only be tested by running it and hoping the bad schedule happens.

Because <xref:Raft.Consensus.Node.RaftNode> has neither, an entire cluster becomes a function of
a seed:

```csharp
var cluster = new SimulatedCluster(new SimulationOptions { Seed = 31337 });
var safety = new SafetyMonitor(cluster);

cluster.RunChaos(4000, new FaultProfile(), _ => safety.Check());

safety.ThrowIfViolated();
```

That run crashes servers, splits the network, drops five percent of messages and checks Raft's five
safety properties on every tick. It takes about a second, and a failure comes with the seed that
reproduces it.

## The scheduler

<xref:Raft.Simulation.SimulatedCluster> runs every server in one thread on a logical clock. A
tick delivers every message whose latency has elapsed, then advances every running server. Nothing
is concurrent, so an interleaving that breaks safety is one the scheduler chose rather than one the
operating system happened to produce.

Every random decision, election timeouts and message latency included, comes from a single seeded
source. Ties between messages arriving on the same tick are broken by send order, so a run never
depends on collection internals.

## What can go wrong

<xref:Raft.Simulation.NetworkFaults> models loss and partitions. A partition is symmetric and
total, and reachability is checked on arrival rather than on send, so a split that forms while a
message is in flight swallows it, which is what a real one does.

<xref:Raft.Simulation.SimulatedNode> draws the line that matters between a crash and a restart.
Its storage stands in for the disk and survives; the node and the state machine are thrown away and
rebuilt, exactly as a real process would be. A restarted server therefore has to rediscover its
commit index from the leader and re-apply the log on top of its last snapshot, and any bug in that
path shows up here rather than in production.

<xref:Raft.Simulation.FaultProfile> drives all of it on a schedule:

```csharp
cluster.RunChaos(4000, new FaultProfile
{
    CrashChance = 0.004,
    PartitionChance = 0.006,
    DropRate = 0.05,
    MaxCrashed = 2,
});
```

The defaults are harsher than any real deployment. Raft's safety properties are not supposed to
depend on the network being reasonable; only its liveness is, which is why a chaos run asserts
safety continuously and progress only once the faults stop.

## The monitor

<xref:Raft.Simulation.SafetyMonitor> checks all five properties from Figure 3 of the paper:

| Property | What it forbids |
| --- | --- |
| Election Safety | Two leaders in one term. |
| Leader Append-Only | A leader overwriting or deleting its own entries. |
| Log Matching | Two logs agreeing at an index and term but differing below it. |
| Leader Completeness | A leader of a later term missing an entry committed in an earlier one. |
| State Machine Safety | Two servers applying different entries at the same index. |

Log Matching is checked at the highest index where two terms agree and then downward, rather than
upward from the bottom. Looking the other way would miss the interesting failure, where two logs
diverge in the middle and happen to line up again above it.

There is also a test that corrupts a log on purpose and asserts the monitor catches it. A checker
that cannot fail proves nothing.
