using Raft.Consensus.StateMachines;
using Raft.Domain;
using Raft.Simulation;

namespace Raft.Tests.Simulation;

/// <summary>
/// The load bearing tests. Each one runs a cluster under a randomized schedule of crashes,
/// partitions and lost messages, and asserts Raft's five safety properties on every single tick.
/// Safety is unconditional, so no amount of network abuse excuses a violation.
/// </summary>
public sealed class SafetyPropertyTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(7)]
    [InlineData(31)]
    [InlineData(104)]
    [InlineData(2718)]
    [InlineData(31337)]
    public void SafetyHoldsUnderARandomizedFaultSchedule(int seed)
    {
        var cluster = new SimulatedCluster(new SimulationOptions { Seed = seed });
        var safety = new SafetyMonitor(cluster);
        var writes = 0;

        cluster.RunChaos(4000, new FaultProfile(), tick =>
        {
            if (tick.Now % 20 == 0 && tick.TryPropose(KeyValueCommand.Set($"k{writes}", $"v{writes}").Serialize(), out _))
            {
                writes++;
            }

            safety.Check();
        });

        safety.ThrowIfViolated();

        // A run that never elected anyone would satisfy safety trivially, so make sure the schedule
        // actually exercised the algorithm.
        Assert.True(writes > 0, "the cluster never accepted a write, so this proved nothing");
    }

    [Theory]
    [InlineData(5)]
    [InlineData(77)]
    [InlineData(9001)]
    public void SafetyHoldsWithSnapshottingTurnedOn(int seed)
    {
        // Compaction is where safety checking gets awkward and therefore interesting: a server can
        // now be missing entries it once held, and a lagging one has to be caught up by transfer.
        var cluster = new SimulatedCluster(new SimulationOptions
        {
            Seed = seed,
            SnapshotThreshold = 12,
            SnapshotChunkBytes = 64,
        });
        var safety = new SafetyMonitor(cluster);

        cluster.RunChaos(4000, new FaultProfile(), tick =>
        {
            if (tick.Now % 8 == 0)
            {
                tick.TryPropose(KeyValueCommand.Set($"k{tick.Now % 40}", $"v{tick.Now}").Serialize(), out _);
            }

            safety.Check();
        });

        safety.ThrowIfViolated();
        Assert.Contains(cluster.Nodes, node => node.Storage.SnapshotIndex > 0);
    }

    [Theory]
    [InlineData(13)]
    [InlineData(101)]
    public void TheClusterRecoversAndAgreesOnceTheFaultsStop(int seed)
    {
        // Liveness, unlike safety, is conditional: it is only owed once a majority can talk again.
        var cluster = new SimulatedCluster(new SimulationOptions { Seed = seed });
        var safety = new SafetyMonitor(cluster);

        cluster.RunChaos(3000, new FaultProfile(), _ => safety.Check());

        cluster.Recover();
        Assert.True(cluster.RunUntil(c => c.Leader is not null, maxTicks: 2000), "no leader after recovery");

        Assert.True(cluster.TryPropose(KeyValueCommand.Set("settled", "yes").Serialize(), out var index));
        Assert.True(
            cluster.RunUntil(c => c.Nodes.All(node => node.Raft.LastApplied >= index), maxTicks: 4000),
            "the cluster never converged after recovery");

        safety.Check();
        safety.ThrowIfViolated();

        // Every server applied the same commands in the same order, so they hold the same store.
        var reference = cluster.Nodes[0].Machine.Snapshot();
        Assert.All(cluster.Nodes, node => Assert.Equal(reference, node.Machine.Snapshot()));
    }

    [Fact]
    public void TheMonitorCatchesALogItWasNeverSupposedToSee()
    {
        // A checker that cannot fail proves nothing, so hand it a log that breaks Log Matching and
        // make sure it says so. Rewriting an entry in place while keeping its term is precisely the
        // corruption the property forbids.
        var cluster = new SimulatedCluster(new SimulationOptions { NodeCount = 3, Seed = 2 });
        var safety = new SafetyMonitor(cluster);
        cluster.RunUntil(c => c.Leader is not null);
        Assert.True(cluster.TryPropose(KeyValueCommand.Set("a", "1").Serialize(), out var index));
        cluster.RunUntil(c => c.Nodes.All(node => node.Storage.LastIndex >= index));

        safety.Check();
        Assert.Empty(safety.Violations);

        var victim = cluster.Nodes.First(node => node.Id != cluster.Leader!.Id);
        Assert.True(victim.Storage.TryGetTerm(index, out var term));
        victim.Storage.TruncateFrom(index);
        victim.Storage.Append([LogEntry.ForCommand(index, term, KeyValueCommand.Set("a", "tampered").Serialize())]);

        safety.Check();

        Assert.NotEmpty(safety.Violations);
        Assert.All(safety.Violations, violation => Assert.Equal(SafetyProperty.LogMatching, violation.Property));
        Assert.Throws<InvalidOperationException>(safety.ThrowIfViolated);
    }
}
