using Raft.Consensus.StateMachines;
using Raft.Domain;
using Raft.Simulation;

namespace Raft.Tests.Simulation;

public sealed class SimulatedClusterTests
{
    [Fact]
    public void AHealthyCluster_ElectsExactlyOneLeader()
    {
        var cluster = new SimulatedCluster(new SimulationOptions { Seed = 7 });

        Assert.True(cluster.RunUntil(c => c.Leader is not null));
        Assert.Single(cluster.Leaders);
    }

    [Fact]
    public void ACommittedCommand_ReachesEveryServersStateMachine()
    {
        var cluster = new SimulatedCluster(new SimulationOptions { Seed = 7 });
        cluster.RunUntil(c => c.Leader is not null);

        Assert.True(cluster.TryPropose(KeyValueCommand.Set("colour", "green").Serialize(), out var index));
        cluster.RunUntil(c => c.Nodes.All(n => n.Raft.LastApplied >= index));

        Assert.All(cluster.Nodes, node => Assert.Equal("green", node.Machine.Read("colour")));
    }

    [Fact]
    public void TheSameSeed_ProducesTheSameRunTwice()
    {
        // Determinism is what makes a failing run worth reporting: the seed is the whole repro.
        var first = Trace(seed: 42);
        var second = Trace(seed: 42);

        Assert.Equal(first, second);
    }

    [Fact]
    public void DifferentSeeds_ProduceDifferentRuns()
    {
        Assert.NotEqual(Trace(seed: 1), Trace(seed: 2));
    }

    [Fact]
    public void AFollower_RefusesACommandAndTheClusterReportsNoLeaderBeforeAnyElection()
    {
        var cluster = new SimulatedCluster(new SimulationOptions { Seed = 3 });

        Assert.Null(cluster.Leader);
        Assert.False(cluster.TryPropose(KeyValueCommand.Set("a", "1").Serialize(), out _));
    }

    [Fact]
    public void ALeaderKeepsItsTerm_WhileTheNetworkIsHealthy()
    {
        // Section 5.2: heartbeats have to outpace election timeouts, or the cluster churns leaders
        // and never commits anything.
        var cluster = new SimulatedCluster(new SimulationOptions { Seed = 11 });
        cluster.RunUntil(c => c.Leader is not null);
        var term = cluster.Leader!.Raft.CurrentTerm;

        cluster.Run(500);

        Assert.Equal(term, cluster.Leader?.Raft.CurrentTerm);
    }

    [Fact]
    public void ASingleServerCluster_LeadsItselfAndCommitsImmediately()
    {
        var cluster = new SimulatedCluster(new SimulationOptions { NodeCount = 1, Seed = 5 });
        cluster.RunUntil(c => c.Leader is not null);

        Assert.True(cluster.TryPropose(KeyValueCommand.Set("a", "1").Serialize(), out var index));

        Assert.Equal(index, cluster.Leader!.Raft.CommitIndex);
        Assert.Equal("1", cluster.Nodes[0].Machine.Read("a"));
    }

    [Fact]
    public void LatencyAtOrAboveTheElectionTimeout_IsRejectedRatherThanSimulated()
    {
        var options = new SimulationOptions { MaxLatencyTicks = 30, ElectionTimeoutMinTicks = 15 };

        Assert.Throws<ArgumentOutOfRangeException>(() => new SimulatedCluster(options));
    }

    /// <summary>
    /// Boils a run down to something comparable: who led, in which term, and what got committed.
    /// </summary>
    private static string Trace(int seed)
    {
        var cluster = new SimulatedCluster(new SimulationOptions { Seed = seed });
        var log = new List<string>();

        for (var step = 0; step < 400; step++)
        {
            cluster.Step();

            if (step % 40 == 0)
            {
                cluster.TryPropose(KeyValueCommand.Set($"k{step}", $"v{step}").Serialize(), out _);
            }

            log.Add(string.Join(
                ",",
                cluster.Nodes.Select(node =>
                    $"{node.Id}:{node.Raft.Role.ToString()[0]}{node.Raft.CurrentTerm}/{node.Raft.CommitIndex}")));
        }

        Assert.Contains(cluster.Nodes, node => node.Raft.Role == RaftRole.Leader);
        return string.Join("\n", log);
    }
}
