using Raft.Consensus.StateMachines;
using Raft.Domain;
using Raft.Simulation;

namespace Raft.Tests.Simulation;

public sealed class FaultInjectionTests
{
    [Fact]
    public void AMinorityCutOff_CannotCommitAnything()
    {
        var cluster = Led(seed: 21, out var leader);
        var minority = cluster.Nodes.Where(node => node.Id != leader.Id).Take(2).Select(node => node.Id).ToArray();
        var majority = cluster.Nodes.Select(node => node.Id).Except(minority).ToArray();
        cluster.Faults.Partition(minority, majority);

        cluster.Run(400);

        // The two cut off servers keep timing out and raising their terms, and never get a vote.
        Assert.All(
            minority.Select(cluster.Node),
            node =>
            {
                Assert.NotEqual(RaftRole.Leader, node.Raft.Role);
                Assert.Equal(0, node.Raft.CommitIndex);
            });
    }

    [Fact]
    public void AMajorityKeepsCommittingWhileAMinorityIsCutOff()
    {
        var cluster = Led(seed: 21, out var leader);
        var minority = cluster.Nodes.Where(node => node.Id != leader.Id).Take(2).Select(node => node.Id).ToArray();
        var majority = cluster.Nodes.Select(node => node.Id).Except(minority).ToArray();
        cluster.Faults.Partition(minority, majority);
        cluster.Run(100);

        Assert.True(cluster.RunUntil(c => c.Leader is not null));
        Assert.True(cluster.TryPropose(KeyValueCommand.Set("a", "1").Serialize(), out var index));
        cluster.RunUntil(c => c.Leader!.Raft.CommitIndex >= index);

        Assert.Equal(index, cluster.Leader!.Raft.CommitIndex);
    }

    [Fact]
    public void AnIsolatedLeaderStepsDownAndTheRestElectAnother()
    {
        var cluster = Led(seed: 33, out var deposed);

        cluster.Faults.Isolate(deposed.Id);
        cluster.RunUntil(c => c.Leaders.Any(node => node.Id != deposed.Id), maxTicks: 600);

        var successor = Assert.Single(cluster.Leaders.Where(node => node.Id != deposed.Id));
        Assert.True(successor.Raft.CurrentTerm > 0);
    }

    [Fact]
    public void AHealedPartitionReconciles_AndTheStaleLeaderStandsDown()
    {
        var cluster = Led(seed: 33, out var deposed);
        cluster.Faults.Isolate(deposed.Id);
        cluster.RunUntil(c => c.Leaders.Any(node => node.Id != deposed.Id), maxTicks: 600);

        cluster.Faults.Heal();
        cluster.RunUntil(c => c.Node(deposed.Id).Raft.Role != RaftRole.Leader, maxTicks: 600);

        Assert.NotEqual(RaftRole.Leader, cluster.Node(deposed.Id).Raft.Role);
        Assert.Single(cluster.Leaders);
    }

    [Fact]
    public void ACrashedServerCatchesUpOnEverythingItMissed()
    {
        var cluster = Led(seed: 5, out var leader);
        var absent = cluster.Nodes.First(node => node.Id != leader.Id);

        cluster.Crash(absent.Id);
        for (var write = 0; write < 20; write++)
        {
            cluster.TryPropose(KeyValueCommand.Set($"k{write}", $"v{write}").Serialize(), out _);
            cluster.Run(10);
        }

        cluster.Restart(absent.Id);
        var committed = cluster.Leader!.Raft.CommitIndex;
        cluster.RunUntil(c => c.Node(absent.Id).Raft.LastApplied >= committed, maxTicks: 1000);

        Assert.Equal("v19", cluster.Node(absent.Id).Machine.Read("k19"));
    }

    [Fact]
    public void ARestartedServerRemembersItsTermAndVote()
    {
        // Persistent state is the whole reason a restart cannot elect two leaders in one term.
        var cluster = Led(seed: 9, out var leader);
        var term = leader.Raft.CurrentTerm;

        cluster.Crash(leader.Id);
        cluster.Restart(leader.Id);

        var restarted = cluster.Node(leader.Id);
        Assert.Equal(term, restarted.Raft.CurrentTerm);
        Assert.Equal(leader.Id, restarted.Raft.VotedFor);

        // Everything volatile is gone: it comes back a follower with nothing applied.
        Assert.Equal(RaftRole.Follower, restarted.Raft.Role);
        Assert.Equal(0, restarted.Raft.CommitIndex);
    }

    [Fact]
    public void ARestartedServerRebuildsItsStateMachineFromItsLog()
    {
        var cluster = Led(seed: 9, out var leader);
        var follower = cluster.Nodes.First(node => node.Id != leader.Id);
        cluster.TryPropose(KeyValueCommand.Set("a", "1").Serialize(), out var index);
        cluster.RunUntil(c => c.Node(follower.Id).Raft.LastApplied >= index);
        Assert.Equal("1", cluster.Node(follower.Id).Machine.Read("a"));

        cluster.Crash(follower.Id);
        cluster.Restart(follower.Id);
        Assert.Null(cluster.Node(follower.Id).Machine.Read("a"));

        cluster.RunUntil(c => c.Node(follower.Id).Raft.LastApplied >= index, maxTicks: 600);

        Assert.Equal("1", cluster.Node(follower.Id).Machine.Read("a"));
    }

    [Fact]
    public void HeavyMessageLossDelaysProgressWithoutBreakingIt()
    {
        var cluster = new SimulatedCluster(new SimulationOptions { Seed = 17 });
        cluster.Faults.DropRate = 0.4;

        Assert.True(cluster.RunUntil(c => c.Leader is not null, maxTicks: 3000));
        Assert.True(cluster.TryPropose(KeyValueCommand.Set("a", "1").Serialize(), out var index));
        Assert.True(cluster.RunUntil(c => c.Leader?.Raft.CommitIndex >= index, maxTicks: 3000));
        Assert.True(cluster.Dropped > 0, "the run should actually have lost messages");
    }

    [Fact]
    public void APartitionMustNameEveryServerExactlyOnce()
    {
        var cluster = new SimulatedCluster(new SimulationOptions { NodeCount = 3 });

        Assert.Throws<ArgumentException>(() => cluster.Faults.Partition(["n1"], ["n2"]));
        Assert.Throws<ArgumentException>(() => cluster.Faults.Partition(["n1", "n1"], ["n2", "n3"]));
        Assert.Throws<ArgumentException>(() => cluster.Faults.Partition(["n1"], ["n2", "n3", "n9"]));
    }

    [Fact]
    public void AChaosRunIsReproducibleFromItsSeed()
    {
        Assert.Equal(ChaosTrace(seed: 4242), ChaosTrace(seed: 4242));
        Assert.NotEqual(ChaosTrace(seed: 4242), ChaosTrace(seed: 4243));
    }

    private static SimulatedCluster Led(int seed, out SimulatedNode leader)
    {
        var cluster = new SimulatedCluster(new SimulationOptions { Seed = seed });
        Assert.True(cluster.RunUntil(c => c.Leader is not null));
        leader = cluster.Leader!;
        return cluster;
    }

    private static string ChaosTrace(int seed)
    {
        var cluster = new SimulatedCluster(new SimulationOptions { Seed = seed });
        var trace = new List<string>();

        cluster.RunChaos(600, new FaultProfile(), c => trace.Add(
            string.Join(",", c.Nodes.Select(node => $"{(node.IsRunning ? "u" : "d")}{node.Raft.CurrentTerm}"))));

        return string.Join("\n", trace);
    }
}
