namespace Raft.Simulation;

/// <summary>
/// Shape of a simulated cluster and of the network underneath it.
/// </summary>
/// <remarks>
/// Everything here feeds a single seeded random source, so two runs with the same options produce
/// the same history down to the tick. That is the point of the simulator: a safety violation found
/// once can be replayed exactly.
/// </remarks>
public sealed class SimulationOptions
{
    /// <summary>How many servers the cluster has. Odd numbers tolerate the most failures per server.</summary>
    public int NodeCount { get; set; } = 5;

    /// <summary>Seed for every random decision: election timeouts, latency and message loss.</summary>
    public int Seed { get; set; } = 1;

    /// <summary>Fewest ticks a message spends in flight.</summary>
    public int MinLatencyTicks { get; set; } = 1;

    /// <summary>Most ticks a message spends in flight. Delivery order is not preserved.</summary>
    public int MaxLatencyTicks { get; set; } = 3;

    /// <summary>Lower bound of each server's randomized election timeout, in ticks.</summary>
    public int ElectionTimeoutMinTicks { get; set; } = 15;

    /// <summary>Upper bound, exclusive, of each server's randomized election timeout.</summary>
    public int ElectionTimeoutMaxTicks { get; set; } = 30;

    /// <summary>Ticks between a leader's heartbeats.</summary>
    public int HeartbeatTicks { get; set; } = 5;

    /// <summary>Upper bound on how many entries one AppendEntries carries.</summary>
    public int MaxEntriesPerAppend { get; set; } = 64;

    /// <summary>Applied entries past the last snapshot before a server compacts. Zero disables it.</summary>
    public int SnapshotThreshold { get; set; }

    /// <summary>Largest snapshot payload one InstallSnapshot carries.</summary>
    public int SnapshotChunkBytes { get; set; } = 4096;

    /// <summary>Validates the options and throws when a value would make a run meaningless.</summary>
    public void Validate()
    {
        if (NodeCount < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(NodeCount), NodeCount, "A cluster needs at least one server.");
        }

        if (MinLatencyTicks < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MinLatencyTicks), MinLatencyTicks, "Latency must be at least one tick, or a message would arrive before it was sent.");
        }

        if (MaxLatencyTicks < MinLatencyTicks)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxLatencyTicks), MaxLatencyTicks, "The latency range must be non empty.");
        }

        if (MaxLatencyTicks >= ElectionTimeoutMinTicks)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxLatencyTicks),
                MaxLatencyTicks,
                "Latency at or above the election timeout means no leader can ever hold office. Raft needs "
                + "broadcast time well below election timeout to make progress at all.");
        }
    }
}
