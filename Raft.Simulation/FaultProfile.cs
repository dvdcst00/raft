namespace Raft.Simulation;

/// <summary>
/// How often a chaos run perturbs the cluster. Every probability is per tick and drawn from the
/// cluster's seeded random source, so a schedule is reproducible from the seed alone.
/// </summary>
/// <remarks>
/// The defaults are deliberately harsher than any real deployment. Raft's safety properties are not
/// supposed to depend on the network being reasonable; only its liveness is, which is why a chaos
/// run asserts safety continuously and progress only once the faults stop.
/// </remarks>
public sealed class FaultProfile
{
    /// <summary>Chance per tick of crashing one running server.</summary>
    public double CrashChance { get; set; } = 0.004;

    /// <summary>Chance per tick of bringing one crashed server back.</summary>
    public double RestartChance { get; set; } = 0.02;

    /// <summary>Chance per tick of splitting the cluster, when it is currently whole.</summary>
    public double PartitionChance { get; set; } = 0.006;

    /// <summary>Chance per tick of healing an existing split.</summary>
    public double HealChance { get; set; } = 0.03;

    /// <summary>Fraction of messages dropped throughout the run.</summary>
    public double DropRate { get; set; } = 0.05;

    /// <summary>
    /// Most servers that may be down at once. A cluster with no majority left cannot commit, so
    /// leaving this unbounded would test nothing but the absence of progress.
    /// </summary>
    public int MaxCrashed { get; set; } = 2;

    /// <summary>A run with no faults at all, for measuring the cost of the harness itself.</summary>
    public static FaultProfile None => new()
    {
        CrashChance = 0,
        RestartChance = 0,
        PartitionChance = 0,
        HealChance = 0,
        DropRate = 0,
    };
}
