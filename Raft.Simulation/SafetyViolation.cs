namespace Raft.Simulation;

/// <summary>The five properties Raft guarantees at all times. Figure 3 of the paper.</summary>
public enum SafetyProperty
{
    /// <summary>At most one leader can be elected in a given term. Section 5.2.</summary>
    ElectionSafety,

    /// <summary>A leader never overwrites or deletes entries in its log; it only appends. Section 5.3.</summary>
    LeaderAppendOnly,

    /// <summary>
    /// If two logs contain an entry with the same index and term, the logs are identical in all
    /// entries up through that index. Section 5.3.
    /// </summary>
    LogMatching,

    /// <summary>
    /// If an entry is committed in a given term, it is present in the logs of the leaders of every
    /// higher term. Section 5.4.
    /// </summary>
    LeaderCompleteness,

    /// <summary>
    /// If a server has applied an entry at a given index, no other server ever applies a different
    /// entry at that index. Section 5.4.3.
    /// </summary>
    StateMachineSafety,
}

/// <summary>
/// A property that stopped holding, with enough context to reproduce it from the run's seed.
/// </summary>
/// <param name="Property">Which of the five broke.</param>
/// <param name="Tick">The tick it was observed on.</param>
/// <param name="Detail">What exactly was seen.</param>
public sealed record SafetyViolation(SafetyProperty Property, long Tick, string Detail)
{
    /// <inheritdoc />
    public override string ToString() => $"{Property} broke at tick {Tick}: {Detail}";
}
