using Raft.Consensus.Abstractions;

namespace Raft.Consensus.StateMachines;

/// <summary>
/// A state machine that keeps nothing and returns nothing. Useful for measuring what consensus
/// itself costs, with no application work mixed into the numbers.
/// </summary>
public sealed class NullStateMachine : IStateMachine
{
    /// <summary>Number of commands applied so far. The only thing this machine remembers.</summary>
    public long Applied { get; private set; }

    /// <inheritdoc />
    public string? Apply(long index, string command)
    {
        Applied++;
        return null;
    }

    /// <inheritdoc />
    public byte[] Capture() => BitConverter.GetBytes(Applied);

    /// <inheritdoc />
    public void Restore(byte[] snapshot) => Applied = BitConverter.ToInt64(snapshot);
}
