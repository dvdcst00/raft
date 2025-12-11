namespace Raft.Consensus.Abstractions;

/// <summary>
/// The replicated state machine sitting behind the log. Raft's only promise is that every server
/// applies the same commands in the same order, so an implementation must be deterministic: given
/// the same commands in the same order it must reach the same state and return the same results.
/// </summary>
public interface IStateMachine
{
    /// <summary>
    /// Applies a committed command and returns whatever the caller should see. The consensus core
    /// calls this once per entry, in index order, and never concurrently.
    /// </summary>
    /// <param name="index">Log index of the entry, so the machine can track what it has applied.</param>
    /// <param name="command">The opaque payload the client proposed.</param>
    string? Apply(long index, string command);

    /// <summary>Serializes the current state for a snapshot.</summary>
    byte[] Capture();

    /// <summary>Replaces the current state with a previously captured snapshot.</summary>
    void Restore(byte[] snapshot);
}
