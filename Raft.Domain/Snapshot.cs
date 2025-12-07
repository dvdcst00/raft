namespace Raft.Domain;

/// <summary>
/// A point in time image of the state machine, standing in for every log entry up to and
/// including <see cref="LastIncludedIndex"/>. Those entries are discarded once the snapshot is
/// durable, which is the only thing keeping the log from growing without bound.
/// </summary>
/// <param name="LastIncludedIndex">Index of the last entry the snapshot replaces.</param>
/// <param name="LastIncludedTerm">
/// Term of that entry. Retained so the AppendEntries consistency check still has something to
/// match against for the first entry that follows the snapshot.
/// </param>
/// <param name="Data">Serialized state machine contents.</param>
public sealed record Snapshot(long LastIncludedIndex, long LastIncludedTerm, byte[] Data)
{
    /// <summary>Size of the serialized state in bytes.</summary>
    public int Length => Data.Length;
}
