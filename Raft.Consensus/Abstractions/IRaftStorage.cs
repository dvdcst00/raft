using Raft.Domain;

namespace Raft.Consensus.Abstractions;

/// <summary>
/// Everything a Raft server needs to remember across a crash: its term and vote, its log, and its
/// latest snapshot.
/// </summary>
/// <remarks>
/// <para>
/// Every method is synchronous, and the consensus core calls them inline while handling a message.
/// That is deliberate: the paper requires persistent state to reach stable storage <em>before</em>
/// the server replies to the RPC that changed it, so there is no useful concurrency to win here.
/// An implementation is free to buffer, but it must have durably written whatever it was asked to
/// write by the time it returns.
/// </para>
/// <para>
/// Indexes are one based and refer to positions in the whole log, including the prefix a snapshot
/// has replaced. <see cref="SnapshotIndex"/> is the boundary: entries at or below it are gone.
/// </para>
/// </remarks>
public interface IRaftStorage
{
    /// <summary>Reads the durable term and vote. Returns <see cref="HardState.Initial"/> on first boot.</summary>
    HardState ReadHardState();

    /// <summary>Durably records the term and vote.</summary>
    void WriteHardState(HardState state);

    /// <summary>
    /// Index of the last entry covered by the stored snapshot, or 0 when there is none. Entries at
    /// or below this index are no longer in the log.
    /// </summary>
    long SnapshotIndex { get; }

    /// <summary>Term of the entry at <see cref="SnapshotIndex"/>, or 0 when there is no snapshot.</summary>
    long SnapshotTerm { get; }

    /// <summary>Index of the last entry in the log, or <see cref="SnapshotIndex"/> when it is empty.</summary>
    long LastIndex { get; }

    /// <summary>
    /// Term of the entry at <paramref name="index"/>. Answers for <see cref="SnapshotIndex"/> as
    /// well, since the snapshot preserves that one term to anchor the consistency check.
    /// Returns false when the index is outside the log in either direction.
    /// </summary>
    bool TryGetTerm(long index, out long term);

    /// <summary>
    /// Reads at most <paramref name="max"/> entries starting at <paramref name="fromIndex"/>.
    /// Returns fewer, or none, when the log ends first.
    /// </summary>
    IReadOnlyList<LogEntry> Read(long fromIndex, int max);

    /// <summary>Appends entries, which must be contiguous and start at <see cref="LastIndex"/> + 1.</summary>
    void Append(IReadOnlyList<LogEntry> entries);

    /// <summary>
    /// Deletes the entry at <paramref name="fromIndex"/> and everything after it. Only a follower
    /// resolving a conflict against a leader's log ever does this; a leader never deletes its own
    /// entries, which is the Leader Append-Only property.
    /// </summary>
    void TruncateFrom(long fromIndex);

    /// <summary>Reads the stored snapshot, or null when there is none.</summary>
    Snapshot? ReadSnapshot();

    /// <summary>
    /// Durably stores <paramref name="snapshot"/> and discards every log entry it replaces. Entries
    /// after <see cref="Snapshot.LastIncludedIndex"/> are kept.
    /// </summary>
    void SaveSnapshot(Snapshot snapshot);

    /// <summary>
    /// Replaces the entire log with <paramref name="snapshot"/>, discarding every entry. Used by a
    /// follower restoring a snapshot that does not line up with anything it holds.
    /// </summary>
    void ResetToSnapshot(Snapshot snapshot);
}
