using Raft.Consensus.Abstractions;
using Raft.Domain;

namespace Raft.Consensus.Storage;

/// <summary>
/// Volatile <see cref="IRaftStorage"/> backed by a list. Durable only for as long as the process
/// lives, which is exactly what the simulator wants: it models a crash by throwing the instance
/// away, and a restart by handing the same instance to a fresh node.
/// </summary>
public sealed class InMemoryRaftStorage : IRaftStorage
{
    private readonly List<LogEntry> _entries = [];
    private HardState _hardState = HardState.Initial;
    private Snapshot? _snapshot;

    /// <inheritdoc />
    public long SnapshotIndex => _snapshot?.LastIncludedIndex ?? 0;

    /// <inheritdoc />
    public long SnapshotTerm => _snapshot?.LastIncludedTerm ?? 0;

    /// <inheritdoc />
    public long LastIndex => _entries.Count > 0 ? _entries[^1].Index : SnapshotIndex;

    /// <summary>How many writes have been made. Lets tests assert the core does not persist needlessly.</summary>
    public int HardStateWrites { get; private set; }

    /// <inheritdoc />
    public HardState ReadHardState() => _hardState;

    /// <inheritdoc />
    public void WriteHardState(HardState state)
    {
        _hardState = state;
        HardStateWrites++;
    }

    /// <inheritdoc />
    public bool TryGetTerm(long index, out long term)
    {
        if (index == SnapshotIndex && index > 0)
        {
            term = SnapshotTerm;
            return true;
        }

        if (index == 0)
        {
            // The slot before the first entry. Term 0 anchors the very first consistency check.
            term = 0;
            return true;
        }

        var offset = OffsetOf(index);
        if (offset < 0 || offset >= _entries.Count)
        {
            term = 0;
            return false;
        }

        term = _entries[offset].Term;
        return true;
    }

    /// <inheritdoc />
    public IReadOnlyList<LogEntry> Read(long fromIndex, int max)
    {
        var offset = OffsetOf(fromIndex);
        if (offset < 0 || offset >= _entries.Count || max <= 0)
        {
            return [];
        }

        var count = Math.Min(max, _entries.Count - offset);
        return _entries.GetRange(offset, count);
    }

    /// <inheritdoc />
    public void Append(IReadOnlyList<LogEntry> entries)
    {
        foreach (var entry in entries)
        {
            if (entry.Index != LastIndex + 1)
            {
                throw new InvalidOperationException(
                    $"Log entries must be contiguous: expected index {LastIndex + 1} but got {entry.Index}.");
            }

            _entries.Add(entry);
        }
    }

    /// <inheritdoc />
    public void TruncateFrom(long fromIndex)
    {
        var offset = OffsetOf(fromIndex);
        if (offset < 0)
        {
            offset = 0;
        }

        if (offset < _entries.Count)
        {
            _entries.RemoveRange(offset, _entries.Count - offset);
        }
    }

    /// <inheritdoc />
    public Snapshot? ReadSnapshot() => _snapshot;

    /// <inheritdoc />
    public void SaveSnapshot(Snapshot snapshot)
    {
        var keepFrom = OffsetOf(snapshot.LastIncludedIndex + 1);
        List<LogEntry> retained = keepFrom >= 0 && keepFrom < _entries.Count
            ? _entries.GetRange(keepFrom, _entries.Count - keepFrom)
            : [];

        _snapshot = snapshot;
        _entries.Clear();
        _entries.AddRange(retained);
    }

    /// <inheritdoc />
    public void ResetToSnapshot(Snapshot snapshot)
    {
        _snapshot = snapshot;
        _entries.Clear();
    }

    // Entries below the snapshot boundary are gone, so a log index maps onto the list by
    // subtracting everything the snapshot swallowed.
    private int OffsetOf(long index) => (int)(index - SnapshotIndex - 1);
}
