using Raft.Consensus.Storage;
using Raft.Domain;

namespace Raft.Tests.Unit;

public sealed class InMemoryRaftStorageTests
{
    private static InMemoryRaftStorage StorageWith(params long[] terms)
    {
        var storage = new InMemoryRaftStorage();
        for (var i = 0; i < terms.Length; i++)
        {
            storage.Append([LogEntry.ForCommand(i + 1, terms[i], $"c{i + 1}")]);
        }

        return storage;
    }

    [Fact]
    public void EmptyLog_HasNoEntriesAndNoSnapshot()
    {
        var storage = new InMemoryRaftStorage();

        Assert.Equal(0, storage.LastIndex);
        Assert.Equal(0, storage.SnapshotIndex);
        Assert.Null(storage.ReadSnapshot());
        Assert.Equal(HardState.Initial, storage.ReadHardState());
    }

    [Fact]
    public void TryGetTerm_AtIndexZero_AnswersTermZero()
    {
        // Index 0 is the slot before the first entry. It has to answer, because it is what the very
        // first AppendEntries consistency check matches against.
        Assert.True(new InMemoryRaftStorage().TryGetTerm(0, out var term));
        Assert.Equal(0, term);
    }

    [Fact]
    public void TryGetTerm_PastTheEnd_Fails()
    {
        Assert.False(StorageWith(1, 1, 2).TryGetTerm(4, out _));
    }

    [Fact]
    public void Append_RejectsAGapInTheLog()
    {
        var storage = StorageWith(1);

        Assert.Throws<InvalidOperationException>(
            () => storage.Append([LogEntry.ForCommand(3, 1, "gap")]));
    }

    [Fact]
    public void TruncateFrom_DropsTheEntryAndEverythingAfterIt()
    {
        var storage = StorageWith(1, 1, 2, 2);

        storage.TruncateFrom(3);

        Assert.Equal(2, storage.LastIndex);
        Assert.False(storage.TryGetTerm(3, out _));
    }

    [Fact]
    public void SaveSnapshot_DiscardsTheEntriesItReplacesAndKeepsTheRest()
    {
        var storage = StorageWith(1, 1, 2, 2, 3);

        storage.SaveSnapshot(new Snapshot(3, 2, [0x01]));

        Assert.Equal(3, storage.SnapshotIndex);
        Assert.Equal(5, storage.LastIndex);
        Assert.False(storage.TryGetTerm(2, out _));

        // The snapshot keeps the term of its own last index alive so the consistency check for the
        // first entry after it still has something to match.
        Assert.True(storage.TryGetTerm(3, out var boundaryTerm));
        Assert.Equal(2, boundaryTerm);
    }

    [Fact]
    public void Read_IsIndexedByLogPositionNotByOffset()
    {
        var storage = StorageWith(1, 1, 2, 2, 3);
        storage.SaveSnapshot(new Snapshot(3, 2, [0x01]));

        var entries = storage.Read(4, 10);

        Assert.Equal([4L, 5L], entries.Select(entry => entry.Index));
    }

    [Fact]
    public void Read_BelowTheSnapshotBoundary_ReturnsNothing()
    {
        var storage = StorageWith(1, 1, 2);
        storage.SaveSnapshot(new Snapshot(2, 1, [0x01]));

        Assert.Empty(storage.Read(1, 10));
    }

    [Fact]
    public void ResetToSnapshot_ThrowsTheWholeLogAway()
    {
        var storage = StorageWith(1, 1, 2, 2, 3);

        storage.ResetToSnapshot(new Snapshot(2, 1, [0x01]));

        Assert.Equal(2, storage.SnapshotIndex);
        Assert.Equal(2, storage.LastIndex);
        Assert.Empty(storage.Read(3, 10));
    }

    [Fact]
    public void AppendResumes_AfterASnapshotReplacedTheWholeLog()
    {
        var storage = StorageWith(1, 1);
        storage.ResetToSnapshot(new Snapshot(7, 4, [0x01]));

        storage.Append([LogEntry.ForCommand(8, 4, "next")]);

        Assert.Equal(8, storage.LastIndex);
        Assert.True(storage.TryGetTerm(8, out var term));
        Assert.Equal(4, term);
    }

    [Fact]
    public void HardState_RoundTrips()
    {
        var storage = new InMemoryRaftStorage();

        storage.WriteHardState(new HardState(7, "n2"));

        Assert.Equal(new HardState(7, "n2"), storage.ReadHardState());
        Assert.Equal(1, storage.HardStateWrites);
    }
}
