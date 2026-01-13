using Raft.Consensus.Configuration;
using Raft.Consensus.Node;
using Raft.Consensus.StateMachines;
using Raft.Domain;
using Raft.Infrastructure.Persistence;

namespace Raft.Tests.Unit;

/// <summary>
/// Durability, from the angle that matters: what a restarted server can still see. Each test writes
/// through one storage instance, disposes it as a crash would, and reopens the same directory.
/// </summary>
public sealed class FileRaftStorageTests : IDisposable
{
    private readonly string _directory =
        Path.Combine(Path.GetTempPath(), "raft-tests", Guid.NewGuid().ToString("n"));

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    [Fact]
    public void AFreshDirectory_LooksLikeAServerThatHasNeverRun()
    {
        using var storage = Open();

        Assert.Equal(HardState.Initial, storage.ReadHardState());
        Assert.Equal(0, storage.LastIndex);
        Assert.Null(storage.ReadSnapshot());
    }

    [Fact]
    public void TheTermAndVoteSurviveARestart()
    {
        using (var storage = Open())
        {
            storage.WriteHardState(new HardState(7, "n3"));
        }

        using var reopened = Open();

        Assert.Equal(new HardState(7, "n3"), reopened.ReadHardState());
    }

    [Fact]
    public void AVoteCanBeClearedAndTheClearingSurvives()
    {
        using (var storage = Open())
        {
            storage.WriteHardState(new HardState(7, "n3"));
            storage.WriteHardState(new HardState(8, null));
        }

        using var reopened = Open();

        Assert.Equal(new HardState(8, null), reopened.ReadHardState());
    }

    [Fact]
    public void TheLogSurvivesARestartInOrder()
    {
        using (var storage = Open())
        {
            storage.Append(Entries(1, [1, 1, 2, 3]));
        }

        using var reopened = Open();

        Assert.Equal(4, reopened.LastIndex);
        Assert.Equal([1L, 1L, 2L, 3L], reopened.Read(1, 10).Select(entry => entry.Term));
        Assert.Equal("v1", KeyValueCommand.Deserialize(reopened.Read(1, 1).Single().Command).Value);
    }

    [Fact]
    public void TruncatedEntriesDoNotComeBackAfterARestart()
    {
        using (var storage = Open())
        {
            storage.Append(Entries(1, [1, 1, 2, 2]));
            storage.TruncateFrom(3);
            storage.Append(Entries(3, [5]));
        }

        using var reopened = Open();

        Assert.Equal(3, reopened.LastIndex);
        Assert.True(reopened.TryGetTerm(3, out var term));
        Assert.Equal(5, term);
    }

    [Fact]
    public void ASnapshotAndTheEntriesAfterItBothSurvive()
    {
        using (var storage = Open())
        {
            storage.Append(Entries(1, [1, 1, 2, 2, 3]));
            storage.SaveSnapshot(new Snapshot(3, 2, [7, 8, 9]));
        }

        using var reopened = Open();

        Assert.Equal(3, reopened.SnapshotIndex);
        Assert.Equal(2, reopened.SnapshotTerm);
        Assert.Equal(5, reopened.LastIndex);
        Assert.Equal([7, 8, 9], reopened.ReadSnapshot()!.Data);
        Assert.Equal([4L, 5L], reopened.Read(4, 10).Select(entry => entry.Index));
    }

    [Fact]
    public void CompactionShrinksTheLogFileRatherThanJustHidingEntries()
    {
        long before;
        using (var storage = Open())
        {
            storage.Append(Entries(1, [1, 1, 1, 1, 1, 1, 1, 1, 1, 1]));
            before = new FileInfo(Path.Combine(_directory, "log.dat")).Length;
            storage.SaveSnapshot(new Snapshot(9, 1, [1]));
        }

        Assert.True(
            new FileInfo(Path.Combine(_directory, "log.dat")).Length < before,
            "compaction has to reclaim the space, or the log grows without bound");
    }

    [Fact]
    public void AppendingResumesAfterASnapshotReplacedTheWholeLog()
    {
        using (var storage = Open())
        {
            storage.Append(Entries(1, [1, 1]));
            storage.ResetToSnapshot(new Snapshot(9, 4, [1]));
            storage.Append(Entries(10, [4]));
        }

        using var reopened = Open();

        Assert.Equal(9, reopened.SnapshotIndex);
        Assert.Equal(10, reopened.LastIndex);
        Assert.Empty(reopened.Read(1, 5));
    }

    [Fact]
    public void ATornRecordAtTheTailIsDiscardedRatherThanTrusted()
    {
        // A crash mid append leaves half a record. Replaying it would resurrect an entry the server
        // never acknowledged, so recovery has to cut the file back instead.
        using (var storage = Open())
        {
            storage.Append(Entries(1, [1, 1, 1]));
        }

        var path = Path.Combine(_directory, "log.dat");
        using (var log = File.Open(path, FileMode.Open, FileAccess.Write))
        {
            log.SetLength(log.Length - 4);
        }

        using var reopened = Open();

        Assert.Equal(2, reopened.LastIndex);
        Assert.Equal(1, reopened.TornRecordsDropped);
    }

    [Fact]
    public void ACorruptedRecordStopsTheReplayAtThatPoint()
    {
        using (var storage = Open())
        {
            storage.Append(Entries(1, [1, 1, 1]));
        }

        // Flip a byte inside the second record's payload, leaving its length intact.
        var path = Path.Combine(_directory, "log.dat");
        var bytes = File.ReadAllBytes(path);
        var firstRecordLength = BitConverter.ToInt32(bytes) + 8;
        bytes[firstRecordLength + 12] ^= 0xFF;
        File.WriteAllBytes(path, bytes);

        using var reopened = Open();

        Assert.Equal(1, reopened.LastIndex);
    }

    [Fact]
    public void AppendingAfterRecoveryLandsAtTheRightIndex()
    {
        using (var storage = Open())
        {
            storage.Append(Entries(1, [1, 1]));
        }

        using (var reopened = Open())
        {
            reopened.Append(Entries(3, [2]));
        }

        using var again = Open();

        Assert.Equal(3, again.LastIndex);
        Assert.Equal([1L, 1L, 2L], again.Read(1, 10).Select(entry => entry.Term));
    }

    [Fact]
    public void ASnapshotWrittenBeforeTheLogWasRewrittenIsRepairedOnRecovery()
    {
        // The snapshot goes to disk first, so a crash before the log is trimmed leaves entries the
        // snapshot already covers. Recovery has to drop them rather than replay them.
        using (var storage = Open())
        {
            storage.Append(Entries(1, [1, 1, 1, 1]));
        }

        using (var writer = new BinaryWriter(File.Create(Path.Combine(_directory, "snapshot.dat"))))
        {
            writer.Write(2L);
            writer.Write(1L);
            writer.Write(1);
            writer.Write((byte)42);
        }

        using var reopened = Open();

        Assert.Equal(2, reopened.SnapshotIndex);
        Assert.Equal(4, reopened.LastIndex);
        Assert.Equal([3L, 4L], reopened.Read(3, 10).Select(entry => entry.Index));

        // And the log file now matches the index, so the next append is not misplaced.
        reopened.Append(Entries(5, [1]));
        Assert.Equal(5, reopened.LastIndex);
    }

    [Fact]
    public void ARestartedNodeComesBackWithItsTermAndVoteAndRebuildsItsStore()
    {
        // The whole point of the file storage, end to end. A single server cluster is its own
        // majority, so everything it proposes commits without anyone else being involved.
        long term;
        long committed;
        using (var storage = Open())
        {
            var node = new RaftNode(SingleServer(), storage, new KeyValueStateMachine(), new Random(1));
            for (var tick = 0; tick < 100 && !node.IsLeader; tick++)
            {
                node.Tick();
            }

            Assert.True(node.IsLeader);
            node.Propose(KeyValueCommand.Set("colour", "green").Serialize());
            node.Propose(KeyValueCommand.Set("size", "large").Serialize());

            term = node.CurrentTerm;
            committed = node.CommitIndex;
        }

        using var reopened = Open();
        var machine = new KeyValueStateMachine();
        var restarted = new RaftNode(SingleServer(), reopened, machine, new Random(1));

        Assert.Equal(term, restarted.CurrentTerm);
        Assert.Equal("n1", restarted.VotedFor);
        Assert.Equal(committed, restarted.LastLogIndex);

        // Volatile state starts empty, so the store is rebuilt by re-applying the durable log
        // rather than by trusting anything that was in memory.
        Assert.Equal(0, restarted.CommitIndex);
        Assert.Null(machine.Read("colour"));

        // Left to run, it elects itself again in a new term and commits the blank entry that comes
        // with taking office, which carries the durable log along with it.
        for (var tick = 0; tick < 100 && restarted.CommitIndex < committed; tick++)
        {
            restarted.Tick();
        }

        Assert.True(restarted.CommitIndex >= committed);
        Assert.Equal(term + 1, restarted.CurrentTerm);
        Assert.Equal("green", machine.Read("colour"));
        Assert.Equal("large", machine.Read("size"));
    }

    private static RaftOptions SingleServer() => new()
    {
        NodeId = "n1",
        Peers = [],
        ElectionTimeoutMinTicks = 5,
        ElectionTimeoutMaxTicks = 10,
        HeartbeatTicks = 2,
        SnapshotThreshold = 0,
    };

    private FileRaftStorage Open() => new(_directory);

    private static IReadOnlyList<LogEntry> Entries(long firstIndex, long[] terms) =>
    [
        .. terms.Select((term, offset) => LogEntry.ForCommand(
            firstIndex + offset,
            term,
            KeyValueCommand.Set($"k{firstIndex + offset}", $"v{firstIndex + offset}").Serialize())),
    ];
}
