using Raft.Consensus.Configuration;
using Raft.Consensus.Messages;
using Raft.Consensus.Node;
using Raft.Consensus.StateMachines;
using Raft.Consensus.Storage;
using Raft.Domain;

namespace Raft.Tests.Unit;

/// <summary>
/// Compaction and snapshot transfer, section 7 of the paper. The leader discards a committed prefix
/// of its log, which means a follower that falls far enough behind can no longer be caught up from
/// the log at all and has to be sent the state machine instead.
/// </summary>
public sealed class SnapshotTests
{
    [Fact]
    public void ALeaderCompactsOnceItPassesTheThreshold()
    {
        var leader = ElectLeader(snapshotThreshold: 5);

        WriteAndCommit(leader, 10);

        // Compaction happens as entries are applied, so the log keeps whatever has accumulated
        // since the last one: never more than the threshold.
        Assert.True(leader.Storage.SnapshotIndex >= 5);
        Assert.True(leader.Raft.LastApplied - leader.Storage.SnapshotIndex < 5);
    }

    [Fact]
    public void CompactingDiscardsTheReplacedEntriesAndKeepsTheRest()
    {
        var leader = ElectLeader(snapshotThreshold: 0);
        WriteAndCommit(leader, 6);
        var applied = leader.Raft.LastApplied;

        // Two more entries that nobody has acknowledged, so they stay uncommitted and unapplied.
        leader.Raft.Propose(KeyValueCommand.Set("late", "1").Serialize());
        leader.Raft.Propose(KeyValueCommand.Set("later", "2").Serialize());

        Assert.True(leader.Raft.TakeSnapshot());

        Assert.Equal(applied, leader.Storage.SnapshotIndex);
        Assert.Equal(applied + 2, leader.Storage.LastIndex);
        Assert.False(leader.Storage.TryGetTerm(applied - 1, out _));

        // The boundary term survives compaction, because the next entry's consistency check needs it.
        Assert.True(leader.Storage.TryGetTerm(applied, out _));
    }

    [Fact]
    public void SnapshottingIsRefusedWhenThereIsNothingNewToCompact()
    {
        var leader = ElectLeader(snapshotThreshold: 0);
        WriteAndCommit(leader, 3);
        Assert.True(leader.Raft.TakeSnapshot());

        Assert.False(leader.Raft.TakeSnapshot());
    }

    [Fact]
    public void AFollowerBehindTheSnapshotIsSentTheSnapshotInsteadOfEntries()
    {
        var leader = ElectLeader(snapshotThreshold: 0);
        WriteAndCommit(leader, 8);
        leader.Raft.TakeSnapshot();

        // The follower reports that it holds nothing, so the leader winds nextIndex back to 1,
        // which is now inside the snapshot.
        var output = leader.Raft.Receive(Reject("F", leader.Raft.CurrentTerm, conflictIndex: 1));

        var install = Assert.Single(output.Messages.OfType<InstallSnapshotRequest>());
        Assert.Equal("F", install.To);
        Assert.Equal(leader.Storage.SnapshotIndex, install.LastIncludedIndex);
        Assert.Equal(0, install.Offset);
    }

    [Fact]
    public void ALargeSnapshotIsSentInOrderedChunks()
    {
        var leader = ElectLeader(snapshotThreshold: 0, chunkBytes: 32);
        WriteAndCommit(leader, 40);
        leader.Raft.TakeSnapshot();
        var expected = leader.Storage.ReadSnapshot()!;
        Assert.True(expected.Length > 32, "the snapshot needs to be larger than one chunk to test this");

        var chunks = Transfer(leader, expected);

        Assert.True(chunks.Count > 1, "a snapshot larger than the chunk size must be split");
        Assert.Equal(expected.Data, chunks.SelectMany(chunk => chunk.Data).ToArray());
        Assert.All(chunks.SkipLast(1), chunk => Assert.False(chunk.Done));
        Assert.True(chunks[^1].Done);

        // Offsets advance by exactly the bytes already sent, never skipping or repeating.
        var offset = 0;
        foreach (var chunk in chunks)
        {
            Assert.Equal(offset, chunk.Offset);
            offset += chunk.Data.Length;
        }
    }

    [Fact]
    public void AFollowerRestoresATransferredSnapshotAndItsStateMachine()
    {
        var leader = ElectLeader(snapshotThreshold: 0, chunkBytes: 32);
        WriteAndCommit(leader, 20);
        leader.Raft.TakeSnapshot();
        var follower = NewFollower();

        Install(follower, leader.Storage.ReadSnapshot()!, leader.Raft.CurrentTerm);

        Assert.Equal(leader.Storage.SnapshotIndex, follower.Storage.SnapshotIndex);
        Assert.Equal(leader.Storage.SnapshotIndex, follower.Raft.LastApplied);
        Assert.Equal(leader.Storage.SnapshotIndex, follower.Raft.CommitIndex);
        Assert.Equal(leader.Machine.Snapshot(), follower.Machine.Snapshot());
    }

    [Fact]
    public void ASnapshotThatIsAPrefixOfTheFollowersLogKeepsTheEntriesAfterIt()
    {
        // Figure 13, step 6. The follower already holds the entry the snapshot ends at, so the
        // snapshot only restates history it agrees with and everything after it is still valid.
        var leader = ElectLeader(snapshotThreshold: 0);
        WriteAndCommit(leader, 8);

        // A follower holding the same log but which has never been told where the commit index is,
        // so it has applied nothing and a snapshot of an earlier index is genuinely news to it.
        var follower = NewFollower();
        follower.Storage.Append(leader.Storage.Read(1, int.MaxValue));

        const long Boundary = 5;
        Assert.True(leader.Storage.TryGetTerm(Boundary, out var boundaryTerm));
        Install(follower, new Snapshot(Boundary, boundaryTerm, leader.Machine.Capture()), leader.Raft.CurrentTerm);

        Assert.Equal(Boundary, follower.Storage.SnapshotIndex);
        Assert.Equal(leader.Storage.LastIndex, follower.Storage.LastIndex);
        Assert.NotEmpty(follower.Storage.Read(Boundary + 1, int.MaxValue));
    }

    [Fact]
    public void ASnapshotThatContradictsTheFollowersLogReplacesAllOfIt()
    {
        var leader = ElectLeader(snapshotThreshold: 0);
        WriteAndCommit(leader, 6);
        leader.Raft.TakeSnapshot();

        // A follower carrying entries from a deposed leader: same indexes, wrong terms.
        var follower = NewFollower();
        follower.Storage.Append(
        [
            .. Enumerable.Range(1, 9).Select(index =>
                LogEntry.ForCommand(index, 2, KeyValueCommand.Set($"junk{index}", "x").Serialize())),
        ]);

        Install(follower, leader.Storage.ReadSnapshot()!, leader.Raft.CurrentTerm);

        Assert.Equal(leader.Storage.SnapshotIndex, follower.Storage.SnapshotIndex);
        Assert.Equal(leader.Storage.SnapshotIndex, follower.Storage.LastIndex);
        Assert.Equal(leader.Machine.Snapshot(), follower.Machine.Snapshot());
    }

    [Fact]
    public void ASnapshotTheFollowerHasAlreadyPassed_IsAcknowledgedWithoutRollingBack()
    {
        var leader = ElectLeader(snapshotThreshold: 0);
        WriteAndCommit(leader, 10);
        var follower = NewFollower();
        Replicate(leader, follower);
        var applied = follower.Raft.LastApplied;
        Assert.True(applied > 4);

        // A retransmitted, older snapshot. Restoring it would undo entries the follower applied.
        var stale = new Snapshot(3, 1, new KeyValueStateMachine().Capture());
        var reply = follower.Raft
            .Receive(new InstallSnapshotRequest(
                "L", "F", leader.Raft.CurrentTerm, stale.LastIncludedIndex, stale.LastIncludedTerm, 0, stale.Data, true))
            .Messages.OfType<InstallSnapshotReply>()
            .Single();

        Assert.True(reply.Complete);
        Assert.Equal(applied, follower.Raft.LastApplied);
        Assert.NotEmpty(follower.Machine.Snapshot());
    }

    [Fact]
    public void AChunkThatArrivesOutOfOrderIsRefusedWithTheOffsetTheFollowerWants()
    {
        var follower = NewFollower();

        var reply = follower.Raft
            .Receive(new InstallSnapshotRequest("L", "F", 1, 9, 3, 64, [1, 2, 3], false))
            .Messages.OfType<InstallSnapshotReply>()
            .Single();

        Assert.False(reply.Complete);
        Assert.Equal(0, reply.NextOffset);
    }

    [Fact]
    public void ARestartedServerResumesFromItsSnapshotWithoutReplayingWhatItCompacted()
    {
        var leader = ElectLeader(snapshotThreshold: 0);
        WriteAndCommit(leader, 12);
        leader.Raft.TakeSnapshot();
        var expected = leader.Machine.Snapshot();

        // Restarting means a fresh node and a fresh, empty state machine over the same storage.
        var machine = new KeyValueStateMachine();
        var restarted = new RaftNode(Options("L", "F", "X", 0, 4096), leader.Storage, machine, new Random(1));

        Assert.Equal(expected, machine.Snapshot());
        Assert.Equal(leader.Storage.SnapshotIndex, restarted.LastApplied);
        Assert.Equal(leader.Storage.SnapshotIndex, restarted.CommitIndex);
    }

    private static RaftOptions Options(string id, string peerA, string peerB, int snapshotThreshold, int chunkBytes) => new()
    {
        NodeId = id,
        Peers = [peerA, peerB],
        ElectionTimeoutMinTicks = 10,
        ElectionTimeoutMaxTicks = 20,
        HeartbeatTicks = 3,
        SnapshotThreshold = snapshotThreshold,
        SnapshotChunkBytes = chunkBytes,
    };

    private static Server ElectLeader(int snapshotThreshold, int chunkBytes = 4096)
    {
        var storage = new InMemoryRaftStorage();
        var machine = new KeyValueStateMachine();
        var node = new RaftNode(Options("L", "F", "X", snapshotThreshold, chunkBytes), storage, machine, new Random(1));

        for (var tick = 0; tick < 100 && node.Role == RaftRole.Follower; tick++)
        {
            node.Tick();
        }

        node.Receive(new RequestVoteReply("X", "L", node.CurrentTerm, true));
        Assert.Equal(RaftRole.Leader, node.Role);

        return new Server(node, storage, machine);
    }

    private static Server NewFollower()
    {
        var storage = new InMemoryRaftStorage();
        var machine = new KeyValueStateMachine();
        return new Server(new RaftNode(Options("F", "L", "X", 0, 4096), storage, machine, new Random(2)), storage, machine);
    }

    /// <summary>
    /// Proposes commands and has the third member acknowledge them, which together with the leader
    /// is a majority, so they commit and apply. The acknowledgements come from X rather than F on
    /// purpose: F is the follower under test, and its replication progress has to stay honest.
    /// </summary>
    private static void WriteAndCommit(Server leader, int count)
    {
        for (var write = 0; write < count; write++)
        {
            var result = leader.Raft.Propose(KeyValueCommand.Set($"k{write}", $"v{write}").Serialize());
            Assert.True(result.Accepted);
            leader.Raft.Receive(Ack("X", leader.Raft.CurrentTerm, result.Index));
        }
    }

    /// <summary>Runs AppendEntries between a leader and a follower until the follower has caught up.</summary>
    private static void Replicate(Server leader, Server follower)
    {
        var pending = new Queue<RaftMessage>();
        for (var round = 0; round < 32; round++)
        {
            foreach (var message in leader.Raft.Tick().Messages.Where(m => m.To == "F"))
            {
                pending.Enqueue(message);
            }

            while (pending.Count > 0)
            {
                var message = pending.Dequeue();
                var target = message.To == "F" ? follower.Raft : leader.Raft;
                foreach (var produced in target.Receive(message).Messages.Where(m => m.To is "F" or "L"))
                {
                    pending.Enqueue(produced);
                }
            }

            if (follower.Raft.LastApplied == leader.Raft.LastApplied)
            {
                return;
            }
        }

        Assert.Fail("the follower never caught up");
    }

    /// <summary>Collects every chunk the leader produces for a snapshot, acknowledging each one.</summary>
    private static List<InstallSnapshotRequest> Transfer(Server leader, Snapshot snapshot)
    {
        var chunks = new List<InstallSnapshotRequest>();
        var output = leader.Raft.Receive(Reject("F", leader.Raft.CurrentTerm, conflictIndex: 1));

        while (output.Messages.OfType<InstallSnapshotRequest>().SingleOrDefault() is { } chunk)
        {
            chunks.Add(chunk);
            if (chunk.Done)
            {
                break;
            }

            output = leader.Raft.Receive(new InstallSnapshotReply(
                "F", "L", leader.Raft.CurrentTerm, snapshot.LastIncludedIndex, chunk.Offset + chunk.Data.Length, false));
        }

        return chunks;
    }

    /// <summary>Delivers a snapshot into a follower in three chunks, the way a leader would.</summary>
    private static void Install(Server follower, Snapshot snapshot, long leaderTerm)
    {
        var chunkSize = Math.Max(1, snapshot.Length / 3);
        for (var offset = 0; offset == 0 || offset < snapshot.Length; offset += chunkSize)
        {
            var length = Math.Min(chunkSize, snapshot.Length - offset);
            follower.Raft.Receive(new InstallSnapshotRequest(
                "L",
                "F",
                leaderTerm,
                snapshot.LastIncludedIndex,
                snapshot.LastIncludedTerm,
                offset,
                snapshot.Data.AsSpan(offset, length).ToArray(),
                offset + length >= snapshot.Length));
        }
    }

    private static AppendEntriesReply Ack(string from, long term, long matchIndex) =>
        new(from, "L", term, true, matchIndex, 0, 0);

    private static AppendEntriesReply Reject(string from, long term, long conflictIndex) =>
        new(from, "L", term, false, 0, 0, conflictIndex);

    private sealed record Server(RaftNode Raft, InMemoryRaftStorage Storage, KeyValueStateMachine Machine);
}
