using Raft.Consensus.Configuration;
using Raft.Consensus.Messages;
using Raft.Consensus.Node;
using Raft.Consensus.StateMachines;
using Raft.Consensus.Storage;
using Raft.Domain;

namespace Raft.Tests.Unit;

/// <summary>
/// Drives a leader and a single follower by hand so each rule of AppendEntries can be pinned down
/// on its own. Figure 7 of the paper is the centrepiece: every shape a follower's log can take
/// when a new leader comes to power, and the requirement that all of them converge.
/// </summary>
public sealed class LogReplicationTests
{
    // Figure 7. The leader is elected for term 8 holding these ten entries.
    private static readonly long[] Figure7Leader = [1, 1, 1, 4, 4, 5, 5, 6, 6, 6];

    public static TheoryData<string, long[]> Figure7Followers => new()
    {
        { "a: missing the last entry", [1, 1, 1, 4, 4, 5, 5, 6, 6] },
        { "b: missing six entries", [1, 1, 1, 4] },
        { "c: one uncommitted extra", [1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6] },
        { "d: two uncommitted extras", [1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7] },
        { "e: missing and stale from term 4", [1, 1, 1, 4, 4, 4, 4] },
        { "f: a whole divergent history", [1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3] },
    };

    [Theory]
    [MemberData(nameof(Figure7Followers))]
    public void EveryFollowerInFigure7_ConvergesOnTheLeadersLog(string scenario, long[] followerLog)
    {
        Assert.NotEmpty(scenario);
        var cluster = Elect(Figure7Leader, followerLog);

        var rejections = cluster.Replicate();

        Assert.Equal(LogOf(cluster.LeaderStorage), LogOf(cluster.FollowerStorage));

        // The conflict hint is what keeps this cheap: the leader skips a whole term per rejection
        // instead of walking back one index at a time. Section 5.3.
        var terms = followerLog.Distinct().Count();
        Assert.True(rejections <= terms, $"repair cost {rejections} rejections across {terms} terms");
    }

    [Fact]
    public void ALeaderNeverDeletesItsOwnEntriesWhileRepairingAFollower()
    {
        // Leader Append-Only, from Figure 3. All the rewriting happens on the follower.
        var cluster = Elect(Figure7Leader, [1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3]);
        var before = LogOf(cluster.LeaderStorage);

        cluster.Replicate();

        Assert.Equal(before, LogOf(cluster.LeaderStorage));
    }

    [Fact]
    public void ANewLeaderAppendsABlankEntryForItsOwnTerm()
    {
        // Section 8. Without it the leader could not commit anything, and so could not learn which
        // entries from earlier terms are safe.
        var cluster = Elect([1, 1, 2], []);

        Assert.Equal(4, cluster.LeaderStorage.LastIndex);
        Assert.Equal(LogEntryKind.NoOp, cluster.LeaderStorage.Read(4, 1).Single().Kind);
        Assert.Equal(cluster.Leader.CurrentTerm, cluster.LeaderStorage.Read(4, 1).Single().Term);
    }

    [Fact]
    public void AFollowerRejectsAnAppendWhoseConsistencyCheckFails()
    {
        var follower = Follower([1, 1, 2]);

        var reply = Send(follower, new AppendEntriesRequest("L", "F", 5, 3, 9, [], 0));

        Assert.False(reply.Success);
        Assert.Equal(2, reply.ConflictTerm);
        Assert.Equal(3, reply.ConflictIndex);
    }

    [Fact]
    public void AFollowerWhoseLogIsTooShort_ReportsTheFirstIndexItIsMissing()
    {
        var follower = Follower([1, 1]);

        var reply = Send(follower, new AppendEntriesRequest("L", "F", 5, 7, 4, [], 0));

        Assert.False(reply.Success);
        Assert.Equal(0, reply.ConflictTerm);
        Assert.Equal(3, reply.ConflictIndex);
    }

    [Fact]
    public void AFollowerRejectsAnAppendFromAStaleLeader()
    {
        var follower = Follower([1], term: 5);

        var reply = Send(follower, new AppendEntriesRequest("L", "F", 4, 1, 1, [], 0));

        Assert.False(reply.Success);
        Assert.Equal(5, reply.Term);
    }

    [Fact]
    public void ADuplicateAppend_DoesNotTruncateEntriesAcceptedSince()
    {
        // A retransmission of an old request can arrive after a newer one. Truncating on every
        // append rather than only on a genuine conflict would silently drop committed entries.
        var (follower, storage) = FollowerWithStorage([]);
        Send(follower, new AppendEntriesRequest("L", "F", 5, 0, 0, Entries(1, [5, 5, 5]), 0));

        var reply = Send(follower, new AppendEntriesRequest("L", "F", 5, 0, 0, Entries(1, [5]), 0));

        Assert.True(reply.Success);
        Assert.Equal(3, storage.LastIndex);
    }

    [Fact]
    public void AFollowerAdvancesItsCommitIndexNoFurtherThanTheEntriesItHolds()
    {
        // Figure 2: min(leaderCommit, index of last new entry). A leader can be committed well past
        // what this follower has been sent.
        var (follower, _) = FollowerWithStorage([]);

        Send(follower, new AppendEntriesRequest("L", "F", 5, 0, 0, Entries(1, [5, 5]), LeaderCommit: 99));

        Assert.Equal(2, follower.CommitIndex);
    }

    [Fact]
    public void AStaleAppendDoesNotWalkAFollowersCommitIndexBackwards()
    {
        // A leader committed well ahead can still have a short, delayed request in flight. Taking
        // min(leaderCommit, last new entry) without checking that it moves forward would drop the
        // follower's commit index, and with it its account of what it has already applied.
        var (follower, _) = FollowerWithStorage([]);
        Send(follower, new AppendEntriesRequest("L", "F", 5, 0, 0, Entries(1, [5, 5, 5, 5]), LeaderCommit: 4));
        Assert.Equal(4, follower.CommitIndex);

        // Arrives late, carries fewer entries, and names a commit index the follower is already past.
        Send(follower, new AppendEntriesRequest("L", "F", 5, 0, 0, Entries(1, [5, 5]), LeaderCommit: 9));

        Assert.Equal(4, follower.CommitIndex);
    }

    [Fact]
    public void ALeaderDoesNotCommitAnEntryFromAnEarlierTermOnReplicaCountAlone()
    {
        // Figure 8. Entry 2 is from term 2 and is now on a majority, but a majority is not enough:
        // a future leader could still overwrite it. Only committing an entry from the current term
        // makes everything before it safe. Section 5.4.2.
        var cluster = Elect(leaderLog: [1, 2], followerLog: []);
        var blank = cluster.LeaderStorage.LastIndex;

        cluster.Leader.Receive(Ack("F", cluster.Leader.CurrentTerm, matchIndex: 2));

        Assert.Equal(0, cluster.Leader.CommitIndex);

        cluster.Leader.Receive(Ack("F", cluster.Leader.CurrentTerm, matchIndex: blank));

        // Committing the leader's own blank entry commits everything preceding it in one step.
        Assert.Equal(blank, cluster.Leader.CommitIndex);
    }

    [Fact]
    public void ALeaderIgnoresADelayedAckThatWouldWalkAFollowerBackwards()
    {
        var cluster = Elect(leaderLog: [1, 1, 1], followerLog: []);
        var last = cluster.LeaderStorage.LastIndex;

        cluster.Leader.Receive(Ack("F", cluster.Leader.CurrentTerm, matchIndex: last));
        cluster.Leader.Receive(Ack("F", cluster.Leader.CurrentTerm, matchIndex: 1));

        Assert.Equal(last, cluster.Leader.Describe().Followers.Single(f => f.NodeId == "F").MatchIndex);
    }

    [Fact]
    public void ReplicatedEntriesReachTheStateMachineInIndexOrder()
    {
        var cluster = Elect(leaderLog: [], followerLog: []);
        cluster.Leader.Propose(KeyValueCommand.Set("a", "1").Serialize());
        cluster.Leader.Propose(KeyValueCommand.Set("b", "2").Serialize());

        cluster.Replicate();

        Assert.Equal("1", cluster.LeaderMachine.Read("a"));
        Assert.Equal("2", cluster.LeaderMachine.Read("b"));
        Assert.Equal("1", cluster.FollowerMachine.Read("a"));
        Assert.Equal("2", cluster.FollowerMachine.Read("b"));
    }

    [Fact]
    public void ABurstOfProposalsSendsOneAppendPerFollower_NotOnePerProposal()
    {
        // Flow control, and the reason for it: without this a leader under load sends one message
        // per proposal per follower, and spends its round trips re-sending overlapping batches
        // instead of committing. The entries still go out; they ride along with the next send.
        var cluster = Elect(leaderLog: [], followerLog: []);
        FreeThePipe(cluster);

        var sends = 0;
        for (var write = 0; write < 20; write++)
        {
            var result = cluster.Leader.Propose(KeyValueCommand.Set($"k{write}", "v").Serialize());
            sends += result.Output.Messages.OfType<AppendEntriesRequest>().Count(m => m.To == "F");
        }

        Assert.Equal(1, sends);
        Assert.Equal(21, cluster.LeaderStorage.LastIndex);
    }

    [Fact]
    public void TheNextAppendCarriesEverythingThatAccumulatedWhileOneWasInFlight()
    {
        var cluster = Elect(leaderLog: [], followerLog: []);
        FreeThePipe(cluster);
        var first = cluster.Leader.Propose(KeyValueCommand.Set("k0", "v").Serialize());
        var inFlight = first.Output.Messages.OfType<AppendEntriesRequest>().Single(m => m.To == "F");

        for (var write = 1; write < 5; write++)
        {
            cluster.Leader.Propose(KeyValueCommand.Set($"k{write}", "v").Serialize());
        }

        // The follower answers the one request it was sent, and the leader immediately follows up
        // with a single batch holding everything proposed since.
        var followUp = cluster.Leader
            .Receive(Ack("F", cluster.Leader.CurrentTerm, inFlight.PrevLogIndex + inFlight.Entries.Count))
            .Messages.OfType<AppendEntriesRequest>()
            .Single(m => m.To == "F");

        Assert.Equal(4, followUp.Entries.Count);
        Assert.Equal(cluster.LeaderStorage.LastIndex, followUp.Entries[^1].Index);
    }

    [Fact]
    public void AHeartbeatFreesAFollowerWhoseReplyWasLost()
    {
        // The flag is cleared by a reply, so a lost request or reply would strand a follower. The
        // heartbeat is the recovery path, and it has to be, or one dropped packet would stall
        // replication to that server until the next election.
        var cluster = Elect(leaderLog: [], followerLog: []);
        cluster.Leader.Propose(KeyValueCommand.Set("k0", "v").Serialize());

        var resent = 0;
        for (var tick = 0; tick < 20 && resent == 0; tick++)
        {
            resent += cluster.Leader.Tick().Messages.OfType<AppendEntriesRequest>()
                .Count(m => m.To == "F" && m.Entries.Count > 0);
        }

        Assert.Equal(1, resent);
    }

    [Fact]
    public void AFollowerRefusesToProposeAndPointsAtTheLeader()
    {
        var cluster = Elect(leaderLog: [], followerLog: []);
        cluster.Replicate();

        var result = cluster.Follower.Propose(KeyValueCommand.Set("a", "1").Serialize());

        Assert.False(result.Accepted);
        Assert.Equal("L", result.LeaderId);
    }

    private static RaftOptions Options(string id, params string[] peers) => new()
    {
        NodeId = id,
        Peers = peers,
        ElectionTimeoutMinTicks = 10,
        ElectionTimeoutMaxTicks = 20,
        HeartbeatTicks = 3,
        SnapshotThreshold = 0,
    };

    private static IReadOnlyList<LogEntry> Entries(long firstIndex, long[] terms) =>
    [
        .. terms.Select((term, offset) => LogEntry.ForCommand(
            firstIndex + offset,
            term,
            KeyValueCommand.Set($"k{firstIndex + offset}", $"v{term}").Serialize())),
    ];

    private static InMemoryRaftStorage Preloaded(long[] terms, long term)
    {
        var storage = new InMemoryRaftStorage();
        storage.Append(Entries(1, terms));
        storage.WriteHardState(new HardState(term, null));
        return storage;
    }

    private static IReadOnlyList<(long Index, long Term)> LogOf(InMemoryRaftStorage storage) =>
        [.. storage.Read(1, int.MaxValue).Select(entry => (entry.Index, entry.Term))];

    private static RaftNode Follower(long[] log, long term = 0) => FollowerWithStorage(log, term).Node;

    private static (RaftNode Node, InMemoryRaftStorage Storage) FollowerWithStorage(long[] log, long term = 0)
    {
        var storage = Preloaded(log, term);
        return (new RaftNode(Options("F", "L", "X"), storage, new KeyValueStateMachine(), new Random(2)), storage);
    }

    private static AppendEntriesReply Send(RaftNode node, AppendEntriesRequest request) =>
        node.Receive(request).Messages.OfType<AppendEntriesReply>().Single();

    private static AppendEntriesReply Ack(string from, long term, long matchIndex) =>
        new(from, "L", term, true, matchIndex, 0, 0);

    /// <summary>
    /// Has the follower acknowledge the blank entry a new leader appends, which is the append that
    /// is already outstanding the moment an election ends.
    /// </summary>
    private static void FreeThePipe(Cluster cluster) =>
        cluster.Leader.Receive(Ack("F", cluster.Leader.CurrentTerm, cluster.LeaderStorage.LastIndex));

    /// <summary>
    /// A leader elected for the term after <paramref name="leaderLog"/> ends, and one follower whose
    /// log has to be brought into line with it. A third member exists only to supply the vote.
    /// </summary>
    private static Cluster Elect(long[] leaderLog, long[] followerLog)
    {
        var startingTerm = (leaderLog.Length > 0 ? leaderLog[^1] : 0) + 7;
        var leaderStorage = Preloaded(leaderLog, startingTerm);
        var leaderMachine = new KeyValueStateMachine();
        var leader = new RaftNode(Options("L", "F", "X"), leaderStorage, leaderMachine, new Random(1));

        for (var tick = 0; tick < 100 && leader.Role == RaftRole.Follower; tick++)
        {
            leader.Tick();
        }

        leader.Receive(new RequestVoteReply("X", "L", leader.CurrentTerm, true));
        Assert.Equal(RaftRole.Leader, leader.Role);

        var followerStorage = Preloaded(followerLog, 0);
        var followerMachine = new KeyValueStateMachine();
        var follower = new RaftNode(Options("F", "L", "X"), followerStorage, followerMachine, new Random(2));

        return new Cluster(leader, leaderStorage, leaderMachine, follower, followerStorage, followerMachine);
    }

    private sealed record Cluster(
        RaftNode Leader,
        InMemoryRaftStorage LeaderStorage,
        KeyValueStateMachine LeaderMachine,
        RaftNode Follower,
        InMemoryRaftStorage FollowerStorage,
        KeyValueStateMachine FollowerMachine)
    {
        /// <summary>
        /// Ticks the leader and delivers its heartbeats until the follower has caught up completely,
        /// then reports how many AppendEntries the follower rejected along the way. Messages to the
        /// third member are dropped: it exists only to supply a vote.
        /// </summary>
        public int Replicate()
        {
            var rejections = 0;

            for (var tick = 0; tick < 200; tick++)
            {
                foreach (var request in Leader.Tick().Messages.OfType<AppendEntriesRequest>().Where(m => m.To == "F"))
                {
                    rejections += Exchange(request);
                }

                if (HasCaughtUp)
                {
                    return rejections;
                }
            }

            return rejections;
        }

        private bool HasCaughtUp =>
            FollowerStorage.LastIndex == LeaderStorage.LastIndex
            && Follower.CommitIndex == Leader.CommitIndex
            && Leader.Describe().Followers.Single(f => f.NodeId == "F").MatchIndex == LeaderStorage.LastIndex;

        // Delivers one request and feeds every reply back until the exchange goes quiet, counting
        // the rejections. Each one costs a round trip the leader would rather not spend.
        private int Exchange(AppendEntriesRequest request)
        {
            var rejections = 0;
            var pending = new Queue<RaftMessage>([request]);

            while (pending.Count > 0)
            {
                var message = pending.Dequeue();
                var target = message.To == "F" ? Follower : Leader;
                foreach (var produced in target.Receive(message).Messages.Where(m => m.To is "F" or "L"))
                {
                    if (produced is AppendEntriesReply { Success: false })
                    {
                        rejections++;
                    }

                    pending.Enqueue(produced);
                }
            }

            return rejections;
        }
    }
}
