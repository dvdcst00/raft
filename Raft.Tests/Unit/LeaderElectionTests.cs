using Raft.Consensus.Configuration;
using Raft.Consensus.Messages;
using Raft.Consensus.Node;
using Raft.Consensus.StateMachines;
using Raft.Consensus.Storage;
using Raft.Domain;

namespace Raft.Tests.Unit;

public sealed class LeaderElectionTests
{
    private const string Self = "n1";
    private static readonly string[] FourPeers = ["n2", "n3", "n4", "n5"];

    [Fact]
    public void AFollowerThatTimesOut_StandsForElectionAndAsksEveryPeer()
    {
        var (node, _) = NewNode();

        var messages = TickUntilElection(node);

        Assert.Equal(RaftRole.Candidate, node.Role);
        Assert.Equal(1, node.CurrentTerm);
        Assert.Equal(Self, node.VotedFor);
        Assert.Equal(FourPeers, messages.OfType<RequestVoteRequest>().Select(m => m.To).Order());
    }

    [Fact]
    public void ACandidate_BecomesLeaderOnTheVoteThatMakesAMajority()
    {
        var (node, _) = NewNode();
        TickUntilElection(node);

        node.Receive(Vote("n2", node.CurrentTerm, granted: true));
        Assert.Equal(RaftRole.Candidate, node.Role);

        // Three of five is the majority, and the candidate's own vote is one of them.
        var output = node.Receive(Vote("n3", node.CurrentTerm, granted: true));

        Assert.Equal(RaftRole.Leader, node.Role);
        Assert.Equal(Self, node.LeaderId);
        Assert.Equal(FourPeers, output.Messages.OfType<AppendEntriesRequest>().Select(m => m.To).Order());
    }

    [Fact]
    public void ACandidate_StaysACandidateWithoutAMajority()
    {
        var (node, _) = NewNode();
        TickUntilElection(node);

        node.Receive(Vote("n2", node.CurrentTerm, granted: true));
        node.Receive(Vote("n3", node.CurrentTerm, granted: false));
        node.Receive(Vote("n4", node.CurrentTerm, granted: false));

        Assert.Equal(RaftRole.Candidate, node.Role);
    }

    [Fact]
    public void AVoter_GrantsAtMostOneVotePerTerm()
    {
        // Election Safety rests on this: if a voter could vote twice in a term, two candidates
        // could each collect a majority and both take office.
        var (node, _) = NewNode();

        var first = Ask(node, "n2", term: 1, lastLogIndex: 0, lastLogTerm: 0);
        var second = Ask(node, "n3", term: 1, lastLogIndex: 0, lastLogTerm: 0);

        Assert.True(first.VoteGranted);
        Assert.False(second.VoteGranted);
        Assert.Equal("n2", node.VotedFor);
    }

    [Fact]
    public void AVoter_RepeatsItsVoteForTheSameCandidate()
    {
        // A retransmitted request must not be read as a second candidate.
        var (node, _) = NewNode();

        Ask(node, "n2", term: 1, lastLogIndex: 0, lastLogTerm: 0);
        var again = Ask(node, "n2", term: 1, lastLogIndex: 0, lastLogTerm: 0);

        Assert.True(again.VoteGranted);
    }

    [Fact]
    public void AVoter_RefusesACandidateFromAnEarlierTerm()
    {
        var (node, _) = NewNode();
        TickUntilElection(node); // term 1

        var reply = Ask(node, "n2", term: 0, lastLogIndex: 0, lastLogTerm: 0);

        Assert.False(reply.VoteGranted);
        Assert.Equal(1, reply.Term);
    }

    [Fact]
    public void AVoter_RefusesACandidateWhoseLastTermIsBehind()
    {
        // Section 5.4.1. Our log ends in term 3, so a candidate ending in term 2 may be missing
        // committed entries and must not be elected.
        var (node, _) = NewNode(log: [1, 2, 3]);

        var reply = Ask(node, "n2", term: 4, lastLogIndex: 9, lastLogTerm: 2);

        Assert.False(reply.VoteGranted);
    }

    [Fact]
    public void AVoter_RefusesACandidateWithTheSameLastTermButAShorterLog()
    {
        var (node, _) = NewNode(log: [1, 1, 2, 2]);

        var reply = Ask(node, "n2", term: 3, lastLogIndex: 3, lastLogTerm: 2);

        Assert.False(reply.VoteGranted);
    }

    [Fact]
    public void AVoter_AcceptsACandidateWhoseLastTermIsAheadEvenWithAShorterLog()
    {
        // A later term beats a longer log: the entries this server holds from term 2 were never
        // committed if a leader for term 3 exists elsewhere.
        var (node, _) = NewNode(log: [1, 2, 2, 2, 2]);

        var reply = Ask(node, "n2", term: 4, lastLogIndex: 2, lastLogTerm: 3);

        Assert.True(reply.VoteGranted);
    }

    [Fact]
    public void ACandidate_StepsDownWhenALeaderOfItsOwnTermAnnouncesItself()
    {
        var (node, _) = NewNode();
        TickUntilElection(node);

        node.Receive(new AppendEntriesRequest("n2", Self, node.CurrentTerm, 0, 0, [], 0));

        Assert.Equal(RaftRole.Follower, node.Role);
        Assert.Equal("n2", node.LeaderId);
    }

    [Fact]
    public void ALeader_StepsDownAndForgetsItsVoteOnALaterTerm()
    {
        var (node, storage) = NewNode();
        TickUntilElection(node);
        node.Receive(Vote("n2", node.CurrentTerm, granted: true));
        node.Receive(Vote("n3", node.CurrentTerm, granted: true));
        Assert.Equal(RaftRole.Leader, node.Role);

        node.Receive(new AppendEntriesRequest("n4", Self, 9, 0, 0, [], 0));

        Assert.Equal(RaftRole.Follower, node.Role);
        Assert.Equal(9, node.CurrentTerm);
        Assert.Equal(9, storage.ReadHardState().CurrentTerm);

        // The vote belonged to term 1, so it must not carry into term 9.
        Assert.Null(storage.ReadHardState().VotedFor);
    }

    [Fact]
    public void ALeader_HeartbeatsOnItsOwnScheduleWithoutRestartingAnElection()
    {
        var options = Options();
        var (node, _) = NewNode();
        TickUntilElection(node);
        node.Receive(Vote("n2", node.CurrentTerm, granted: true));
        node.Receive(Vote("n3", node.CurrentTerm, granted: true));

        var heartbeats = 0;
        for (var tick = 0; tick < options.ElectionTimeoutMaxTicks * 3; tick++)
        {
            heartbeats += node.Tick().Messages.OfType<AppendEntriesRequest>().Count();
        }

        Assert.Equal(RaftRole.Leader, node.Role);
        Assert.True(heartbeats > 0, "a leader must keep announcing itself");
        Assert.Equal(1, node.CurrentTerm);
    }

    [Fact]
    public void ElectionTimeouts_AreSpreadAcrossServers()
    {
        // Section 5.2: identical timeouts would split the vote every time. The spread is what makes
        // a single server almost always time out first.
        var timeouts = Enumerable
            .Range(1, 20)
            .Select(seed => TicksToElection(NewNode(seed: seed).Node))
            .Distinct()
            .Count();

        Assert.True(timeouts > 1, "randomized timeouts should not collapse onto a single value");
    }

    [Fact]
    public void ASingleServerCluster_ElectsItselfWithNoMessages()
    {
        var options = Options();
        options.Peers = [];
        var node = new RaftNode(options, new InMemoryRaftStorage(), new NullStateMachine(), new Random(1));

        var messages = TickUntilElection(node);

        Assert.Equal(RaftRole.Leader, node.Role);
        Assert.Empty(messages);
    }

    private static RaftOptions Options() => new()
    {
        NodeId = Self,
        Peers = [.. FourPeers],
        ElectionTimeoutMinTicks = 10,
        ElectionTimeoutMaxTicks = 20,
        HeartbeatTicks = 3,
    };

    private static (RaftNode Node, InMemoryRaftStorage Storage) NewNode(int seed = 1, long[]? log = null)
    {
        var storage = new InMemoryRaftStorage();
        if (log is not null)
        {
            for (var i = 0; i < log.Length; i++)
            {
                storage.Append([LogEntry.ForCommand(i + 1, log[i], $"c{i + 1}")]);
            }
        }

        return (new RaftNode(Options(), storage, new NullStateMachine(), new Random(seed)), storage);
    }

    private static IReadOnlyList<RaftMessage> TickUntilElection(RaftNode node)
    {
        for (var tick = 0; tick < 100; tick++)
        {
            var output = node.Tick();
            if (node.Role != RaftRole.Follower)
            {
                return output.Messages;
            }
        }

        throw new InvalidOperationException("The node never started an election.");
    }

    private static int TicksToElection(RaftNode node)
    {
        for (var tick = 1; tick <= 100; tick++)
        {
            node.Tick();
            if (node.Role != RaftRole.Follower)
            {
                return tick;
            }
        }

        throw new InvalidOperationException("The node never started an election.");
    }

    private static RequestVoteReply Vote(string from, long term, bool granted) =>
        new(from, Self, term, granted);

    private static RequestVoteReply Ask(RaftNode node, string candidate, long term, long lastLogIndex, long lastLogTerm)
    {
        var output = node.Receive(new RequestVoteRequest(candidate, Self, term, lastLogIndex, lastLogTerm));
        return output.Messages.OfType<RequestVoteReply>().Single();
    }
}
