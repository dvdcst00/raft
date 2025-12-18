using Raft.Consensus.Abstractions;
using Raft.Consensus.Configuration;
using Raft.Consensus.Messages;
using Raft.Domain;

namespace Raft.Consensus.Node;

/// <summary>
/// One Raft server, implemented as a pure state machine: it owns no threads, opens no sockets and
/// reads no clock. You drive it by calling <see cref="Tick"/> and <see cref="Receive"/>, and it
/// hands back the messages it wants sent.
/// </summary>
/// <remarks>
/// <para>
/// Keeping the algorithm free of I/O is what makes a whole cluster reproducible. The same node
/// class runs behind an HTTP transport in production and inside a seeded scheduler in the tests,
/// so a safety violation found by a randomized run replays exactly from its seed.
/// </para>
/// <para>
/// Instances are not thread safe. The intended usage is one node per host, driven by a single
/// loop, which is also the only way the paper's ordering requirements are cheap to honour.
/// </para>
/// </remarks>
public sealed class RaftNode
{
    private readonly RaftOptions _options;
    private readonly IRaftStorage _storage;
    private readonly Random _random;
    private readonly Dictionary<string, PeerProgress> _peers;
    private readonly HashSet<string> _votes = new(StringComparer.Ordinal);

    private long _currentTerm;
    private string? _votedFor;
    private RaftRole _role = RaftRole.Follower;
    private string? _leaderId;
    private int _electionElapsed;
    private int _heartbeatElapsed;
    private int _electionTimeout;

    /// <summary>
    /// Restores a server from whatever <paramref name="storage"/> holds. A first boot starts at
    /// term 0 with an empty log; a restart resumes from the durable term and vote.
    /// </summary>
    /// <param name="options">Cluster membership and timing, in ticks.</param>
    /// <param name="storage">Durable term, vote and log.</param>
    /// <param name="random">
    /// Source of the randomized election timeouts. Seed it to make a run reproducible.
    /// </param>
    public RaftNode(RaftOptions options, IRaftStorage storage, Random random)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(storage);
        ArgumentNullException.ThrowIfNull(random);
        options.Validate();

        _options = options;
        _storage = storage;
        _random = random;
        _peers = options.Peers.ToDictionary(peer => peer, _ => new PeerProgress(), StringComparer.Ordinal);

        var hardState = storage.ReadHardState();
        _currentTerm = hardState.CurrentTerm;
        _votedFor = hardState.VotedFor;

        ResetElectionTimer();
    }

    /// <summary>Identifier of this server.</summary>
    public string Id => _options.NodeId;

    /// <summary>Whether this server is following, standing for election, or leading.</summary>
    public RaftRole Role => _role;

    /// <summary>Latest term this server has seen.</summary>
    public long CurrentTerm => _currentTerm;

    /// <summary>Candidate this server voted for in the current term, if any.</summary>
    public string? VotedFor => _votedFor;

    /// <summary>The leader this server last heard from, or null while an election is undecided.</summary>
    public string? LeaderId => _leaderId;

    /// <summary>Highest index in this server's log.</summary>
    public long LastLogIndex => _storage.LastIndex;

    /// <summary>Term of the entry at <see cref="LastLogIndex"/>, or 0 when the log is empty.</summary>
    public long LastLogTerm => _storage.TryGetTerm(_storage.LastIndex, out var term) ? term : 0;

    /// <summary>True when this server is the leader of its term.</summary>
    public bool IsLeader => _role == RaftRole.Leader;

    /// <summary>
    /// Advances the logical clock by one tick. A follower or candidate that reaches its election
    /// timeout starts an election; a leader sends heartbeats on its own, shorter schedule.
    /// </summary>
    public RaftOutput Tick()
    {
        var output = new OutputBuilder();

        if (_role == RaftRole.Leader)
        {
            _heartbeatElapsed++;
            if (_heartbeatElapsed >= _options.HeartbeatTicks)
            {
                _heartbeatElapsed = 0;
                BroadcastAppendEntries(output);
            }

            return output.Build();
        }

        _electionElapsed++;
        if (_electionElapsed >= _electionTimeout)
        {
            StartElection(output);
        }

        return output.Build();
    }

    /// <summary>
    /// Handles one inbound message, request or reply, and returns whatever it produced.
    /// </summary>
    public RaftOutput Receive(RaftMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);

        if (!string.Equals(message.To, _options.NodeId, StringComparison.Ordinal))
        {
            return RaftOutput.Empty;
        }

        var output = new OutputBuilder();

        // Rules for Servers, all servers: a message from a later term makes this one obsolete,
        // whatever it was doing. Note the vote is cleared, because it belonged to the old term.
        if (message.Term > _currentTerm)
        {
            _currentTerm = message.Term;
            _votedFor = null;
            _role = RaftRole.Follower;
            _leaderId = null;
            Persist();
        }

        switch (message)
        {
            case RequestVoteRequest request:
                HandleRequestVote(request, output);
                break;
            case RequestVoteReply reply:
                HandleRequestVoteReply(reply, output);
                break;
            case AppendEntriesRequest request:
                HandleAppendEntries(request, output);
                break;
            case AppendEntriesReply reply:
                HandleAppendEntriesReply(reply, output);
                break;
        }

        return output.Build();
    }

    private void StartElection(OutputBuilder output)
    {
        _role = RaftRole.Candidate;
        _currentTerm++;
        _votedFor = _options.NodeId;
        _leaderId = null;
        Persist();

        _votes.Clear();
        _votes.Add(_options.NodeId);

        // A fresh random timeout on every attempt is what breaks a split vote: the candidates that
        // tied are overwhelmingly unlikely to time out together twice. Section 5.2.
        ResetElectionTimer();

        if (_votes.Count >= _options.Quorum)
        {
            BecomeLeader(output);
            return;
        }

        foreach (var peer in _peers.Keys)
        {
            output.Send(new RequestVoteRequest(
                _options.NodeId, peer, _currentTerm, _storage.LastIndex, LastLogTerm));
        }
    }

    private void BecomeLeader(OutputBuilder output)
    {
        _role = RaftRole.Leader;
        _leaderId = _options.NodeId;
        _heartbeatElapsed = 0;

        var next = _storage.LastIndex + 1;
        foreach (var progress in _peers.Values)
        {
            progress.Reset(next);
        }

        // Establish authority immediately, before any follower's election timeout can elapse.
        BroadcastAppendEntries(output);
    }

    private void HandleRequestVote(RequestVoteRequest request, OutputBuilder output)
    {
        // Section 5.4.1: the vote is what keeps a candidate missing committed entries out of
        // office, so a log check sits alongside the one vote per term rule.
        var granted =
            request.Term >= _currentTerm
            && (_votedFor is null || string.Equals(_votedFor, request.From, StringComparison.Ordinal))
            && IsAtLeastAsUpToDate(request.LastLogIndex, request.LastLogTerm);

        if (granted)
        {
            _votedFor = request.From;
            Persist();

            // Endorsing a candidate means we believe an election is under way, so do not race it
            // with one of our own.
            ResetElectionTimer();
        }

        output.Send(new RequestVoteReply(_options.NodeId, request.From, _currentTerm, granted));
    }

    private void HandleRequestVoteReply(RequestVoteReply reply, OutputBuilder output)
    {
        // A reply from an earlier term answers an election we have already left behind.
        if (_role != RaftRole.Candidate || reply.Term != _currentTerm || !reply.VoteGranted)
        {
            return;
        }

        _votes.Add(reply.From);
        if (_votes.Count >= _options.Quorum)
        {
            BecomeLeader(output);
        }
    }

    private void HandleAppendEntries(AppendEntriesRequest request, OutputBuilder output)
    {
        if (request.Term < _currentTerm)
        {
            output.Send(new AppendEntriesReply(_options.NodeId, request.From, _currentTerm, false, 0, 0, 0));
            return;
        }

        // There is a leader for this term, so stand down and stop counting toward an election. A
        // candidate that loses the race learns it here rather than from the vote count.
        _role = RaftRole.Follower;
        _leaderId = request.From;
        ResetElectionTimer();

        output.Send(new AppendEntriesReply(
            _options.NodeId, request.From, _currentTerm, true, _storage.LastIndex, 0, 0));
    }

    private void HandleAppendEntriesReply(AppendEntriesReply reply, OutputBuilder output)
    {
        if (_role != RaftRole.Leader
            || reply.Term != _currentTerm
            || !_peers.TryGetValue(reply.From, out var progress)
            || !reply.Success)
        {
            return;
        }

        progress.MatchIndex = Math.Max(progress.MatchIndex, reply.MatchIndex);
        progress.NextIndex = Math.Max(progress.NextIndex, progress.MatchIndex + 1);
    }

    private void BroadcastAppendEntries(OutputBuilder output)
    {
        foreach (var peer in _peers.Keys)
        {
            output.Send(new AppendEntriesRequest(
                _options.NodeId, peer, _currentTerm, _storage.LastIndex, LastLogTerm, [], 0));
        }
    }

    private bool IsAtLeastAsUpToDate(long lastLogIndex, long lastLogTerm)
    {
        // Section 5.4.1: the later term wins; on a tie, the longer log wins.
        var localTerm = LastLogTerm;
        return lastLogTerm != localTerm
            ? lastLogTerm > localTerm
            : lastLogIndex >= _storage.LastIndex;
    }

    private void Persist() => _storage.WriteHardState(new HardState(_currentTerm, _votedFor));

    private void ResetElectionTimer()
    {
        _electionElapsed = 0;
        _electionTimeout = _random.Next(_options.ElectionTimeoutMinTicks, _options.ElectionTimeoutMaxTicks);
    }

    /// <summary>What a leader tracks about one follower. Reinitialized after every election.</summary>
    private sealed class PeerProgress
    {
        public long NextIndex { get; set; } = 1;

        public long MatchIndex { get; set; }

        public void Reset(long nextIndex)
        {
            NextIndex = nextIndex;
            MatchIndex = 0;
        }
    }

    /// <summary>Collects what one call produced so the caller gets a single immutable result.</summary>
    private sealed class OutputBuilder
    {
        private readonly List<RaftMessage> _messages = [];
        private readonly List<AppliedEntry> _applied = [];

        public void Send(RaftMessage message) => _messages.Add(message);

        public RaftOutput Build() =>
            _messages.Count == 0 && _applied.Count == 0 ? RaftOutput.Empty : new RaftOutput(_messages, _applied);
    }
}
