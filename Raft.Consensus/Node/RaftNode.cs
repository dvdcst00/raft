using Raft.Consensus.Abstractions;
using Raft.Consensus.Configuration;
using Raft.Consensus.Messages;
using Raft.Domain;

namespace Raft.Consensus.Node;

/// <summary>
/// One Raft server, implemented as a pure state machine: it owns no threads, opens no sockets and
/// reads no clock. You drive it by calling <see cref="Tick"/>, <see cref="Receive"/> and
/// <see cref="Propose"/>, and it hands back the messages it wants sent.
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
    private readonly IStateMachine _stateMachine;
    private readonly Random _random;
    private readonly Dictionary<string, PeerProgress> _peers;
    private readonly HashSet<string> _votes = new(StringComparer.Ordinal);

    private long _currentTerm;
    private string? _votedFor;
    private RaftRole _role = RaftRole.Follower;
    private string? _leaderId;
    private long _commitIndex;
    private long _lastApplied;
    private int _electionElapsed;
    private int _heartbeatElapsed;
    private int _electionTimeout;

    /// <summary>
    /// Restores a server from whatever <paramref name="storage"/> holds. A first boot starts at
    /// term 0 with an empty log; a restart resumes from the durable term, vote and log.
    /// </summary>
    /// <param name="options">Cluster membership and timing, in ticks.</param>
    /// <param name="storage">Durable term, vote and log.</param>
    /// <param name="stateMachine">The machine committed entries are applied to.</param>
    /// <param name="random">
    /// Source of the randomized election timeouts. Seed it to make a run reproducible.
    /// </param>
    public RaftNode(RaftOptions options, IRaftStorage storage, IStateMachine stateMachine, Random random)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(storage);
        ArgumentNullException.ThrowIfNull(stateMachine);
        ArgumentNullException.ThrowIfNull(random);
        options.Validate();

        _options = options;
        _storage = storage;
        _stateMachine = stateMachine;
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

    /// <summary>Highest log index known to be committed.</summary>
    public long CommitIndex => _commitIndex;

    /// <summary>Highest log index handed to the state machine.</summary>
    public long LastApplied => _lastApplied;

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

    /// <summary>
    /// Offers a command to this server. A leader appends it and starts replicating; anything else
    /// refuses and reports the leader it knows of. The command is not committed when this returns:
    /// watch <see cref="RaftOutput.Applied"/> for the index it was given.
    /// </summary>
    public ProposeResult Propose(string command)
    {
        ArgumentNullException.ThrowIfNull(command);

        if (_role != RaftRole.Leader)
        {
            return new ProposeResult(false, 0, _leaderId, RaftOutput.Empty);
        }

        var output = new OutputBuilder();
        var index = _storage.LastIndex + 1;
        _storage.Append([LogEntry.ForCommand(index, _currentTerm, command)]);

        BroadcastAppendEntries(output);
        _heartbeatElapsed = 0;

        // A single server cluster is its own majority, so the entry is committed already.
        MaybeAdvanceCommit(output);

        return new ProposeResult(true, index, _options.NodeId, output.Build());
    }

    /// <summary>Describes this server for an operator. Never used by the algorithm itself.</summary>
    public RaftStatus Describe()
    {
        var followers = _role == RaftRole.Leader
            ? _peers
                .OrderBy(pair => pair.Key, StringComparer.Ordinal)
                .Select(pair => new FollowerStatus(pair.Key, pair.Value.NextIndex, pair.Value.MatchIndex, false))
                .ToArray()
            : [];

        return new RaftStatus(
            _options.NodeId,
            _role,
            _currentTerm,
            _leaderId,
            _votedFor,
            _commitIndex,
            _lastApplied,
            _storage.LastIndex,
            LastLogTerm,
            _storage.SnapshotIndex,
            followers);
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

        // Section 8: a leader that has not yet committed anything in its own term cannot know which
        // entries from earlier terms are committed, because the commit rule below only ever counts
        // replicas for its own. Appending a blank entry and committing it settles that on the first
        // round of replication.
        _storage.Append([LogEntry.Blank(next, _currentTerm)]);

        BroadcastAppendEntries(output);
        MaybeAdvanceCommit(output);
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
            output.Send(Reject(request.From, conflictTerm: 0, conflictIndex: 0));
            return;
        }

        // There is a leader for this term, so stand down and stop counting toward an election. A
        // candidate that loses the race learns it here rather than from the vote count.
        _role = RaftRole.Follower;
        _leaderId = request.From;
        ResetElectionTimer();

        if (!_storage.TryGetTerm(request.PrevLogIndex, out var localPrevTerm))
        {
            // Our log simply stops short. Point the leader at the first index we are missing.
            output.Send(Reject(request.From, conflictTerm: 0, conflictIndex: _storage.LastIndex + 1));
            return;
        }

        if (localPrevTerm != request.PrevLogTerm)
        {
            // We hold a different entry there. Reporting the whole conflicting term lets the leader
            // skip it in one round trip instead of walking back an index at a time. Section 5.3.
            output.Send(Reject(request.From, localPrevTerm, FirstIndexOfTerm(localPrevTerm, request.PrevLogIndex)));
            return;
        }

        var lastNewIndex = request.PrevLogIndex;
        foreach (var entry in request.Entries)
        {
            if (_storage.TryGetTerm(entry.Index, out var existingTerm))
            {
                if (existingTerm == entry.Term)
                {
                    // Same index and term means the same entry, by the Log Matching Property.
                    lastNewIndex = entry.Index;
                    continue;
                }

                // Only a genuine conflict truncates. A delayed duplicate of an older request must
                // never delete entries we have accepted since.
                _storage.TruncateFrom(entry.Index);
            }

            _storage.Append([entry]);
            lastNewIndex = entry.Index;
        }

        var leaderCommit = Math.Min(request.LeaderCommit, lastNewIndex);
        if (leaderCommit > _commitIndex)
        {
            _commitIndex = leaderCommit;
            ApplyCommitted(output);
        }

        output.Send(Accept(request.From, lastNewIndex));
    }

    private void HandleAppendEntriesReply(AppendEntriesReply reply, OutputBuilder output)
    {
        if (_role != RaftRole.Leader
            || reply.Term != _currentTerm
            || !_peers.TryGetValue(reply.From, out var progress))
        {
            return;
        }

        if (reply.Success)
        {
            // The follower reports the index it reached rather than letting us infer it, so a
            // delayed reply to a short request cannot undo a longer one that already landed.
            progress.MatchIndex = Math.Max(progress.MatchIndex, reply.MatchIndex);
            progress.NextIndex = Math.Max(progress.NextIndex, progress.MatchIndex + 1);

            MaybeAdvanceCommit(output);

            if (progress.NextIndex <= _storage.LastIndex)
            {
                // Still behind. Keep the pipe full instead of waiting for the next heartbeat.
                SendAppendEntries(reply.From, progress, output);
            }

            return;
        }

        var next = reply.ConflictIndex;
        if (reply.ConflictTerm > 0)
        {
            // We may hold the follower's conflicting term ourselves, in which case everything up to
            // our last entry of that term already agrees and we can resume right after it.
            var lastOfTerm = LastIndexOfTerm(reply.ConflictTerm);
            if (lastOfTerm > 0)
            {
                next = lastOfTerm + 1;
            }
        }

        progress.NextIndex = Math.Clamp(next, progress.MatchIndex + 1, _storage.LastIndex + 1);
        SendAppendEntries(reply.From, progress, output);
    }

    private void BroadcastAppendEntries(OutputBuilder output)
    {
        foreach (var (peer, progress) in _peers)
        {
            SendAppendEntries(peer, progress, output);
        }
    }

    private void SendAppendEntries(string peer, PeerProgress progress, OutputBuilder output)
    {
        var prevIndex = progress.NextIndex - 1;
        if (!_storage.TryGetTerm(prevIndex, out var prevTerm))
        {
            return;
        }

        var entries = _storage.Read(progress.NextIndex, _options.MaxEntriesPerAppend);
        output.Send(new AppendEntriesRequest(
            _options.NodeId, peer, _currentTerm, prevIndex, prevTerm, entries, _commitIndex));
    }

    private void MaybeAdvanceCommit(OutputBuilder output)
    {
        if (_role != RaftRole.Leader)
        {
            return;
        }

        for (var index = _storage.LastIndex; index > _commitIndex; index--)
        {
            if (!_storage.TryGetTerm(index, out var term))
            {
                break;
            }

            // Section 5.4.2: counting replicas is not enough for an entry from an earlier term,
            // because a majority holding it does not stop a different leader from overwriting it.
            // Terms never decrease along the log, so once we walk past our own entries there is
            // nothing left below that this rule could commit.
            if (term != _currentTerm)
            {
                break;
            }

            var replicas = 1; // this server stores it by construction
            foreach (var progress in _peers.Values)
            {
                if (progress.MatchIndex >= index)
                {
                    replicas++;
                }
            }

            if (replicas >= _options.Quorum)
            {
                _commitIndex = index;
                ApplyCommitted(output);
                return;
            }
        }
    }

    private void ApplyCommitted(OutputBuilder output)
    {
        while (_lastApplied < _commitIndex)
        {
            var entries = _storage.Read(_lastApplied + 1, 1);
            if (entries.Count == 0)
            {
                break;
            }

            var entry = entries[0];
            var result = entry.Kind == LogEntryKind.NoOp
                ? null
                : _stateMachine.Apply(entry.Index, entry.Command);

            _lastApplied = entry.Index;
            output.Apply(new AppliedEntry(entry.Index, entry.Term, result));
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

    private long FirstIndexOfTerm(long term, long from)
    {
        var index = from;
        var floor = _storage.SnapshotIndex + 1;
        while (index > floor && _storage.TryGetTerm(index - 1, out var previous) && previous == term)
        {
            index--;
        }

        return index;
    }

    private long LastIndexOfTerm(long term)
    {
        for (var index = _storage.LastIndex; index > _storage.SnapshotIndex; index--)
        {
            if (!_storage.TryGetTerm(index, out var candidate))
            {
                break;
            }

            if (candidate == term)
            {
                return index;
            }

            if (candidate < term)
            {
                // Terms never decrease along the log, so we have walked past where it would be.
                break;
            }
        }

        return 0;
    }

    private AppendEntriesReply Accept(string to, long matchIndex) =>
        new(_options.NodeId, to, _currentTerm, true, matchIndex, 0, 0);

    private AppendEntriesReply Reject(string to, long conflictTerm, long conflictIndex) =>
        new(_options.NodeId, to, _currentTerm, false, 0, conflictTerm, conflictIndex);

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

        public void Apply(AppliedEntry entry) => _applied.Add(entry);

        public RaftOutput Build() =>
            _messages.Count == 0 && _applied.Count == 0 ? RaftOutput.Empty : new RaftOutput(_messages, _applied);
    }
}
