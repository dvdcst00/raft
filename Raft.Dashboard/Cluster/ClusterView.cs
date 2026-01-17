namespace Raft.Dashboard.Cluster;

/// <summary>
/// What the dashboard knows about the cluster at one moment, assembled from each server's own
/// answer.
/// </summary>
/// <remarks>
/// There is no global view to fetch, and pretending otherwise would be the wrong lesson: during a
/// partition two servers genuinely disagree about who leads, and the dashboard should show that
/// rather than average it away.
/// </remarks>
/// <param name="ObservedAt">When the probe ran.</param>
/// <param name="Nodes">One entry per configured member, reachable or not.</param>
public sealed record ClusterView(DateTimeOffset ObservedAt, IReadOnlyList<NodeView> Nodes)
{
    /// <summary>Servers that answered.</summary>
    public IEnumerable<NodeView> Reachable => Nodes.Where(node => node.Online);

    /// <summary>
    /// Every server that currently claims to lead. More than one is legal, and normal during a
    /// split: only one of them can be in the newest term, and only that one can commit anything.
    /// </summary>
    public IReadOnlyList<NodeView> Leaders => [.. Reachable.Where(node => node.Role == "Leader")];

    /// <summary>Highest term any reachable server has reached.</summary>
    public long Term => Reachable.Select(node => node.Term).DefaultIfEmpty(0).Max();

    /// <summary>Highest index any reachable server has committed.</summary>
    public long CommitIndex => Reachable.Select(node => node.CommitIndex).DefaultIfEmpty(0).Max();

    /// <summary>Highest index present in any reachable server's log.</summary>
    public long LastLogIndex => Reachable.Select(node => node.LastLogIndex).DefaultIfEmpty(0).Max();

    /// <summary>How many servers must be reachable for the cluster to commit anything.</summary>
    public int Quorum => (Nodes.Count / 2) + 1;

    /// <summary>True when enough servers are up for a leader to hold office.</summary>
    public bool HasQuorum => Reachable.Count() >= Quorum;
}

/// <summary>
/// One server as the dashboard sees it.
/// </summary>
/// <param name="NodeId">Identifier of the server.</param>
/// <param name="Address">Where the dashboard reached, or failed to reach, it.</param>
/// <param name="Online">False when it did not answer within the probe timeout.</param>
/// <param name="Role">Follower, Candidate or Leader, or Unknown when it is unreachable.</param>
/// <param name="Term">The term it believes it is in.</param>
/// <param name="LeaderId">The leader it last heard from.</param>
/// <param name="VotedFor">The candidate it voted for this term.</param>
/// <param name="CommitIndex">Highest index it knows to be committed.</param>
/// <param name="LastApplied">Highest index it has applied.</param>
/// <param name="LastLogIndex">Highest index in its log.</param>
/// <param name="LastLogTerm">Term of that entry.</param>
/// <param name="SnapshotIndex">Index its last snapshot covers.</param>
/// <param name="Followers">Its view of replication progress, when it leads.</param>
/// <param name="Log">A window of its log, newest entries last.</param>
/// <param name="Faults">Which faults are currently injected into it.</param>
public sealed record NodeView(
    string NodeId,
    string Address,
    bool Online,
    string Role,
    long Term,
    string? LeaderId,
    string? VotedFor,
    long CommitIndex,
    long LastApplied,
    long LastLogIndex,
    long LastLogTerm,
    long SnapshotIndex,
    IReadOnlyList<FollowerView> Followers,
    IReadOnlyList<LogEntryView> Log,
    FaultView? Faults)
{
    /// <summary>A placeholder for a server that did not answer the probe.</summary>
    public static NodeView Offline(string nodeId, string address) =>
        new(nodeId, address, false, "Unknown", 0, null, null, 0, 0, 0, 0, 0, [], [], null);
}

/// <summary>A leader's view of one follower.</summary>
/// <param name="NodeId">The follower.</param>
/// <param name="NextIndex">Next entry the leader will send it.</param>
/// <param name="MatchIndex">Highest entry the leader knows it stored.</param>
/// <param name="SendingSnapshot">True while a snapshot transfer is in flight.</param>
public sealed record FollowerView(string NodeId, long NextIndex, long MatchIndex, bool SendingSnapshot);

/// <summary>One log entry.</summary>
/// <param name="Index">Position in the log.</param>
/// <param name="Term">Term it was created in.</param>
/// <param name="Kind">Command or NoOp.</param>
/// <param name="Command">The payload.</param>
public sealed record LogEntryView(long Index, long Term, string Kind, string Command);

/// <summary>Faults currently injected into a server.</summary>
/// <param name="Frozen">True when it is ignoring its clock and its inbox.</param>
/// <param name="Blocked">Peers it refuses to exchange messages with.</param>
/// <param name="AddedLatencyMs">Extra delay applied to everything it sends.</param>
public sealed record FaultView(bool Frozen, IReadOnlyList<string> Blocked, int AddedLatencyMs);
