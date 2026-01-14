using Raft.Consensus.Node;

namespace Raft.Node.Contracts;

/// <summary>
/// What a server reports about itself: enough for an operator, or a dashboard, to see who leads,
/// how far replication has got and how much log a snapshot has already replaced.
/// </summary>
/// <param name="NodeId">Identifier of this server.</param>
/// <param name="Role">Follower, Candidate or Leader.</param>
/// <param name="Term">The term this server believes it is in.</param>
/// <param name="LeaderId">The leader it last heard from, if any.</param>
/// <param name="VotedFor">The candidate it voted for this term, if any.</param>
/// <param name="CommitIndex">Highest index known to be committed.</param>
/// <param name="LastApplied">Highest index handed to the state machine.</param>
/// <param name="LastLogIndex">Highest index in its log.</param>
/// <param name="LastLogTerm">Term of that entry.</param>
/// <param name="SnapshotIndex">Index the last snapshot covers, or 0 when there is none.</param>
/// <param name="Followers">Replication progress per follower. Empty unless this server leads.</param>
public sealed record NodeStatusResponse(
    string NodeId,
    string Role,
    long Term,
    string? LeaderId,
    string? VotedFor,
    long CommitIndex,
    long LastApplied,
    long LastLogIndex,
    long LastLogTerm,
    long SnapshotIndex,
    IReadOnlyList<FollowerProgressResponse> Followers)
{
    /// <summary>Projects the consensus core's own view onto the wire shape.</summary>
    public static NodeStatusResponse From(RaftStatus status)
    {
        ArgumentNullException.ThrowIfNull(status);

        return new NodeStatusResponse(
            status.NodeId,
            status.Role.ToString(),
            status.Term,
            status.LeaderId,
            status.VotedFor,
            status.CommitIndex,
            status.LastApplied,
            status.LastLogIndex,
            status.LastLogTerm,
            status.SnapshotIndex,
            [.. status.Followers.Select(follower => new FollowerProgressResponse(
                follower.NodeId, follower.NextIndex, follower.MatchIndex, follower.SendingSnapshot))]);
    }
}

/// <summary>
/// What a leader believes about one follower.
/// </summary>
/// <param name="NodeId">The follower.</param>
/// <param name="NextIndex">Next entry the leader will send it.</param>
/// <param name="MatchIndex">Highest entry the leader knows it has stored.</param>
/// <param name="SendingSnapshot">True while a snapshot transfer to it is in flight.</param>
public sealed record FollowerProgressResponse(string NodeId, long NextIndex, long MatchIndex, bool SendingSnapshot);
