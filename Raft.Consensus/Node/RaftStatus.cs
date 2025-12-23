using Raft.Domain;

namespace Raft.Consensus.Node;

/// <summary>
/// A read only picture of a server at one instant, for operators rather than for the algorithm.
/// </summary>
/// <param name="NodeId">Identifier of the server.</param>
/// <param name="Role">Whether it is following, standing for election, or leading.</param>
/// <param name="Term">Its current term.</param>
/// <param name="LeaderId">The leader it last heard from, if any.</param>
/// <param name="VotedFor">The candidate it voted for this term, if any.</param>
/// <param name="CommitIndex">Highest index known to be committed.</param>
/// <param name="LastApplied">Highest index handed to the state machine.</param>
/// <param name="LastLogIndex">Highest index in its log.</param>
/// <param name="LastLogTerm">Term of that entry.</param>
/// <param name="SnapshotIndex">Index the last snapshot covers, or 0 when there is none.</param>
/// <param name="Followers">Per follower replication progress. Empty unless this server is the leader.</param>
public sealed record RaftStatus(
    string NodeId,
    RaftRole Role,
    long Term,
    string? LeaderId,
    string? VotedFor,
    long CommitIndex,
    long LastApplied,
    long LastLogIndex,
    long LastLogTerm,
    long SnapshotIndex,
    IReadOnlyList<FollowerStatus> Followers);

/// <summary>
/// What a leader believes about one follower.
/// </summary>
/// <param name="NodeId">The follower.</param>
/// <param name="NextIndex">Next entry the leader will send it.</param>
/// <param name="MatchIndex">Highest entry the leader knows it has stored.</param>
/// <param name="SendingSnapshot">True while a snapshot transfer to it is in flight.</param>
public sealed record FollowerStatus(string NodeId, long NextIndex, long MatchIndex, bool SendingSnapshot);
