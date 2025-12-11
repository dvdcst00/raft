using Raft.Domain;

namespace Raft.Consensus.Messages;

/// <summary>
/// Base of every message exchanged between servers. Requests and replies are modelled as one
/// family because a node handles them through a single entry point, and because the term carried
/// by any of them can force the receiver to step down.
/// </summary>
/// <param name="From">Sender's node id.</param>
/// <param name="To">Recipient's node id.</param>
/// <param name="Term">Sender's current term at the moment the message was produced.</param>
public abstract record RaftMessage(string From, string To, long Term);

/// <summary>
/// Sent by a candidate to gather votes. Section 5.2.
/// </summary>
/// <param name="From">The candidate.</param>
/// <param name="To">The server whose vote is being requested.</param>
/// <param name="Term">The candidate's term.</param>
/// <param name="LastLogIndex">Index of the candidate's last log entry.</param>
/// <param name="LastLogTerm">Term of the candidate's last log entry.</param>
public sealed record RequestVoteRequest(
    string From,
    string To,
    long Term,
    long LastLogIndex,
    long LastLogTerm) : RaftMessage(From, To, Term);

/// <summary>
/// A voter's answer to <see cref="RequestVoteRequest"/>.
/// </summary>
/// <param name="From">The voter.</param>
/// <param name="To">The candidate.</param>
/// <param name="Term">The voter's term, so a stale candidate learns it has been left behind.</param>
/// <param name="VoteGranted">True when the candidate received this server's vote.</param>
public sealed record RequestVoteReply(
    string From,
    string To,
    long Term,
    bool VoteGranted) : RaftMessage(From, To, Term);

/// <summary>
/// Sent by a leader to replicate entries, and with <paramref name="Entries"/> empty as the
/// heartbeat that keeps followers from starting elections. Section 5.3.
/// </summary>
/// <param name="From">The leader.</param>
/// <param name="To">The follower.</param>
/// <param name="Term">The leader's term.</param>
/// <param name="PrevLogIndex">Index of the entry immediately preceding the new ones.</param>
/// <param name="PrevLogTerm">Term of that preceding entry. Together they form the consistency check.</param>
/// <param name="Entries">Entries to store, in index order. Empty for a heartbeat.</param>
/// <param name="LeaderCommit">The leader's commit index, so the follower can advance its own.</param>
public sealed record AppendEntriesRequest(
    string From,
    string To,
    long Term,
    long PrevLogIndex,
    long PrevLogTerm,
    IReadOnlyList<LogEntry> Entries,
    long LeaderCommit) : RaftMessage(From, To, Term);

/// <summary>
/// A follower's answer to <see cref="AppendEntriesRequest"/>.
/// </summary>
/// <param name="From">The follower.</param>
/// <param name="To">The leader.</param>
/// <param name="Term">The follower's term.</param>
/// <param name="Success">True when the log matched at the previous index and the entries were stored.</param>
/// <param name="MatchIndex">
/// On success, the highest index the follower now agrees on. Reported explicitly rather than
/// inferred by the leader, so a delayed reply to a short request cannot undo a longer one that
/// already landed.
/// </param>
/// <param name="ConflictTerm">
/// On failure, the term of the entry the follower holds at
/// <see cref="AppendEntriesRequest.PrevLogIndex"/>, or 0 when its log is simply too short. Lets the
/// leader skip a whole term of conficting entries at once instead of walking back one index per
/// round trip. Section 5.3.
/// </param>
/// <param name="ConflictIndex">On failure, the first index the leader should try next.</param>
public sealed record AppendEntriesReply(
    string From,
    string To,
    long Term,
    bool Success,
    long MatchIndex,
    long ConflictTerm,
    long ConflictIndex) : RaftMessage(From, To, Term);

/// <summary>
/// Sent by a leader to a follower that has fallen behind its own log, that is, one whose next
/// entry the leader has already discarded into a snapshot. Section 7.
/// </summary>
/// <param name="From">The leader.</param>
/// <param name="To">The lagging follower.</param>
/// <param name="Term">The leader's term.</param>
/// <param name="LastIncludedIndex">Index of the last entry the snapshot replaces.</param>
/// <param name="LastIncludedTerm">Term of that entry.</param>
/// <param name="Offset">Byte offset of this chunk within the snapshot.</param>
/// <param name="Data">The chunk itself.</param>
/// <param name="Done">True when this is the last chunk.</param>
public sealed record InstallSnapshotRequest(
    string From,
    string To,
    long Term,
    long LastIncludedIndex,
    long LastIncludedTerm,
    int Offset,
    byte[] Data,
    bool Done) : RaftMessage(From, To, Term);

/// <summary>
/// A follower's answer to <see cref="InstallSnapshotRequest"/>.
/// </summary>
/// <param name="From">The follower.</param>
/// <param name="To">The leader.</param>
/// <param name="Term">The follower's term.</param>
/// <param name="LastIncludedIndex">Echo of the snapshot being transferred, so a stale reply is discarded.</param>
/// <param name="NextOffset">Byte offset the leader should send next. Equals the snapshot length once complete.</param>
/// <param name="Complete">True when the follower has restored the whole snapshot.</param>
public sealed record InstallSnapshotReply(
    string From,
    string To,
    long Term,
    long LastIncludedIndex,
    int NextOffset,
    bool Complete) : RaftMessage(From, To, Term);
