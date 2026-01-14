using Raft.Consensus.Messages;

// The route constants below are named after the messages, so alias the reply types to keep the
// switch readable rather than fully qualifying every case.
using AppendReply = Raft.Consensus.Messages.AppendEntriesReply;
using SnapshotReply = Raft.Consensus.Messages.InstallSnapshotReply;
using VoteReply = Raft.Consensus.Messages.RequestVoteReply;

namespace Raft.Infrastructure.Transport;

/// <summary>
/// The path each kind of message is posted to. One route per type rather than one polymorphic
/// endpoint, so the payloads stay plain records with no discriminator to keep in sync.
/// </summary>
public static class RaftRoutes
{
    /// <summary>Prefix every peer to peer route sits under.</summary>
    public const string Prefix = "/raft";

    /// <summary>A candidate asking for a vote.</summary>
    public const string RequestVote = Prefix + "/request-vote";

    /// <summary>A voter's answer.</summary>
    public const string RequestVoteReply = Prefix + "/request-vote-reply";

    /// <summary>A leader replicating entries, or heartbeating.</summary>
    public const string AppendEntries = Prefix + "/append-entries";

    /// <summary>A follower's answer.</summary>
    public const string AppendEntriesReply = Prefix + "/append-entries-reply";

    /// <summary>A leader shipping a snapshot chunk.</summary>
    public const string InstallSnapshot = Prefix + "/install-snapshot";

    /// <summary>A follower's answer.</summary>
    public const string InstallSnapshotReply = Prefix + "/install-snapshot-reply";

    /// <summary>The route a given message belongs on.</summary>
    public static string For(RaftMessage message) => message switch
    {
        RequestVoteRequest => RequestVote,
        VoteReply => RequestVoteReply,
        AppendEntriesRequest => AppendEntries,
        AppendReply => AppendEntriesReply,
        InstallSnapshotRequest => InstallSnapshot,
        SnapshotReply => InstallSnapshotReply,
        _ => throw new ArgumentOutOfRangeException(nameof(message), message, "Unknown message type."),
    };
}
