using Raft.Consensus.Messages;

namespace Raft.Consensus.Node;

/// <summary>
/// Everything the outside world has to do as a result of one call into <see cref="RaftNode"/>.
/// </summary>
/// <remarks>
/// The node never touches a socket. It hands back the messages it would like sent and the entries
/// it applied, and the host decides how to deliver them. That is what makes a cluster reproducible:
/// swap the host for a scheduler that delivers messages in a seeded order and the same run happens
/// twice.
/// </remarks>
/// <param name="Messages">Messages to deliver, in the order they were produced. Delivery may fail.</param>
/// <param name="Applied">Entries committed and applied to the state machine during this call.</param>
public sealed record RaftOutput(IReadOnlyList<RaftMessage> Messages, IReadOnlyList<AppliedEntry> Applied)
{
    /// <summary>Nothing to send, nothing applied.</summary>
    public static readonly RaftOutput Empty = new([], []);
}

/// <summary>
/// One entry that reached the state machine, reported back so the host can complete whichever
/// client request proposed it.
/// </summary>
/// <param name="Index">Log index of the entry.</param>
/// <param name="Term">Term the entry was created in.</param>
/// <param name="Result">Whatever the state machine returned, or null for a leader's blank entry.</param>
public sealed record AppliedEntry(long Index, long Term, string? Result);
