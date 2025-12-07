namespace Raft.Domain;

/// <summary>
/// The part of a server's state that must survive a crash. Raft's safety argument assumes a
/// restarted server remembers the term it reached and the vote it cast, otherwise it could vote
/// twice in one term and elect two leaders. It must reach stable storage before the server
/// replies to the RPC that changed it.
/// </summary>
/// <param name="CurrentTerm">Latest term the server has seen. Starts at 0 and only increases.</param>
/// <param name="VotedFor">Candidate this server voted for in <paramref name="CurrentTerm"/>, or null.</param>
public sealed record HardState(long CurrentTerm, string? VotedFor)
{
    /// <summary>The state of a server that has never run: term 0, no vote cast.</summary>
    public static readonly HardState Initial = new(0, null);
}
