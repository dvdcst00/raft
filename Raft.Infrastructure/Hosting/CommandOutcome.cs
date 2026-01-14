namespace Raft.Infrastructure.Hosting;

/// <summary>
/// What became of a command a client offered to this server.
/// </summary>
/// <param name="Accepted">True when the command was committed and applied.</param>
/// <param name="Index">Log index it was committed at, or 0 when it was refused.</param>
/// <param name="Result">Whatever the state machine returned.</param>
/// <param name="LeaderId">
/// The leader this server last heard from, when it refused. Null during an election, when the
/// honest answer is that nobody knows yet.
/// </param>
public sealed record CommandOutcome(bool Accepted, long Index, string? Result, string? LeaderId)
{
    /// <summary>The command was committed and applied.</summary>
    public static CommandOutcome Applied(long index, string? result) => new(true, index, result, null);

    /// <summary>This server cannot accept commands. Redirect the client to <paramref name="leaderId"/>.</summary>
    public static CommandOutcome NotLeader(string? leaderId) => new(false, 0, null, leaderId);
}

/// <summary>
/// Thrown internally when a server stops leading before a command it appended was committed. The
/// client has to retry, because the next leader is free to overwrite an uncommitted entry.
/// </summary>
public sealed class LeadershipLostException : Exception
{
    /// <summary>Creates the exception with its standard message.</summary>
    public LeadershipLostException()
        : base("This server stopped leading before the command was committed.")
    {
    }

    /// <summary>Creates the exception with a custom message.</summary>
    public LeadershipLostException(string message)
        : base(message)
    {
    }

    /// <summary>Creates the exception with a custom message and an inner cause.</summary>
    public LeadershipLostException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
