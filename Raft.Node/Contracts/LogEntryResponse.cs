using Raft.Domain;

namespace Raft.Node.Contracts;

/// <summary>
/// One log entry as an operator sees it.
/// </summary>
/// <param name="Index">Position in the log.</param>
/// <param name="Term">Term of the leader that created it, which is what makes two logs comparable.</param>
/// <param name="Kind">Whether it carries a command or is a leader's blank entry.</param>
/// <param name="Command">The payload, empty for a blank entry.</param>
public sealed record LogEntryResponse(long Index, long Term, string Kind, string Command)
{
    /// <summary>Projects a stored entry onto the wire shape.</summary>
    public static LogEntryResponse From(LogEntry entry)
    {
        ArgumentNullException.ThrowIfNull(entry);
        return new LogEntryResponse(entry.Index, entry.Term, entry.Kind.ToString(), entry.Command);
    }
}
