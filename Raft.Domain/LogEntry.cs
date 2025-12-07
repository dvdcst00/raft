namespace Raft.Domain;

/// <summary>
/// One slot in the replicated log. An entry is identified by the pair (index, term): if two
/// servers hold an entry with the same index and term, the entries are the same command and
/// every entry before them is identical too. That is the Log Matching Property, and the whole
/// consistency check in AppendEntries exists to preserve it.
/// </summary>
/// <param name="Index">Position in the log. One based, so the first entry ever appended is index 1.</param>
/// <param name="Term">Term of the leader that created the entry.</param>
/// <param name="Kind">Whether the entry carries a command or is a leader's blank no-op.</param>
/// <param name="Command">
/// Opaque payload handed to the state machine untouched. The consensus core never parses it.
/// </param>
public sealed record LogEntry(long Index, long Term, LogEntryKind Kind, string Command)
{
    /// <summary>Creates an entry carrying a client command.</summary>
    public static LogEntry ForCommand(long index, long term, string command) =>
        new(index, term, LogEntryKind.Command, command);

    /// <summary>Creates the blank entry a leader appends when it takes office.</summary>
    public static LogEntry Blank(long index, long term) =>
        new(index, term, LogEntryKind.NoOp, string.Empty);
}
