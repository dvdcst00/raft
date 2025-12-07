namespace Raft.Domain;

/// <summary>
/// Distinguishes entries that carry a client command from the blank entry a leader appends
/// when it takes office.
/// </summary>
public enum LogEntryKind
{
    /// <summary>Carries an opaque client command for the state machine.</summary>
    Command = 0,

    /// <summary>
    /// The blank entry a new leader commits at the start of its term. Committing it proves the
    /// leader knows every entry committed by its predecessors, which is what makes a leader
    /// safe to read from. Section 8 of the paper.
    /// </summary>
    NoOp = 1,
}
