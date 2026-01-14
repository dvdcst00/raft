namespace Raft.Node.Contracts;

/// <summary>The body of a write.</summary>
/// <param name="Value">Value to store at the key. Required.</param>
public sealed record SetValueRequest(string Value);

/// <summary>The answer to a read or a write.</summary>
/// <param name="Key">Key the operation addressed.</param>
/// <param name="Value">Current value, or null when the key does not exist.</param>
/// <param name="Index">
/// Log index the operation was ordered at, or 0 for a read served straight from the leader's state
/// machine without going through the log.
/// </param>
/// <param name="Linearizable">
/// True when the answer was ordered against every write by going through the log. False marks a
/// read that trusted the leader's local state, which is faster and can be stale.
/// </param>
public sealed record KeyValueResponse(string Key, string? Value, long Index, bool Linearizable);

/// <summary>Sent when a server cannot serve a request because it is not the leader.</summary>
/// <param name="Message">What went wrong, in a sentence.</param>
/// <param name="LeaderId">The leader this server last heard from, or null during an election.</param>
/// <param name="LeaderAddress">Where to reach that leader, when it is known.</param>
public sealed record NotLeaderResponse(string Message, string? LeaderId, string? LeaderAddress);
