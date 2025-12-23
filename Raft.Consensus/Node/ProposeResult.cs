namespace Raft.Consensus.Node;

/// <summary>
/// The outcome of offering a command to a server. Only a leader accepts one; anything else hands
/// back the leader it last heard from so the caller can be redirected.
/// </summary>
/// <param name="Accepted">True when the command was appended to the leader's log.</param>
/// <param name="Index">Log index the command was appended at, or 0 when it was refused.</param>
/// <param name="LeaderId">The current leader as far as this server knows, or null during an election.</param>
/// <param name="Output">Messages to send and entries applied as a result of the proposal.</param>
public sealed record ProposeResult(bool Accepted, long Index, string? LeaderId, RaftOutput Output);
