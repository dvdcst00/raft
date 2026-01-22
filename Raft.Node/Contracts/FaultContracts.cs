namespace Raft.Node.Contracts;

/// <summary>
/// Faults to inject. Every field is optional, and anything left out keeps its current value.
/// </summary>
/// <param name="Frozen">
/// True to stop this server ticking and answering, false to let it run again. A frozen server keeps
/// everything it holds, so this models a stalled process rather than a crash.
/// </param>
/// <param name="Blocked">
/// The complete set of peers this server should be cut off from. Sending an empty list reconnects
/// it to everyone.
/// </param>
/// <param name="AddedLatencyMs">Extra delay, in milliseconds, on everything this server sends.</param>
public sealed record InjectFaultsRequest(bool? Frozen, IReadOnlyList<string>? Blocked, int? AddedLatencyMs);

/// <summary>
/// What is currently being injected into a server.
/// </summary>
/// <param name="Frozen">True while it is ignoring its clock and its inbox.</param>
/// <param name="Blocked">Peers it refuses to exchange messages with.</param>
/// <param name="AddedLatencyMs">Extra delay applied to everything it sends.</param>
public sealed record FaultsResponse(bool Frozen, IReadOnlyList<string> Blocked, int AddedLatencyMs);
