using Raft.Consensus.Messages;

namespace Raft.Simulation;

/// <summary>
/// A message the network is still carrying.
/// </summary>
/// <param name="Payload">The message itself.</param>
/// <param name="DeliverAt">Tick it arrives on. Messages between the same pair can overtake each other.</param>
/// <param name="Sequence">
/// Send order, used only to break ties between messages arriving on the same tick so the schedule
/// never depends on collection internals.
/// </param>
internal sealed record InFlightMessage(RaftMessage Payload, long DeliverAt, long Sequence);
