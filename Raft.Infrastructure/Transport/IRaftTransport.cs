using Raft.Consensus.Messages;

namespace Raft.Infrastructure.Transport;

/// <summary>
/// Carries messages between servers. Delivery is best effort: an implementation may drop, delay or
/// duplicate anything, because Raft already assumes the network does exactly that.
/// </summary>
public interface IRaftTransport
{
    /// <summary>
    /// Hands a message to the network. Returning does not mean it arrived, and a failure to send is
    /// not an error worth surfacing: the sender will try again on its next heartbeat.
    /// </summary>
    Task SendAsync(RaftMessage message, CancellationToken cancellationToken);
}
