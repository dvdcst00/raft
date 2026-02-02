using Raft.Consensus.Messages;
using Raft.Infrastructure.Hosting;
using Raft.Infrastructure.Transport;

namespace Raft.Benchmarks;

/// <summary>
/// Delivers messages straight to another host in the same process, with no serialization and no
/// sockets.
/// </summary>
/// <remarks>
/// <para>
/// The point is to take the network out of the measurement. What is left is what consensus itself
/// costs: the fsyncs, the lock, the majority wait and the scheduling. Add a real network back and
/// the numbers get worse in a way that says more about the link than about the algorithm.
/// </para>
/// <para>
/// Delivery is dispatched to the thread pool rather than awaited inline. That keeps the semantics
/// the same as the HTTP transport, where the sender never learns whether the message arrived, and
/// it stops a sender from recursing into the receiver's lock and back into its own.
/// </para>
/// </remarks>
public sealed class LoopbackTransport : IRaftTransport
{
    private readonly Dictionary<string, RaftHost> _hosts = new(StringComparer.Ordinal);
    private long _sent;
    private long _appendsWithEntries;
    private long _entriesSent;

    /// <summary>How many messages have been handed to this transport.</summary>
    public long Sent => Interlocked.Read(ref _sent);

    /// <summary>
    /// Mean entries per AppendEntries that carried any, which is the number the throughput columns
    /// really turn on: a leader that batches sends fewer, fuller messages.
    /// </summary>
    public double EntriesPerAppend
    {
        get
        {
            var appends = Interlocked.Read(ref _appendsWithEntries);
            return appends == 0 ? 0 : (double)Interlocked.Read(ref _entriesSent) / appends;
        }
    }

    /// <summary>Registers a host so peers can reach it.</summary>
    public void Register(RaftHost host)
    {
        ArgumentNullException.ThrowIfNull(host);
        _hosts[host.NodeId] = host;
    }

    /// <inheritdoc />
    public Task SendAsync(RaftMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        Interlocked.Increment(ref _sent);

        if (message is AppendEntriesRequest { Entries.Count: > 0 } append)
        {
            Interlocked.Increment(ref _appendsWithEntries);
            Interlocked.Add(ref _entriesSent, append.Entries.Count);
        }

        if (_hosts.TryGetValue(message.To, out var target))
        {
            _ = Task.Run(() => target.DeliverAsync(message, cancellationToken), CancellationToken.None);
        }

        return Task.CompletedTask;
    }
}
