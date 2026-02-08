using Raft.Consensus.Abstractions;
using Raft.Consensus.Configuration;
using Raft.Consensus.Messages;
using Raft.Consensus.Node;
using Raft.Domain;
using Raft.Infrastructure.Transport;

using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Raft.Infrastructure.Hosting;

/// <summary>
/// Wraps a <see cref="RaftNode"/> in everything it deliberately does not have: a clock, a network
/// and concurrency.
/// </summary>
/// <remarks>
/// <para>
/// The node assumes a single thread, so every path into it goes through one mutex. That is not a
/// performance compromise but a correctness one: the paper's ordering requirements, such as
/// persisting a vote before replying to the request that asked for it, only hold if nothing else
/// is mutating the server at the same time. Consensus is a serial problem, and the throughput comes
/// from batching entries rather than from concurrent state transitions.
/// </para>
/// <para>
/// Outbound messages leave the lock before they are sent. Holding it across a network call would
/// let one unreachable follower stall the whole server, which is the failure Raft exists to avoid.
/// </para>
/// </remarks>
public sealed class RaftHost : IDisposable
{
    private readonly RaftNode _node;
    private readonly IRaftStorage _storage;
    private readonly IStateMachine _stateMachine;
    private readonly IRaftTransport _transport;
    private readonly RaftOptions _options;
    private readonly ILogger<RaftHost> _logger;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly Dictionary<long, TaskCompletionSource<string?>> _pending = [];

    private (RaftRole Role, long Term) _announced = (RaftRole.Follower, 0);

    /// <summary>Creates a host around a node and the transport it reaches its peers through.</summary>
    public RaftHost(
        RaftNode node,
        IRaftStorage storage,
        IStateMachine stateMachine,
        IRaftTransport transport,
        IOptions<RaftOptions> options,
        ILogger<RaftHost> logger)
    {
        ArgumentNullException.ThrowIfNull(node);
        ArgumentNullException.ThrowIfNull(storage);
        ArgumentNullException.ThrowIfNull(stateMachine);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(options);

        _node = node;
        _storage = storage;
        _stateMachine = stateMachine;
        _transport = transport;
        _options = options.Value;
        _logger = logger;
    }

    /// <summary>Identifier of the server this host runs.</summary>
    public string NodeId => _node.Id;

    /// <summary>How long a tick lasts in wall clock time.</summary>
    public TimeSpan TickInterval => _options.TickInterval;

    /// <summary>Takes a consistent snapshot of the server's state for an operator.</summary>
    public async Task<RaftStatus> DescribeAsync(CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return _node.Describe();
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Runs a projection over the state machine under the same lock the algorithm uses.
    /// </summary>
    /// <remarks>
    /// The lock is not optional here. A state machine is being written to by whichever thread is
    /// applying committed entries, so reading it from a request thread without holding the lock is a
    /// data race, and on a dictionary it is the kind that returns nonsense rather than throwing.
    /// </remarks>
    public async Task<T> ReadStateAsync<T>(Func<IStateMachine, T> projection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(projection);

        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return projection(_stateMachine);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Reads a window of this server's log, for an operator looking at what is actually stored.
    /// Taken under the same lock as everything else, so it never catches a half applied truncation.
    /// </summary>
    public async Task<IReadOnlyList<LogEntry>> ReadLogAsync(long fromIndex, int count, CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return _storage.Read(Math.Max(fromIndex, _storage.SnapshotIndex + 1), count);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>Advances the node's clock by one tick and sends whatever that produced.</summary>
    public async Task TickAsync(CancellationToken cancellationToken)
    {
        RaftOutput output;

        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            output = _node.Tick();
            Settle(output);
        }
        finally
        {
            _gate.Release();
        }

        await SendAsync(output, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Feeds one message in from a peer and sends whatever the node answered with.</summary>
    public async Task DeliverAsync(RaftMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        RaftOutput output;

        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            output = _node.Receive(message);
            Settle(output);
        }
        finally
        {
            _gate.Release();
        }

        await SendAsync(output, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes a command and waits for it to be committed and applied, returning whatever the state
    /// machine produced. A server that is not the leader refuses immediately and names the one it
    /// last heard from.
    /// </summary>
    public async Task<CommandOutcome> ProposeAsync(string command, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(command);

        RaftOutput output;
        Task<string?> applied;
        long index;

        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var result = _node.Propose(command);
            if (!result.Accepted)
            {
                return CommandOutcome.NotLeader(result.LeaderId);
            }

            index = result.Index;
            output = result.Output;

            // Registered before the lock is released: in a single server cluster the entry is
            // already applied by the time Propose returns, and Settle completes it on the spot.
            var pending = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
            _pending[index] = pending;
            applied = pending.Task;

            Settle(output);
        }
        finally
        {
            _gate.Release();
        }

        await SendAsync(output, cancellationToken).ConfigureAwait(false);

        try
        {
            return CommandOutcome.Applied(index, await applied.WaitAsync(cancellationToken).ConfigureAwait(false));
        }
        catch (LeadershipLostException)
        {
            // The entry was never committed under this leader, so the client has to ask again. It
            // may still commit if the next leader inherits it, which is why this is not a failure.
            return CommandOutcome.NotLeader(null);
        }
        finally
        {
            await ForgetAsync(index).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public void Dispose() => _gate.Dispose();

    /// <summary>
    /// Completes whatever the node just applied and abandons anything this server can no longer
    /// commit. Must be called with the lock held.
    /// </summary>
    private void Settle(RaftOutput output)
    {
        foreach (var entry in output.Applied)
        {
            if (_pending.Remove(entry.Index, out var pending))
            {
                pending.TrySetResult(entry.Result);
            }
        }

        // Losing office means the entries this server appended may still be overwritten by the next
        // leader, so no client waiting on one can be told it succeeded.
        if (!_node.IsLeader && _pending.Count > 0)
        {
            foreach (var pending in _pending.Values)
            {
                pending.TrySetException(new LeadershipLostException());
            }

            _pending.Clear();
        }

        if (_announced != (_node.Role, _node.CurrentTerm))
        {
            _announced = (_node.Role, _node.CurrentTerm);
            _logger.LogInformation(
                "{NodeId} is {Role} in term {Term}, leader {Leader}",
                _node.Id,
                _node.Role,
                _node.CurrentTerm,
                _node.LeaderId ?? "unknown");
        }
    }

    private async Task SendAsync(RaftOutput output, CancellationToken cancellationToken)
    {
        if (output.Messages.Count == 0)
        {
            return;
        }

        // In parallel, because a leader talks to every follower on every heartbeat and one slow
        // peer must not delay the others.
        await Task.WhenAll(output.Messages.Select(message => _transport.SendAsync(message, cancellationToken)))
            .ConfigureAwait(false);
    }

    private async Task ForgetAsync(long index)
    {
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            _pending.Remove(index);
        }
        finally
        {
            _gate.Release();
        }
    }
}
