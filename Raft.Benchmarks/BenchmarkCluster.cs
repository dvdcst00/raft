using Raft.Consensus.Abstractions;
using Raft.Consensus.Configuration;
using Raft.Consensus.Node;
using Raft.Consensus.StateMachines;
using Raft.Consensus.Storage;
using Raft.Domain;
using Raft.Infrastructure.Hosting;
using Raft.Infrastructure.Persistence;

using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Raft.Benchmarks;

/// <summary>
/// A real cluster on a real clock, running inside one process over a loopback transport.
/// </summary>
/// <remarks>
/// Unlike the simulator, everything here is wall clock: real timers, real threads and, when file
/// storage is chosen, real fsyncs. That makes the run non deterministic, which is exactly why it is
/// used for measuring rather than for testing.
/// </remarks>
public sealed class BenchmarkCluster : IAsyncDisposable
{
    private readonly List<RaftHost> _hosts = [];
    private readonly List<IDisposable> _disposables = [];
    private readonly LoopbackTransport _transport = new();
    private readonly CancellationTokenSource _stopping = new();
    private readonly List<Task> _clocks = [];
    private readonly string? _directory;

    private BenchmarkCluster(string? directory) => _directory = directory;

    /// <summary>How many messages the cluster has sent since it started.</summary>
    public long MessagesSent => _transport.Sent;

    /// <summary>Mean number of entries carried by an AppendEntries that carried any.</summary>
    public double EntriesPerAppend => _transport.EntriesPerAppend;

    /// <summary>
    /// Starts a cluster of <paramref name="nodeCount"/> servers and waits for one of them to win an
    /// election.
    /// </summary>
    /// <param name="nodeCount">How many servers to run. Odd numbers make the majority unambiguous.</param>
    /// <param name="durable">
    /// True to put every server's log on disk, which adds an fsync to the critical path and is the
    /// single largest cost in a committed write.
    /// </param>
    /// <param name="batchSize">Upper bound on entries per AppendEntries.</param>
    public static async Task<BenchmarkCluster> StartAsync(int nodeCount, bool durable, int batchSize = 64)
    {
        var directory = durable
            ? Path.Combine(Path.GetTempPath(), "raft-bench", Guid.NewGuid().ToString("n"))
            : null;

        var cluster = new BenchmarkCluster(directory);
        var members = Enumerable.Range(1, nodeCount).Select(index => $"n{index}").ToArray();

        foreach (var id in members)
        {
            var options = new RaftOptions
            {
                NodeId = id,
                Peers = [.. members.Where(other => other != id)],
                TickInterval = TimeSpan.FromMilliseconds(5),
                ElectionTimeoutMinTicks = 30,
                ElectionTimeoutMaxTicks = 60,
                HeartbeatTicks = 2,
                MaxEntriesPerAppend = batchSize,
                SnapshotThreshold = 0,
            };

            IRaftStorage storage;
            if (directory is null)
            {
                storage = new InMemoryRaftStorage();
            }
            else
            {
                var file = new FileRaftStorage(Path.Combine(directory, id));
                cluster._disposables.Add(file);
                storage = file;
            }

            var machine = new KeyValueStateMachine();
            var node = new RaftNode(options, storage, machine, new Random(id.Length + members.Length));
            var host = new RaftHost(
                node, storage, machine, cluster._transport, Options.Create(options), NullLogger<RaftHost>.Instance);

            cluster._hosts.Add(host);
            cluster._disposables.Add(host);
            cluster._transport.Register(host);
        }

        foreach (var host in cluster._hosts)
        {
            cluster._clocks.Add(cluster.RunClockAsync(host));
        }

        await cluster.WaitForLeaderAsync().ConfigureAwait(false);
        return cluster;
    }

    /// <summary>The current leader, or null while an election is undecided.</summary>
    public async Task<RaftHost?> LeaderAsync()
    {
        foreach (var host in _hosts)
        {
            if ((await host.DescribeAsync(CancellationToken.None).ConfigureAwait(false)).Role == RaftRole.Leader)
            {
                return host;
            }
        }

        return null;
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        await _stopping.CancelAsync().ConfigureAwait(false);

        try
        {
            await Task.WhenAll(_clocks).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Expected: cancelling the clocks is how the cluster stops.
        }

        foreach (var disposable in _disposables)
        {
            disposable.Dispose();
        }

        _stopping.Dispose();

        if (_directory is not null && Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }
    }

    private async Task RunClockAsync(RaftHost host)
    {
        using var ticker = new PeriodicTimer(host.TickInterval);

        try
        {
            while (await ticker.WaitForNextTickAsync(_stopping.Token).ConfigureAwait(false))
            {
                await host.TickAsync(_stopping.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // Shutting down.
        }
    }

    private async Task WaitForLeaderAsync()
    {
        for (var attempt = 0; attempt < 200; attempt++)
        {
            if (await LeaderAsync().ConfigureAwait(false) is not null)
            {
                return;
            }

            await Task.Delay(50).ConfigureAwait(false);
        }

        throw new InvalidOperationException("No leader was elected within ten seconds.");
    }
}
