using System.Net.Http.Json;
using System.Text.Json;

using Raft.Consensus.Messages;
using Raft.Infrastructure.Configuration;
using Raft.Infrastructure.Hosting;

using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Raft.Infrastructure.Transport;

/// <summary>
/// Posts messages to peers over HTTP, one route per message type, and never waits for a meaningful
/// answer: replies come back as their own posts.
/// </summary>
/// <remarks>
/// <para>
/// Modelling replies as seperate messages rather than as HTTP responses is what lets the same
/// consensus core run under the simulator. It also removes a failure mode: a request whose response
/// is lost is indistinguishable from a request that never arrived, and Raft handles both the same
/// way, by sending again.
/// </para>
/// <para>
/// Every failure here is swallowed and logged at debug. An unreachable peer is the normal state of
/// affairs during a partition, and a leader that treated it as an error would spend its time
/// logging instead of serving the majority that can still hear it.
/// </para>
/// </remarks>
public sealed class HttpRaftTransport : IRaftTransport, IDisposable
{
    private static readonly JsonSerializerOptions Format = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private readonly ClusterOptions _cluster;
    private readonly FaultInjector _faults;
    private readonly ILogger<HttpRaftTransport> _logger;
    private readonly HttpClient _client;

    /// <summary>Creates a transport for the cluster described by <paramref name="cluster"/>.</summary>
    public HttpRaftTransport(IOptions<ClusterOptions> cluster, FaultInjector faults, ILogger<HttpRaftTransport> logger)
    {
        ArgumentNullException.ThrowIfNull(cluster);
        ArgumentNullException.ThrowIfNull(faults);

        _cluster = cluster.Value;
        _faults = faults;
        _logger = logger;
        _client = new HttpClient { Timeout = _cluster.SendTimeout };
    }

    /// <inheritdoc />
    public async Task SendAsync(RaftMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        if (!_faults.CanReach(message.To))
        {
            // Injected partition. Dropping silently is the point: a partitioned sender gets no
            // error, which is exactly why Raft cannot tell a partition from a slow peer.
            return;
        }

        if (_faults.AddedLatency > TimeSpan.Zero)
        {
            await Task.Delay(_faults.AddedLatency, cancellationToken).ConfigureAwait(false);
        }

        if (_cluster.AddressOf(message.To) is not { } address)
        {
            _logger.LogWarning("No address configured for {Peer}, dropping {Message}", message.To, message.GetType().Name);
            return;
        }

        var route = new Uri(address, RaftRoutes.For(message));

        try
        {
            using var response = await PostAsync(route, message, cancellationToken).ConfigureAwait(false);
            if (!response.IsSuccessStatusCode)
            {
                _logger.LogDebug(
                    "{Peer} answered {Status} to {Message}", message.To, (int)response.StatusCode, message.GetType().Name);
            }
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
        {
            // Unreachable is the expected state during a partition, not a fault to escalate.
            _logger.LogDebug(ex, "Could not reach {Peer} with {Message}", message.To, message.GetType().Name);
        }
    }

    /// <inheritdoc />
    public void Dispose() => _client.Dispose();

    private Task<HttpResponseMessage> PostAsync(Uri route, RaftMessage message, CancellationToken cancellationToken) =>
        message switch
        {
            RequestVoteRequest request => _client.PostAsJsonAsync(route, request, Format, cancellationToken),
            RequestVoteReply reply => _client.PostAsJsonAsync(route, reply, Format, cancellationToken),
            AppendEntriesRequest request => _client.PostAsJsonAsync(route, request, Format, cancellationToken),
            AppendEntriesReply reply => _client.PostAsJsonAsync(route, reply, Format, cancellationToken),
            InstallSnapshotRequest request => _client.PostAsJsonAsync(route, request, Format, cancellationToken),
            InstallSnapshotReply reply => _client.PostAsJsonAsync(route, reply, Format, cancellationToken),
            _ => throw new ArgumentOutOfRangeException(nameof(message), message, "Unknown message type."),
        };
}
