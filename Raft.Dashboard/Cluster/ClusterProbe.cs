using System.Net.Http.Json;
using System.Text.Json;

using Microsoft.Extensions.Options;

namespace Raft.Dashboard.Cluster;

/// <summary>
/// Asks every server what it thinks is going on, in parallel, and assembles the answers.
/// </summary>
/// <remarks>
/// A server that does not answer in time is reported offline rather than waited for. That is the
/// whole design constraint: the dashboard is most useful exactly when part of the cluster is
/// unreachable, so it must never be as slow as its slowest member.
/// </remarks>
public sealed class ClusterProbe : IDisposable
{
    private static readonly JsonSerializerOptions Format = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private readonly DashboardOptions _options;
    private readonly ILogger<ClusterProbe> _logger;
    private readonly HttpClient _client;

    /// <summary>Creates a probe for the cluster described by <paramref name="options"/>.</summary>
    public ClusterProbe(IOptions<DashboardOptions> options, ILogger<ClusterProbe> logger)
    {
        ArgumentNullException.ThrowIfNull(options);

        _options = options.Value;
        _logger = logger;
        _client = new HttpClient { Timeout = _options.ProbeTimeout };
    }

    /// <summary>Probes every member and returns what they said.</summary>
    public async Task<ClusterView> ObserveAsync(CancellationToken cancellationToken)
    {
        var probes = _options.Ordered.Select(member => ProbeAsync(member.Key, member.Value, cancellationToken));
        return new ClusterView(DateTimeOffset.UtcNow, await Task.WhenAll(probes).ConfigureAwait(false));
    }

    /// <inheritdoc />
    public void Dispose() => _client.Dispose();

    private async Task<NodeView> ProbeAsync(string nodeId, string address, CancellationToken cancellationToken)
    {
        try
        {
            var root = new Uri(address, UriKind.Absolute);

            // Status and log go out together: fetching them in sequence would double the time this
            // server holds up the refresh, and they are read under the same lock on the far side.
            var statusTask = _client.GetFromJsonAsync<NodeStatusPayload>(
                new Uri(root, "/raft/status"), Format, cancellationToken);
            var logTask = _client.GetFromJsonAsync<List<LogEntryView>>(
                new Uri(root, $"/raft/log?from=1&count={_options.LogWindow}"), Format, cancellationToken);
            var faultsTask = ReadFaultsAsync(root, cancellationToken);

            await Task.WhenAll(statusTask, logTask, faultsTask).ConfigureAwait(false);

            var status = await statusTask.ConfigureAwait(false);
            if (status is null)
            {
                return NodeView.Offline(nodeId, address);
            }

            return new NodeView(
                status.NodeId,
                address,
                Online: true,
                status.Role,
                status.Term,
                status.LeaderId,
                status.VotedFor,
                status.CommitIndex,
                status.LastApplied,
                status.LastLogIndex,
                status.LastLogTerm,
                status.SnapshotIndex,
                status.Followers,
                await logTask.ConfigureAwait(false) ?? [],
                await faultsTask.ConfigureAwait(false));
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException)
        {
            // Unreachable is information, not an error: it is usually what the operator came to see.
            _logger.LogDebug(ex, "{NodeId} did not answer the probe", nodeId);
            return NodeView.Offline(nodeId, address);
        }
    }

    private async Task<FaultView?> ReadFaultsAsync(Uri root, CancellationToken cancellationToken)
    {
        try
        {
            return await _client.GetFromJsonAsync<FaultView>(
                new Uri(root, "/admin/faults"), Format, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException)
        {
            // A server built without the fault injector simply has no such route, which is fine.
            return null;
        }
    }

    /// <summary>Mirrors the node's status contract. Kept local so the dashboard needs no reference to it.</summary>
    private sealed record NodeStatusPayload(
        string NodeId,
        string Role,
        long Term,
        string? LeaderId,
        string? VotedFor,
        long CommitIndex,
        long LastApplied,
        long LastLogIndex,
        long LastLogTerm,
        long SnapshotIndex,
        List<FollowerView> Followers);
}
