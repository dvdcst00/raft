using System.Net.Http.Json;
using System.Text.Json;

using Microsoft.Extensions.Options;

namespace Raft.Dashboard.Cluster;

/// <summary>
/// Breaks the cluster on request, by telling individual servers what to pretend is wrong.
/// </summary>
/// <remarks>
/// A partition is set up from both sides. Telling only one half to stop talking would produce a
/// one way link, which is a real and nastier failure but not the one being demonstrated, and it
/// would let the isolated side keep collecting heartbeats it should not hear.
/// </remarks>
public sealed class ClusterFaults : IDisposable
{
    private static readonly JsonSerializerOptions Format = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private readonly DashboardOptions _options;
    private readonly HttpClient _client;

    /// <summary>Creates a controller for the cluster described by <paramref name="options"/>.</summary>
    public ClusterFaults(IOptions<DashboardOptions> options)
    {
        ArgumentNullException.ThrowIfNull(options);

        _options = options.Value;
        _client = new HttpClient { Timeout = TimeSpan.FromSeconds(2) };
    }

    /// <summary>Injects faults into one server, leaving anything not named alone.</summary>
    public Task InjectAsync(string nodeId, FaultRequest request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        return PostAsync(nodeId, request, cancellationToken);
    }

    /// <summary>Cuts one server off from every other, in both directions.</summary>
    public Task IsolateAsync(string nodeId, CancellationToken cancellationToken) =>
        SplitAsync([nodeId], cancellationToken);

    /// <summary>
    /// Splits the cluster in two, with <paramref name="side"/> on one side of the break. The side
    /// holding a majority carries on committing; the other cannot, and that is the whole point.
    /// </summary>
    public async Task SplitAsync(IReadOnlyList<string> side, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(side);

        var members = _options.Ordered.Select(member => member.Key).ToList();
        var other = members.Except(side, StringComparer.Ordinal).ToList();

        await Task.WhenAll(members.Select(member =>
        {
            var blocked = side.Contains(member, StringComparer.Ordinal) ? other : side;
            return PostAsync(member, new FaultRequest(null, [.. blocked], null), cancellationToken);
        })).ConfigureAwait(false);
    }

    /// <summary>Removes every injected fault from every server.</summary>
    public async Task HealAsync(CancellationToken cancellationToken) =>
        await Task.WhenAll(_options.Ordered.Select(member => HealAsync(member.Key, cancellationToken)))
            .ConfigureAwait(false);

    /// <summary>Removes every injected fault from one server.</summary>
    public async Task HealAsync(string nodeId, CancellationToken cancellationToken)
    {
        if (!_options.Members.TryGetValue(nodeId, out var address))
        {
            return;
        }

        try
        {
            using var response = await _client
                .DeleteAsync(new Uri(new Uri(address), "/admin/faults"), cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
        {
            // Nothing to do about a server that will not answer: it is already as broken as the
            // caller was asking for.
        }
    }

    /// <inheritdoc />
    public void Dispose() => _client.Dispose();

    private async Task PostAsync(string nodeId, FaultRequest request, CancellationToken cancellationToken)
    {
        if (!_options.Members.TryGetValue(nodeId, out var address))
        {
            return;
        }

        try
        {
            using var response = await _client
                .PostAsJsonAsync(new Uri(new Uri(address), "/admin/faults"), request, Format, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
        {
            // Same as above: an unreachable server is already exhibiting the fault.
        }
    }
}

/// <summary>
/// Faults to inject into one server. Anything left null keeps its current value.
/// </summary>
/// <param name="Frozen">True to stall the server, false to let it run again.</param>
/// <param name="Blocked">The complete set of peers it should be cut off from.</param>
/// <param name="AddedLatencyMs">Extra delay on everything it sends.</param>
public sealed record FaultRequest(bool? Frozen, IReadOnlyList<string>? Blocked, int? AddedLatencyMs);
