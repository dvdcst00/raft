using System.Text.Json;

using Raft.Dashboard.Cluster;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddRazorPages();
builder.WebHost.UseUrls("http://0.0.0.0:8090");

builder.Services.Configure<DashboardOptions>(
    builder.Configuration.GetSection(DashboardOptions.SectionName));
builder.Services.AddSingleton<ClusterProbe>();
builder.Services.AddSingleton<ClusterFaults>();

builder.Services.ConfigureHttpJsonOptions(options =>
{
    options.SerializerOptions.PropertyNamingPolicy = JsonNamingPolicy.CamelCase;
});

var app = builder.Build();

// The page polls this several times a second, so it must never be slower than the probe timeout.
app.MapGet("/api/cluster", async (ClusterProbe probe, CancellationToken cancellationToken) =>
    Results.Ok(await probe.ObserveAsync(cancellationToken)));

// Fault control is proxied through the dashboard rather than called from the browser, so the
// servers need no CORS policy and stay reachable only from inside the cluster's network.
var faults = app.MapGroup("/api/faults");

faults.MapPost("/{nodeId}", async (
    string nodeId,
    FaultRequest request,
    ClusterFaults control,
    CancellationToken cancellationToken) =>
{
    await control.InjectAsync(nodeId, request, cancellationToken);
    return Results.Accepted();
});

faults.MapPost("/{nodeId}/isolate", async (
    string nodeId,
    ClusterFaults control,
    CancellationToken cancellationToken) =>
{
    await control.IsolateAsync(nodeId, cancellationToken);
    return Results.Accepted();
});

faults.MapPost("/split", async (
    SplitRequest request,
    ClusterFaults control,
    CancellationToken cancellationToken) =>
{
    await control.SplitAsync(request.Side, cancellationToken);
    return Results.Accepted();
});

faults.MapDelete("/", async (ClusterFaults control, CancellationToken cancellationToken) =>
{
    await control.HealAsync(cancellationToken);
    return Results.Accepted();
});

faults.MapDelete("/{nodeId}", async (string nodeId, ClusterFaults control, CancellationToken cancellationToken) =>
{
    await control.HealAsync(nodeId, cancellationToken);
    return Results.Accepted();
});

app.MapRazorPages();
app.Run();

/// <summary>Which servers end up on one side of a deliberate split.</summary>
/// <param name="Side">The servers to put on one side. Everything else goes on the other.</param>
internal sealed record SplitRequest(IReadOnlyList<string> Side);
