using System.Text.Json;

using Raft.Dashboard.Cluster;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddRazorPages();
builder.WebHost.UseUrls("http://0.0.0.0:8090");

builder.Services.Configure<DashboardOptions>(
    builder.Configuration.GetSection(DashboardOptions.SectionName));
builder.Services.AddSingleton<ClusterProbe>();

builder.Services.ConfigureHttpJsonOptions(options =>
{
    options.SerializerOptions.PropertyNamingPolicy = JsonNamingPolicy.CamelCase;
});

var app = builder.Build();

// The page polls this several times a second, so it must never be slower than the probe timeout.
app.MapGet("/api/cluster", async (ClusterProbe probe, CancellationToken cancellationToken) =>
    Results.Ok(await probe.ObserveAsync(cancellationToken)));

app.MapRazorPages();
app.Run();
