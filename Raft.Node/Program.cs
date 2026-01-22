using System.Text.Json;

using Raft.Consensus.Configuration;
using Raft.Infrastructure.Configuration;
using Raft.Infrastructure.DependencyInjection;
using Raft.Node.Endpoints;

var builder = WebApplication.CreateBuilder(args);

builder.Services.ConfigureHttpJsonOptions(options =>
{
    // Matches the transport, which posts these same records to the routes below.
    options.SerializerOptions.PropertyNamingPolicy = JsonNamingPolicy.CamelCase;
});

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    var xml = Path.Combine(AppContext.BaseDirectory, $"{typeof(Program).Assembly.GetName().Name}.xml");
    if (File.Exists(xml))
    {
        options.IncludeXmlComments(xml);
    }
});

builder.Services.AddRaft(
    cluster => builder.Configuration.GetSection(ClusterOptions.SectionName).Bind(cluster),
    raft => builder.Configuration.GetSection(RaftOptions.SectionName).Bind(raft));

builder.Services.AddRaftNode();

var app = builder.Build();

app.UseSwagger();
app.UseSwaggerUI();

app.MapRaftEndpoints();
app.MapKeyValueEndpoints();
app.MapAdminEndpoints();

app.Run();

/// <summary>Entry point marker, so the test host and Swagger can find this assembly.</summary>
public partial class Program;
