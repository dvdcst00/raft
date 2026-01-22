using Raft.Infrastructure.Hosting;
using Raft.Node.Contracts;

namespace Raft.Node.Endpoints;

/// <summary>
/// Routes for breaking this server on purpose, so a cluster can be partitioned, stalled and slowed
/// down while somebody watches what Raft does about it.
/// </summary>
/// <remarks>
/// Unauthenticated, and meant for a laptop or a demo cluster. A deployment that faces anything
/// other than a trusted network should not call <see cref="MapAdminEndpoints"/> at all.
/// </remarks>
public static class AdminEndpoints
{
    /// <summary>Maps the fault injection routes.</summary>
    public static IEndpointRouteBuilder MapAdminEndpoints(this IEndpointRouteBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        var group = builder.MapGroup("/admin").WithTags("Faults");

        group.MapGet("/faults", (FaultInjector faults) => Results.Ok(Describe(faults)))
            .WithSummary("Reports which faults are currently injected into this server.");

        group.MapPost("/faults", (InjectFaultsRequest request, FaultInjector faults) =>
        {
            if (request.Frozen is { } frozen)
            {
                if (frozen)
                {
                    faults.Freeze();
                }
                else
                {
                    faults.Thaw();
                }
            }

            if (request.Blocked is not null)
            {
                faults.Block(request.Blocked);
            }

            if (request.AddedLatencyMs is { } latency)
            {
                faults.Delay(TimeSpan.FromMilliseconds(Math.Max(0, latency)));
            }

            return Results.Ok(Describe(faults));
        })
            .WithSummary("Injects faults into this server.")
            .WithDescription(
                "Fields left out are left alone. Blocking is symmetric, so naming a peer here cuts "
                + "the link in both directions, which is what a real partition does.");

        group.MapDelete("/faults", (FaultInjector faults) =>
        {
            faults.Heal();
            return Results.Ok(Describe(faults));
        })
            .WithSummary("Removes every injected fault from this server.");

        return builder;
    }

    private static FaultsResponse Describe(FaultInjector faults) =>
        new(faults.Frozen, faults.Blocked, (int)faults.AddedLatency.TotalMilliseconds);
}
