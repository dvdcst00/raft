using Raft.Consensus.StateMachines;
using Raft.Domain;
using Raft.Infrastructure.Configuration;
using Raft.Infrastructure.Hosting;
using Raft.Node.Contracts;

using Microsoft.Extensions.Options;

namespace Raft.Node.Endpoints;

/// <summary>
/// The client surface: a replicated key value store over the log.
/// </summary>
/// <remarks>
/// Only the leader serves these. Anything else answers 307 and points at the leader it last heard
/// from, which is what the paper suggests clients do, rather than proxying the request onward and
/// hiding a partition behind a timeout.
/// </remarks>
public static class KeyValueEndpoints
{
    /// <summary>Maps the key value routes.</summary>
    public static IEndpointRouteBuilder MapKeyValueEndpoints(this IEndpointRouteBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        var group = builder.MapGroup("/kv").WithTags("Key value");

        group.MapGet("/{key}", GetAsync)
            .WithSummary("Reads a key.")
            .WithDescription(
                "By default the leader answers from its own state machine, which is one round trip "
                + "cheaper and can be stale if this server has been deposed without noticing yet. "
                + "Pass linearizable=true to order the read through the log instead.");

        group.MapPut("/{key}", SetAsync)
            .WithSummary("Writes a key, once the write is committed on a majority.");

        group.MapDelete("/{key}", DeleteAsync)
            .WithSummary("Removes a key, once the removal is committed on a majority.");

        return builder;
    }

    private static async Task<IResult> GetAsync(
        string key,
        // Nullable so the query parameter is optional: a non nullable bool would make every plain
        // read a 400.
        bool? linearizable,
        HttpContext context,
        RaftHost host,
        IOptions<ClusterOptions> cluster,
        CancellationToken cancellationToken)
    {
        var status = await host.DescribeAsync(cancellationToken);
        if (status.Role != RaftRole.Leader)
        {
            return Redirect(context, status.LeaderId, cluster.Value);
        }

        if (linearizable is not true)
        {
            // A local read. Cheap, and correct as long as this server really is still the leader,
            // which is exactly the assumption a partition can invalidate without warning. It still
            // goes through the host, because the state machine is being written to by whichever
            // thread is applying entries.
            var value = await host.ReadStateAsync(
                machine => ((KeyValueStateMachine)machine).Read(key), cancellationToken);

            return Results.Ok(new KeyValueResponse(key, value, 0, Linearizable: false));
        }

        return await ProposeAsync(KeyValueCommand.Get(key), key, context, host, cluster, cancellationToken);
    }

    private static async Task<IResult> SetAsync(
        string key,
        SetValueRequest request,
        HttpContext context,
        RaftHost host,
        IOptions<ClusterOptions> cluster,
        CancellationToken cancellationToken)
    {
        if (request?.Value is null)
        {
            return Results.BadRequest(new { message = "A value is required." });
        }

        return await ProposeAsync(
            KeyValueCommand.Set(key, request.Value), key, context, host, cluster, cancellationToken);
    }

    private static Task<IResult> DeleteAsync(
        string key,
        HttpContext context,
        RaftHost host,
        IOptions<ClusterOptions> cluster,
        CancellationToken cancellationToken) =>
        ProposeAsync(KeyValueCommand.Delete(key), key, context, host, cluster, cancellationToken);

    private static async Task<IResult> ProposeAsync(
        KeyValueCommand command,
        string key,
        HttpContext context,
        RaftHost host,
        IOptions<ClusterOptions> cluster,
        CancellationToken cancellationToken)
    {
        var outcome = await host.ProposeAsync(command.Serialize(), cancellationToken);

        return outcome.Accepted
            ? Results.Ok(new KeyValueResponse(key, outcome.Result, outcome.Index, Linearizable: true))
            : Redirect(context, outcome.LeaderId, cluster.Value);
    }

    private static IResult Redirect(HttpContext context, string? leaderId, ClusterOptions cluster)
    {
        // No known leader means an election is under way. Saying so beats making the client wait,
        // because a majority may simply not exist right now and no amount of waiting will help.
        if (leaderId is null || cluster.AddressOf(leaderId) is not { } address)
        {
            return Results.Json(
                new NotLeaderResponse("No leader is known right now. Try again shortly.", leaderId, null),
                statusCode: StatusCodes.Status503ServiceUnavailable);
        }

        // 307 rather than 302, because the method has to survive the redirect: a client that turned
        // a PUT into a GET would silently drop the write.
        var target = new Uri(address, context.Request.Path + context.Request.QueryString);
        context.Response.Headers.Location = target.ToString();

        return Results.Json(
            new NotLeaderResponse($"This server is not the leader. {leaderId} is.", leaderId, target.ToString()),
            statusCode: StatusCodes.Status307TemporaryRedirect);
    }
}
