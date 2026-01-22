using Raft.Consensus.Messages;
using Raft.Consensus.Node;
using Raft.Infrastructure.Hosting;
using Raft.Infrastructure.Transport;
using Raft.Node.Contracts;

namespace Raft.Node.Endpoints;

/// <summary>
/// The peer to peer surface: one route per message in the protocol.
/// </summary>
/// <remarks>
/// Every route answers 202 and nothing else. A reply is its own message posted back the other way,
/// which mirrors how the consensus core sees the world and means a lost response is indistinguishable
/// from a lost request. Raft copes with both the same way, by sending again.
/// </remarks>
public static class RaftEndpoints
{
    /// <summary>Maps the peer to peer routes and the status endpoint.</summary>
    public static IEndpointRouteBuilder MapRaftEndpoints(this IEndpointRouteBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        var group = builder.MapGroup(string.Empty).WithTags("Raft");

        group.MapPost(RaftRoutes.RequestVote, Deliver<RequestVoteRequest>)
            .WithSummary("Receives a candidate's request for this server's vote.");

        group.MapPost(RaftRoutes.RequestVoteReply, Deliver<RequestVoteReply>)
            .WithSummary("Receives a voter's answer to this server's candidacy.");

        group.MapPost(RaftRoutes.AppendEntries, Deliver<AppendEntriesRequest>)
            .WithSummary("Receives entries to replicate, or a heartbeat when there are none.");

        group.MapPost(RaftRoutes.AppendEntriesReply, Deliver<AppendEntriesReply>)
            .WithSummary("Receives a follower's answer to replication.");

        group.MapPost(RaftRoutes.InstallSnapshot, Deliver<InstallSnapshotRequest>)
            .WithSummary("Receives one chunk of a snapshot from the leader.");

        group.MapPost(RaftRoutes.InstallSnapshotReply, Deliver<InstallSnapshotReply>)
            .WithSummary("Receives a follower's progress restoring a snapshot.");

        group.MapGet("/raft/status", async (RaftHost host, CancellationToken cancellationToken) =>
            Results.Ok(NodeStatusResponse.From(await host.DescribeAsync(cancellationToken))))
            .WithSummary("Reports this server's role, term and replication progress.")
            .WithDescription(
                "Read only and local: it answers from this server's own view, which during a "
                + "partition is exactly the point.");

        group.MapGet("/raft/log", async (
            long? from,
            int? count,
            RaftHost host,
            CancellationToken cancellationToken) =>
        {
            var entries = await host.ReadLogAsync(from ?? 1, Math.Clamp(count ?? 50, 1, 500), cancellationToken);
            return Results.Ok(entries.Select(LogEntryResponse.From));
        })
            .WithSummary("Reads a window of this server's log.")
            .WithDescription(
                "Entries a snapshot has already replaced are gone, so a window below the snapshot "
                + "index starts at the first entry that still exists.");

        return builder;
    }

    private static async Task<IResult> Deliver<TMessage>(
        TMessage message,
        RaftHost host,
        FaultInjector faults,
        CancellationToken cancellationToken)
        where TMessage : RaftMessage
    {
        // A partition has to bite in both directions, so the receiving end drops it too. Answering
        // 202 rather than an error is deliberate: a partitioned sender learns nothing, which is
        // exactly the condition Raft is written to survive.
        if (!faults.CanReach(message.From))
        {
            return Results.Accepted();
        }

        await host.DeliverAsync(message, cancellationToken);
        return Results.Accepted();
    }
}
