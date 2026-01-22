using Raft.Consensus.Abstractions;
using Raft.Consensus.Configuration;
using Raft.Consensus.Node;
using Raft.Consensus.StateMachines;
using Raft.Infrastructure.Configuration;
using Raft.Infrastructure.Hosting;
using Raft.Infrastructure.Persistence;
using Raft.Infrastructure.Transport;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Raft.Infrastructure.DependencyInjection;

/// <summary>Wires a Raft server into a host's service collection.</summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers one Raft server: durable storage, a key value state machine, the HTTP transport
    /// and the host that drives them. The clock is added separately by
    /// <see cref="AddRaftNode"/>, so a process can host the pieces without running a server.
    /// </summary>
    public static IServiceCollection AddRaft(
        this IServiceCollection services,
        Action<ClusterOptions> configureCluster,
        Action<RaftOptions>? configureRaft = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configureCluster);

        services.Configure(configureCluster);
        services.AddOptions<ClusterOptions>().PostConfigure(options => options.Validate());

        // Membership belongs to the cluster options, so derive the consensus options from them
        // rather than making an operator write the same node ids in two places.
        services.AddOptions<RaftOptions>().Configure<IOptions<ClusterOptions>>((raft, cluster) =>
        {
            configureRaft?.Invoke(raft);
            raft.NodeId = cluster.Value.NodeId;
            raft.Peers = [.. cluster.Value.Peers];
            raft.Validate();
        });

        services.AddSingleton<KeyValueStateMachine>();
        services.AddSingleton<IStateMachine>(provider => provider.GetRequiredService<KeyValueStateMachine>());

        services.AddSingleton<FileRaftStorage>(provider =>
            new FileRaftStorage(provider.GetRequiredService<IOptions<ClusterOptions>>().Value.DataDirectory));
        services.AddSingleton<IRaftStorage>(provider => provider.GetRequiredService<FileRaftStorage>());

        services.AddSingleton<FaultInjector>();
        services.AddSingleton<IRaftTransport, HttpRaftTransport>();

        services.AddSingleton(provider => new RaftNode(
            provider.GetRequiredService<IOptions<RaftOptions>>().Value,
            provider.GetRequiredService<IRaftStorage>(),
            provider.GetRequiredService<IStateMachine>(),
            // Unseeded on purpose. Election timeouts want to be unpredictable, so that servers
            // started together do not draw the same one and split the first vote, and so that a
            // restarted server does not repeat the timeouts it drew before it crashed. The
            // simulator seeds this instead, which is what makes a test run reproducible.
            new Random()));

        services.AddSingleton<RaftHost>();
        return services;
    }

    /// <summary>Starts the clock, turning a registered server into a running one.</summary>
    public static IServiceCollection AddRaftNode(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddHostedService<RaftTickService>();
        return services;
    }
}
