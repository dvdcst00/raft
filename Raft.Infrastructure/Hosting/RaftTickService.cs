using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Raft.Infrastructure.Hosting;

/// <summary>
/// The only clock in the system. It calls <see cref="RaftHost.TickAsync"/> on a fixed period, which
/// is what turns the consensus core's tick counts into election timeouts and heartbeats.
/// </summary>
/// <remarks>
/// A tick that runs late simply makes the timeouts it feeds longer, which Raft tolerates: the
/// algorithm needs broadcast time to stay well below the election timeout, not a precise clock.
/// A tick that runs long is skipped rather than queued, so a slow disk cannot build a backlog of
/// ticks that then all fire at once and trip an election.
/// </remarks>
public sealed class RaftTickService : BackgroundService
{
    private readonly RaftHost _host;
    private readonly ILogger<RaftTickService> _logger;

    /// <summary>Creates the service around the host it drives.</summary>
    public RaftTickService(RaftHost host, ILogger<RaftTickService> logger)
    {
        ArgumentNullException.ThrowIfNull(host);

        _host = host;
        _logger = logger;
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("{NodeId} ticking every {Interval}", _host.NodeId, _host.TickInterval);

        using var ticker = new PeriodicTimer(_host.TickInterval);

        while (await ticker.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
        {
            try
            {
                await _host.TickAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                // A failed tick must not stop the clock, or this server would never stand for
                // election again and would look permanently dead to the rest of the cluster.
                _logger.LogError(ex, "{NodeId} failed a tick", _host.NodeId);
            }
        }
    }
}
