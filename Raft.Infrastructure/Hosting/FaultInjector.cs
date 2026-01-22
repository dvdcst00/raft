namespace Raft.Infrastructure.Hosting;

/// <summary>
/// A deliberate hole in a running server, so a cluster can be broken on purpose and watched while
/// it recovers.
/// </summary>
/// <remarks>
/// <para>
/// Three faults, each modelling something that actually happens. Blocking a peer is a network
/// partition, and it is applied on both send and receive so the split is symmetric, as a real one
/// is. Freezing is a process that has stopped making progress, a long garbage collection pause or a
/// hung thread: it stops ticking and ignores its inbox while keeping everything it holds. Added
/// latency is a slow link.
/// </para>
/// <para>
/// Freezing is deliberately not a crash. A crash loses volatile state, and faking that from inside
/// the process would mean rebuilding the node underneath itself. The simulator covers real crashes;
/// here, killing the container is the honest way to get one.
/// </para>
/// <para>
/// This is a debugging aid and it is not authenticated. A cluster exposed to anything but a
/// trusted network should not map the admin routes at all.
/// </para>
/// </remarks>
public sealed class FaultInjector
{
    private readonly object _gate = new();
    private HashSet<string> _blocked = new(StringComparer.Ordinal);

    /// <summary>True while this server ignores its clock and its inbox.</summary>
    public bool Frozen { get; private set; }

    /// <summary>Extra delay applied to everything this server sends.</summary>
    public TimeSpan AddedLatency { get; private set; }

    /// <summary>Peers this server currently refuses to exchange messages with.</summary>
    public IReadOnlyList<string> Blocked
    {
        get
        {
            lock (_gate)
            {
                return [.. _blocked.Order(StringComparer.Ordinal)];
            }
        }
    }

    /// <summary>True when nothing is being injected.</summary>
    public bool IsHealthy => !Frozen && AddedLatency == TimeSpan.Zero && Blocked.Count == 0;

    /// <summary>Whether a message to or from <paramref name="peer"/> may pass right now.</summary>
    public bool CanReach(string peer)
    {
        if (Frozen)
        {
            return false;
        }

        lock (_gate)
        {
            return !_blocked.Contains(peer);
        }
    }

    /// <summary>Replaces the set of peers this server is cut off from.</summary>
    public void Block(IEnumerable<string> peers)
    {
        ArgumentNullException.ThrowIfNull(peers);

        lock (_gate)
        {
            _blocked = new HashSet<string>(peers, StringComparer.Ordinal);
        }
    }

    /// <summary>Stops this server ticking and answering, without losing anything it holds.</summary>
    public void Freeze() => Frozen = true;

    /// <summary>Lets a frozen server run again.</summary>
    public void Thaw() => Frozen = false;

    /// <summary>Adds a fixed delay to everything this server sends.</summary>
    public void Delay(TimeSpan latency)
    {
        if (latency < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(latency), latency, "Latency cannot be negative.");
        }

        AddedLatency = latency;
    }

    /// <summary>Removes every injected fault.</summary>
    public void Heal()
    {
        Frozen = false;
        AddedLatency = TimeSpan.Zero;
        Block([]);
    }
}
