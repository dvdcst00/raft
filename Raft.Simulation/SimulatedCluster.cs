using Raft.Consensus.Configuration;
using Raft.Consensus.Messages;
using Raft.Consensus.Node;
using Raft.Domain;

namespace Raft.Simulation;

/// <summary>
/// A whole Raft cluster running inside one thread on a logical clock, with the network modelled
/// explicitly. No sockets, no timers, no wall clock.
/// </summary>
/// <remarks>
/// <para>
/// This is only possible because <see cref="RaftNode"/> is a pure state machine. Every decision the
/// cluster makes, including election timeouts and message latency, comes from a single seeded
/// random source, so a run is a function of its seed. That turns a heisenbug into a unit test: note
/// the seed, replay it, and the same partition happens at the same tick.
/// </para>
/// <para>
/// A tick delivers every message whose latency has elapsed, then advances every running server.
/// Nothing is concurrent, so an interleaving that breaks safety is one the scheduler chose rather
/// than one the operating system happened to produce.
/// </para>
/// </remarks>
public sealed class SimulatedCluster
{
    private readonly SimulationOptions _options;
    private readonly Random _random;
    private readonly List<SimulatedNode> _nodes = [];
    private readonly List<InFlightMessage> _inFlight = [];
    private long _sequence;

    /// <summary>Builds a cluster of <see cref="SimulationOptions.NodeCount"/> servers, all followers.</summary>
    public SimulatedCluster(SimulationOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();

        _options = options;
        _random = new Random(options.Seed);

        var members = Enumerable.Range(1, options.NodeCount).Select(index => $"n{index}").ToArray();
        Faults = new NetworkFaults(members);

        foreach (var id in members)
        {
            _nodes.Add(new SimulatedNode(
                new RaftOptions
                {
                    NodeId = id,
                    Peers = [.. members.Where(other => other != id)],
                    ElectionTimeoutMinTicks = options.ElectionTimeoutMinTicks,
                    ElectionTimeoutMaxTicks = options.ElectionTimeoutMaxTicks,
                    HeartbeatTicks = options.HeartbeatTicks,
                    MaxEntriesPerAppend = options.MaxEntriesPerAppend,
                    SnapshotThreshold = options.SnapshotThreshold,
                    SnapshotChunkBytes = options.SnapshotChunkBytes,
                },
                // Derive each server's seed from the cluster seed so timeouts differ per server but
                // the run as a whole stays a function of one number.
                options.Seed * 31 + _nodes.Count));
        }
    }

    /// <summary>Ticks elapsed since the cluster started.</summary>
    public long Now { get; private set; }

    /// <summary>The network underneath the cluster, and the knobs that break it.</summary>
    public NetworkFaults Faults { get; }

    /// <summary>Every server, in a stable order.</summary>
    public IReadOnlyList<SimulatedNode> Nodes => _nodes;

    /// <summary>Messages currently in flight.</summary>
    public int InFlight => _inFlight.Count;

    /// <summary>How many messages the network has thrown away.</summary>
    public int Dropped { get; private set; }

    /// <summary>Looks up a server by id.</summary>
    public SimulatedNode Node(string id) =>
        _nodes.SingleOrDefault(node => node.Id == id)
        ?? throw new ArgumentException($"No server '{id}' in this cluster.", nameof(id));

    /// <summary>
    /// The one running leader, or null when there is none or the cluster is split and more than one
    /// server believes it leads. Callers that want to catch that split should look at
    /// <see cref="Leaders"/> instead.
    /// </summary>
    public SimulatedNode? Leader => Leaders.Count == 1 ? Leaders[0] : null;

    /// <summary>Every running server that currently believes it is the leader.</summary>
    public IReadOnlyList<SimulatedNode> Leaders =>
        [.. _nodes.Where(node => node.IsRunning && node.Raft.Role == RaftRole.Leader)];

    /// <summary>
    /// Advances the clock by one tick: delivers whatever has arrived, then ticks every running
    /// server and queues what they produced.
    /// </summary>
    public void Step()
    {
        Now++;
        DeliverDue();

        // Iterate the list rather than a dictionary so the order never depends on hashing.
        foreach (var node in _nodes)
        {
            if (node.IsRunning)
            {
                Dispatch(node, node.Raft.Tick());
            }
        }
    }

    /// <summary>Advances the clock by <paramref name="ticks"/> ticks.</summary>
    public void Run(int ticks)
    {
        for (var tick = 0; tick < ticks; tick++)
        {
            Step();
        }
    }

    /// <summary>
    /// Runs while crashing servers, splitting the network and losing messages according to
    /// <paramref name="profile"/>. Every decision comes from the cluster's seeded random source, so
    /// the schedule of faults replays exactly.
    /// </summary>
    /// <param name="ticks">How long to run.</param>
    /// <param name="profile">How often to break things.</param>
    /// <param name="onTick">Called after each tick, typically to check invariants.</param>
    public void RunChaos(int ticks, FaultProfile profile, Action<SimulatedCluster>? onTick = null)
    {
        ArgumentNullException.ThrowIfNull(profile);
        Faults.DropRate = profile.DropRate;

        for (var tick = 0; tick < ticks; tick++)
        {
            InjectFaults(profile);
            Step();
            onTick?.Invoke(this);
        }
    }

    /// <summary>Kills a server, keeping its storage. Volatile state is lost.</summary>
    public void Crash(string nodeId) => Node(nodeId).Crash();

    /// <summary>Brings a crashed server back, reading only what survived on its storage.</summary>
    public void Restart(string nodeId) => Node(nodeId).Restart();

    /// <summary>
    /// Restores the cluster to a state where progress is possible again: everything running, the
    /// network whole and no message loss. Liveness can only be asserted after this.
    /// </summary>
    public void Recover()
    {
        Faults.Heal();
        Faults.DropRate = 0;

        foreach (var node in _nodes.Where(node => !node.IsRunning))
        {
            node.Restart();
        }
    }

    private void InjectFaults(FaultProfile profile)
    {
        var running = _nodes.Where(node => node.IsRunning).ToList();
        var crashed = _nodes.Where(node => !node.IsRunning).ToList();

        if (crashed.Count < profile.MaxCrashed && running.Count > 1 && _random.NextDouble() < profile.CrashChance)
        {
            running[_random.Next(running.Count)].Crash();
        }

        if (crashed.Count > 0 && _random.NextDouble() < profile.RestartChance)
        {
            crashed[_random.Next(crashed.Count)].Restart();
        }

        if (!Faults.IsPartitioned)
        {
            if (_nodes.Count > 1 && _random.NextDouble() < profile.PartitionChance)
            {
                Faults.SplitAt(_random.Next(1, _nodes.Count));
            }
        }
        else if (_random.NextDouble() < profile.HealChance)
        {
            Faults.Heal();
        }
    }

    /// <summary>
    /// Runs until <paramref name="condition"/> holds or <paramref name="maxTicks"/> elapse, and says
    /// which happened. Handy for "wait for a leader" without hard coding how long that takes.
    /// </summary>
    public bool RunUntil(Func<SimulatedCluster, bool> condition, int maxTicks = 1000)
    {
        ArgumentNullException.ThrowIfNull(condition);

        for (var tick = 0; tick < maxTicks; tick++)
        {
            if (condition(this))
            {
                return true;
            }

            Step();
        }

        return condition(this);
    }

    /// <summary>
    /// Offers a command to the current leader. Returns false when there is no single leader to take
    /// it, which is the honest answer during an election or a split.
    /// </summary>
    public bool TryPropose(string command, out long index)
    {
        index = 0;
        if (Leader is not { } leader)
        {
            return false;
        }

        var result = leader.Raft.Propose(command);
        if (!result.Accepted)
        {
            return false;
        }

        index = result.Index;
        Dispatch(leader, result.Output);
        return true;
    }

    private void DeliverDue()
    {
        // Take the arrivals out first: handling a message queues more, and those belong to a later
        // tick rather than to this one.
        var due = _inFlight.Where(message => message.DeliverAt <= Now).ToList();
        if (due.Count == 0)
        {
            return;
        }

        _inFlight.RemoveAll(message => message.DeliverAt <= Now);

        // Ties are broken by send order, so a run never depends on list internals.
        foreach (var message in due.OrderBy(message => message.DeliverAt).ThenBy(message => message.Sequence))
        {
            var target = _nodes.SingleOrDefault(node => node.Id == message.Payload.To);
            if (target is not { IsRunning: true })
            {
                // Delivering to a crashed server is the same as losing the message.
                Dropped++;
                continue;
            }

            // Reachability is checked on arrival rather than on send, so a partition that forms
            // while a message is in flight swallows it, which is what a real one does.
            if (!Faults.CanReach(message.Payload.From, message.Payload.To)
                || _random.NextDouble() < Faults.DropRate)
            {
                Dropped++;
                continue;
            }

            Dispatch(target, target.Raft.Receive(message.Payload));
        }
    }

    private void Dispatch(SimulatedNode source, RaftOutput output)
    {
        source.RecordApplied(output.Applied);

        foreach (var message in output.Messages)
        {
            var latency = _random.Next(_options.MinLatencyTicks, _options.MaxLatencyTicks + 1);
            _inFlight.Add(new InFlightMessage(message, Now + latency, _sequence++));
        }
    }
}
