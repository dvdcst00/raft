using Raft.Consensus.Configuration;
using Raft.Consensus.Node;
using Raft.Consensus.StateMachines;
using Raft.Consensus.Storage;

namespace Raft.Simulation;

/// <summary>
/// One server inside a simulated cluster, together with the storage that outlives its crashes.
/// </summary>
/// <remarks>
/// The split between what survives a crash and what does not is the whole reason this class exists.
/// <see cref="Storage"/> stands in for the disk and is kept across a restart; the
/// <see cref="RaftNode"/> and the state machine are thrown away and rebuilt, which is exactly what
/// happens to a real process. A restarted server therefore has to rediscover its commit index from
/// the leader and re-apply the log on top of its last snapshot, and any bug in that path shows up
/// here rather than in production.
/// </remarks>
public sealed class SimulatedNode
{
    private readonly RaftOptions _options;
    private readonly int _seed;
    private readonly Dictionary<long, long> _appliedTerms = [];
    private readonly List<(long Index, long First, long Second)> _reapplied = [];

    internal SimulatedNode(RaftOptions options, int seed)
    {
        _options = options;
        _seed = seed;
        Storage = new InMemoryRaftStorage();
        Machine = new KeyValueStateMachine();
        Raft = new RaftNode(options, Storage, Machine, new Random(seed));
        IsRunning = true;
    }

    /// <summary>Identifier of this server.</summary>
    public string Id => _options.NodeId;

    /// <summary>False while the server is crashed. A crashed server neither ticks nor receives.</summary>
    public bool IsRunning { get; private set; }

    /// <summary>The consensus state machine. Replaced on every restart, like a real process would be.</summary>
    public RaftNode Raft { get; private set; }

    /// <summary>Durable state. Survives a crash, because it stands in for the disk.</summary>
    public InMemoryRaftStorage Storage { get; }

    /// <summary>The replicated store. Volatile: a restart rebuilds it from the snapshot and the log.</summary>
    public KeyValueStateMachine Machine { get; private set; }

    /// <summary>How many times this server has been restarted.</summary>
    public int Restarts { get; private set; }

    /// <summary>
    /// Term of the entry applied at each index, for every index this server ever applied. Kept
    /// across restarts on purpose: a server that re-applies an index with a different term after a
    /// crash has broken State Machine Safety, and this is what catches it.
    /// </summary>
    public IReadOnlyDictionary<long, long> AppliedTerms => _appliedTerms;

    /// <summary>
    /// Indexes this server applied twice with different terms. Always empty in a correct run.
    /// </summary>
    public IReadOnlyList<(long Index, long First, long Second)> Reapplied => _reapplied;

    internal void RecordApplied(IReadOnlyList<AppliedEntry> entries)
    {
        foreach (var entry in entries)
        {
            if (_appliedTerms.TryGetValue(entry.Index, out var previous))
            {
                if (previous != entry.Term)
                {
                    _reapplied.Add((entry.Index, previous, entry.Term));
                }

                continue;
            }

            _appliedTerms[entry.Index] = entry.Term;
        }
    }

    /// <summary>
    /// Kills the process. Everything volatile is lost; the log, term and vote on
    /// <see cref="Storage"/> are not.
    /// </summary>
    internal void Crash() => IsRunning = false;

    /// <summary>
    /// Brings the server back with a fresh node and a fresh, empty state machine, reading only what
    /// survived on storage. Whatever it had applied past its last snapshot is re-applied from the
    /// log once a leader tells it where the commit index is.
    /// </summary>
    internal void Restart()
    {
        Machine = new KeyValueStateMachine();

        // A different seed each time, so a restarted server does not deterministically repeat the
        // election timeouts it drew before the crash.
        Raft = new RaftNode(_options, Storage, Machine, new Random(_seed + (++Restarts * 7919)));
        IsRunning = true;
    }
}
