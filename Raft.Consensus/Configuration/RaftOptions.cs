namespace Raft.Consensus.Configuration;

/// <summary>
/// Tunable knobs for a Raft server. Bound from configuration under the "Raft" section.
/// </summary>
/// <remarks>
/// Timeouts are expressed in ticks rather than wall clock time so the consensus core stays free
/// of any clock. A host multiplies ticks by <see cref="TickInterval"/>; the simulator just calls
/// <c>Tick</c> in a loop and gets the same behaviour with no real time passing at all.
/// </remarks>
public sealed class RaftOptions
{
    /// <summary>Configuration section name these options bind to.</summary>
    public const string SectionName = "Raft";

    /// <summary>Identifier of this server. Must be unique and stable across restarts.</summary>
    public string NodeId { get; set; } = string.Empty;

    /// <summary>Identifiers of every other server in the cluster. Excludes <see cref="NodeId"/>.</summary>
    public string[] Peers { get; set; } = [];

    /// <summary>Wall clock duration of a single tick. Only the host cares; the core never sees it.</summary>
    public TimeSpan TickInterval { get; set; } = TimeSpan.FromMilliseconds(20);

    /// <summary>
    /// Lower bound of the randomized election timeout, in ticks. Each server picks a fresh
    /// timeout uniformly in [min, max) whenever it resets its election timer, which is what stops
    /// the whole cluster from timing out together and splitting the vote.
    /// </summary>
    public int ElectionTimeoutMinTicks { get; set; } = 15;

    /// <summary>Upper bound, exclusive, of the randomized election timeout in ticks.</summary>
    public int ElectionTimeoutMaxTicks { get; set; } = 30;

    /// <summary>
    /// Ticks between heartbeats from a leader. Must be confortably below
    /// <see cref="ElectionTimeoutMinTicks"/> or followers will time out under a healthy leader.
    /// </summary>
    public int HeartbeatTicks { get; set; } = 5;

    /// <summary>Upper bound on how many entries one AppendEntries carries.</summary>
    public int MaxEntriesPerAppend { get; set; } = 64;

    /// <summary>
    /// How many applied entries may accumulate past the last snapshot before the server takes a
    /// new one and discards the entries it replaces. Zero disables snapshotting.
    /// </summary>
    public int SnapshotThreshold { get; set; } = 1000;

    /// <summary>
    /// Largest snapshot payload a single InstallSnapshot carries. Snapshots are split into chunks
    /// so a follower restoring a large one keeps hearing from the leader and does not time out.
    /// </summary>
    public int SnapshotChunkBytes { get; set; } = 64 * 1024;

    /// <summary>Every member of the cluster, this server included.</summary>
    public IReadOnlyList<string> Members => [NodeId, .. Peers];

    /// <summary>Number of votes that constitutes a majority of the full cluster.</summary>
    public int Quorum => ((Peers.Length + 1) / 2) + 1;

    /// <summary>Validates the options and throws when a value would break the algorithm.</summary>
    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(NodeId))
        {
            throw new ArgumentException("NodeId is required.", nameof(NodeId));
        }

        if (Peers.Contains(NodeId))
        {
            throw new ArgumentException("Peers must not contain NodeId.", nameof(Peers));
        }

        if (Peers.Distinct(StringComparer.Ordinal).Count() != Peers.Length)
        {
            throw new ArgumentException("Peers must be distinct.", nameof(Peers));
        }

        if (ElectionTimeoutMinTicks < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ElectionTimeoutMinTicks), ElectionTimeoutMinTicks, "Election timeout must be at least one tick.");
        }

        if (ElectionTimeoutMaxTicks <= ElectionTimeoutMinTicks)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ElectionTimeoutMaxTicks), ElectionTimeoutMaxTicks, "Election timeout range must be non empty.");
        }

        if (HeartbeatTicks < 1 || HeartbeatTicks >= ElectionTimeoutMinTicks)
        {
            throw new ArgumentOutOfRangeException(
                nameof(HeartbeatTicks), HeartbeatTicks, "Heartbeat must be positive and below the minimum election timeout.");
        }

        if (MaxEntriesPerAppend < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxEntriesPerAppend), MaxEntriesPerAppend, "MaxEntriesPerAppend must be at least 1.");
        }

        if (SnapshotThreshold < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(SnapshotThreshold), SnapshotThreshold, "SnapshotThreshold cannot be negative.");
        }

        if (SnapshotChunkBytes < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(SnapshotChunkBytes), SnapshotChunkBytes, "SnapshotChunkBytes must be at least 1.");
        }
    }
}
