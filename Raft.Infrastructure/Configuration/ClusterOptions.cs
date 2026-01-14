namespace Raft.Infrastructure.Configuration;

/// <summary>
/// Who is in the cluster and where this server keeps its files. Bound from configuration under the
/// "Cluster" section.
/// </summary>
/// <remarks>
/// Membership is static. Raft supports changing it while running through joint consensus, section
/// 6 of the paper, which is deliberately out of scope here: it is a second consensus problem
/// layered on the first, and leaving it out keeps the implementation honest about what it does.
/// </remarks>
public sealed class ClusterOptions
{
    /// <summary>Configuration section name these options bind to.</summary>
    public const string SectionName = "Cluster";

    /// <summary>Identifier of this server. Must match one of the keys in <see cref="Members"/>.</summary>
    public string NodeId { get; set; } = string.Empty;

    /// <summary>Every server in the cluster, mapping node id to the base address peers reach it on.</summary>
    public Dictionary<string, string> Members { get; set; } = [];

    /// <summary>Directory holding this server's term, vote, log and snapshot.</summary>
    public string DataDirectory { get; set; } = "data";

    /// <summary>How long a peer has to accept a message before the send is abandoned.</summary>
    /// <remarks>
    /// Abandoning is safe and deliberate: Raft treats a lost message as a lost message, and a
    /// leader that blocked waiting for an unreachable follower would stop serving everyone else.
    /// </remarks>
    public TimeSpan SendTimeout { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>The other members, excluding this server.</summary>
    public IReadOnlyList<string> Peers =>
        [.. Members.Keys.Where(id => id != NodeId).OrderBy(id => id, StringComparer.Ordinal)];

    /// <summary>The base address of a member, or null when it is not in the cluster.</summary>
    public Uri? AddressOf(string nodeId) =>
        Members.TryGetValue(nodeId, out var address) ? new Uri(address, UriKind.Absolute) : null;

    /// <summary>Validates the options and throws when the cluster could not form.</summary>
    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(NodeId))
        {
            throw new ArgumentException("NodeId is required.", nameof(NodeId));
        }

        if (!Members.ContainsKey(NodeId))
        {
            throw new ArgumentException($"Members must contain this server's own id '{NodeId}'.", nameof(Members));
        }

        foreach (var (id, address) in Members)
        {
            if (!Uri.TryCreate(address, UriKind.Absolute, out _))
            {
                throw new ArgumentException($"Member '{id}' has an invalid address '{address}'.", nameof(Members));
            }
        }

        if (SendTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(SendTimeout), SendTimeout, "SendTimeout must be positive.");
        }
    }
}
