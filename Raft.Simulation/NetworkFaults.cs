namespace Raft.Simulation;

/// <summary>
/// The network a simulated cluster runs on, and the ways it can go wrong: messages lost, and the
/// cluster split into groups that cannot reach each other.
/// </summary>
/// <remarks>
/// A partition here is symmetric and total, which is the case Raft has to survive: a minority side
/// must refuse to commit anything, and the two sides must reconcile without losing a committed
/// entry when the split heals.
/// </remarks>
public sealed class NetworkFaults
{
    private readonly IReadOnlyList<string> _members;
    private List<HashSet<string>>? _groups;

    internal NetworkFaults(IReadOnlyList<string> members) => _members = members;

    /// <summary>
    /// Fraction of messages the network silently loses, in [0, 1]. Loss is independent per message,
    /// so a retry may well get through.
    /// </summary>
    public double DropRate { get; set; }

    /// <summary>True while the cluster is split.</summary>
    public bool IsPartitioned => _groups is not null;

    /// <summary>The current split, or an empty list when the network is whole.</summary>
    public IReadOnlyList<IReadOnlyCollection<string>> Groups => _groups ?? [];

    /// <summary>
    /// Splits the cluster. Every member must appear in exactly one group, because a server left out
    /// would model something no real network does.
    /// </summary>
    public void Partition(params string[][] groups)
    {
        ArgumentNullException.ThrowIfNull(groups);

        var named = groups.SelectMany(group => group).ToList();
        if (named.Count != _members.Count || named.Distinct(StringComparer.Ordinal).Count() != _members.Count)
        {
            throw new ArgumentException("Every server must appear in exactly one group.", nameof(groups));
        }

        if (named.Except(_members, StringComparer.Ordinal).Any())
        {
            throw new ArgumentException("A group names a server that is not in this cluster.", nameof(groups));
        }

        _groups = [.. groups.Select(group => new HashSet<string>(group, StringComparer.Ordinal))];
    }

    /// <summary>Cuts one server off from every other, leaving the rest connected.</summary>
    public void Isolate(string nodeId)
    {
        ArgumentNullException.ThrowIfNull(nodeId);
        Partition([nodeId], [.. _members.Where(member => member != nodeId)]);
    }

    /// <summary>
    /// Splits the cluster in two, with <paramref name="firstGroupSize"/> servers on one side. The
    /// interesting case is a minority against a majority: only one side can still commit, and the
    /// two have to reconcile without losing a committed entry when the split heals.
    /// </summary>
    public void SplitAt(int firstGroupSize)
    {
        if (firstGroupSize < 1 || firstGroupSize >= _members.Count)
        {
            throw new ArgumentOutOfRangeException(
                nameof(firstGroupSize), firstGroupSize, "Both sides of a split need at least one server.");
        }

        Partition([.. _members.Take(firstGroupSize)], [.. _members.Skip(firstGroupSize)]);
    }

    /// <summary>Reconnects everything. Messages already lost stay lost.</summary>
    public void Heal() => _groups = null;

    /// <summary>Whether a message from one server can currently reach another.</summary>
    public bool CanReach(string from, string to)
    {
        if (_groups is null)
        {
            return true;
        }

        var sender = _groups.Find(group => group.Contains(from));
        var receiver = _groups.Find(group => group.Contains(to));
        return sender is not null && ReferenceEquals(sender, receiver);
    }
}
