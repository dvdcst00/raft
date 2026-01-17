namespace Raft.Dashboard.Cluster;

/// <summary>Which cluster to watch, and how patiently. Bound under the "Dashboard" section.</summary>
public sealed class DashboardOptions
{
    /// <summary>Configuration section name these options bind to.</summary>
    public const string SectionName = "Dashboard";

    /// <summary>Every server to probe, mapping node id to base address.</summary>
    public Dictionary<string, string> Members { get; set; } = [];

    /// <summary>
    /// How long a server has to answer before it is shown as offline. Short on purpose: a probe
    /// that waited would make a partition look like a slow page rather than a partition.
    /// </summary>
    public TimeSpan ProbeTimeout { get; set; } = TimeSpan.FromMilliseconds(600);

    /// <summary>How many log entries to fetch from each server.</summary>
    public int LogWindow { get; set; } = 40;

    /// <summary>Members in a stable order, so the display never reshuffles between refreshes.</summary>
    public IReadOnlyList<KeyValuePair<string, string>> Ordered =>
        [.. Members.OrderBy(member => member.Key, StringComparer.Ordinal)];
}
