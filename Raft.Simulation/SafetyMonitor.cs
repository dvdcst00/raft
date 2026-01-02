using Raft.Domain;

namespace Raft.Simulation;

/// <summary>
/// Watches a simulated cluster and reports the moment one of Raft's five safety properties stops
/// holding. Figure 3 of the paper.
/// </summary>
/// <remarks>
/// <para>
/// This is the part of the harness that earns its keep. Asserting "a leader was elected" only shows
/// the happy path works; asserting these five under a randomized fault schedule is what makes a
/// bug in the commit rule or in log repair fail loudly instead of corrupting data months later.
/// </para>
/// <para>
/// Safety is unconditional: it must hold on every tick, including while the cluster is split, while
/// servers are down and while messages are being lost. Liveness is not, which is why nothing here
/// asserts that progress happens.
/// </para>
/// </remarks>
public sealed class SafetyMonitor
{
    private readonly SimulatedCluster _cluster;
    private readonly List<SafetyViolation> _violations = [];

    // Election Safety: the leader seen for each term.
    private readonly Dictionary<long, string> _leaderPerTerm = [];

    // Leader Append-Only: the log each server had while leading, to check it only ever grew.
    private readonly Dictionary<string, (long Term, List<(long Index, long Term)> Log)> _leaderLogs = [];

    // Leader Completeness: entries observed committed, and the term they were committed in.
    private readonly Dictionary<long, (long EntryTerm, long CommittedInTerm)> _committed = [];

    /// <summary>Attaches a monitor to a cluster. Nothing is checked until <see cref="Check"/> runs.</summary>
    public SafetyMonitor(SimulatedCluster cluster)
    {
        ArgumentNullException.ThrowIfNull(cluster);
        _cluster = cluster;
    }

    /// <summary>Every violation seen so far. Empty is the only acceptable outcome.</summary>
    public IReadOnlyList<SafetyViolation> Violations => _violations;

    /// <summary>Checks all five properties against the cluster's current state.</summary>
    public void Check()
    {
        CheckElectionSafety();
        CheckLeaderAppendOnly();
        CheckLogMatching();
        RecordCommitted();
        CheckLeaderCompleteness();
        CheckStateMachineSafety();
    }

    /// <summary>Throws with the first violation, if there was one. Otherwise does nothing.</summary>
    public void ThrowIfViolated()
    {
        if (_violations.Count > 0)
        {
            throw new InvalidOperationException(
                $"{_violations.Count} safety violation(s). First: {_violations[0]}");
        }
    }

    private void CheckElectionSafety()
    {
        foreach (var node in _cluster.Nodes.Where(node => node.IsRunning && node.Raft.Role == RaftRole.Leader))
        {
            var term = node.Raft.CurrentTerm;
            if (_leaderPerTerm.TryGetValue(term, out var incumbent))
            {
                if (incumbent != node.Id)
                {
                    Report(SafetyProperty.ElectionSafety, $"{incumbent} and {node.Id} both led term {term}");
                }

                continue;
            }

            _leaderPerTerm[term] = node.Id;
        }
    }

    private void CheckLeaderAppendOnly()
    {
        foreach (var node in _cluster.Nodes)
        {
            if (!node.IsRunning || node.Raft.Role != RaftRole.Leader)
            {
                // Only a leader is bound by this. A follower deleting entries is log repair.
                _leaderLogs.Remove(node.Id);
                continue;
            }

            var current = LogOf(node);
            if (_leaderLogs.TryGetValue(node.Id, out var previous) && previous.Term == node.Raft.CurrentTerm)
            {
                // Compacting the log discards a committed prefix rather than rewriting it, so the
                // comparison starts wherever the current snapshot ends.
                var floor = node.Storage.SnapshotIndex;
                var expected = previous.Log.Where(entry => entry.Index > floor).ToList();

                if (!StartsWith(current, expected))
                {
                    Report(
                        SafetyProperty.LeaderAppendOnly,
                        $"{node.Id} rewrote its log in term {node.Raft.CurrentTerm}: "
                        + $"had {Describe(expected)}, now {Describe(current)}");
                }
            }

            _leaderLogs[node.Id] = (node.Raft.CurrentTerm, current);
        }
    }

    private void CheckLogMatching()
    {
        for (var i = 0; i < _cluster.Nodes.Count; i++)
        {
            for (var j = i + 1; j < _cluster.Nodes.Count; j++)
            {
                CompareLogs(_cluster.Nodes[i], _cluster.Nodes[j]);
            }
        }
    }

    private void CompareLogs(SimulatedNode left, SimulatedNode right)
    {
        // Entries a snapshot replaced are gone, so only the overlap can be compared. Anything below
        // it was committed on both sides anyway, which is the precondition for snapshotting it.
        var from = Math.Max(left.Storage.SnapshotIndex, right.Storage.SnapshotIndex) + 1;
        var to = Math.Min(left.Storage.LastIndex, right.Storage.LastIndex);

        // The property bites at the highest index where the two terms agree: from there down, the
        // logs have to be identical. Looking anywhere lower would miss the case where they diverge
        // in the middle and happen to line up again above it, which is the interesting failure.
        var agreement = 0L;
        for (var index = to; index >= from; index--)
        {
            var leftEntry = left.Storage.Read(index, 1).SingleOrDefault();
            var rightEntry = right.Storage.Read(index, 1).SingleOrDefault();
            if (leftEntry is not null && rightEntry is not null && leftEntry.Term == rightEntry.Term)
            {
                agreement = index;
                break;
            }
        }

        for (var index = from; index <= agreement; index++)
        {
            var leftEntry = left.Storage.Read(index, 1).SingleOrDefault();
            var rightEntry = right.Storage.Read(index, 1).SingleOrDefault();
            if (leftEntry != rightEntry)
            {
                Report(
                    SafetyProperty.LogMatching,
                    $"{left.Id} and {right.Id} agree at index {agreement} but differ at index {index}: "
                    + $"{Describe(leftEntry)} against {Describe(rightEntry)}");
                return;
            }
        }
    }

    private void RecordCommitted()
    {
        foreach (var node in _cluster.Nodes.Where(node => node.IsRunning))
        {
            for (var index = node.Storage.SnapshotIndex + 1; index <= node.Raft.CommitIndex; index++)
            {
                if (!node.Storage.TryGetTerm(index, out var term))
                {
                    continue;
                }

                if (_committed.TryGetValue(index, out var known))
                {
                    if (known.EntryTerm != term)
                    {
                        Report(
                            SafetyProperty.StateMachineSafety,
                            $"index {index} was committed with term {known.EntryTerm} and again with term {term} on {node.Id}");
                    }

                    continue;
                }

                _committed[index] = (term, node.Raft.CurrentTerm);
            }
        }
    }

    private void CheckLeaderCompleteness()
    {
        foreach (var leader in _cluster.Nodes.Where(node => node.IsRunning && node.Raft.Role == RaftRole.Leader))
        {
            foreach (var (index, entry) in _committed)
            {
                if (leader.Raft.CurrentTerm <= entry.CommittedInTerm || index <= leader.Storage.SnapshotIndex)
                {
                    // The property speaks about leaders of higher terms, and an entry inside this
                    // leader's snapshot is present by definition.
                    continue;
                }

                if (!leader.Storage.TryGetTerm(index, out var held) || held != entry.EntryTerm)
                {
                    Report(
                        SafetyProperty.LeaderCompleteness,
                        $"{leader.Id} leads term {leader.Raft.CurrentTerm} without the entry committed at "
                        + $"index {index} term {entry.EntryTerm}");
                }
            }
        }
    }

    private void CheckStateMachineSafety()
    {
        foreach (var node in _cluster.Nodes)
        {
            foreach (var (index, first, second) in node.Reapplied)
            {
                Report(
                    SafetyProperty.StateMachineSafety,
                    $"{node.Id} applied index {index} as term {first} and again as term {second}");
            }
        }

        for (var i = 0; i < _cluster.Nodes.Count; i++)
        {
            for (var j = i + 1; j < _cluster.Nodes.Count; j++)
            {
                var left = _cluster.Nodes[i];
                var right = _cluster.Nodes[j];

                foreach (var (index, term) in left.AppliedTerms)
                {
                    if (right.AppliedTerms.TryGetValue(index, out var other) && other != term)
                    {
                        Report(
                            SafetyProperty.StateMachineSafety,
                            $"{left.Id} applied index {index} from term {term} but {right.Id} applied term {other}");
                    }
                }
            }
        }
    }

    private static List<(long Index, long Term)> LogOf(SimulatedNode node) =>
        [.. node.Storage.Read(node.Storage.SnapshotIndex + 1, int.MaxValue).Select(entry => (entry.Index, entry.Term))];

    private static bool StartsWith(List<(long Index, long Term)> current, List<(long Index, long Term)> prefix)
    {
        if (current.Count < prefix.Count)
        {
            return false;
        }

        for (var i = 0; i < prefix.Count; i++)
        {
            if (current[i] != prefix[i])
            {
                return false;
            }
        }

        return true;
    }

    private static string Describe(List<(long Index, long Term)> log) =>
        log.Count == 0 ? "[]" : $"[{log[0].Index}..{log[^1].Index}]";

    private static string Describe(LogEntry? entry) =>
        entry is null ? "nothing" : $"term {entry.Term} '{entry.Command}'";

    private void Report(SafetyProperty property, string detail)
    {
        // One line per distinct problem: a broken invariant tends to stay broken every tick after.
        var violation = new SafetyViolation(property, _cluster.Now, detail);
        if (!_violations.Any(seen => seen.Property == violation.Property && seen.Detail == violation.Detail))
        {
            _violations.Add(violation);
        }
    }
}
