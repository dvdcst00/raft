namespace Raft.Benchmarks;

/// <summary>Percentile summary of a set of latency samples.</summary>
public sealed record LatencyStats(double P50Ms, double P95Ms, double P99Ms)
{
    /// <summary>Computes p50, p95 and p99 from raw millisecond samples.</summary>
    public static LatencyStats From(IReadOnlyList<double> samplesMs)
    {
        if (samplesMs.Count == 0)
        {
            return new LatencyStats(0, 0, 0);
        }

        var sorted = samplesMs.OrderBy(x => x).ToArray();
        return new LatencyStats(
            Percentile(sorted, 0.50),
            Percentile(sorted, 0.95),
            Percentile(sorted, 0.99));
    }

    private static double Percentile(double[] sorted, double quantile)
    {
        // Nearest rank on an already sorted array.
        var rank = (int)Math.Ceiling(quantile * sorted.Length) - 1;
        var index = Math.Clamp(rank, 0, sorted.Length - 1);
        return sorted[index];
    }
}
