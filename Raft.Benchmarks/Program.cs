using System.Diagnostics;
using System.Globalization;

using Raft.Benchmarks;
using Raft.Consensus.StateMachines;
using Raft.Infrastructure.Hosting;

// Measures what consensus costs, with the network taken out of the picture: every server runs in
// this process over a loopback transport, so the numbers reflect the fsyncs, the majority wait and
// the serialization through each server's lock rather than the speed of a link.
//
// Three questions, in order of how much they matter:
//   1. What does a larger cluster cost? Every write waits for a majority, so five servers is a
//      slower round trip than three, but tolerates one more failure.
//   2. What does durability cost? Persisting before replying is what the paper requires, and it is
//      the single largest term in a committed write.
//   3. What does batching buy? A leader with many writes in flight fills one AppendEntries instead
//      of sending many, which is where the throughput comes from.

const int Writes = 4_000;
const int Concurrency = 64;

Console.WriteLine($"{Writes:N0} writes per run, {Concurrency} in flight at a time.");
Console.WriteLine();

Console.WriteLine("Cluster size, in memory log");
Console.WriteLine("| Servers | Commits/s | p50 ms | p95 ms | p99 ms | Messages/commit |");
Console.WriteLine("| ------- | --------- | ------ | ------ | ------ | --------------- |");

foreach (var nodes in (int[])[1, 3, 5])
{
    await RunAsync($"| {nodes,7} ", nodes, durable: false, batchSize: 64);
}

Console.WriteLine();
Console.WriteLine("Durability, three servers");
Console.WriteLine("| Log      | Commits/s | p50 ms | p95 ms | p99 ms | Messages/commit |");
Console.WriteLine("| -------- | --------- | ------ | ------ | ------ | --------------- |");

await RunAsync("| memory   ", 3, durable: false, batchSize: 64);
await RunAsync("| on disk  ", 3, durable: true, batchSize: 64);

Console.WriteLine();
Console.WriteLine("Batching, five servers, in memory log");
Console.WriteLine("| Batch | Commits/s | p50 ms | p95 ms | p99 ms | Messages/commit |");
Console.WriteLine("| ----- | --------- | ------ | ------ | ------ | --------------- |");

foreach (var batch in (int[])[1, 16, 256])
{
    await RunAsync($"| {batch,5} ", 5, durable: false, batchSize: batch);
}

static async Task RunAsync(string label, int nodes, bool durable, int batchSize)
{
    await using var cluster = await BenchmarkCluster.StartAsync(nodes, durable, batchSize);

    var leader = await cluster.LeaderAsync()
        ?? throw new InvalidOperationException("The leader stood down before the run started.");

    // A short warm up, so the first samples are not measuring the JIT.
    await DriveAsync(leader, 200, Concurrency);

    var before = cluster.MessagesSent;
    var clock = Stopwatch.StartNew();
    var latencies = await DriveAsync(leader, Writes, Concurrency);
    clock.Stop();

    var stats = LatencyStats.From(latencies);
    var rate = latencies.Count / clock.Elapsed.TotalSeconds;
    var perCommit = latencies.Count > 0 ? (double)(cluster.MessagesSent - before) / latencies.Count : 0;

    Console.WriteLine(string.Format(
        CultureInfo.InvariantCulture,
        "{0}| {1,9:N0} | {2,6:N2} | {3,6:N2} | {4,6:N2} | {5,15:N1} |",
        label,
        rate,
        stats.P50Ms,
        stats.P95Ms,
        stats.P99Ms,
        perCommit));
}

// Keeps a fixed number of writes in flight and records how long each one took to commit and apply.
static async Task<List<double>> DriveAsync(RaftHost leader, int writes, int concurrency)
{
    var latencies = new List<double>(writes);
    var gate = new SemaphoreSlim(concurrency, concurrency);
    var pending = new List<Task>(writes);
    var guard = new object();

    for (var write = 0; write < writes; write++)
    {
        await gate.WaitAsync();
        var key = $"k{write % 512}";
        var value = write.ToString(CultureInfo.InvariantCulture);

        pending.Add(Task.Run(async () =>
        {
            var clock = Stopwatch.StartNew();
            try
            {
                var outcome = await leader.ProposeAsync(KeyValueCommand.Set(key, value).Serialize(), CancellationToken.None);
                clock.Stop();

                if (outcome.Accepted)
                {
                    lock (guard)
                    {
                        latencies.Add(clock.Elapsed.TotalMilliseconds);
                    }
                }
            }
            finally
            {
                gate.Release();
            }
        }));
    }

    await Task.WhenAll(pending);
    return latencies;
}
