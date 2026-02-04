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

const int Writes = 20_000;

Console.WriteLine($"{Writes:N0} writes per run.");
Console.WriteLine();

// One writer at a time. Nothing can batch, so every write pays a full majority round trip and the
// number on the right is what consensus actually costs per operation.
Console.WriteLine("Cost of a majority: one writer at a time");
Console.WriteLine("| Servers | Commits/s | p50 ms | p95 ms | p99 ms | Msgs/commit | Entries/append |");
Console.WriteLine("| ------- | --------- | ------ | ------ | ------ | ----------- | -------------- |");

foreach (var nodes in (int[])[1, 3, 5])
{
    await RunAsync($"| {nodes,7} ", nodes, durable: false, batchSize: 64, concurrency: 1);
}

// Sixty four writers. The leader now has work waiting every time it sends, so one AppendEntries
// carries many entries and the majority round trip is amortised across all of them.
Console.WriteLine();
Console.WriteLine("Under load: 64 writers in flight");
Console.WriteLine("| Servers | Commits/s | p50 ms | p95 ms | p99 ms | Msgs/commit | Entries/append |");
Console.WriteLine("| ------- | --------- | ------ | ------ | ------ | ----------- | -------------- |");

foreach (var nodes in (int[])[1, 3, 5])
{
    await RunAsync($"| {nodes,7} ", nodes, durable: false, batchSize: 64, concurrency: 64);
}

// What durability costs. An fsync on the critical path is the largest single term in a committed
// write, and it is not optional: the paper requires the log to be durable before the server replies.
Console.WriteLine();
Console.WriteLine("Durability, three servers");
Console.WriteLine("| Log      | Writers | Commits/s | p50 ms | p95 ms | p99 ms | Entries/append |");
Console.WriteLine("| -------- | ------- | --------- | ------ | ------ | ------ | -------------- |");

await RunAsync("| memory   |       1 ", 3, durable: false, batchSize: 64, concurrency: 1, showMessages: false);
await RunAsync("| on disk  |       1 ", 3, durable: true, batchSize: 64, concurrency: 1, showMessages: false);
await RunAsync("| memory   |      64 ", 3, durable: false, batchSize: 64, concurrency: 64, showMessages: false);
await RunAsync("| on disk  |      64 ", 3, durable: true, batchSize: 64, concurrency: 64, showMessages: false);

// And what the batch ceiling is worth, with the same load offered each time. Fewer writes here,
// because a ceiling of one entry per message is slow enough that twenty thousand of them would
// dominate the runtime of the whole harness, which is itself the finding.
const int BatchWrites = 2_000;

Console.WriteLine();
Console.WriteLine($"Batch ceiling, five servers, 64 writers, {BatchWrites:N0} writes");
Console.WriteLine("| Batch | Commits/s | p50 ms | p95 ms | p99 ms | Msgs/commit | Entries/append |");
Console.WriteLine("| ----- | --------- | ------ | ------ | ------ | ----------- | -------------- |");

foreach (var batch in (int[])[1, 16, 256])
{
    await RunAsync($"| {batch,5} ", 5, durable: false, batchSize: batch, concurrency: 64, writes: BatchWrites);
}

static async Task RunAsync(
    string label,
    int nodes,
    bool durable,
    int batchSize,
    int concurrency,
    bool showMessages = true,
    int writes = Writes)
{
    await using var cluster = await BenchmarkCluster.StartAsync(nodes, durable, batchSize);

    var leader = await cluster.LeaderAsync()
        ?? throw new InvalidOperationException("The leader stood down before the run started.");

    // A short warm up, so the first samples are not measuring the JIT.
    await DriveAsync(leader, 200, concurrency);

    var before = cluster.MessagesSent;
    var clock = Stopwatch.StartNew();
    var latencies = await DriveAsync(leader, writes, concurrency);
    clock.Stop();

    var stats = LatencyStats.From(latencies);
    var rate = latencies.Count / clock.Elapsed.TotalSeconds;
    var perCommit = latencies.Count > 0 ? (double)(cluster.MessagesSent - before) / latencies.Count : 0;

    var messages = showMessages
        ? string.Format(CultureInfo.InvariantCulture, " {0,11:N1} |", perCommit)
        : string.Empty;

    Console.WriteLine(string.Format(
        CultureInfo.InvariantCulture,
        "{0}| {1,9:N0} | {2,6:N2} | {3,6:N2} | {4,6:N2} |{5} {6,14:N1} |",
        label,
        rate,
        stats.P50Ms,
        stats.P95Ms,
        stats.P99Ms,
        messages,
        cluster.EntriesPerAppend));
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
