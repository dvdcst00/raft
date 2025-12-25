using System.Text.Json;

using Raft.Consensus.Abstractions;

namespace Raft.Consensus.StateMachines;

/// <summary>
/// A replicated key value store. Every server runs one, and Raft's ordering guarantee is what
/// makes them agree: same commands, same order, same map.
/// </summary>
/// <remarks>
/// Determinism is the whole contract, so this deliberately avoids anything that varies between
/// servers. No clock, no random, no iteration order that depends on insertion, and a snapshot that
/// serializes its keys sorted so two servers at the same index produce byte identical output.
/// </remarks>
public sealed class KeyValueStateMachine : IStateMachine
{
    private static readonly JsonSerializerOptions Format = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private readonly SortedDictionary<string, string> _state = new(StringComparer.Ordinal);

    /// <summary>How many keys the store currently holds.</summary>
    public int Count => _state.Count;

    /// <summary>
    /// Reads a key straight out of the local map, bypassing the log. On a leader this is a fast
    /// read that may be stale if the leader has been deposed without noticing; going through
    /// <see cref="KeyValueOperation.Get"/> instead trades that speed for ordering.
    /// </summary>
    public string? Read(string key) => _state.GetValueOrDefault(key);

    /// <summary>A copy of the whole store, keys in order.</summary>
    public IReadOnlyDictionary<string, string> Snapshot() => new SortedDictionary<string, string>(_state, StringComparer.Ordinal);

    /// <inheritdoc />
    public string? Apply(long index, string command)
    {
        var operation = KeyValueCommand.Deserialize(command);
        switch (operation.Operation)
        {
            case KeyValueOperation.Set:
                _state[operation.Key] = operation.Value ?? string.Empty;
                return operation.Value;

            case KeyValueOperation.Delete:
                _state.Remove(operation.Key);
                return null;

            case KeyValueOperation.Get:
                return _state.GetValueOrDefault(operation.Key);

            default:
                throw new InvalidOperationException($"Unknown operation '{operation.Operation}'.");
        }
    }

    /// <inheritdoc />
    public byte[] Capture() => JsonSerializer.SerializeToUtf8Bytes(_state, Format);

    /// <inheritdoc />
    public void Restore(byte[] snapshot)
    {
        var restored = JsonSerializer.Deserialize<SortedDictionary<string, string>>(snapshot, Format) ?? [];

        _state.Clear();
        foreach (var (key, value) in restored)
        {
            _state[key] = value;
        }
    }
}
