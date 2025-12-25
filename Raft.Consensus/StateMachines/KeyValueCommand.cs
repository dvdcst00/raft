using System.Text.Json;
using System.Text.Json.Serialization;

namespace Raft.Consensus.StateMachines;

/// <summary>What a <see cref="KeyValueCommand"/> asks the store to do.</summary>
[JsonConverter(typeof(JsonStringEnumConverter))]
public enum KeyValueOperation
{
    /// <summary>Return the value at a key without changing anything.</summary>
    Get = 0,

    /// <summary>Write a value at a key.</summary>
    Set = 1,

    /// <summary>Remove a key.</summary>
    Delete = 2,
}

/// <summary>
/// One operation against the replicated store, serialized into a log entry's opaque payload.
/// </summary>
/// <remarks>
/// Reads are commands too, which looks wasteful until you notice what it buys: a read that goes
/// through the log is ordered against every write, so it cannot return a value a deposed leader
/// still believes in. Callers that would rather have the cheap answer read the leader's state
/// machine directly instead.
/// </remarks>
/// <param name="Operation">What to do.</param>
/// <param name="Key">The key to operate on.</param>
/// <param name="Value">The value to write. Ignored except by <see cref="KeyValueOperation.Set"/>.</param>
public sealed record KeyValueCommand(KeyValueOperation Operation, string Key, string? Value = null)
{
    private static readonly JsonSerializerOptions Format = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    /// <summary>Reads the value at a key, ordered against every write in the log.</summary>
    public static KeyValueCommand Get(string key) => new(KeyValueOperation.Get, key);

    /// <summary>Writes a value at a key.</summary>
    public static KeyValueCommand Set(string key, string value) => new(KeyValueOperation.Set, key, value);

    /// <summary>Removes a key.</summary>
    public static KeyValueCommand Delete(string key) => new(KeyValueOperation.Delete, key);

    /// <summary>Encodes the command as the payload of a log entry.</summary>
    public string Serialize() => JsonSerializer.Serialize(this, Format);

    /// <summary>Decodes a log entry payload. Throws when the payload is not a command.</summary>
    public static KeyValueCommand Deserialize(string payload) =>
        JsonSerializer.Deserialize<KeyValueCommand>(payload, Format)
        ?? throw new JsonException("Command payload deserialized to null.");
}
