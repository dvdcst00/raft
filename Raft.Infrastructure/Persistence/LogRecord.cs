using System.Text;

using Raft.Domain;

namespace Raft.Infrastructure.Persistence;

/// <summary>
/// Wire format for one entry in the on disk log.
/// </summary>
/// <remarks>
/// <para>
/// Each record is a length prefix, a checksum, and the payload. The checksum is the point: a crash
/// mid write leaves a partial record at the tail of the file, and a reader that trusted it would
/// resurrect an entry the server never acknowledged. Recovery stops at the first record that does
/// not verify and truncates the file there, which is safe because an unacknowledged entry is one no
/// leader could have counted toward a commit.
/// </para>
/// <para>
/// FNV-1a is used rather than a CRC because it needs no table, no dependency and no configuration,
/// and the failure it has to catch is a torn write rather than an adversary.
/// </para>
/// </remarks>
internal static class LogRecord
{
    /// <summary>Bytes of framing before the payload: a length and a checksum.</summary>
    public const int HeaderBytes = sizeof(int) + sizeof(uint);

    /// <summary>Serializes an entry into a framed record.</summary>
    public static byte[] Encode(LogEntry entry)
    {
        var command = Encoding.UTF8.GetBytes(entry.Command);
        var payload = new byte[sizeof(long) + sizeof(long) + sizeof(byte) + sizeof(int) + command.Length];

        var cursor = payload.AsSpan();
        BitConverter.TryWriteBytes(cursor, entry.Index);
        cursor = cursor[sizeof(long)..];
        BitConverter.TryWriteBytes(cursor, entry.Term);
        cursor = cursor[sizeof(long)..];
        cursor[0] = (byte)entry.Kind;
        cursor = cursor[sizeof(byte)..];
        BitConverter.TryWriteBytes(cursor, command.Length);
        cursor = cursor[sizeof(int)..];
        command.CopyTo(cursor);

        var record = new byte[HeaderBytes + payload.Length];
        BitConverter.TryWriteBytes(record.AsSpan(), payload.Length);
        BitConverter.TryWriteBytes(record.AsSpan(sizeof(int)), Checksum(payload));
        payload.CopyTo(record.AsSpan(HeaderBytes));
        return record;
    }

    /// <summary>
    /// Reads back a payload written by <see cref="Encode"/>. Returns null when the bytes do not
    /// describe a whole entry, which means the write was torn.
    /// </summary>
    public static LogEntry? Decode(ReadOnlySpan<byte> payload)
    {
        if (payload.Length < sizeof(long) + sizeof(long) + sizeof(byte) + sizeof(int))
        {
            return null;
        }

        var index = BitConverter.ToInt64(payload);
        var term = BitConverter.ToInt64(payload[sizeof(long)..]);
        var kind = payload[(sizeof(long) * 2)];
        var commandLength = BitConverter.ToInt32(payload[((sizeof(long) * 2) + sizeof(byte))..]);
        var commandOffset = (sizeof(long) * 2) + sizeof(byte) + sizeof(int);

        if (commandLength < 0 || commandOffset + commandLength != payload.Length || !Enum.IsDefined((LogEntryKind)kind))
        {
            return null;
        }

        var command = Encoding.UTF8.GetString(payload.Slice(commandOffset, commandLength));
        return new LogEntry(index, term, (LogEntryKind)kind, command);
    }

    /// <summary>FNV-1a over the payload, enough to spot a truncated or garbled record.</summary>
    public static uint Checksum(ReadOnlySpan<byte> payload)
    {
        const uint OffsetBasis = 2166136261;
        const uint Prime = 16777619;

        var hash = OffsetBasis;
        foreach (var value in payload)
        {
            hash = (hash ^ value) * Prime;
        }

        return hash;
    }
}
