using Raft.Consensus.Abstractions;
using Raft.Consensus.Storage;
using Raft.Domain;

namespace Raft.Infrastructure.Persistence;

/// <summary>
/// Durable <see cref="IRaftStorage"/> over three files in one directory: the term and vote, an
/// append only log, and the latest snapshot.
/// </summary>
/// <remarks>
/// <para>
/// Every write reaches the disk before the method returns, because the paper requires persistent
/// state to be durable before the server replies to the RPC that changed it. Skipping the flush
/// would make the whole safety argument false: a server that forgot the vote it cast could vote
/// twice in one term and elect two leaders.
/// </para>
/// <para>
/// The log is also held in memory, which keeps reads free and the index arithmetic in one place.
/// That caps how much log a server can hold, and the cap is exactly what snapshotting exists to
/// enforce: with <see cref="Consensus.Configuration.RaftOptions.SnapshotThreshold"/> set, the
/// resident log stays bounded no matter how long the cluster runs. A deployment that wants an
/// unbounded log would have to page entries in from the file instead.
/// </para>
/// </remarks>
public sealed class FileRaftStorage : IRaftStorage, IDisposable
{
    private const string StateFile = "state.dat";
    private const string LogFile = "log.dat";
    private const string SnapshotFile = "snapshot.dat";

    private readonly string _directory;
    private readonly InMemoryRaftStorage _index = new();
    private readonly List<long> _offsets = [];

    private FileStream _log;

    /// <summary>
    /// Opens, or creates, the storage rooted at <paramref name="directory"/> and replays whatever
    /// survived the last run.
    /// </summary>
    public FileRaftStorage(string directory)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);

        _directory = directory;
        Directory.CreateDirectory(directory);

        LoadSnapshot();
        LoadHardState();
        _log = OpenLog();
        Recover();
    }

    /// <inheritdoc />
    public long SnapshotIndex => _index.SnapshotIndex;

    /// <inheritdoc />
    public long SnapshotTerm => _index.SnapshotTerm;

    /// <inheritdoc />
    public long LastIndex => _index.LastIndex;

    /// <summary>Entries discarded at startup because a crash had torn their record.</summary>
    public int TornRecordsDropped { get; private set; }

    /// <inheritdoc />
    public HardState ReadHardState() => _index.ReadHardState();

    /// <inheritdoc />
    public void WriteHardState(HardState state)
    {
        ArgumentNullException.ThrowIfNull(state);

        var vote = state.VotedFor ?? string.Empty;
        using (var writer = new BinaryWriter(Create(Path.Combine(_directory, StateFile + ".tmp"))))
        {
            writer.Write(state.CurrentTerm);
            writer.Write(vote);
            writer.Flush();
            ((FileStream)writer.BaseStream).Flush(flushToDisk: true);
        }

        Replace(StateFile);
        _index.WriteHardState(state);
    }

    /// <inheritdoc />
    public bool TryGetTerm(long index, out long term) => _index.TryGetTerm(index, out term);

    /// <inheritdoc />
    public IReadOnlyList<LogEntry> Read(long fromIndex, int max) => _index.Read(fromIndex, max);

    /// <inheritdoc />
    public void Append(IReadOnlyList<LogEntry> entries)
    {
        ArgumentNullException.ThrowIfNull(entries);
        if (entries.Count == 0)
        {
            return;
        }

        foreach (var entry in entries)
        {
            _offsets.Add(_log.Position);
            _log.Write(LogRecord.Encode(entry));
        }

        // One flush per batch rather than per entry: the caller is waiting on all of them anyway,
        // and the record checksums make a partially written batch safe to discard on recovery.
        _log.Flush(flushToDisk: true);
        _index.Append(entries);
    }

    /// <inheritdoc />
    public void TruncateFrom(long fromIndex)
    {
        var position = fromIndex - SnapshotIndex - 1;
        if (position < 0)
        {
            position = 0;
        }

        if (position >= _offsets.Count)
        {
            return;
        }

        _log.SetLength(_offsets[(int)position]);
        _log.Position = _log.Length;
        _log.Flush(flushToDisk: true);

        _offsets.RemoveRange((int)position, _offsets.Count - (int)position);
        _index.TruncateFrom(fromIndex);
    }

    /// <inheritdoc />
    public Snapshot? ReadSnapshot() => _index.ReadSnapshot();

    /// <inheritdoc />
    public void SaveSnapshot(Snapshot snapshot)
    {
        ArgumentNullException.ThrowIfNull(snapshot);

        WriteSnapshot(snapshot);
        _index.SaveSnapshot(snapshot);
        RewriteLog();
    }

    /// <inheritdoc />
    public void ResetToSnapshot(Snapshot snapshot)
    {
        ArgumentNullException.ThrowIfNull(snapshot);

        WriteSnapshot(snapshot);
        _index.ResetToSnapshot(snapshot);
        RewriteLog();
    }

    /// <inheritdoc />
    public void Dispose() => _log.Dispose();

    private void LoadSnapshot()
    {
        var path = Path.Combine(_directory, SnapshotFile);
        if (!File.Exists(path))
        {
            return;
        }

        using var reader = new BinaryReader(File.OpenRead(path));
        var lastIncludedIndex = reader.ReadInt64();
        var lastIncludedTerm = reader.ReadInt64();
        var length = reader.ReadInt32();
        _index.ResetToSnapshot(new Snapshot(lastIncludedIndex, lastIncludedTerm, reader.ReadBytes(length)));
    }

    private void LoadHardState()
    {
        var path = Path.Combine(_directory, StateFile);
        if (!File.Exists(path))
        {
            return;
        }

        using var reader = new BinaryReader(File.OpenRead(path));
        var term = reader.ReadInt64();
        var vote = reader.ReadString();
        _index.WriteHardState(new HardState(term, string.IsNullOrEmpty(vote) ? null : vote));
    }

    private FileStream OpenLog() =>
        new(Path.Combine(_directory, LogFile), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);

    /// <summary>
    /// Replays the log file into the in memory index, stopping at the first record that does not
    /// verify and cutting the file back to that point.
    /// </summary>
    private void Recover()
    {
        _log.Position = 0;
        var header = new byte[LogRecord.HeaderBytes];
        var good = 0L;

        while (_log.Position + LogRecord.HeaderBytes <= _log.Length)
        {
            var start = _log.Position;
            _log.ReadExactly(header);

            var length = BitConverter.ToInt32(header);
            var checksum = BitConverter.ToUInt32(header, sizeof(int));
            if (length < 0 || start + LogRecord.HeaderBytes + length > _log.Length)
            {
                break;
            }

            var payload = new byte[length];
            _log.ReadExactly(payload);

            if (LogRecord.Checksum(payload) != checksum || LogRecord.Decode(payload) is not { } entry)
            {
                break;
            }

            // A snapshot is written before the log it replaces is rewritten, so a crash in between
            // leaves entries the snapshot already covers. Skipping them is the repair.
            if (entry.Index <= SnapshotIndex)
            {
                good = _log.Position;
                continue;
            }

            if (entry.Index != _index.LastIndex + 1)
            {
                break;
            }

            _offsets.Add(start);
            _index.Append([entry]);
            good = _log.Position;
        }

        if (good < _log.Length)
        {
            TornRecordsDropped++;
            _log.SetLength(good);
            _log.Flush(flushToDisk: true);
        }

        _log.Position = _log.Length;

        // Recovery may have skipped entries a snapshot covers, leaving the offsets shifted. A
        // rewrite puts the file back in step with the index in one pass.
        if (_offsets.Count > 0 && _offsets[0] != 0)
        {
            RewriteLog();
        }
    }

    private void WriteSnapshot(Snapshot snapshot)
    {
        using (var writer = new BinaryWriter(Create(Path.Combine(_directory, SnapshotFile + ".tmp"))))
        {
            writer.Write(snapshot.LastIncludedIndex);
            writer.Write(snapshot.LastIncludedTerm);
            writer.Write(snapshot.Data.Length);
            writer.Write(snapshot.Data);
            writer.Flush();
            ((FileStream)writer.BaseStream).Flush(flushToDisk: true);
        }

        Replace(SnapshotFile);
    }

    /// <summary>Rewrites the log file to hold exactly the entries the index still has.</summary>
    private void RewriteLog()
    {
        var retained = _index.Read(SnapshotIndex + 1, int.MaxValue);
        var temporary = Path.Combine(_directory, LogFile + ".tmp");

        _offsets.Clear();
        using (var rewritten = Create(temporary))
        {
            foreach (var entry in retained)
            {
                _offsets.Add(rewritten.Position);
                rewritten.Write(LogRecord.Encode(entry));
            }

            rewritten.Flush(flushToDisk: true);
        }

        _log.Dispose();
        Replace(LogFile);
        _log = OpenLog();
        _log.Position = _log.Length;
    }

    private static FileStream Create(string path) =>
        new(path, FileMode.Create, FileAccess.Write, FileShare.None);

    /// <summary>
    /// Swaps a freshly written temp file over the real one. The rename is atomic, so a crash leaves
    /// either the old file or the new one and never a half written mixture of the two.
    /// </summary>
    private void Replace(string name)
    {
        var path = Path.Combine(_directory, name);
        File.Move(path + ".tmp", path, overwrite: true);
    }
}
