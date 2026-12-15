using System.Data;
using System.Text.Json;
using Dapper;
using S3CompareService.Core.Models;

namespace S3CompareService.Core.Storage;

public interface IScanRunRepository
{
    Task CreateAsync(ScanRun run, CancellationToken cancellationToken = default);
    Task UpdateProgressAsync(ScanRun run, CancellationToken cancellationToken = default);
    Task CompleteAsync(ScanRun run, CancellationToken cancellationToken = default);
    Task<ScanRun?> GetByIdAsync(string id, CancellationToken cancellationToken = default);
    Task<List<ScanRun>> GetRecentRunsAsync(int count = 50, string? jobId = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Like <see cref="GetRecentRunsAsync"/> but without the wide, rarely needed text columns (LastEvaluatedKey,
    /// ResumedFromKey, ScanWindowNotes stay empty/null on the returned runs). For polling readers such as the IdleMon collector.
    /// </summary>
    Task<List<ScanRun>> GetRecentRunSummariesAsync(int count = 50, string? jobId = null, CancellationToken cancellationToken = default);

    /// <summary>Start time of the newest run of a job (any status), or null when it never ran. One indexed row, one column.</summary>
    Task<DateTime?> GetLatestStartTimeAsync(string jobId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Runs that did not finish: Status Running, Paused or Interrupted, excluding runs already superseded by a
    /// newer run (<see cref="ScanRun.SupersededByRunId"/>).
    /// </summary>
    Task<List<ScanRun>> GetUnfinishedRunsAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Resume-into-same-run support. Atomically flips an unfinished run (Running/Paused/Interrupted/Failed, not
    /// superseded) back to Running, clears EndTimeUtc/ErrorMessage, sets IsResumedFromCheckpoint, ResumedFromKey
    /// (= the run's LastEvaluatedKey) and increments ResumeCount. Returns the re-read run, or null if the run
    /// does not exist or is not reopenable. Pass the returned run, together with GetCheckpointAsync(run.Id), to
    /// <c>ServiceComparisonEngine</c> so differences stay under the original run id.
    /// </summary>
    Task<ScanRun?> ReopenForResumeAsync(string runId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Prepares the database for an engine resuming at <paramref name="lastEvaluatedKey"/>: deletes differences of
    /// <paramref name="runId"/> whose (relative) Key sorts after it (they may have been flushed after the last
    /// checkpoint and would otherwise be duplicated). If <paramref name="fromRunId"/> differs from
    /// <paramref name="runId"/> (legacy "new run id" resume) the old run's differences are first re-assigned to
    /// <paramref name="runId"/>, the old run is marked superseded and its checkpoint deleted. Returns the number
    /// of differences deleted.
    /// </summary>
    Task<int> PrepareResumeAsync(string runId, string? fromRunId, string lastEvaluatedKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Per-range form of <see cref="PrepareResumeAsync(string, string?, string, CancellationToken)"/> for a partitioned
    /// checkpoint: for every incomplete range deletes the differences whose (relative) Key lies in
    /// (LastCompletedKey ?? Lower, Upper] (a null bound is open). Completed ranges are untouched. Same old-run adoption.
    /// </summary>
    Task<int> PrepareResumeAsync(string runId, string? fromRunId, IReadOnlyList<PartitionRange> ranges, CancellationToken cancellationToken = default);

    /// <summary>Deletes all differences, snapshots and the checkpoint of a run and zeroes its counters (fresh start).</summary>
    Task ResetRunDataAsync(string runId, CancellationToken cancellationToken = default);

    Task SaveMetadataSnapshotAsync(BucketMetadataSnapshot snapshot, CancellationToken cancellationToken = default);
    Task<List<BucketMetadataSnapshot>> GetMetadataSnapshotsAsync(string scanRunId, CancellationToken cancellationToken = default);

    Task SaveCheckpointAsync(ScanCheckpoint checkpoint, CancellationToken cancellationToken = default);
    Task<ScanCheckpoint?> GetCheckpointAsync(string scanRunId, CancellationToken cancellationToken = default);
    Task DeleteCheckpointAsync(string scanRunId, CancellationToken cancellationToken = default);
}

public class ScanRunRepository : IScanRunRepository
{
    private readonly SqliteConnectionFactory _factory;

    public ScanRunRepository(SqliteConnectionFactory factory)
    {
        _factory = factory;
    }

    private static object BuildParams(ScanRun run) => new
    {
        run.Id,
        run.JobId,
        run.JobName,
        StartTimeUtc = DbDateTime.ToDb(run.StartTimeUtc),
        EndTimeUtc = DbDateTime.ToDb(run.EndTimeUtc),
        Status = (int)run.Status,
        Mode = (int)run.Mode,
        run.ReplicationGracePeriodMinutes,
        GracePeriodCutoffUtc = DbDateTime.ToDb(run.GracePeriodCutoffUtc),
        IsScanWindowClipped = run.IsScanWindowClipped ? 1 : 0,
        run.ScanWindowNotes,
        run.LastEvaluatedKey,
        IsResumedFromCheckpoint = run.IsResumedFromCheckpoint ? 1 : 0,
        run.ResumedFromKey,
        run.ResumeCount,
        run.SupersededByRunId,
        DifferencesTruncated = run.DifferencesTruncated ? 1 : 0,
        run.ObjectsCompared,
        run.MatchedCount,
        run.TotalDifferences,
        run.FilteredDifferencesCount,
        run.InFlightDifferencesCount,
        run.MissingInBucketBCount,
        run.MissingInBucketACount,
        run.SizeMismatchCount,
        run.ETagMismatchCount,
        run.ContentMismatchCount,
        run.SequenceGapCount,
        run.ContentCheckErrorCount,
        run.BucketAObjectsRead,
        run.BucketBObjectsRead,
        run.BucketABytesRead,
        run.BucketBBytesRead,
        run.BucketAExcludedObjects,
        run.BucketBExcludedObjects,
        run.DurationSeconds,
        run.ErrorMessage
    };

    public async Task CreateAsync(ScanRun run, CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var trans = await conn.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken).ConfigureAwait(false);

        // Every new run takes the next number of the deduplicated difference store (never reused, even after deletes).
        run.DiffSeq ??= await NextDiffSeqAsync(conn, trans, cancellationToken).ConfigureAwait(false);

        string sql = @"
            INSERT INTO ScanRuns (
                Id, JobId, JobName, StartTimeUtc, EndTimeUtc, Status, Mode,
                ReplicationGracePeriodMinutes, GracePeriodCutoffUtc, IsScanWindowClipped,
                ScanWindowNotes, LastEvaluatedKey, IsResumedFromCheckpoint, ResumedFromKey,
                ResumeCount, SupersededByRunId, DifferencesTruncated,
                ObjectsCompared, MatchedCount, TotalDifferences, FilteredDifferencesCount,
                InFlightDifferencesCount, MissingInBucketBCount, MissingInBucketACount,
                SizeMismatchCount, ETagMismatchCount, ContentMismatchCount, SequenceGapCount, ContentCheckErrorCount,
                BucketAObjectsRead, BucketBObjectsRead, BucketABytesRead, BucketBBytesRead,
                BucketAExcludedObjects, BucketBExcludedObjects,
                DurationSeconds, ErrorMessage
            ) VALUES (
                @Id, @JobId, @JobName, @StartTimeUtc, @EndTimeUtc, @Status, @Mode,
                @ReplicationGracePeriodMinutes, @GracePeriodCutoffUtc, @IsScanWindowClipped,
                @ScanWindowNotes, @LastEvaluatedKey, @IsResumedFromCheckpoint, @ResumedFromKey,
                @ResumeCount, @SupersededByRunId, @DifferencesTruncated,
                @ObjectsCompared, @MatchedCount, @TotalDifferences, @FilteredDifferencesCount,
                @InFlightDifferencesCount, @MissingInBucketBCount, @MissingInBucketACount,
                @SizeMismatchCount, @ETagMismatchCount, @ContentMismatchCount, @SequenceGapCount, @ContentCheckErrorCount,
                @BucketAObjectsRead, @BucketBObjectsRead, @BucketABytesRead, @BucketBBytesRead,
                @BucketAExcludedObjects, @BucketBExcludedObjects,
                @DurationSeconds, @ErrorMessage
            );
            UPDATE ScanRuns SET DiffSeq = @DiffSeq WHERE Id = @Id;
        ";

        var p = new DynamicParameters(BuildParams(run));
        p.Add("DiffSeq", run.DiffSeq);
        await conn.ExecuteAsync(new CommandDefinition(sql, p, transaction: trans, cancellationToken: cancellationToken)).ConfigureAwait(false);
        await trans.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    internal static async Task<long> NextDiffSeqAsync(System.Data.Common.DbConnection conn, System.Data.Common.DbTransaction trans, CancellationToken ct)
        => await conn.ExecuteScalarAsync<long>(new CommandDefinition(
            "INSERT INTO Sequences (Name, Value) VALUES ('DiffSeq', 1) ON CONFLICT(Name) DO UPDATE SET Value = Value + 1 RETURNING Value;",
            transaction: trans, cancellationToken: ct)).ConfigureAwait(false);

    // Shared SET list: counters plus the run metadata the engine sets at start (start time, grace window, resume info).
    private const string ProgressSetClause = @"
                Status = @Status,
                StartTimeUtc = @StartTimeUtc,
                ReplicationGracePeriodMinutes = @ReplicationGracePeriodMinutes,
                GracePeriodCutoffUtc = @GracePeriodCutoffUtc,
                IsScanWindowClipped = @IsScanWindowClipped,
                ScanWindowNotes = @ScanWindowNotes,
                IsResumedFromCheckpoint = @IsResumedFromCheckpoint,
                ResumedFromKey = @ResumedFromKey,
                ResumeCount = @ResumeCount,
                DifferencesTruncated = @DifferencesTruncated,
                LastEvaluatedKey = @LastEvaluatedKey,
                ObjectsCompared = @ObjectsCompared,
                MatchedCount = @MatchedCount,
                TotalDifferences = @TotalDifferences,
                FilteredDifferencesCount = @FilteredDifferencesCount,
                InFlightDifferencesCount = @InFlightDifferencesCount,
                MissingInBucketBCount = @MissingInBucketBCount,
                MissingInBucketACount = @MissingInBucketACount,
                SizeMismatchCount = @SizeMismatchCount,
                ETagMismatchCount = @ETagMismatchCount,
                ContentMismatchCount = @ContentMismatchCount,
                SequenceGapCount = @SequenceGapCount,
                ContentCheckErrorCount = @ContentCheckErrorCount,
                BucketAObjectsRead = @BucketAObjectsRead,
                BucketBObjectsRead = @BucketBObjectsRead,
                BucketABytesRead = @BucketABytesRead,
                BucketBBytesRead = @BucketBBytesRead,
                BucketAExcludedObjects = @BucketAExcludedObjects,
                BucketBExcludedObjects = @BucketBExcludedObjects,
                DurationSeconds = @DurationSeconds,
                ErrorMessage = @ErrorMessage";

    public async Task UpdateProgressAsync(ScanRun run, CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        string sql = $"UPDATE ScanRuns SET {ProgressSetClause} WHERE Id = @Id;";
        await conn.ExecuteAsync(new CommandDefinition(sql, BuildParams(run), cancellationToken: cancellationToken)).ConfigureAwait(false);
    }

    public async Task CompleteAsync(ScanRun run, CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        string sql = $"UPDATE ScanRuns SET EndTimeUtc = @EndTimeUtc, {ProgressSetClause} WHERE Id = @Id;";
        await conn.ExecuteAsync(new CommandDefinition(sql, BuildParams(run), cancellationToken: cancellationToken)).ConfigureAwait(false);
    }

    public async Task<ScanRun?> GetByIdAsync(string id, CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        string sql = "SELECT * FROM ScanRuns WHERE Id = @Id";
        var row = await conn.QuerySingleOrDefaultAsync(new CommandDefinition(sql, new { Id = id }, cancellationToken: cancellationToken)).ConfigureAwait(false);
        return row != null ? MapRowToScanRun(row) : null;
    }

    public Task<List<ScanRun>> GetRecentRunsAsync(int count = 50, string? jobId = null, CancellationToken cancellationToken = default)
        => QueryRecentAsync(AllRunColumns, count, jobId, cancellationToken);

    public Task<List<ScanRun>> GetRecentRunSummariesAsync(int count = 50, string? jobId = null, CancellationToken cancellationToken = default)
        => QueryRecentAsync(SummaryRunColumns, count, jobId, cancellationToken);

    // Explicit column lists (no SELECT *). The summary list leaves out the wide text columns.
    private const string SummaryRunColumns = @"Id, JobId, JobName, StartTimeUtc, EndTimeUtc, Status, Mode,
        ReplicationGracePeriodMinutes, GracePeriodCutoffUtc, IsScanWindowClipped, IsResumedFromCheckpoint,
        ResumeCount, SupersededByRunId, DifferencesTruncated, ObjectsCompared, MatchedCount, TotalDifferences,
        FilteredDifferencesCount, InFlightDifferencesCount, MissingInBucketBCount, MissingInBucketACount,
        SizeMismatchCount, ETagMismatchCount, ContentMismatchCount, SequenceGapCount, ContentCheckErrorCount, BucketAObjectsRead,
        BucketBObjectsRead, BucketABytesRead, BucketBBytesRead, BucketAExcludedObjects, BucketBExcludedObjects, DurationSeconds, ErrorMessage, DiffSeq";

    private const string AllRunColumns = SummaryRunColumns + ", ScanWindowNotes, LastEvaluatedKey, ResumedFromKey";

    private async Task<List<ScanRun>> QueryRecentAsync(string columns, int count, string? jobId, CancellationToken cancellationToken)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        string sql = string.IsNullOrWhiteSpace(jobId)
            ? $"SELECT {columns} FROM ScanRuns ORDER BY StartTimeUtc DESC LIMIT @Count"
            : $"SELECT {columns} FROM ScanRuns WHERE JobId = @JobId ORDER BY StartTimeUtc DESC LIMIT @Count";

        var rows = await conn.QueryAsync(new CommandDefinition(sql, new { Count = count, JobId = jobId }, cancellationToken: cancellationToken)).ConfigureAwait(false);
        var list = new List<ScanRun>();
        foreach (var r in rows)
        {
            list.Add(MapRowToScanRun(r));
        }
        return list;
    }

    public async Task<DateTime?> GetLatestStartTimeAsync(string jobId, CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        var value = await conn.ExecuteScalarAsync<string?>(new CommandDefinition(
            "SELECT StartTimeUtc FROM ScanRuns WHERE JobId = @JobId ORDER BY StartTimeUtc DESC LIMIT 1",
            new { JobId = jobId }, cancellationToken: cancellationToken)).ConfigureAwait(false);
        return string.IsNullOrEmpty(value) ? null : DbDateTime.Parse(value);
    }

    public async Task<List<ScanRun>> GetUnfinishedRunsAsync(CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        string sql = @"SELECT * FROM ScanRuns
                       WHERE Status IN (@Running, @Paused, @Interrupted) AND SupersededByRunId IS NULL
                       ORDER BY StartTimeUtc ASC";
        var p = new { Running = (int)RunStatus.Running, Paused = (int)RunStatus.Paused, Interrupted = (int)RunStatus.Interrupted };
        var rows = await conn.QueryAsync(new CommandDefinition(sql, p, cancellationToken: cancellationToken)).ConfigureAwait(false);
        var list = new List<ScanRun>();
        foreach (var r in rows)
        {
            list.Add(MapRowToScanRun(r));
        }
        return list;
    }

    public async Task<ScanRun?> ReopenForResumeAsync(string runId, CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        string sql = @"
            UPDATE ScanRuns SET
                Status = @Running,
                EndTimeUtc = NULL,
                ErrorMessage = NULL,
                IsResumedFromCheckpoint = 1,
                ResumedFromKey = CASE WHEN LastEvaluatedKey IS NOT NULL AND LastEvaluatedKey <> '' THEN LastEvaluatedKey ELSE ResumedFromKey END,
                ResumeCount = ResumeCount + 1
            WHERE Id = @Id
              AND SupersededByRunId IS NULL
              AND Status IN (@Running, @Paused, @Interrupted, @Failed);";
        var p = new
        {
            Id = runId,
            Running = (int)RunStatus.Running,
            Paused = (int)RunStatus.Paused,
            Interrupted = (int)RunStatus.Interrupted,
            Failed = (int)RunStatus.Failed
        };
        int rows = await conn.ExecuteAsync(new CommandDefinition(sql, p, cancellationToken: cancellationToken)).ConfigureAwait(false);
        if (rows == 0) return null;
        return await GetByIdAsync(runId, cancellationToken).ConfigureAwait(false);
    }

    public Task<int> PrepareResumeAsync(string runId, string? fromRunId, string lastEvaluatedKey, CancellationToken cancellationToken = default)
        => PrepareResumeAsync(runId, fromRunId, new[] { new PartitionRange { LastCompletedKey = lastEvaluatedKey ?? string.Empty } }, cancellationToken);

    public async Task<int> PrepareResumeAsync(string runId, string? fromRunId, IReadOnlyList<PartitionRange> ranges, CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var trans = await conn.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken).ConfigureAwait(false);

        if (!string.IsNullOrEmpty(fromRunId) && fromRunId != runId)
        {
            var old = await DifferenceStore.GetRunStorageAsync(conn, trans, fromRunId, cancellationToken).ConfigureAwait(false);
            if (old?.DiffSeq is long oldSeq)
            {
                // Deduplicated: the new run takes over the old run's place in the store; the superseded run keeps none.
                await conn.ExecuteAsync(new CommandDefinition(
                    "UPDATE ScanRuns SET DiffSeq = NULL WHERE Id = @Old; UPDATE ScanRuns SET DiffSeq = @Seq WHERE Id = @New;",
                    new { New = runId, Old = fromRunId, Seq = oldSeq }, transaction: trans, cancellationToken: cancellationToken)).ConfigureAwait(false);
            }
            else
            {
                // Legacy rows move to the new run, which then stays a legacy run as well.
                await conn.ExecuteAsync(new CommandDefinition(
                    "UPDATE RecordedDifferences SET ScanRunId = @New WHERE ScanRunId = @Old; UPDATE ScanRuns SET DiffSeq = NULL WHERE Id = @New;",
                    new { New = runId, Old = fromRunId }, transaction: trans, cancellationToken: cancellationToken)).ConfigureAwait(false);
            }
            await conn.ExecuteAsync(new CommandDefinition(
                "UPDATE ScanRuns SET SupersededByRunId = @New WHERE Id = @Old",
                new { New = runId, Old = fromRunId }, transaction: trans, cancellationToken: cancellationToken)).ConfigureAwait(false);
            await conn.ExecuteAsync(new CommandDefinition(
                "DELETE FROM Checkpoints WHERE ScanRunId = @Old",
                new { Old = fromRunId }, transaction: trans, cancellationToken: cancellationToken)).ConfigureAwait(false);
        }

        // SQLite's default BINARY collation compares UTF-8 bytes, i.e. the same order S3 lists keys in. Difference keys are
        // relative to the bucket prefix, like the range bounds.
        int deleted = 0;
        var storage = await DifferenceStore.GetRunStorageAsync(conn, trans, runId, cancellationToken).ConfigureAwait(false);
        foreach (var range in ranges)
        {
            if (range.Completed) continue;
            string? after = range.ResumeAfter;
            if (storage?.DiffSeq is long seq)
            {
                deleted += await DifferenceStore.RemoveRunAsync(conn, trans, storage.JobId, seq, after, range.Upper, cancellationToken).ConfigureAwait(false);
                continue;
            }
            string sql = "DELETE FROM RecordedDifferences WHERE ScanRunId = @RunId"
                + (after != null ? " AND Key > @After" : string.Empty)
                + (range.Upper != null ? " AND Key <= @Upper" : string.Empty);
            deleted += await conn.ExecuteAsync(new CommandDefinition(
                sql, new { RunId = runId, After = after, Upper = range.Upper }, transaction: trans, cancellationToken: cancellationToken)).ConfigureAwait(false);
        }

        await trans.CommitAsync(cancellationToken).ConfigureAwait(false);
        return deleted;
    }

    public async Task ResetRunDataAsync(string runId, CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var trans = await conn.BeginTransactionAsync(IsolationLevel.Serializable, cancellationToken).ConfigureAwait(false);
        var p = new { Id = runId };

        await conn.ExecuteAsync(new CommandDefinition("DELETE FROM RecordedDifferences WHERE ScanRunId = @Id", p, transaction: trans, cancellationToken: cancellationToken)).ConfigureAwait(false);
        var storage = await DifferenceStore.GetRunStorageAsync(conn, trans, runId, cancellationToken).ConfigureAwait(false);
        if (storage?.DiffSeq is long seq)
            await DifferenceStore.RemoveRunAsync(conn, trans, storage.JobId, seq, null, null, cancellationToken).ConfigureAwait(false);
        await conn.ExecuteAsync(new CommandDefinition("DELETE FROM BucketMetadataSnapshots WHERE ScanRunId = @Id", p, transaction: trans, cancellationToken: cancellationToken)).ConfigureAwait(false);
        await conn.ExecuteAsync(new CommandDefinition("DELETE FROM Checkpoints WHERE ScanRunId = @Id", p, transaction: trans, cancellationToken: cancellationToken)).ConfigureAwait(false);
        await conn.ExecuteAsync(new CommandDefinition(@"
            UPDATE ScanRuns SET
                LastEvaluatedKey = '', IsResumedFromCheckpoint = 0, ResumedFromKey = NULL, DifferencesTruncated = 0,
                ObjectsCompared = 0, MatchedCount = 0, TotalDifferences = 0, FilteredDifferencesCount = 0,
                InFlightDifferencesCount = 0, MissingInBucketBCount = 0, MissingInBucketACount = 0,
                SizeMismatchCount = 0, ETagMismatchCount = 0, ContentMismatchCount = 0, SequenceGapCount = 0, ContentCheckErrorCount = 0,
                BucketAObjectsRead = 0, BucketBObjectsRead = 0, BucketABytesRead = 0, BucketBBytesRead = 0, BucketAExcludedObjects = 0, BucketBExcludedObjects = 0,
                DurationSeconds = 0
            WHERE Id = @Id", p, transaction: trans, cancellationToken: cancellationToken)).ConfigureAwait(false);

        await trans.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task SaveMetadataSnapshotAsync(BucketMetadataSnapshot snapshot, CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        string sql = @"
            INSERT INTO BucketMetadataSnapshots (
                ScanRunId, BucketSide, BucketName, EndpointUrl, Region, Prefix,
                SnapshotTimeUtc, TotalObjects, TotalBytes, VersioningStatus,
                StorageClassesJson, OldestLastModifiedUtc, NewestLastModifiedUtc
            ) VALUES (
                @ScanRunId, @BucketSide, @BucketName, @EndpointUrl, @Region, @Prefix,
                @SnapshotTimeUtc, @TotalObjects, @TotalBytes, @VersioningStatus,
                @StorageClassesJson, @OldestLastModifiedUtc, @NewestLastModifiedUtc
            );
        ";

        var p = new
        {
            snapshot.ScanRunId,
            snapshot.BucketSide,
            snapshot.BucketName,
            snapshot.EndpointUrl,
            snapshot.Region,
            snapshot.Prefix,
            SnapshotTimeUtc = DbDateTime.ToDb(snapshot.SnapshotTimeUtc),
            snapshot.TotalObjects,
            snapshot.TotalBytes,
            snapshot.VersioningStatus,
            snapshot.StorageClassesJson,
            OldestLastModifiedUtc = DbDateTime.ToDb(snapshot.OldestLastModifiedUtc),
            NewestLastModifiedUtc = DbDateTime.ToDb(snapshot.NewestLastModifiedUtc)
        };

        await conn.ExecuteAsync(new CommandDefinition(sql, p, cancellationToken: cancellationToken)).ConfigureAwait(false);
    }

    public async Task<List<BucketMetadataSnapshot>> GetMetadataSnapshotsAsync(string scanRunId, CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        string sql = "SELECT * FROM BucketMetadataSnapshots WHERE ScanRunId = @ScanRunId ORDER BY BucketSide ASC";
        var rows = await conn.QueryAsync(new CommandDefinition(sql, new { ScanRunId = scanRunId }, cancellationToken: cancellationToken)).ConfigureAwait(false);
        var list = new List<BucketMetadataSnapshot>();
        foreach (var r in rows)
        {
            list.Add(new BucketMetadataSnapshot
            {
                Id = (long)r.Id,
                ScanRunId = (string)r.ScanRunId,
                BucketSide = (string)r.BucketSide,
                BucketName = (string)r.BucketName,
                EndpointUrl = (string)r.EndpointUrl,
                Region = (string)(r.Region ?? string.Empty),
                Prefix = (string)(r.Prefix ?? string.Empty),
                SnapshotTimeUtc = DbDateTime.Parse((object?)r.SnapshotTimeUtc),
                TotalObjects = (long)r.TotalObjects,
                TotalBytes = (long)r.TotalBytes,
                VersioningStatus = (string?)r.VersioningStatus,
                StorageClassesJson = (string)(r.StorageClassesJson ?? "{}"),
                OldestLastModifiedUtc = DbDateTime.ParseNullable((object?)r.OldestLastModifiedUtc),
                NewestLastModifiedUtc = DbDateTime.ParseNullable((object?)r.NewestLastModifiedUtc)
            });
        }
        return list;
    }

    public async Task SaveCheckpointAsync(ScanCheckpoint checkpoint, CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        checkpoint.LastUpdatedAtUtc = DateTime.UtcNow;
        string json = JsonSerializer.Serialize(checkpoint);
        string? planJson = checkpoint.Partitions is { Count: > 0 } plan ? JsonSerializer.Serialize(plan) : null;

        // One statement: the checkpoint and its partition plan are always written together.
        string sql = @"
            INSERT INTO Checkpoints (ScanRunId, JobId, CheckpointJson, PartitionPlanJson, LastUpdatedAtUtc)
            VALUES (@ScanRunId, @JobId, @CheckpointJson, @PartitionPlanJson, @LastUpdatedAtUtc)
            ON CONFLICT(ScanRunId) DO UPDATE SET
                CheckpointJson = excluded.CheckpointJson,
                PartitionPlanJson = excluded.PartitionPlanJson,
                LastUpdatedAtUtc = excluded.LastUpdatedAtUtc;
        ";

        var p = new
        {
            checkpoint.ScanRunId,
            checkpoint.JobId,
            CheckpointJson = json,
            PartitionPlanJson = planJson,
            LastUpdatedAtUtc = DbDateTime.ToDb(checkpoint.LastUpdatedAtUtc)
        };

        await conn.ExecuteAsync(new CommandDefinition(sql, p, cancellationToken: cancellationToken)).ConfigureAwait(false);
    }

    public async Task<ScanCheckpoint?> GetCheckpointAsync(string scanRunId, CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        string sql = "SELECT CheckpointJson, PartitionPlanJson FROM Checkpoints WHERE ScanRunId = @ScanRunId";
        var row = await conn.QuerySingleOrDefaultAsync<(string? Json, string? PlanJson)>(new CommandDefinition(sql, new { ScanRunId = scanRunId }, cancellationToken: cancellationToken)).ConfigureAwait(false);
        if (string.IsNullOrWhiteSpace(row.Json)) return null;

        var cp = JsonSerializer.Deserialize<ScanCheckpoint>(row.Json);
        if (cp != null)
        {
            cp.CreatedAtUtc = DbDateTime.ToUtc(cp.CreatedAtUtc);
            cp.LastUpdatedAtUtc = DbDateTime.ToUtc(cp.LastUpdatedAtUtc);
            // NULL plan = version 1 checkpoint (single key); the engine resumes it as one range after LastEvaluatedKey.
            if (!string.IsNullOrWhiteSpace(row.PlanJson))
                cp.Partitions = JsonSerializer.Deserialize<List<PartitionRange>>(row.PlanJson);
        }
        return cp;
    }

    public async Task DeleteCheckpointAsync(string scanRunId, CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        string sql = "DELETE FROM Checkpoints WHERE ScanRunId = @ScanRunId";
        await conn.ExecuteAsync(new CommandDefinition(sql, new { ScanRunId = scanRunId }, cancellationToken: cancellationToken)).ConfigureAwait(false);
    }

    private static ScanRun MapRowToScanRun(dynamic row)
    {
        // Rows may come from a narrower column list (summaries): absent columns keep the model defaults.
        var d = (IDictionary<string, object?>)row;
        string? Str(string name) => d.TryGetValue(name, out var v) && v is not null and not DBNull ? Convert.ToString(v, System.Globalization.CultureInfo.InvariantCulture) : null;
        long Num(string name) => d.TryGetValue(name, out var v) && v is not null and not DBNull ? Convert.ToInt64(v, System.Globalization.CultureInfo.InvariantCulture) : 0;
        object? Raw(string name) => d.TryGetValue(name, out var v) ? v : null;

        return new ScanRun
        {
            Id = Str("Id")!,
            JobId = Str("JobId")!,
            JobName = Str("JobName")!,
            StartTimeUtc = DbDateTime.Parse(Raw("StartTimeUtc")),
            EndTimeUtc = DbDateTime.ParseNullable(Raw("EndTimeUtc")),
            Status = (RunStatus)(int)Num("Status"),
            Mode = (ComparisonMode)(int)Num("Mode"),
            ReplicationGracePeriodMinutes = (int)Num("ReplicationGracePeriodMinutes"),
            GracePeriodCutoffUtc = DbDateTime.ParseNullable(Raw("GracePeriodCutoffUtc")),
            IsScanWindowClipped = Num("IsScanWindowClipped") == 1,
            ScanWindowNotes = Str("ScanWindowNotes") ?? string.Empty,
            LastEvaluatedKey = Str("LastEvaluatedKey") ?? string.Empty,
            IsResumedFromCheckpoint = Num("IsResumedFromCheckpoint") == 1,
            ResumedFromKey = Str("ResumedFromKey"),
            ResumeCount = (int)Num("ResumeCount"),
            SupersededByRunId = Str("SupersededByRunId"),
            DifferencesTruncated = Num("DifferencesTruncated") == 1,
            DiffSeq = Raw("DiffSeq") is { } seq and not DBNull ? Convert.ToInt64(seq, System.Globalization.CultureInfo.InvariantCulture) : null,
            ObjectsCompared = Num("ObjectsCompared"),
            MatchedCount = Num("MatchedCount"),
            TotalDifferences = Num("TotalDifferences"),
            FilteredDifferencesCount = Num("FilteredDifferencesCount"),
            InFlightDifferencesCount = Num("InFlightDifferencesCount"),
            MissingInBucketBCount = Num("MissingInBucketBCount"),
            MissingInBucketACount = Num("MissingInBucketACount"),
            SizeMismatchCount = Num("SizeMismatchCount"),
            ETagMismatchCount = Num("ETagMismatchCount"),
            ContentMismatchCount = Num("ContentMismatchCount"),
            SequenceGapCount = Num("SequenceGapCount"),
            ContentCheckErrorCount = Num("ContentCheckErrorCount"),
            BucketAObjectsRead = Num("BucketAObjectsRead"),
            BucketBObjectsRead = Num("BucketBObjectsRead"),
            BucketABytesRead = Num("BucketABytesRead"),
            BucketBBytesRead = Num("BucketBBytesRead"),
            BucketAExcludedObjects = Num("BucketAExcludedObjects"),
            BucketBExcludedObjects = Num("BucketBExcludedObjects"),
            DurationSeconds = d.TryGetValue("DurationSeconds", out var dur) && dur is not null and not DBNull ? Convert.ToDouble(dur, System.Globalization.CultureInfo.InvariantCulture) : 0,
            ErrorMessage = Str("ErrorMessage")
        };
    }
}
