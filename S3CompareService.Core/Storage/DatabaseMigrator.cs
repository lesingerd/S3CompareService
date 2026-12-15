using Dapper;

namespace S3CompareService.Core.Storage;

public class DatabaseMigrator
{
    private readonly SqliteConnectionFactory _factory;

    public DatabaseMigrator(SqliteConnectionFactory factory)
    {
        _factory = factory;
    }

    /// <summary>Latest schema version. Bump and add a step in <see cref="ApplyStepAsync"/> for every schema change.</summary>
    public const int LatestVersion = 6;

    private const string DedupSql = @"
            CREATE TABLE IF NOT EXISTS Sequences (
                Name TEXT PRIMARY KEY,
                Value INTEGER NOT NULL
            );

            CREATE INDEX IF NOT EXISTS IX_ScanRuns_JobId_DiffSeq ON ScanRuns (JobId, DiffSeq);

            CREATE TABLE IF NOT EXISTS DifferenceRecords (
                Id INTEGER PRIMARY KEY AUTOINCREMENT,
                JobId TEXT NOT NULL,
                FirstSeq INTEGER NOT NULL,
                LastSeq INTEGER NOT NULL,
                FirstScanRunId TEXT NOT NULL,
                Key TEXT NOT NULL,
                Type INTEGER NOT NULL,
                Details TEXT,
                BucketASize INTEGER,
                BucketBSize INTEGER,
                BucketAETag TEXT,
                BucketBETag TEXT,
                BucketALastModified TEXT,
                BucketBLastModified TEXT,
                BucketAStorageClass TEXT,
                BucketBStorageClass TEXT,
                DetectedAtUtc TEXT NOT NULL,
                IsWithinGracePeriod INTEGER NOT NULL DEFAULT 0,
                GracePeriodCutoffUtc TEXT
            );

            CREATE INDEX IF NOT EXISTS IX_DiffRec_Key ON DifferenceRecords (JobId, Key, FirstSeq, LastSeq);
            CREATE INDEX IF NOT EXISTS IX_DiffRec_Grace ON DifferenceRecords (JobId, IsWithinGracePeriod, Key, FirstSeq, LastSeq);
            CREATE INDEX IF NOT EXISTS IX_DiffRec_Type ON DifferenceRecords (JobId, Type, Key, FirstSeq, LastSeq, IsWithinGracePeriod);
            CREATE INDEX IF NOT EXISTS IX_DiffRec_Seq ON DifferenceRecords (JobId, FirstSeq, LastSeq);
";

    public async Task MigrateAsync(CancellationToken cancellationToken = default)
    {
        await using var conn = await _factory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);

        // Serializable => BEGIN IMMEDIATE: concurrent migrators (UI + service) queue on the write lock
        // (busy_timeout) and the second one re-reads user_version inside the lock, so no ALTER TABLE races.
        await using var trans = await conn.BeginTransactionAsync(System.Data.IsolationLevel.Serializable, cancellationToken).ConfigureAwait(false);

        int version = await conn.ExecuteScalarAsync<int>(new CommandDefinition("PRAGMA user_version;", transaction: trans, cancellationToken: cancellationToken)).ConfigureAwait(false);

        for (int target = version + 1; target <= LatestVersion; target++)
        {
            await ApplyStepAsync(conn, trans, target, cancellationToken).ConfigureAwait(false);
        }

        if (version < LatestVersion)
        {
            await conn.ExecuteAsync(new CommandDefinition($"PRAGMA user_version = {LatestVersion};", transaction: trans, cancellationToken: cancellationToken)).ConfigureAwait(false);
        }

        await trans.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task ApplyStepAsync(System.Data.IDbConnection conn, System.Data.IDbTransaction trans, int version, CancellationToken ct)
    {
        switch (version)
        {
            case 1:
                // Baseline. Every statement is idempotent, so pre-versioning databases (user_version 0 with
                // existing tables) simply pass through it.
                await conn.ExecuteAsync(new CommandDefinition(BaselineSql, transaction: trans, cancellationToken: ct)).ConfigureAwait(false);
                await AddColumnIfMissingAsync(conn, trans, "Jobs", "AlertConfig_Json", "TEXT", ct).ConfigureAwait(false);
                break;
            case 2:
                await AddColumnIfMissingAsync(conn, trans, "ScanRuns", "SupersededByRunId", "TEXT", ct).ConfigureAwait(false);
                await AddColumnIfMissingAsync(conn, trans, "ScanRuns", "ResumeCount", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
                await conn.ExecuteAsync(new CommandDefinition("CREATE INDEX IF NOT EXISTS IX_Differences_ScanRun_Key ON RecordedDifferences (ScanRunId, Key);", transaction: trans, cancellationToken: ct)).ConfigureAwait(false);
                break;
            case 3:
                // Long-run hardening. The scheduler and the IdleMon collector read "newest runs of one job" every few
                // seconds/minutes: the composite index serves WHERE JobId = ? ORDER BY StartTimeUtc DESC LIMIT n without a
                // sort and makes IX_ScanRuns_JobId (a prefix of it) redundant.
                await conn.ExecuteAsync(new CommandDefinition("CREATE INDEX IF NOT EXISTS IX_ScanRuns_JobId_StartTimeUtc ON ScanRuns (JobId, StartTimeUtc DESC);", transaction: trans, cancellationToken: ct)).ConfigureAwait(false);
                await conn.ExecuteAsync(new CommandDefinition("DROP INDEX IF EXISTS IX_ScanRuns_JobId;", transaction: trans, cancellationToken: ct)).ConfigureAwait(false);
                // Set when a run hit the recorded-differences cap (counters stay exact, rows stop at the cap).
                await AddColumnIfMissingAsync(conn, trans, "ScanRuns", "DifferencesTruncated", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
                break;
            case 4:
                // Parallel scanning. The partition plan of a checkpoint (key ranges with per-range progress) is stored as JSON
                // next to the checkpoint JSON; NULL means a version 1 (single key) checkpoint. Jobs get optional throughput
                // overrides (JobPerformanceSettings as JSON; NULL = service defaults).
                await AddColumnIfMissingAsync(conn, trans, "Checkpoints", "PartitionPlanJson", "TEXT", ct).ConfigureAwait(false);
                await AddColumnIfMissingAsync(conn, trans, "Jobs", "Performance_Json", "TEXT", ct).ConfigureAwait(false);
                // Full Data mode: objects whose content could not be read (DifferenceType.ContentCheckError).
                await AddColumnIfMissingAsync(conn, trans, "ScanRuns", "ContentCheckErrorCount", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
                // Exports and per-range resume clean-up read differences by (ScanRunId, Key); version 2 created this index,
                // repeated here so a database that lost it still gets it.
                await conn.ExecuteAsync(new CommandDefinition("CREATE INDEX IF NOT EXISTS IX_Differences_ScanRun_Key ON RecordedDifferences (ScanRunId, Key);", transaction: trans, cancellationToken: ct)).ConfigureAwait(false);
                break;
            case 5:
                // Deduplicated difference storage. A run gets a DiffSeq (from a counter that never goes back, so a number is
                // never reused after a run is deleted). A DifferenceRecords row belongs to every run of its job whose DiffSeq is
                // in [FirstSeq, LastSeq]; a repeat scan that finds the same difference only raises LastSeq instead of adding a
                // row. Runs with DiffSeq NULL (all runs from before this version) keep using RecordedDifferences unchanged, so no
                // existing data is converted. The indexes carry FirstSeq/LastSeq so that paging and counting one run never
                // reads the wide rows.
                await AddColumnIfMissingAsync(conn, trans, "ScanRuns", "DiffSeq", "INTEGER", ct).ConfigureAwait(false);
                await conn.ExecuteAsync(new CommandDefinition(DedupSql, transaction: trans, cancellationToken: ct)).ConfigureAwait(false);
                break;
            case 6:
                // Objects left out of a run by the job's per-side exclusion patterns (S3BucketConfig.ExcludePatterns).
                await AddColumnIfMissingAsync(conn, trans, "ScanRuns", "BucketAExcludedObjects", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
                await AddColumnIfMissingAsync(conn, trans, "ScanRuns", "BucketBExcludedObjects", "INTEGER NOT NULL DEFAULT 0", ct).ConfigureAwait(false);
                break;
            default:
                throw new InvalidOperationException($"No migration defined for schema version {version}.");
        }
    }

    private static async Task AddColumnIfMissingAsync(System.Data.IDbConnection conn, System.Data.IDbTransaction trans, string table, string column, string definition, CancellationToken ct)
    {
        var columns = (await conn.QueryAsync<string>(
            new CommandDefinition($"SELECT name FROM pragma_table_info('{table}')", transaction: trans, cancellationToken: ct)
        ).ConfigureAwait(false)).ToList();

        if (!columns.Contains(column, StringComparer.OrdinalIgnoreCase))
        {
            await conn.ExecuteAsync(
                new CommandDefinition($"ALTER TABLE {table} ADD COLUMN {column} {definition};", transaction: trans, cancellationToken: ct)
            ).ConfigureAwait(false);
        }
    }

    private const string BaselineSql = @"
            -- Jobs Table
            CREATE TABLE IF NOT EXISTS Jobs (
                Id TEXT PRIMARY KEY,
                Name TEXT NOT NULL,
                Description TEXT,
                BucketA_Json TEXT NOT NULL,
                BucketB_Json TEXT NOT NULL,
                Mode INTEGER NOT NULL DEFAULT 0,
                ScheduleType INTEGER NOT NULL DEFAULT 0,
                IntervalMinutes INTEGER NOT NULL DEFAULT 60,
                CronExpression TEXT,
                IsEnabled INTEGER NOT NULL DEFAULT 1,
                ReplicationGracePeriodMinutes INTEGER NOT NULL DEFAULT 15,
                DetectSequenceGaps INTEGER NOT NULL DEFAULT 1,
                MaxSequenceGapThreshold INTEGER NOT NULL DEFAULT 25,
                AlertConfig_Json TEXT,
                CreatedAtUtc TEXT NOT NULL,
                UpdatedAtUtc TEXT NOT NULL,
                LastRunTimeUtc TEXT,
                NextRunTimeUtc TEXT,
                LastRunStatus INTEGER
            );

            -- ScanRuns Table
            CREATE TABLE IF NOT EXISTS ScanRuns (
                Id TEXT PRIMARY KEY,
                JobId TEXT NOT NULL,
                JobName TEXT NOT NULL,
                StartTimeUtc TEXT NOT NULL,
                EndTimeUtc TEXT,
                Status INTEGER NOT NULL DEFAULT 0,
                Mode INTEGER NOT NULL DEFAULT 0,
                ReplicationGracePeriodMinutes INTEGER NOT NULL DEFAULT 15,
                GracePeriodCutoffUtc TEXT,
                IsScanWindowClipped INTEGER NOT NULL DEFAULT 0,
                ScanWindowNotes TEXT,
                LastEvaluatedKey TEXT,
                IsResumedFromCheckpoint INTEGER NOT NULL DEFAULT 0,
                ResumedFromKey TEXT,
                ObjectsCompared INTEGER NOT NULL DEFAULT 0,
                MatchedCount INTEGER NOT NULL DEFAULT 0,
                TotalDifferences INTEGER NOT NULL DEFAULT 0,
                FilteredDifferencesCount INTEGER NOT NULL DEFAULT 0,
                InFlightDifferencesCount INTEGER NOT NULL DEFAULT 0,
                MissingInBucketBCount INTEGER NOT NULL DEFAULT 0,
                MissingInBucketACount INTEGER NOT NULL DEFAULT 0,
                SizeMismatchCount INTEGER NOT NULL DEFAULT 0,
                ETagMismatchCount INTEGER NOT NULL DEFAULT 0,
                ContentMismatchCount INTEGER NOT NULL DEFAULT 0,
                SequenceGapCount INTEGER NOT NULL DEFAULT 0,
                BucketAObjectsRead INTEGER NOT NULL DEFAULT 0,
                BucketBObjectsRead INTEGER NOT NULL DEFAULT 0,
                BucketABytesRead INTEGER NOT NULL DEFAULT 0,
                BucketBBytesRead INTEGER NOT NULL DEFAULT 0,
                DurationSeconds REAL NOT NULL DEFAULT 0,
                ErrorMessage TEXT
            );

            CREATE INDEX IF NOT EXISTS IX_ScanRuns_JobId ON ScanRuns (JobId);
            CREATE INDEX IF NOT EXISTS IX_ScanRuns_StartTimeUtc ON ScanRuns (StartTimeUtc DESC);
            CREATE INDEX IF NOT EXISTS IX_ScanRuns_Status ON ScanRuns (Status);

            -- RecordedDifferences Table
            CREATE TABLE IF NOT EXISTS RecordedDifferences (
                Id INTEGER PRIMARY KEY AUTOINCREMENT,
                ScanRunId TEXT NOT NULL,
                Key TEXT NOT NULL,
                Type INTEGER NOT NULL,
                Details TEXT,
                BucketASize INTEGER,
                BucketBSize INTEGER,
                BucketAETag TEXT,
                BucketBETag TEXT,
                BucketALastModified TEXT,
                BucketBLastModified TEXT,
                BucketAStorageClass TEXT,
                BucketBStorageClass TEXT,
                DetectedAtUtc TEXT NOT NULL,
                IsWithinGracePeriod INTEGER NOT NULL DEFAULT 0,
                GracePeriodCutoffUtc TEXT
            );

            CREATE INDEX IF NOT EXISTS IX_Differences_ScanRunId ON RecordedDifferences (ScanRunId);
            CREATE INDEX IF NOT EXISTS IX_Differences_ScanRun_Grace ON RecordedDifferences (ScanRunId, IsWithinGracePeriod);
            CREATE INDEX IF NOT EXISTS IX_Differences_ScanRun_Type ON RecordedDifferences (ScanRunId, Type);
            CREATE INDEX IF NOT EXISTS IX_Differences_Key ON RecordedDifferences (Key);

            -- BucketMetadataSnapshots Table
            CREATE TABLE IF NOT EXISTS BucketMetadataSnapshots (
                Id INTEGER PRIMARY KEY AUTOINCREMENT,
                ScanRunId TEXT NOT NULL,
                BucketSide TEXT NOT NULL,
                BucketName TEXT NOT NULL,
                EndpointUrl TEXT NOT NULL,
                Region TEXT,
                Prefix TEXT,
                SnapshotTimeUtc TEXT NOT NULL,
                TotalObjects INTEGER NOT NULL DEFAULT 0,
                TotalBytes INTEGER NOT NULL DEFAULT 0,
                VersioningStatus TEXT,
                StorageClassesJson TEXT,
                OldestLastModifiedUtc TEXT,
                NewestLastModifiedUtc TEXT
            );

            CREATE INDEX IF NOT EXISTS IX_MetadataSnapshots_ScanRunId ON BucketMetadataSnapshots (ScanRunId);

            -- Checkpoints Table (for crash recovery)
            CREATE TABLE IF NOT EXISTS Checkpoints (
                ScanRunId TEXT PRIMARY KEY,
                JobId TEXT NOT NULL,
                CheckpointJson TEXT NOT NULL,
                LastUpdatedAtUtc TEXT NOT NULL
            );

            -- ServiceAuditLogs Table
            CREATE TABLE IF NOT EXISTS ServiceAuditLogs (
                Id INTEGER PRIMARY KEY AUTOINCREMENT,
                TimestampUtc TEXT NOT NULL,
                Level TEXT NOT NULL,
                Category TEXT NOT NULL,
                Message TEXT NOT NULL,
                Details TEXT,
                ScanRunId TEXT,
                JobId TEXT
            );

            CREATE INDEX IF NOT EXISTS IX_AuditLogs_Timestamp ON ServiceAuditLogs (TimestampUtc DESC);
            CREATE INDEX IF NOT EXISTS IX_AuditLogs_Level ON ServiceAuditLogs (Level);
        ";
}
