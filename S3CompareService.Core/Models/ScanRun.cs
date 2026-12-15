namespace S3CompareService.Core.Models;

public class ScanRun
{
    public string Id { get; set; } = Guid.NewGuid().ToString("N");
    public string JobId { get; set; } = string.Empty;
    public string JobName { get; set; } = string.Empty;

    public DateTime StartTimeUtc { get; set; } = DateTime.UtcNow;
    public DateTime? EndTimeUtc { get; set; }
    public RunStatus Status { get; set; } = RunStatus.Pending;
    public ComparisonMode Mode { get; set; } = ComparisonMode.ListingOnly;

    // Replication grace period & scan clipping
    public int ReplicationGracePeriodMinutes { get; set; } = 15;
    public DateTime? GracePeriodCutoffUtc { get; set; }
    public bool IsScanWindowClipped { get; set; }
    public string ScanWindowNotes { get; set; } = string.Empty;

    // Resumption & Checkpoint tracking
    public string LastEvaluatedKey { get; set; } = string.Empty;
    public bool IsResumedFromCheckpoint { get; set; }
    public string? ResumedFromKey { get; set; }

    /// <summary>Number of times this run was re-opened to resume from its checkpoint (resume-into-same-run).</summary>
    public int ResumeCount { get; set; }

    /// <summary>If set, a newer run took over this run's checkpoint and differences; it must not be recovered again.</summary>
    public string? SupersededByRunId { get; set; }

    /// <summary>
    /// True when the run hit <c>MaxRecordedDifferencesPerRun</c>: the counters below still count every difference, but
    /// only the first N were stored as rows, so the difference list and exports are incomplete.
    /// </summary>
    public bool DifferencesTruncated { get; set; }

    /// <summary>
    /// Position of this run in the deduplicated difference store (assigned when the run is created, never reused). Null for
    /// runs created before deduplication: their differences are stored one row per run, as before.
    /// </summary>
    public long? DiffSeq { get; set; }

    // Summary counts
    public long ObjectsCompared { get; set; }
    public long MatchedCount { get; set; }
    public long TotalDifferences { get; set; } // Raw total
    public long FilteredDifferencesCount { get; set; } // Confirmed disparities (excluding grace period)
    public long InFlightDifferencesCount { get; set; } // In-flight replication (within grace period)

    public long MissingInBucketBCount { get; set; }
    public long MissingInBucketACount { get; set; }
    public long SizeMismatchCount { get; set; }
    public long ETagMismatchCount { get; set; }
    public long ContentMismatchCount { get; set; }
    public long SequenceGapCount { get; set; }
    public long ContentCheckErrorCount { get; set; }

    public long BucketAObjectsRead { get; set; }
    public long BucketBObjectsRead { get; set; }
    public long BucketABytesRead { get; set; }
    public long BucketBBytesRead { get; set; }

    /// <summary>Objects left out by the job's exclusion patterns on each side (not counted, compared or exported).</summary>
    public long BucketAExcludedObjects { get; set; }
    public long BucketBExcludedObjects { get; set; }

    public double DurationSeconds { get; set; }
    public string? ErrorMessage { get; set; }

    public TimeSpan Duration => TimeSpan.FromSeconds(DurationSeconds);
    public string FormattedDuration => Duration.ToString(@"hh\:mm\:ss");
    public double ItemsPerSecond => DurationSeconds > 0 ? ObjectsCompared / DurationSeconds : 0;
}
