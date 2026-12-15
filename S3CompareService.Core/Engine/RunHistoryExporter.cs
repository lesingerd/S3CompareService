using System.Globalization;
using System.Text;
using S3CompareService.Core.Models;

namespace S3CompareService.Core.Engine;

/// <summary>
/// The scan-run history as CSV: one row per run with its timing, outcome and counts, no difference rows. Used by the UI's
/// "Export History" on the Audit Runs &amp; History tab.
/// </summary>
public static class RunHistoryExporter
{
    public const string Header =
        "Run Id,Job Id,Job Name,Status,Mode,Start (UTC),End (UTC),Duration,Duration Seconds,Objects Evaluated,Matched," +
        "Raw Differences,Confirmed Disparities,In-Flight Lag,Missing In B,Missing In A,Size Mismatches,ETag Mismatches," +
        "Content Mismatches,Sequence Gaps,Content Check Errors,Bucket A Objects,Bucket B Objects,Bucket A Bytes,Bucket B Bytes,Bucket A Excluded,Bucket B Excluded," +
        "Objects Per Second,Grace Period Minutes,Grace Cutoff (UTC),Resumed,Resume Count,Differences Truncated,Error,Notes";

    public static string ToCsv(IEnumerable<ScanRun> runs)
    {
        var sb = new StringBuilder();
        sb.AppendLine(Header);
        foreach (var r in runs) sb.AppendLine(Row(r));
        return sb.ToString();
    }

    public static string Row(ScanRun r)
    {
        static string E(string? v) => ReportExporter.EscapeCsv(v);
        static string T(DateTime? t) => t.HasValue ? t.Value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) : string.Empty;
        static string N(long v) => v.ToString(CultureInfo.InvariantCulture);
        return string.Join(",",
            E(r.Id), E(r.JobId), E(r.JobName), r.Status, r.Mode, T(r.StartTimeUtc), T(r.EndTimeUtc), r.FormattedDuration,
            r.DurationSeconds.ToString("0.###", CultureInfo.InvariantCulture),
            N(r.ObjectsCompared), N(r.MatchedCount), N(r.TotalDifferences), N(r.FilteredDifferencesCount), N(r.InFlightDifferencesCount),
            N(r.MissingInBucketBCount), N(r.MissingInBucketACount), N(r.SizeMismatchCount), N(r.ETagMismatchCount),
            N(r.ContentMismatchCount), N(r.SequenceGapCount), N(r.ContentCheckErrorCount),
            N(r.BucketAObjectsRead), N(r.BucketBObjectsRead), N(r.BucketABytesRead), N(r.BucketBBytesRead), N(r.BucketAExcludedObjects), N(r.BucketBExcludedObjects),
            r.ItemsPerSecond.ToString("0", CultureInfo.InvariantCulture), r.ReplicationGracePeriodMinutes.ToString(CultureInfo.InvariantCulture),
            T(r.GracePeriodCutoffUtc), r.IsResumedFromCheckpoint ? "Yes" : "No", r.ResumeCount.ToString(CultureInfo.InvariantCulture),
            r.DifferencesTruncated ? "Yes" : "No", E(r.ErrorMessage), E(r.ScanWindowNotes));
    }
}
