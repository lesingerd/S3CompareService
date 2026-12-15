using S3CompareService.Core.Engine;
using S3CompareService.Core.Models;

namespace S3CompareService.Tests;

[TestClass]
public class RunHistoryExportTests
{
    [TestMethod]
    public void Csv_HasOneRowPerRun_WithItsCounts_AndNoDifferenceRows()
    {
        var runs = new[]
        {
            new ScanRun
            {
                Id = "r2", JobId = "j1", JobName = "VM Buckets", Status = RunStatus.Completed,
                StartTimeUtc = new DateTime(2026, 12, 3, 5, 10, 7, DateTimeKind.Utc), EndTimeUtc = new DateTime(2026, 12, 3, 5, 47, 54, DateTimeKind.Utc),
                DurationSeconds = 2267, ObjectsCompared = 5947194, MatchedCount = 5932509, TotalDifferences = 14685, FilteredDifferencesCount = 14685,
                MissingInBucketACount = 14049, ReplicationGracePeriodMinutes = 30, ScanWindowNotes = "Replication lag grace window active, \"30 min\""
            },
            new ScanRun
            {
                Id = "r1", JobId = "j1", JobName = "VM Buckets", Status = RunStatus.Failed,
                StartTimeUtc = new DateTime(2026, 12, 3, 4, 30, 5, DateTimeKind.Utc), ErrorMessage = "=connection reset"
            }
        };

        var lines = RunHistoryExporter.ToCsv(runs).TrimEnd().Split(Environment.NewLine);

        Assert.AreEqual(3, lines.Length);
        Assert.AreEqual(RunHistoryExporter.Header, lines[0]);
        int columns = lines[0].Split(',').Length;
        StringAssert.StartsWith(lines[1], "\"r2\",\"j1\",\"VM Buckets\",Completed,ListingOnly,2026-12-03 05:10:07,2026-12-03 05:47:54,00:37:47,2267,5947194,5932509,14685,14685,");
        StringAssert.Contains(lines[1], ",14049,");
        StringAssert.EndsWith(lines[1], "\"Replication lag grace window active, \"\"30 min\"\"\"");
        StringAssert.Contains(lines[2], ",Failed,");
        StringAssert.Contains(lines[2], "\"'=connection reset\"", "a value starting with = is defused for spreadsheets");
        Assert.AreEqual(35, columns);
    }
}
