using System.Globalization;
using System.Text;
using S3CompareService.Core.Models;

namespace S3CompareService.Core.Engine;

/// <summary>
/// The Disparity Explorer's selected rows as tab-separated text with a header line, the same columns as the grid, so
/// they paste straight into Excel or a ticket. Tabs and line breaks inside values become spaces.
/// </summary>
public static class DifferenceClipboardFormatter
{
    public const string Header =
        "Replication Tag\tDifference Type\tObject Key\tBucket A Size\tBucket B Size\tBucket A Modified (UTC)\tBucket B Modified (UTC)\tDetails";

    public static string Format(IEnumerable<RecordedDifference> rows)
    {
        var sb = new StringBuilder();
        sb.Append(Header).Append("\r\n");
        foreach (var d in rows)
        {
            sb.Append(string.Join("\t",
                d.IsWithinGracePeriod ? "IN-FLIGHT REPLICATION" : "CONFIRMED DISPARITY",
                Clean(d.TypeDisplay), Clean(d.Key), d.BucketASizeDisplay, d.BucketBSizeDisplay,
                Time(d.BucketALastModified), Time(d.BucketBLastModified), Clean(d.Details))).Append("\r\n");
        }
        return sb.ToString();
    }

    private static string Time(DateTime? t) => t.HasValue ? t.Value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) : string.Empty;

    private static string Clean(string? s) => string.IsNullOrEmpty(s) ? string.Empty : s.Replace('\t', ' ').Replace('\r', ' ').Replace('\n', ' ');
}
