using System.Text;
using S3CompareService.Core.Engine;
using S3CompareService.Core.Models;

namespace S3CompareService.Tests;

[TestClass]
public class CsvHeaderTests
{
    private static async IAsyncEnumerable<RecordedDifference> None()
    {
        await Task.CompletedTask;
        yield break;
    }

    /// <summary>Splits one CSV line into fields the way a spreadsheet does (commas outside quotes separate fields).</summary>
    private static List<string> Fields(string line)
    {
        var fields = new List<string>();
        var sb = new StringBuilder();
        bool quoted = false;
        for (int i = 0; i < line.Length; i++)
        {
            char c = line[i];
            if (quoted)
            {
                if (c == '"' && i + 1 < line.Length && line[i + 1] == '"') { sb.Append('"'); i++; }
                else if (c == '"') quoted = false;
                else sb.Append(c);
            }
            else if (c == '"') quoted = true;
            else if (c == ',') { fields.Add(sb.ToString()); sb.Clear(); }
            else sb.Append(c);
        }
        fields.Add(sb.ToString());
        return fields;
    }

    [TestMethod]
    public async Task HeaderLines_StayInOneCell_EvenWithThousandsSeparators()
    {
        var run = new ScanRun
        {
            JobName = "VM Buckets, east", ObjectsCompared = 5_931_836, MatchedCount = 5_917_157, TotalDifferences = 14_679,
            FilteredDifferencesCount = 14_679, MissingInBucketBCount = 312, MissingInBucketACount = 14_367, ScanWindowNotes = "a, b"
        };
        using var ms = new MemoryStream();
        await ReportExporter.ExportToCsvStreamAsync(ms, run, None(), viewFilterDescription: "MissingInBucketA; confirmed disparities only; no key search");
        var header = Encoding.UTF8.GetString(ms.ToArray()).Split("\r\n").Select(l => l.TrimEnd('\n', '\r')).TakeWhile(l => l.Length > 0).ToList();

        Assert.IsTrue(header.Count > 10);
        foreach (var line in header)
        {
            var cells = Fields(line);
            Assert.AreEqual(1, cells.Count, $"one cell: {line}");
            StringAssert.StartsWith(cells[0], "#");
        }

        var values = header.Select(l => Fields(l)[0]).ToList();
        CollectionAssert.Contains(values, $"# Objects Evaluated       : {5_931_836:N0}");
        CollectionAssert.Contains(values, $"# Total Raw Differences   : {14_679:N0}");
        Assert.IsTrue(values.Any(v => v.StartsWith("# Breakdown") && v.Contains($"MissingInA={14_367:N0}")));
        Assert.IsTrue(values.Any(v => v.Contains("VM Buckets, east")));
    }
}
