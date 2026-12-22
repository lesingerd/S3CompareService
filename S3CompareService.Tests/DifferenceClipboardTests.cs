using S3CompareService.Core.Engine;
using S3CompareService.Core.Models;

namespace S3CompareService.Tests;

[TestClass]
public class DifferenceClipboardTests
{
    [TestMethod]
    public void Format_HasAHeader_AndOneTabSeparatedLinePerRow_InOrder()
    {
        var rows = new[]
        {
            new RecordedDifference { Key = "vm/a.bin", Type = DifferenceType.MissingInBucketB, BucketASize = 2048, BucketALastModified = new DateTime(2026, 12, 1, 8, 30, 0), Details = "only in A" },
            new RecordedDifference { Key = "vm/b\tc.bin", Type = DifferenceType.SizeMismatch, BucketASize = 1, BucketBSize = 2, IsWithinGracePeriod = true, Details = "line1\nline2" },
        };

        var lines = DifferenceClipboardFormatter.Format(rows).Split("\r\n", StringSplitOptions.RemoveEmptyEntries);

        Assert.AreEqual(3, lines.Length);
        Assert.AreEqual(DifferenceClipboardFormatter.Header, lines[0]);
        int columns = lines[0].Split('\t').Length;
        Assert.IsTrue(lines.All(l => l.Split('\t').Length == columns), "every row has the header's column count");
        StringAssert.StartsWith(lines[1], "CONFIRMED DISPARITY\t");
        StringAssert.Contains(lines[1], "\tvm/a.bin\t");
        StringAssert.Contains(lines[1], "2026-12-01 08:30:00");
        StringAssert.StartsWith(lines[2], "IN-FLIGHT REPLICATION\t");
        StringAssert.Contains(lines[2], "vm/b c.bin");
        StringAssert.EndsWith(lines[2], "line1 line2");
    }
}
