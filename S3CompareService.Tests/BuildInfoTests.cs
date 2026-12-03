using System.Net;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc.Testing;
using S3CompareService.Core;

namespace S3CompareService.Tests;

[TestClass]
public class BuildInfoTests
{
    [TestMethod]
    public void Version_IsStampedWithTheCommitAndBuildTime()
    {
        var b = BuildInfo.For(typeof(BuildInfo).Assembly);
        StringAssert.Matches(b.Version, new System.Text.RegularExpressions.Regex(@"^1\.\d+\.\d+$"));
        Assert.AreNotEqual("unknown", b.Commit, "git commit stamped by Directory.Build.props");
        Assert.AreNotEqual("unknown", b.BuildTimeUtc);
    }

    [TestMethod]
    public void Changelog_IsEmbedded_AndHasASectionForTheCurrentVersion()
    {
        var b = BuildInfo.For(typeof(BuildInfo).Assembly);
        Assert.IsTrue(Changelog.Entries.Count > 5);
        Assert.AreEqual(b.Version, Changelog.Entries[0].Version, "newest section first, and it is the version being built (bump both together)");
        Assert.IsFalse(string.IsNullOrWhiteSpace(Changelog.For(b.Version)!.Changes));
    }

    [TestMethod]
    public void Changelog_Parse_SplitsSections()
    {
        var e = Changelog.Parse("# Changelog\nintro\n\n## 1.2.0 - 2026-01-02\n- b\n- c\n\n## 1.1.0 - 2026-01-01\n- a\n");
        Assert.AreEqual(2, e.Count);
        Assert.AreEqual("1.2.0", e[0].Version);
        Assert.AreEqual("2026-01-02", e[0].Date);
        Assert.AreEqual("- b\n- c", e[0].Changes);
        Assert.AreEqual("- a", e[1].Changes);
    }
}
