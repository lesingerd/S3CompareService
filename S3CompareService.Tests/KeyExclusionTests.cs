using S3CompareService.Core.Engine;
using S3CompareService.Core.Models;
using S3CompareService.Core.Storage;

namespace S3CompareService.Tests;

[TestClass]
public class KeyExclusionFilterTests
{
    [TestMethod]
    public void NoPatterns_IsNoFilter()
    {
        Assert.IsNull(KeyExclusionFilter.Parse(null));
        Assert.IsNull(KeyExclusionFilter.Parse(""));
        Assert.IsNull(KeyExclusionFilter.Parse(" \r\n ; \n"));
    }

    [TestMethod]
    public void PlainPattern_ExcludesKeysContainingIt_IgnoringCase()
    {
        var f = KeyExclusionFilter.Parse("manifest")!;
        Assert.IsTrue(f.IsExcluded("vm/2026/manifest.json"));
        Assert.IsTrue(f.IsExcluded("vm/MANIFEST-0001"));
        Assert.IsFalse(f.IsExcluded("vm/2026/data.bin"));
    }

    [TestMethod]
    public void WildcardPattern_MustMatchTheWholeKey()
    {
        var f = KeyExclusionFilter.Parse("*/manifest.json\n*.tmp\nlogs/??.log")!;
        Assert.IsTrue(f.IsExcluded("a/b/manifest.json"));
        Assert.IsFalse(f.IsExcluded("a/b/manifest.json.bak"), "a wildcard pattern is anchored at both ends");
        Assert.IsTrue(f.IsExcluded("x/y.TMP"));
        Assert.IsTrue(f.IsExcluded("logs/01.log"));
        Assert.IsFalse(f.IsExcluded("logs/001.log"));
        Assert.IsFalse(f.IsExcluded("manifest.json"), "'*/' needs at least a folder before it");
    }

    [TestMethod]
    public void Patterns_SplitOnLinesAndSemicolons_TrimmedAndDeduplicated()
    {
        var f = KeyExclusionFilter.Parse(" manifest ;\r\n*.tmp\n\nMANIFEST")!;
        CollectionAssert.AreEqual(new[] { "manifest", "*.tmp" }, f.Patterns.ToArray());
        Assert.AreEqual("'manifest', '*.tmp'", f.Describe());
    }

    [TestMethod]
    public void Validate_RejectsAPatternThatMatchesEverything()
    {
        Assert.IsNull(KeyExclusionFilter.Validate("manifest\n*.tmp"));
        Assert.IsNull(KeyExclusionFilter.Validate(null));
        StringAssert.Contains(KeyExclusionFilter.Validate("manifest\n*")!, "every object");
        Assert.IsNotNull(KeyExclusionFilter.Validate("**"));
    }

    [TestMethod]
    public void SpecialCharacters_AreLiteral()
    {
        var f = KeyExclusionFilter.Parse("a+b(1).json\n*[x].log")!;
        Assert.IsTrue(f.IsExcluded("dir/a+b(1).json"));
        Assert.IsTrue(f.IsExcluded("dir/[x].log"));
        Assert.IsFalse(f.IsExcluded("dir/x.log"));
    }
}

[TestClass]
public class KeyExclusionScanTests
{
    private string _db = string.Empty;
    private ScanRunRepository _runRepo = null!;
    private DifferenceRepository _diffRepo = null!;

    [TestInitialize]
    public async Task Setup()
    {
        _db = Path.Combine(Path.GetTempPath(), $"s3excl_{Guid.NewGuid():N}.db");
        var factory = new SqliteConnectionFactory($"Data Source={_db};Mode=ReadWriteCreate;");
        await new DatabaseMigrator(factory).MigrateAsync();
        _runRepo = new ScanRunRepository(factory);
        _diffRepo = new DifferenceRepository(factory);
    }

    [TestCleanup]
    public void Cleanup()
    {
        foreach (var f in new[] { _db, _db + "-shm", _db + "-wal" })
            try { if (File.Exists(f)) File.Delete(f); } catch { }
    }

    private static S3ObjectSummary Obj(string key, long size = 10, string cls = "STANDARD")
        => new() { Key = key, Size = size, ETag = "e-" + key, LastModified = DateTime.UtcNow.AddHours(-5), StorageClass = cls };

    [TestMethod]
    public async Task ExcludedObjects_AreInNoCountDifferenceOrSnapshot_AndAreCountedSeparately()
    {
        // Bucket B has provider manifest files that A does not: without the exclusion they would be "missing in A".
        var itemsA = new List<S3ObjectSummary> { Obj("vm/a.bin"), Obj("vm/b.bin"), Obj("vm/c.bin") };
        var itemsB = new List<S3ObjectSummary>
        {
            Obj("vm/a.bin"),
            Obj("vm/b.bin"),
            Obj("vm/b.bin.manifest", 1000, "GLACIER"),
            Obj("vm/c.bin"),
            Obj("vm/zz/MANIFEST.json", 2000, "GLACIER"),
        };
        var job = new ComparisonJob { Name = "Exclusions", ReplicationGracePeriodMinutes = 0, DetectSequenceGaps = false };
        job.BucketB.ExcludePatterns = "manifest";
        var run = new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = job.Id, JobName = job.Name };
        await _runRepo.CreateAsync(run);

        var engine = new ServiceComparisonEngine(job, run, _runRepo, _diffRepo,
            streamA: new MockS3ObjectStream(itemsA), streamB: new MockS3ObjectStream(itemsB));
        ComparisonStatistics? last = null;
        engine.ProgressUpdated += s => last = s;
        var done = await engine.RunAsync();

        Assert.AreEqual(RunStatus.Completed, done.Status);
        Assert.AreEqual(3, done.ObjectsCompared);
        Assert.AreEqual(3, done.MatchedCount);
        Assert.AreEqual(0, done.TotalDifferences, "the manifest files are not reported as missing in A");
        Assert.AreEqual(3, done.BucketBObjectsRead);
        Assert.AreEqual(2, done.BucketBExcludedObjects, "the run records the excluded count");
        Assert.AreEqual(2, (await _runRepo.GetByIdAsync(run.Id))!.BucketBExcludedObjects, "and it is stored");
        Assert.AreEqual(2, (await _runRepo.GetRecentRunsAsync(10, job.Id)).Single().BucketBExcludedObjects, "and listed in the history");

        Assert.IsNotNull(last);
        Assert.AreEqual(0, last!.BucketAExcludedObjects);
        Assert.AreEqual(2, last.BucketBExcludedObjects);
        Assert.AreEqual(3000, last.BucketBExcludedBytes);

        var snapB = (await _runRepo.GetMetadataSnapshotsAsync(run.Id)).Single(s => s.BucketSide == "B");
        Assert.AreEqual(3, snapB.TotalObjects);
        Assert.AreEqual(30, snapB.TotalBytes);
        Assert.IsFalse((snapB.StorageClassesJson ?? string.Empty).Contains("GLACIER"), snapB.StorageClassesJson);
    }

    [TestMethod]
    public async Task AnExclusionOnOneSide_LeavesTheSameKeyOnTheOtherSideAsADifference()
    {
        // Exclusions are per side: excluding a key on A only makes it "missing in A" when B still has it.
        var job = new ComparisonJob { Name = "One side", ReplicationGracePeriodMinutes = 0, DetectSequenceGaps = false };
        job.BucketA.ExcludePatterns = "*.tmp";
        var run = new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = job.Id, JobName = job.Name };
        await _runRepo.CreateAsync(run);

        var engine = new ServiceComparisonEngine(job, run, _runRepo, _diffRepo,
            streamA: new MockS3ObjectStream(new List<S3ObjectSummary> { Obj("a"), Obj("b.tmp") }),
            streamB: new MockS3ObjectStream(new List<S3ObjectSummary> { Obj("a"), Obj("b.tmp") }));
        var done = await engine.RunAsync();

        Assert.AreEqual(1, done.TotalDifferences);
        Assert.AreEqual(1, done.MissingInBucketACount);
    }

    [TestMethod]
    public void ExcludingStream_PassesOnOnlyIncludedObjects()
    {
        var counter = new ExclusionCounter();
        var s = new ExcludingObjectStream(new MockS3ObjectStream(new List<S3ObjectSummary> { Obj("x.manifest", 5), Obj("y", 7) }),
            KeyExclusionFilter.Parse("manifest")!, counter);

        Assert.IsTrue(s.MoveNextAsync().GetAwaiter().GetResult());
        Assert.AreEqual("y", s.Current!.Key);
        Assert.IsFalse(s.MoveNextAsync().GetAwaiter().GetResult());
        Assert.AreEqual(1, s.TotalObjectsRead);
        Assert.AreEqual(7, s.TotalBytesRead);
        Assert.AreEqual(1, counter.Objects);
        Assert.AreEqual(5, counter.Bytes);
    }
}

[TestClass]
public class WildcardAndRunCountTests
{
    [TestMethod]
    public void WildcardMatch_IsLinear_OnAPathologicalKey()
    {
        // A pattern with many stars that cannot match a long key: a backtracking regex needs exponential time here.
        string key = new string('a', 20_000);
        var sw = System.Diagnostics.Stopwatch.StartNew();
        Assert.IsFalse(KeyExclusionFilter.WildcardMatch("*a*a*a*a*a*a*a*a*b", key));
        Assert.IsTrue(sw.Elapsed < TimeSpan.FromSeconds(2), $"took {sw.Elapsed}");
        Assert.IsTrue(KeyExclusionFilter.WildcardMatch("*A?A", "xxaba"));
        Assert.IsTrue(KeyExclusionFilter.WildcardMatch("*", ""));
        Assert.IsFalse(KeyExclusionFilter.WildcardMatch("?", ""));
    }
}
