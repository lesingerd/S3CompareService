using System.Text;
using S3CompareService.Core.Engine;
using S3CompareService.Core.Models;
using S3CompareService.Core.Notifications;
using S3CompareService.Core.Storage;

namespace S3CompareService.Tests;

[TestClass]
public class AlertAttachmentTests
{
    private string _db = string.Empty;
    private ScanRunRepository _runRepo = null!;
    private DifferenceRepository _diffRepo = null!;

    [TestInitialize]
    public async Task Setup()
    {
        _db = Path.Combine(Path.GetTempPath(), $"s3attach_{Guid.NewGuid():N}.db");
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

    private static S3ObjectSummary Obj(string key) => new() { Key = key, Size = 1, ETag = "e", LastModified = DateTime.UtcNow.AddHours(-5) };

    /// <summary>Runs a scan where bucket B lacks <paramref name="missing"/> keys, so they are confirmed disparities.</summary>
    private async Task<(ComparisonJob Job, ScanRun Run)> ScanWithMissingAsync(int missing)
    {
        var job = new ComparisonJob { Name = "VM Buckets", ReplicationGracePeriodMinutes = 0, DetectSequenceGaps = false };
        var run = new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = job.Id, JobName = job.Name };
        await _runRepo.CreateAsync(run);
        var a = Enumerable.Range(0, missing + 1).Select(i => Obj($"vm/file_{i:0000}.bin")).ToList();
        var done = await new ServiceComparisonEngine(job, run, _runRepo, _diffRepo,
            streamA: new MockS3ObjectStream(a), streamB: new MockS3ObjectStream(new List<S3ObjectSummary> { a[0] })).RunAsync();
        Assert.AreEqual(missing, done.FilteredDifferencesCount);
        return (job, done);
    }

    private static string Read(System.Net.Mail.Attachment file)
    {
        file.ContentStream.Position = 0;
        return new StreamReader(file.ContentStream, Encoding.UTF8).ReadToEnd();
    }

    [TestMethod]
    public async Task Off_NoAttachment()
    {
        var (job, run) = await ScanWithMissingAsync(3);
        var (file, note) = await new AlertNotificationService(diffRepo: _diffRepo).BuildDifferencesAttachmentAsync(job, run, CancellationToken.None);
        Assert.IsNull(file);
        Assert.IsNull(note);
    }

    [TestMethod]
    public async Task On_AttachesTheConfirmedDisparities_WithTheirKeys()
    {
        var (job, run) = await ScanWithMissingAsync(3);
        job.AlertConfig.AttachDifferencesCsv = true;

        var (file, note) = await new AlertNotificationService(diffRepo: _diffRepo).BuildDifferencesAttachmentAsync(job, run, CancellationToken.None);

        Assert.IsNotNull(file);
        StringAssert.EndsWith(file!.Name, ".csv");
        string csv = Read(file);
        StringAssert.Contains(csv, "vm/file_0001.bin");
        StringAssert.Contains(csv, "vm/file_0003.bin");
        StringAssert.Contains(csv, "MissingInBucketB");
        StringAssert.Contains(note!, "3 confirmed disparities");
        file.Dispose();
    }

    [TestMethod]
    public async Task MaxRows_TruncatesTheFile_AndSaysSo()
    {
        var (job, run) = await ScanWithMissingAsync(5);
        job.AlertConfig.AttachDifferencesCsv = true;
        job.AlertConfig.AttachmentMaxRows = 2;

        var (file, note) = await new AlertNotificationService(diffRepo: _diffRepo).BuildDifferencesAttachmentAsync(job, run, CancellationToken.None);

        string csv = Read(file!);
        Assert.AreEqual(2, csv.Split('\n').Count(l => l.Contains("vm/file_")));
        StringAssert.Contains(csv, "# TRUNCATED");
        StringAssert.Contains(note!, "the first 2 of 5");
        file!.Dispose();
    }

    [TestMethod]
    public async Task ACleanRun_HasNoAttachment()
    {
        var job = new ComparisonJob { Name = "clean" };
        job.AlertConfig.AttachDifferencesCsv = true;
        var run = new ScanRun { Id = "r", JobName = "clean", FilteredDifferencesCount = 0 };
        var (file, _) = await new AlertNotificationService(diffRepo: _diffRepo).BuildDifferencesAttachmentAsync(job, run, CancellationToken.None);
        Assert.IsNull(file);
    }
}
