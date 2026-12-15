using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using S3CompareService.Core.Models;
using S3CompareService.Core.Notifications;
using S3CompareService.Core.Storage;
using S3CompareService.Worker.Services;

namespace S3CompareService.Tests;

[TestClass]
[DoNotParallelize] // each test points the process-wide DatabaseConfig at its own folder, so they must not overlap
public class WorkerApiTests
{
    private string _dataDir = string.Empty;
    private WebApplicationFactory<Program> _factory = null!;
    private HttpClient _client = null!;

    [TestInitialize]
    public void Setup()
    {
        _dataDir = Path.Combine(Path.GetTempPath(), $"s3worker_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_dataDir);
        _factory = new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
        {
            b.UseSetting("S3Compare:DataDirectory", _dataDir);
            b.UseSetting("S3Compare:Urls", "http://localhost:5088");
        });
        _client = _factory.CreateClient();
        _client.DefaultRequestHeaders.Add("X-S3Compare-Client", "ui");
    }

    [TestCleanup]
    public void Cleanup()
    {
        _client.Dispose();
        _factory.Dispose();
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        try { Directory.Delete(_dataDir, true); } catch { }
    }

    private static ComparisonJob NewJob(string id) => new()
    {
        Id = id,
        Name = "api job",
        IsEnabled = false,
        BucketA = { BucketName = "a", AccessKey = "AKIA-A", SecretKey = "secret-A" },
        BucketB = { BucketName = "b", AccessKey = "AKIA-B", SecretKey = "secret-B" },
        AlertConfig = { SmtpPassword = "smtp-pw" }
    };

    [TestMethod]
    public async Task Api_WithoutClientHeader_Is403()
    {
        using var bare = _factory.CreateClient();
        var resp = await bare.GetAsync("/api/status");
        Assert.AreEqual(HttpStatusCode.Forbidden, resp.StatusCode);

        resp = await _client.GetAsync("/api/status");
        Assert.AreEqual(HttpStatusCode.OK, resp.StatusCode);
    }

    [TestMethod]
    public async Task IdleMonStatus_RequiresTheClientHeader_AndShowsDisabledByDefault()
    {
        using var bare = _factory.CreateClient();
        Assert.AreEqual(HttpStatusCode.Forbidden, (await bare.GetAsync("/api/idlemon/status")).StatusCode);

        var resp = await _client.GetAsync("/api/idlemon/status");
        Assert.AreEqual(HttpStatusCode.OK, resp.StatusCode);
        using var doc = JsonDocument.Parse(await resp.Content.ReadAsStringAsync());
        Assert.IsFalse(doc.RootElement.GetProperty("enabled").GetBoolean());
        Assert.AreEqual("Disabled", doc.RootElement.GetProperty("mode").GetString());
        Assert.AreEqual(0, doc.RootElement.GetProperty("queueLength").GetInt32());
        Assert.AreEqual(0, doc.RootElement.GetProperty("accepted").GetInt64());
        Assert.IsFalse(Directory.Exists(Path.Combine(_dataDir, "idlemon-spool")), "disabled creates no spool folder");
    }

    [TestMethod]
    public async Task Api_ForeignHostHeader_IsRejected()
    {
        var req = new HttpRequestMessage(HttpMethod.Get, "/api/status");
        req.Headers.Host = "evil.example.com";
        req.Headers.Add("X-S3Compare-Client", "ui");
        var resp = await _client.SendAsync(req);
        Assert.IsTrue(resp.StatusCode is HttpStatusCode.Forbidden or HttpStatusCode.BadRequest, "foreign Host must be rejected");
    }

    [TestMethod]
    public async Task Api_NoCorsHeadersAreEmitted()
    {
        var req = new HttpRequestMessage(HttpMethod.Get, "/api/status");
        req.Headers.Add("Origin", "http://evil.example.com");
        var resp = await _client.SendAsync(req);
        Assert.IsFalse(resp.Headers.Contains("Access-Control-Allow-Origin"));
    }

    [TestMethod]
    public async Task Jobs_AreMaskedOnGet_AndMaskedSecretsKeepStoredValuesOnPut()
    {
        var put = await _client.PutAsJsonAsync("/api/jobs/j1", NewJob("j1"));
        Assert.AreEqual(HttpStatusCode.OK, put.StatusCode);
        var putBody = await put.Content.ReadAsStringAsync();
        Assert.IsFalse(putBody.Contains("secret-A") || putBody.Contains("smtp-pw"), "PUT response leaked a secret");

        var raw = await _client.GetStringAsync("/api/jobs/j1");
        Assert.IsFalse(raw.Contains("secret-A") || raw.Contains("AKIA-A") || raw.Contains("smtp-pw"), "GET leaked a secret");
        Assert.IsTrue(raw.Contains(SecretMask.Mask));
        var all = await _client.GetStringAsync("/api/jobs");
        Assert.IsFalse(all.Contains("secret-B"), "list leaked a secret");

        // Round-trip the masked job and change the name: stored secrets must survive.
        var masked = (await _client.GetFromJsonAsync<ComparisonJob>("/api/jobs/j1"))!;
        masked.Name = "renamed";
        masked.LastRunStatus = RunStatus.Failed; // server-owned: must be ignored
        Assert.AreEqual(HttpStatusCode.OK, (await _client.PutAsJsonAsync("/api/jobs/j1", masked)).StatusCode);

        var repo = new JobRepository(new SqliteConnectionFactory(DatabaseConfig.GetConnectionString()));
        var stored = (await repo.GetByIdAsync("j1"))!;
        Assert.AreEqual("renamed", stored.Name);
        Assert.AreEqual("secret-A", stored.BucketA.SecretKey);
        Assert.AreEqual("AKIA-B", stored.BucketB.AccessKey);
        Assert.AreEqual("smtp-pw", stored.AlertConfig.SmtpPassword);
        Assert.IsNull(stored.LastRunStatus);
    }

    [TestMethod]
    public async Task Errors_AreJsonWithMessage_AndRunControlsReturn404()
    {
        var resp = await _client.PostAsync("/api/runs/nope/cancel", null);
        Assert.AreEqual(HttpStatusCode.NotFound, resp.StatusCode);
        var doc = await resp.Content.ReadFromJsonAsync<JsonElement>();
        Assert.IsFalse(string.IsNullOrWhiteSpace(doc.GetProperty("message").GetString()));

        resp = await _client.PostAsync("/api/jobs/missing/run", null);
        Assert.AreEqual(HttpStatusCode.NotFound, resp.StatusCode);
        resp = await _client.GetAsync("/api/runs/missing");
        Assert.AreEqual(HttpStatusCode.NotFound, resp.StatusCode);
        Assert.IsTrue((await resp.Content.ReadFromJsonAsync<JsonElement>()).TryGetProperty("message", out _));
    }

    [TestMethod]
    public async Task TestConnection_WithMaskedSecretAndNoJob_Is400()
    {
        var cfg = new S3BucketConfig { BucketName = "x", AccessKey = SecretMask.Mask, SecretKey = SecretMask.Mask };
        var resp = await _client.PostAsJsonAsync("/api/test-connection", cfg);
        Assert.AreEqual(HttpStatusCode.BadRequest, resp.StatusCode);
    }

    [TestMethod]
    public async Task Runs_CanBeFilteredByJob()
    {
        var repo = new ScanRunRepository(new SqliteConnectionFactory(DatabaseConfig.GetConnectionString()));
        string a = "fa" + Guid.NewGuid().ToString("N")[..6], b = "fb" + Guid.NewGuid().ToString("N")[..6];
        await repo.CreateAsync(new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = a, JobName = "A" });
        await repo.CreateAsync(new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = a, JobName = "A" });
        await repo.CreateAsync(new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = b, JobName = "B" });

        var onlyA = await _client.GetFromJsonAsync<List<ScanRun>>($"/api/runs?jobId={a}&count=1000");
        Assert.AreEqual(2, onlyA!.Count);
        Assert.IsTrue(onlyA.All(r => r.JobId == a));
        var all = await _client.GetFromJsonAsync<List<ScanRun>>("/api/runs?count=1000");
        Assert.IsTrue(all!.Any(r => r.JobId == a) && all.Any(r => r.JobId == b));
    }

    [TestMethod]
    public async Task Differences_TakeIsCapped()
    {
        var run = new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = "j", JobName = "j" };
        await new ScanRunRepository(new SqliteConnectionFactory(DatabaseConfig.GetConnectionString())).CreateAsync(run);
        var doc = await _client.GetFromJsonAsync<JsonElement>($"/api/runs/{run.Id}/differences?take=999999");
        Assert.AreEqual(1000, doc.GetProperty("take").GetInt32());
    }


    [TestMethod]
    public async Task Export_StreamsJson_WithManyDifferences()
    {
        var factory = new SqliteConnectionFactory(DatabaseConfig.GetConnectionString());
        var run = new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = "j", JobName = "my job" };
        await new ScanRunRepository(factory).CreateAsync(run);
        var diffs = Enumerable.Range(0, 5000).Select(i => new RecordedDifference
        {
            ScanRunId = run.Id, Key = $"dir/{i:00000}/file.dat", Type = DifferenceType.MissingInBucketB,
            Details = "Object exists in Bucket A but is missing in Bucket B.", BucketASize = i, BucketAETag = "\"e\""
        }).ToList();
        await new DifferenceRepository(factory).InsertBatchAsync(diffs);

        var resp = await _client.GetAsync($"/api/runs/{run.Id}/export/json");
        Assert.AreEqual(HttpStatusCode.OK, resp.StatusCode);
        Assert.AreEqual("application/json", resp.Content.Headers.ContentType?.MediaType);
        using var doc = JsonDocument.Parse(await resp.Content.ReadAsStringAsync());
        Assert.AreEqual(5000, doc.RootElement.GetProperty("differences").GetArrayLength());
        Assert.AreEqual(5000, doc.RootElement.GetProperty("totalExportedDifferences").GetInt64());
        Assert.AreEqual(run.Id, doc.RootElement.GetProperty("run").GetProperty("id").GetString());
    }

    [TestMethod]
    public async Task DeleteRun_RemovesFinishedRuns_WithTheirRows_AndRefusesActiveOnes()
    {
        var factory = new SqliteConnectionFactory(DatabaseConfig.GetConnectionString());
        var runs = new ScanRunRepository(factory);
        var diffRepo = new DifferenceRepository(factory);

        var interrupted = new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = "j", JobName = "del", Status = RunStatus.Interrupted, EndTimeUtc = DateTime.UtcNow };
        var cancelled = new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = "j", JobName = "del", Status = RunStatus.Cancelled, EndTimeUtc = DateTime.UtcNow };
        var running = new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = "j", JobName = "del", Status = RunStatus.Running };
        var keep = new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = "j", JobName = "del", Status = RunStatus.Completed, EndTimeUtc = DateTime.UtcNow };
        foreach (var r in new[] { interrupted, cancelled, running, keep }) await runs.CreateAsync(r);
        await runs.SaveCheckpointAsync(new ScanCheckpoint { ScanRunId = interrupted.Id, JobId = "j", LastEvaluatedKey = "k/1" });
        foreach (var r in new[] { interrupted, cancelled, keep })
            await diffRepo.InsertBatchAsync(Enumerable.Range(0, 2500).Select(i => new RecordedDifference { ScanRunId = r.Id, Key = $"k/{i}", Type = DifferenceType.MissingInBucketB }));

        Assert.AreEqual(HttpStatusCode.NoContent, (await _client.DeleteAsync($"/api/runs/{interrupted.Id}")).StatusCode);
        Assert.AreEqual(HttpStatusCode.NoContent, (await _client.DeleteAsync($"/api/runs/{cancelled.Id}")).StatusCode);
        Assert.AreEqual(HttpStatusCode.Conflict, (await _client.DeleteAsync($"/api/runs/{running.Id}")).StatusCode);
        Assert.AreEqual(HttpStatusCode.NotFound, (await _client.DeleteAsync($"/api/runs/{cancelled.Id}")).StatusCode);

        Assert.IsNull(await runs.GetByIdAsync(interrupted.Id));
        Assert.IsNull(await runs.GetByIdAsync(cancelled.Id));
        Assert.IsNull(await runs.GetCheckpointAsync(interrupted.Id), "the checkpoint goes with the run (no resume at the next start)");
        Assert.IsNotNull(await runs.GetByIdAsync(running.Id));

        // Rows are removed in the background.
        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (DateTime.UtcNow < deadline && (await diffRepo.GetDifferenceCountAsync(interrupted.Id) + await diffRepo.GetDifferenceCountAsync(cancelled.Id)) > 0)
            await Task.Delay(100);
        Assert.AreEqual(0, await diffRepo.GetDifferenceCountAsync(interrupted.Id));
        Assert.AreEqual(0, await diffRepo.GetDifferenceCountAsync(cancelled.Id));
        Assert.AreEqual(2500, await diffRepo.GetDifferenceCountAsync(keep.Id), "other runs are untouched");
    }

    [TestMethod]
    public async Task About_ReportsTheServiceVersion_AndItsChanges()
    {
        var resp = await _client.GetAsync("/api/about");
        Assert.AreEqual(HttpStatusCode.OK, resp.StatusCode);
        using var doc = JsonDocument.Parse(await resp.Content.ReadAsStringAsync());
        var expected = S3CompareService.Core.BuildInfo.For(typeof(Program).Assembly);
        Assert.AreEqual(expected.Version, doc.RootElement.GetProperty("version").GetString());
        Assert.AreEqual(expected.Commit, doc.RootElement.GetProperty("commit").GetString());
        Assert.IsFalse(string.IsNullOrWhiteSpace(doc.RootElement.GetProperty("changes").GetString()));

        using var status = JsonDocument.Parse(await _client.GetStringAsync("/api/status"));
        Assert.AreEqual(expected.Version, status.RootElement.GetProperty("version").GetString());
    }

    private async Task<JsonElement> PreviewAsync(ComparisonJob job)
    {
        var resp = await _client.PostAsJsonAsync("/api/schedule/preview", job);
        Assert.AreEqual(HttpStatusCode.OK, resp.StatusCode);
        using var doc = JsonDocument.Parse(await resp.Content.ReadAsStringAsync());
        return doc.RootElement.Clone();
    }

    [TestMethod]
    public async Task SchedulePreview_ShowsTheNextRun_AsTheSchedulerComputesIt()
    {
        // Every day at 03:15 UTC: next run is the next 03:15 after now, then 24 h later.
        var cron = await PreviewAsync(new ComparisonJob { Id = Guid.NewGuid().ToString("N"), ScheduleType = JobScheduleType.CronExpression, CronExpression = "15 3 * * *", IsEnabled = true });
        Assert.AreEqual(JsonValueKind.Null, cron.GetProperty("error").ValueKind);
        var next = cron.GetProperty("nextRunUtc").GetDateTime().ToUniversalTime();
        var now = cron.GetProperty("nowUtc").GetDateTime().ToUniversalTime();
        Assert.AreEqual(3, next.Hour);
        Assert.AreEqual(15, next.Minute);
        Assert.IsTrue(next > now && next <= now.AddDays(1), $"next {next:o} now {now:o}");
        Assert.AreEqual(next.AddDays(1), cron.GetProperty("followingRunUtc").GetDateTime().ToUniversalTime());
        Assert.IsFalse(cron.GetProperty("isSaved").GetBoolean());
        Assert.IsFalse(cron.GetProperty("matchesSaved").GetBoolean());

        var bad = await PreviewAsync(new ComparisonJob { Id = Guid.NewGuid().ToString("N"), ScheduleType = JobScheduleType.CronExpression, CronExpression = "not a cron", IsEnabled = true });
        StringAssert.Contains(bad.GetProperty("error").GetString(), "Invalid cron expression");
        Assert.AreEqual(JsonValueKind.Null, bad.GetProperty("nextRunUtc").ValueKind);

        var manual = await PreviewAsync(new ComparisonJob { Id = Guid.NewGuid().ToString("N"), ScheduleType = JobScheduleType.Manual });
        Assert.AreEqual("Manual", manual.GetProperty("scheduleType").GetString());
        Assert.AreEqual(JsonValueKind.Null, manual.GetProperty("error").ValueKind);
    }

    [TestMethod]
    public async Task ExportView_StreamsEveryPageOfTheFilteredView_AsCsv()
    {
        var factory = new SqliteConnectionFactory(DatabaseConfig.GetConnectionString());
        var run = new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = "j", JobName = "view job" };
        await new ScanRunRepository(factory).CreateAsync(run);
        var diffs = Enumerable.Range(0, 3000).Select(i => new RecordedDifference
        {
            ScanRunId = run.Id,
            Key = $"{(i % 2 == 0 ? "keep" : "other")}/{i:00000}.dat",
            Type = i % 3 == 0 ? DifferenceType.SizeMismatch : DifferenceType.MissingInBucketB,
            IsWithinGracePeriod = i % 5 == 0,
            Details = "d"
        }).ToList();
        await new DifferenceRepository(factory).InsertBatchAsync(diffs);
        int expected = diffs.Count(d => d.Key.Contains("keep/") && d.Type == DifferenceType.MissingInBucketB && !d.IsWithinGracePeriod);

        var resp = await _client.GetAsync($"/api/runs/{run.Id}/export/view-csv?type=MissingInBucketB&withinGracePeriod=false&searchKey=keep%2F");
        Assert.AreEqual(HttpStatusCode.OK, resp.StatusCode);
        Assert.AreEqual("text/csv", resp.Content.Headers.ContentType?.MediaType);
        string csv = await resp.Content.ReadAsStringAsync();
        StringAssert.Contains(csv, "# Explorer View Filter    : MissingInBucketB; confirmed disparities only; key contains 'keep/'");
        var rows = csv.Split('\n').SkipWhile(l => !l.StartsWith("Id,Key,")).Skip(1).Where(l => l.Trim().Length > 0).ToList();
        Assert.AreEqual(expected, rows.Count, "every page of the filtered view, nothing else");
        Assert.IsTrue(expected > 50 * 5, "more than a few explorer pages");
        var bad = rows.FirstOrDefault(r => !(r.Contains(",\"keep/") && r.Contains(",MissingInBucketB,") && r.Contains(",False,")));
        Assert.IsNull(bad, bad);
    }

    [TestMethod]
    public async Task Export_StreamsCsvWithDisposition()
    {
        var run = new ScanRun { Id = Guid.NewGuid().ToString("N"), JobId = "j", JobName = "my job" };
        await new ScanRunRepository(new SqliteConnectionFactory(DatabaseConfig.GetConnectionString())).CreateAsync(run);
        var resp = await _client.GetAsync($"/api/runs/{run.Id}/export/csv");
        Assert.AreEqual(HttpStatusCode.OK, resp.StatusCode);
        Assert.AreEqual("text/csv", resp.Content.Headers.ContentType?.MediaType);
        Assert.IsNotNull(resp.Content.Headers.ContentDisposition?.FileName);
        Assert.IsTrue((await resp.Content.ReadAsStringAsync()).Contains("Id,Key,Type"));
    }

    [TestMethod]
    public async Task Jobs_ExclusionPatterns_AreValidated_AndPersisted()
    {
        var bad = NewJob("x1");
        bad.BucketB.ExcludePatterns = "manifest\n*";
        var resp = await _client.PutAsJsonAsync("/api/jobs/x1", bad);
        Assert.AreEqual(HttpStatusCode.BadRequest, resp.StatusCode);
        StringAssert.Contains(await resp.Content.ReadAsStringAsync(), "Bucket B");

        bad.BucketB.ExcludePatterns = "manifest\n*.tmp";
        Assert.IsTrue((await _client.PutAsJsonAsync("/api/jobs/x1", bad)).IsSuccessStatusCode);
        var saved = await _client.GetFromJsonAsync<ComparisonJob>("/api/jobs/x1");
        Assert.AreEqual("manifest\n*.tmp", saved!.BucketB.ExcludePatterns);
        Assert.AreEqual(string.Empty, saved.BucketA.ExcludePatterns);
    }

    [TestMethod]
    public async Task Jobs_PerformanceOverrides_AreValidated_AndPersisted()
    {
        var bad = NewJob("p1");
        bad.Performance.MaxParallelPartitions = 0;
        var resp = await _client.PutAsJsonAsync("/api/jobs/p1", bad);
        Assert.AreEqual(HttpStatusCode.BadRequest, resp.StatusCode);
        StringAssert.Contains(await resp.Content.ReadAsStringAsync(), "MaxParallelPartitions");

        bad.Performance.MaxParallelPartitions = null;
        bad.Performance.MaxObjectsPerSecond = -1;
        Assert.AreEqual(HttpStatusCode.BadRequest, (await _client.PostAsJsonAsync("/api/jobs", bad)).StatusCode);
        bad.Performance.MaxObjectsPerSecond = null;
        bad.Performance.PrefetchPages = 1000;
        Assert.AreEqual(HttpStatusCode.BadRequest, (await _client.PutAsJsonAsync("/api/jobs/p1", bad)).StatusCode);

        var good = NewJob("p1");
        good.Performance.MaxParallelPartitions = 16;
        good.Performance.MaxObjectsPerSecond = 2500.5;
        good.Performance.MaxDiscoveryRequests = 0;
        Assert.AreEqual(HttpStatusCode.OK, (await _client.PutAsJsonAsync("/api/jobs/p1", good)).StatusCode);

        var loaded = (await _client.GetFromJsonAsync<ComparisonJob>("/api/jobs/p1"))!;
        Assert.AreEqual(16, loaded.Performance.MaxParallelPartitions);
        Assert.AreEqual(2500.5, loaded.Performance.MaxObjectsPerSecond);
        Assert.AreEqual(0, loaded.Performance.MaxDiscoveryRequests);
        Assert.IsNull(loaded.Performance.PrefetchPages, "unset overrides stay null (service default)");
    }
}

[TestClass]
public class SchedulerLogicTests
{
    private static readonly DateTime Now = new(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);

    [TestMethod]
    public void Interval_NeverRun_IsDue()
    {
        var job = new ComparisonJob { ScheduleType = JobScheduleType.IntervalMinutes, IntervalMinutes = 30 };
        Assert.IsTrue(ScanSchedulerService.ComputeSchedule(job, Now).IsDue);
    }

    [TestMethod]
    public void Interval_AnchorsOnLastStart_NotCompletion()
    {
        var job = new ComparisonJob
        {
            ScheduleType = JobScheduleType.IntervalMinutes,
            IntervalMinutes = 60,
            LastRunTimeUtc = Now.AddMinutes(-5) // finished 5 minutes ago...
        };
        var started = Now.AddMinutes(-65);      // ...but started 65 minutes ago
        var (due, next) = ScanSchedulerService.ComputeSchedule(job, Now, started);
        Assert.IsTrue(due);
        Assert.AreEqual(started.AddMinutes(60), next);

        (due, _) = ScanSchedulerService.ComputeSchedule(job, Now);
        Assert.IsFalse(due);
    }

    [TestMethod]
    public void Cron_UsesUtcAndLastRun()
    {
        var job = new ComparisonJob
        {
            ScheduleType = JobScheduleType.CronExpression,
            CronExpression = "0 * * * *",
            LastRunTimeUtc = new DateTime(2026, 1, 1, 10, 30, 0, DateTimeKind.Utc)
        };
        var (due, next) = ScanSchedulerService.ComputeSchedule(job, Now);
        Assert.IsTrue(due);
        Assert.AreEqual(new DateTime(2026, 1, 1, 11, 0, 0, DateTimeKind.Utc), next);

        job.LastRunTimeUtc = DateTime.SpecifyKind(new DateTime(2026, 1, 1, 12, 0, 0), DateTimeKind.Unspecified);
        (due, next) = ScanSchedulerService.ComputeSchedule(job, Now);
        Assert.IsFalse(due);
        Assert.AreEqual(new DateTime(2026, 1, 1, 13, 0, 0, DateTimeKind.Utc), next);
    }
}

[TestClass]
public class RecoveryResumeTests : TestDbBase
{
    [TestMethod]
    public async Task InterruptedRun_IsResumedIntoSameRunId()
    {
        var job = new ComparisonJob
        {
            Name = "resume job",
            IsEnabled = true,
            BucketA = { BucketName = "a", EndpointUrl = "http://127.0.0.1:1", AccessKey = "k", SecretKey = "s" },
            BucketB = { BucketName = "b", EndpointUrl = "http://127.0.0.1:1", AccessKey = "k", SecretKey = "s" }
        };
        await JobRepo.SaveAsync(job);

        var run = new ScanRun
        {
            Id = Guid.NewGuid().ToString("N"),
            JobId = job.Id,
            JobName = job.Name,
            Status = RunStatus.Interrupted,
            EndTimeUtc = DateTime.UtcNow,
            LastEvaluatedKey = "k/0042"
        };
        await RunRepo.CreateAsync(run);
        await RunRepo.CompleteAsync(run);
        await RunRepo.SaveCheckpointAsync(new ScanCheckpoint
        {
            ScanRunId = run.Id,
            JobId = job.Id,
            LastEvaluatedKey = "k/0042",
            BucketNameA = "a",
            BucketNameB = "b",
            EndpointA = "http://127.0.0.1:1",
            EndpointB = "http://127.0.0.1:1"
        });

        var alerts = new AlertNotificationService(AuditRepo);
        var coordinator = new ScanExecutionCoordinator(JobRepo, RunRepo, DiffRepo, AuditRepo, alerts, NullLogger<ScanExecutionCoordinator>.Instance);
        var recovery = new CrashRecoveryManager(RunRepo, JobRepo, AuditRepo, coordinator, NullLogger<CrashRecoveryManager>.Instance);

        await recovery.RunStartupRecoveryAsync();

        // Same run id is active; no second run was created.
        Assert.IsTrue(coordinator.IsRunActive(run.Id));
        var all = await RunRepo.GetRecentRunsAsync(10);
        Assert.AreEqual(1, all.Count);
        Assert.AreEqual(run.Id, all[0].Id);
        var reopened = (await RunRepo.GetByIdAsync(run.Id))!;
        Assert.IsTrue(reopened.IsResumedFromCheckpoint);
        Assert.AreEqual(1, reopened.ResumeCount);

        // A second recovery pass must skip the run the coordinator holds.
        await recovery.RunStartupRecoveryAsync();
        Assert.AreEqual(1, (await RunRepo.GetRecentRunsAsync(10)).Count);

        coordinator.CancelScan(run.Id);
        await coordinator.StopAllActiveScansAsync(timeout: TimeSpan.FromSeconds(20));
        Assert.IsTrue(coordinator.IsStopping);
        var refused = await coordinator.TriggerScanAsync(job.Id);
        Assert.AreEqual(TriggerFailure.ShuttingDown, refused.Failure);
    }
}
