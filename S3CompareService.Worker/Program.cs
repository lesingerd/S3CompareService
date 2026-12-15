using Cronos;
using Microsoft.AspNetCore.Mvc;
using S3CompareService.Core.Engine;
using S3CompareService.Core.Models;
using S3CompareService.Core.Notifications;
using S3CompareService.Core.Storage;
using S3CompareService.Worker;
using S3CompareService.Worker.IdleMon;
using S3CompareService.Worker.Services;

var builder = WebApplication.CreateBuilder(args);

// ---- Configuration: S3Compare:Urls / S3Compare:DataDirectory (passed by the install script as command-line args) ----
const string ClientHeaderName = "X-S3Compare-Client";
const int MaxPageSize = 1000;

string urlsSetting = builder.Configuration["S3Compare:Urls"] ?? "http://localhost:5088";
var urls = urlsSetting.Split(new[] { ';', ',' }, StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
if (urls.Length == 0) urls = new[] { "http://localhost:5088" };
foreach (var u in urls)
{
    // The management API is local-only: refuse anything that is not a loopback address.
    if (!Uri.TryCreate(u, UriKind.Absolute, out var uri) || !IsLoopbackHost(uri.Host))
        throw new InvalidOperationException($"S3Compare:Urls entry '{u}' is not allowed; the service only binds to localhost, 127.0.0.1 or [::1].");
}
builder.WebHost.UseUrls(urls);

string? dataDirectory = builder.Configuration["S3Compare:DataDirectory"];
if (!string.IsNullOrWhiteSpace(dataDirectory))
{
    DatabaseConfig.SetCustomDatabasePath(Path.Combine(dataDirectory.Trim().Trim('"'), "s3compareservice.db"));
}

// Optional override file in the data directory (survives service updates; restart to apply). Command-line arguments still win.
string localSettingsFile = LocalSettings.PathFor(Path.GetDirectoryName(DatabaseConfig.GetDefaultDatabasePath())!);
var localSettingsLoad = LocalSettings.Apply(builder.Configuration, localSettingsFile, args);
// Setting warnings (out-of-range or unreadable values) go to the error output and, once the database is ready, to the audit log.
var settingWarnings = new List<string>();
Action<string> settingWarn = m => { Console.Error.WriteLine(m); settingWarnings.Add(m); };

// Defense in depth for DNS rebinding: Kestrel's host filtering plus the explicit middleware below.
builder.Configuration["AllowedHosts"] = "localhost;127.0.0.1;[::1]";

// Give active scans time to checkpoint on service stop (scheduler waits up to ~45s of this).
builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(60));

// Enable running as native Windows Service or Console app
builder.Host.UseWindowsService(options =>
{
    options.ServiceName = "S3CompareService";
});

// Core Storage & Repositories
// Long-run hardening settings (retention, difference cap, request rate limit, process priority).
HardeningSettings.ApplyPriority(builder.Configuration[HardeningSettings.ProcessPriorityKey], settingWarn);
var retentionOptions = HardeningSettings.Retention(builder.Configuration);
builder.Services.AddSingleton(retentionOptions);
var scanDefaults = HardeningSettings.Scan(builder.Configuration, settingWarn);
builder.Services.AddSingleton(scanDefaults);
builder.Services.AddSingleton<RetentionManager>();
builder.Services.AddSingleton<SqliteConnectionFactory>();
builder.Services.AddSingleton<DatabaseMigrator>();
builder.Services.AddSingleton<IJobRepository, JobRepository>();
builder.Services.AddSingleton<IScanRunRepository, ScanRunRepository>();
builder.Services.AddSingleton<IDifferenceRepository, DifferenceRepository>();
builder.Services.AddSingleton<IAuditLogRepository, AuditLogRepository>();
builder.Services.AddSingleton(HardeningSettings.Notifications(builder.Configuration));
builder.Services.AddSingleton<IAlertNotificationService, AlertNotificationService>();
builder.Services.AddSingleton<NotificationDispatcher>();
builder.Services.AddSingleton<INotificationQueue>(sp => sp.GetRequiredService<NotificationDispatcher>());
builder.Services.AddHostedService(sp => sp.GetRequiredService<NotificationDispatcher>());

// Engine & Coordination
builder.Services.AddSingleton<ScanExecutionCoordinator>();
builder.Services.AddTransient<CrashRecoveryManager>();
// IdleMon reporter (off by default). Registered before the scheduler so its sender is stopped last and can flush.
builder.Services.AddIdleMon(builder.Configuration, localSettingsFile);
builder.Services.AddHostedService<ScanSchedulerService>();
builder.Services.AddSingleton<RetentionService>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<RetentionService>());

var app = builder.Build();

// Initialize database schema and WAL mode, then recover interrupted scans. This runs before the server starts
// accepting requests (app.Run below), so the API can never race recovery.
using (var scope = app.Services.CreateScope())
{
    var migrator = scope.ServiceProvider.GetRequiredService<DatabaseMigrator>();
    var auditRepo = scope.ServiceProvider.GetRequiredService<IAuditLogRepository>();
    await migrator.MigrateAsync();
    await auditRepo.LogAsync("INFO", "ServiceHost", "Database migrations initialized successfully in WAL mode.");

    // Show that the settings were read: the local override file (found / loaded with its values / ignored and why), any
    // setting that was out of range or unreadable, and the effective scan defaults the jobs fall back to.
    var (settingsLevel, settingsMessage) = LocalSettings.Describe(localSettingsLoad);
    await auditRepo.LogAsync(settingsLevel, "Settings", settingsMessage);
    foreach (var w in settingWarnings) await auditRepo.LogAsync("WARN", "Settings", w);
    await auditRepo.LogAsync("INFO", "Settings", HardeningSettings.DescribeScan(scanDefaults));

    try
    {
        var recovery = scope.ServiceProvider.GetRequiredService<CrashRecoveryManager>();
        await recovery.RunStartupRecoveryAsync();
    }
    catch (Exception ex)
    {
        app.Logger.LogError(ex, "Error occurred during crash recovery startup sequence.");
    }
}

var startTime = DateTime.UtcNow;

// ==================== Security & error pipeline ====================

app.UseExceptionHandler(errorApp => errorApp.Run(async ctx =>
{
    ctx.Response.StatusCode = StatusCodes.Status500InternalServerError;
    await ctx.Response.WriteAsJsonAsync(new { message = "An internal error occurred." });
}));

// Reject requests whose Host header is not a loopback name (DNS rebinding).
app.Use(async (ctx, next) =>
{
    if (!IsLoopbackHost(ctx.Request.Host.Host))
    {
        ctx.Response.StatusCode = StatusCodes.Status403Forbidden;
        await ctx.Response.WriteAsJsonAsync(new { message = "Invalid Host header." });
        return;
    }
    await next();
});

// A custom header on every API call forces browsers to issue a CORS preflight, which this service never
// approves (no CORS policy is configured), so cross-site pages cannot read or write the API.
app.Use(async (ctx, next) =>
{
    if (ctx.Request.Path.StartsWithSegments("/api") && !ctx.Request.Headers.ContainsKey(ClientHeaderName))
    {
        ctx.Response.StatusCode = StatusCodes.Status403Forbidden;
        await ctx.Response.WriteAsJsonAsync(new { message = $"Missing required header '{ClientHeaderName}'." });
        return;
    }
    await next();
});

// Bodiless 4xx/5xx responses (404, 415, ...) get a JSON {"message": "..."} body.
app.UseStatusCodePages(async ctx =>
{
    var status = ctx.HttpContext.Response.StatusCode;
    ctx.HttpContext.Response.ContentType = "application/json";
    string message = status switch
    {
        StatusCodes.Status400BadRequest => "The request was invalid.",
        StatusCodes.Status404NotFound => "Not found.",
        StatusCodes.Status415UnsupportedMediaType => "Unsupported media type; send application/json.",
        _ => $"Request failed with status {status}."
    };
    await ctx.HttpContext.Response.WriteAsJsonAsync(new { message });
});

// ==================== REST API ENDPOINTS ====================

static bool IsLoopbackHost(string host)
{
    host = host.Trim('[', ']');
    return host.Equals("localhost", StringComparison.OrdinalIgnoreCase)
        || host.Equals("127.0.0.1", StringComparison.Ordinal)
        || host.Equals("::1", StringComparison.Ordinal);
}

static IResult Error(int status, string message) => Results.Json(new { message }, statusCode: status);

static int Clamp(int value, int min, int max) => Math.Min(Math.Max(value, min), max);

static string? ValidateJob(ComparisonJob job)
{
    if (job.ScheduleType == JobScheduleType.CronExpression && !string.IsNullOrWhiteSpace(job.CronExpression))
    {
        try { CronExpression.Parse(job.CronExpression); }
        catch (Exception ex) { return $"Invalid cron expression: {ex.Message}"; }
    }
    // Throughput overrides: null = service default; anything set must be in range (400 otherwise).
    var performanceError = ScanOptions.Validate(job.Performance);
    if (performanceError != null) return performanceError;
    // Exclusion patterns: a pattern that matches every key would silently empty that side.
    if (KeyExclusionFilter.Validate(job.BucketA?.ExcludePatterns) is { } exclusionA) return "Bucket A: " + exclusionA;
    if (KeyExclusionFilter.Validate(job.BucketB?.ExcludePatterns) is { } exclusionB) return "Bucket B: " + exclusionB;
    if (job.AlertConfig is { AttachDifferencesCsv: true } alerts && (alerts.AttachmentMaxRows < 1 || alerts.AttachmentMaxRows > JobAlertConfig.AttachmentMaxRowsLimit))
        return $"Attachment max rows must be between 1 and {JobAlertConfig.AttachmentMaxRowsLimit:N0} (was {alerts.AttachmentMaxRows:N0}).";
    return null;
}

// Persists a job from an API client: masked secrets keep their stored values, server-owned state is ignored.
static async Task<ComparisonJob> SaveJobFromClientAsync(ComparisonJob job, IJobRepository repo, IIdleMonEvents events)
{
    var existing = await repo.GetByIdAsync(job.Id);
    bool wasEnabled = existing?.IsEnabled ?? false;
    SecretMask.MergeMaskedSecrets(job, existing);
    if (existing == null)
    {
        job.CreatedAtUtc = DateTime.UtcNow;
        job.LastRunTimeUtc = null;
        job.NextRunTimeUtc = null;
        job.LastRunStatus = null;
        job.AlertConfig.LastAlertSentUtc = null;
        job.AlertConfig.LastDailyDigestSentUtc = null;
    }
    await repo.SaveAsync(job); // existing rows keep server-owned fields (see IJobRepository.SaveAsync)
    var saved = (await repo.GetByIdAsync(job.Id)) ?? job;

    // IdleMon config event (names only, never credentials). Reporting can never fail the request.
    try
    {
        string action = existing == null ? "created"
            : wasEnabled != saved.IsEnabled ? (saved.IsEnabled ? "enabled" : "disabled")
            : "updated";
        events.JobChanged(action, saved);
    }
    catch { }
    return saved;
}

// 1. Status & Health
static ScanDiagnosticsSnapshot Diagnose(ActiveScanContext s, bool withPartitions)
{
    var d = s.Engine.GetDiagnostics(withPartitions);
    if (s.CancelRequestedUtc is DateTime requested)
    {
        d.CancelRequestedSeconds = Math.Max(0, (DateTime.UtcNow - requested).TotalSeconds);
        d.Phase = "Cancelling";
        d.PhaseText = ScanDiagnosticsFormatter.PhaseText(d);
    }
    return d;
}

app.MapGet("/api/status", (ScanExecutionCoordinator coordinator, NotificationDispatcher notifications) =>
{
    var activeScans = coordinator.GetActiveScans().Select(s => (Scan: s, Diag: Diagnose(s, false))).Select(x => new
    {
        Phase = x.Diag.Phase,
        PhaseText = x.Diag.PhaseText,
        Operation = x.Diag.Operation,
        LastError = x.Diag.LastError,
        Issues = x.Diag.Issues,
        IssuesText = x.Diag.Issues.Text,
        TopIssue = x.Diag.TopIssue,
        CancelRequestedSeconds = x.Diag.CancelRequestedSeconds,
        Planner = x.Diag.Planner,
        OldestS3 = x.Diag.OldestS3,
        OldestDb = x.Diag.OldestDb,
        PartitionsQueued = x.Diag.PartitionsQueued,
        Scan = x.Scan
    }).Select(x => new
    {
        x.Phase, x.PhaseText, x.Operation, x.LastError, x.Issues, x.IssuesText, x.TopIssue, x.CancelRequestedSeconds, x.Planner, x.OldestS3, x.OldestDb, x.PartitionsQueued,
        x.Scan.ScanRunId,
        x.Scan.JobId,
        x.Scan.JobName,
        x.Scan.StartTimeUtc,
        IsPaused = x.Scan.Engine.IsPaused,
        Duration = (DateTime.UtcNow - x.Scan.StartTimeUtc).ToString(@"hh\:mm\:ss"),
        x.Scan.LatestStats.ObjectsCompared,
        x.Scan.LatestStats.MatchedCount,
        x.Scan.LatestStats.TotalDifferences,
        x.Scan.LatestStats.FilteredDifferencesCount,
        x.Scan.LatestStats.InFlightDifferencesCount,
        x.Scan.LatestStats.ItemsPerSecond,
        x.Scan.LatestStats.CurrentKeyA,
        x.Scan.LatestStats.CurrentKeyB,
        x.Scan.LatestStats.BucketAObjectsRead,
        x.Scan.LatestStats.BucketBObjectsRead,
        x.Scan.LatestStats.BucketAExcludedObjects,
        x.Scan.LatestStats.BucketBExcludedObjects,
        x.Scan.LatestStats.PartitionsTotal,
        x.Scan.LatestStats.PartitionsCompleted,
        x.Scan.LatestStats.PartitionsActive
    }).ToList();
    return Results.Ok(new
    {
        Service = "S3CompareService",
        Version = S3CompareService.Core.BuildInfo.For(typeof(Program).Assembly).Version,
        Status = "Running",
        Uptime = (DateTime.UtcNow - startTime).ToString(@"d\.hh\:mm\:ss"),
        MemoryMB = Environment.WorkingSet / (1024.0 * 1024.0),
        DatabasePath = DatabaseConfig.GetDefaultDatabasePath(),
        Notifications = notifications.GetStatus(),
        ActiveScanCount = activeScans.Count,
        ActiveScans = activeScans
    });
});

// 1a. Version of the running service: version, git commit, build time, start time and the changes in this version.
app.MapGet("/api/about", () =>
{
    var build = S3CompareService.Core.BuildInfo.For(typeof(Program).Assembly);
    var entry = S3CompareService.Core.Changelog.For(build.Version);
    return Results.Ok(new
    {
        build.Version,
        build.Commit,
        build.BuildTimeUtc,
        StartedAtUtc = startTime,
        ServiceAccount = Environment.UserDomainName + "\\" + Environment.UserName,
        ChangesDate = entry?.Date,
        Changes = entry?.Changes
    });
});

// 1b. IdleMon reporter status (enabled, last send, queue, spool, last error, counters). Never contains settings secrets.
app.MapGet("/api/idlemon/status", (IdleMonStatus status) => Results.Ok(status.ToApiModel()));

// 2. Presets
app.MapGet("/api/presets", () => Results.Ok(S3ClientFactory.GetWasabiEndpoints()));

// 3. Test Connection. Masked secrets are resolved from the stored job named by ?jobId= (&bucket=A|B).
app.MapPost("/api/test-connection", async (
    [FromBody] S3BucketConfig config,
    IJobRepository jobs,
    [FromQuery] string? jobId,
    [FromQuery] string? bucket) =>
{
    if (SecretMask.IsMask(config.AccessKey) || SecretMask.IsMask(config.SecretKey))
    {
        var job = string.IsNullOrWhiteSpace(jobId) ? null : await jobs.GetByIdAsync(jobId);
        var stored = job == null ? null
            : string.Equals(bucket, "B", StringComparison.OrdinalIgnoreCase) ? job.BucketB : job.BucketA;
        if (stored == null)
            return Error(400, "The credentials are masked and no stored job was identified; re-enter the access key and secret key.");
        config.AccessKey = SecretMask.Merge(config.AccessKey, stored.AccessKey);
        config.SecretKey = SecretMask.Merge(config.SecretKey, stored.SecretKey);
    }

    var (success, message) = await S3ClientFactory.TestConnectionAsync(config);
    return Results.Ok(new { Success = success, Message = message });
});

// 4. List Buckets
app.MapPost("/api/list-buckets", async (
    [FromBody] S3BucketConfig config,
    IJobRepository jobs,
    [FromQuery] string? jobId,
    [FromQuery] string? bucket) =>
{
    if (SecretMask.IsMask(config.AccessKey) || SecretMask.IsMask(config.SecretKey))
    {
        var job = string.IsNullOrWhiteSpace(jobId) ? null : await jobs.GetByIdAsync(jobId);
        var stored = job == null ? null
            : string.Equals(bucket, "B", StringComparison.OrdinalIgnoreCase) ? job.BucketB : job.BucketA;
        if (stored == null)
            return Error(400, "The credentials are masked and no stored job was identified; re-enter the access key and secret key.");
        config.AccessKey = SecretMask.Merge(config.AccessKey, stored.AccessKey);
        config.SecretKey = SecretMask.Merge(config.SecretKey, stored.SecretKey);
    }

    var (success, buckets, message) = await S3ClientFactory.ListBucketsAsync(config);
    return Results.Ok(new { Success = success, Buckets = buckets, Message = message });
});

// 5. Jobs CRUD (secrets are always masked in responses)
app.MapGet("/api/jobs", async (IJobRepository repo) =>
{
    var jobs = await repo.GetAllAsync();
    return Results.Ok(jobs.Select(SecretMask.MaskedCopy).ToList());
});

app.MapGet("/api/jobs/{id}", async (string id, IJobRepository repo) =>
{
    var job = await repo.GetByIdAsync(id);
    return job != null ? Results.Ok(SecretMask.MaskedCopy(job)) : Error(404, $"Job '{id}' not found.");
});

app.MapPost("/api/jobs", async ([FromBody] ComparisonJob job, IJobRepository repo, IIdleMonEvents events) =>
{
    if (string.IsNullOrWhiteSpace(job.Id))
    {
        job.Id = Guid.NewGuid().ToString("N");
    }
    var error = ValidateJob(job);
    if (error != null) return Error(400, error);

    var saved = await SaveJobFromClientAsync(job, repo, events);
    return Results.Created($"/api/jobs/{saved.Id}", SecretMask.MaskedCopy(saved));
});

// PUT is an upsert (the UI uses it for both create and update).
app.MapPut("/api/jobs/{id}", async (string id, [FromBody] ComparisonJob job, IJobRepository repo, IIdleMonEvents events) =>
{
    job.Id = id;
    var error = ValidateJob(job);
    if (error != null) return Error(400, error);

    var saved = await SaveJobFromClientAsync(job, repo, events);
    return Results.Ok(SecretMask.MaskedCopy(saved));
});

app.MapDelete("/api/jobs/{id}", async (string id, IJobRepository repo, ScanExecutionCoordinator coordinator, IIdleMonEvents events) =>
{
    if (coordinator.IsJobRunning(id))
        return Error(409, "The job has an active scan; cancel it before deleting the job.");
    var existing = await repo.GetByIdAsync(id);
    await repo.DeleteAsync(id);
    if (existing != null)
    {
        try { events.JobChanged("deleted", existing); } catch { }
    }
    return Results.NoContent();
});

// 6. Trigger Job Run
app.MapPost("/api/jobs/{id}/run", async (string id, ScanExecutionCoordinator coordinator) =>
{
    var result = await coordinator.TriggerScanAsync(id);
    if (result.Success)
    {
        return Results.Accepted($"/api/runs/{result.RunId}", new { Success = true, RunId = result.RunId, Message = result.Message });
    }
    return result.Failure switch
    {
        TriggerFailure.NotFound => Error(404, result.Message),
        TriggerFailure.ShuttingDown => Error(503, result.Message),
        _ => Error(409, result.Message)
    };
});

// 7. Runs History
app.MapGet("/api/runs", async (IScanRunRepository repo, [FromQuery] string? jobId, [FromQuery] int count = 50) =>
{
    var runs = await repo.GetRecentRunsAsync(Clamp(count, 1, MaxPageSize), jobId);
    return Results.Ok(runs);
});

app.MapGet("/api/runs/{id}", async (string id, IScanRunRepository repo) =>
{
    var run = await repo.GetByIdAsync(id);
    return run != null ? Results.Ok(run) : Error(404, $"Run '{id}' not found.");
});

app.MapGet("/api/runs/{id}/snapshots", async (string id, IScanRunRepository repo) =>
{
    var snapshots = await repo.GetMetadataSnapshotsAsync(id);
    return Results.Ok(snapshots);
});

// 8. Differences (Paged & Filtered)
app.MapGet("/api/runs/{id}/differences", async (
    string id,
    IDifferenceRepository repo,
    [FromQuery] DifferenceType? type,
    [FromQuery] bool? withinGracePeriod,
    [FromQuery] string? searchKey,
    [FromQuery] int skip = 0,
    [FromQuery] int take = 50) =>
{
    skip = Math.Max(skip, 0);
    take = Clamp(take, 1, MaxPageSize);
    var items = await repo.GetDifferencesAsync(id, type, withinGracePeriod, searchKey, skip, take);
    int totalCount = await repo.GetDifferenceCountAsync(id, type, withinGracePeriod, searchKey);
    return Results.Ok(new
    {
        TotalCount = totalCount,
        Skip = skip,
        Take = take,
        Items = items
    });
});

// An export that fails after the response has started can only be cut off; record why in the audit log (visible in the
// UI's Service Audit Logs tab), then let it propagate so the client sees an incomplete download rather than a bad file.
static async Task LoggedExportAsync(IAuditLogRepository audit, ScanRun run, string format, Func<Task> export, CancellationToken ct)
{
    try
    {
        await export();
    }
    catch (OperationCanceledException) when (ct.IsCancellationRequested)
    {
        throw; // the client went away
    }
    catch (Exception ex)
    {
        try { await audit.LogAsync("ERROR", "Export", $"FAILED: {format} export of run '{run.Id}' ({run.JobName}) stopped partway: {ex.GetType().Name}: {ex.Message}. The downloaded file was discarded.", ex.ToString(), run.Id, run.JobId); } catch { }
        throw;
    }
}

static string SanitizeFileNamePart(string input)
{
    if (string.IsNullOrWhiteSpace(input)) return "job";
    var invalid = Path.GetInvalidFileNameChars();
    return new string(input.Select(c => invalid.Contains(c) ? '_' : c).ToArray());
}

// 9. Export CSV (streamed straight to the response; never materialized in memory)
app.MapGet("/api/runs/{id}/export/csv", async (
    string id,
    HttpContext http,
    IScanRunRepository runRepo,
    IDifferenceRepository diffRepo,
    IAuditLogRepository audit,
    [FromQuery] bool includeGracePeriod = true) =>
{
    var run = await runRepo.GetByIdAsync(id);
    if (run == null) return Error(404, $"Run '{id}' not found.");

    string shortId = run.Id.Length >= 8 ? run.Id[..8] : run.Id;
    string filename = $"s3compare_report_{SanitizeFileNamePart(run.JobName)}_{shortId}.csv";
    var ct = http.RequestAborted;
    return Results.Stream(
        stream => LoggedExportAsync(audit, run, "CSV", () => ReportExporter.ExportToCsvStreamAsync(stream, run, diffRepo.StreamAllForRunAsync(id, includeGracePeriod ? null : false, ct), includeGracePeriod, ct), ct),
        "text/csv",
        filename);
});

// 9b. Export the Disparity Explorer's current view as CSV: the same filter as /differences (type, in-flight, key search),
// every page of it, same columns as the full CSV export.
app.MapGet("/api/runs/{id}/export/view-csv", async (
    string id,
    HttpContext http,
    IScanRunRepository runRepo,
    IDifferenceRepository diffRepo,
    IAuditLogRepository audit,
    [FromQuery] DifferenceType? type,
    [FromQuery] bool? withinGracePeriod,
    [FromQuery] string? searchKey) =>
{
    var run = await runRepo.GetByIdAsync(id);
    if (run == null) return Error(404, $"Run '{id}' not found.");

    string filter = ReportExporter.DescribeViewFilter(type, withinGracePeriod, searchKey);
    string shortId = run.Id.Length >= 8 ? run.Id[..8] : run.Id;
    string filename = $"s3compare_view_{SanitizeFileNamePart(run.JobName)}_{shortId}.csv";
    var ct = http.RequestAborted;
    return Results.Stream(
        stream => LoggedExportAsync(audit, run, "Explorer view CSV", () => ReportExporter.ExportToCsvStreamAsync(stream, run, diffRepo.StreamFilteredAsync(id, type, withinGracePeriod, searchKey, ct), true, ct, filter), ct),
        "text/csv",
        filename);
});

// 9c. Delete a run (any finished status: Completed, Failed, Cancelled, Interrupted). The run disappears at once; its stored
// differences and snapshots are removed in the background in small batches (audit log lines when it starts and ends).
var runCleanupLock = new SemaphoreSlim(1, 1);
app.MapDelete("/api/runs/{id}", async (
    string id,
    IScanRunRepository runRepo,
    RetentionManager retention,
    RetentionOptions retentionOpts,
    ScanExecutionCoordinator coordinator,
    IAuditLogRepository audit,
    IHostApplicationLifetime lifetime) =>
{
    if (coordinator.IsRunActive(id))
        return Error(409, "This run is still active (running or paused). Cancel it before deleting it.");
    var run = await runRepo.GetByIdAsync(id);
    if (run == null) return Error(404, $"Run '{id}' not found.");

    var refusal = await retention.DeleteRunAsync(id);
    if (refusal == RetentionManager.DeleteRunRefusal.NotFound) return Error(404, $"Run '{id}' not found.");
    if (refusal == RetentionManager.DeleteRunRefusal.Active)
        return Error(409, $"Run '{id}' is {run.Status}; only finished runs (Completed, Failed, Cancelled, Interrupted) can be deleted.");

    await audit.LogAsync("INFO", "RunDelete",
        $"Deleted run '{id}' ({run.JobName}, {run.Status}, started {run.StartTimeUtc:yyyy-MM-dd HH:mm:ss}Z, {run.TotalDifferences:N0} differences). Its stored rows are being removed in the background.",
        scanRunId: id, jobId: run.JobId);

    var stopping = lifetime.ApplicationStopping;
    _ = Task.Run(async () =>
    {
        await runCleanupLock.WaitAsync(stopping);
        try
        {
            var sw = System.Diagnostics.Stopwatch.StartNew();
            var (diffs, snaps) = await retention.DeleteOrphanedRowsAsync(retentionOpts, stopping);
            if (diffs + snaps > 0)
                await audit.LogAsync("INFO", "RunDelete", $"Removed {diffs:N0} stored difference(s) and {snaps:N0} snapshot(s) of deleted run(s) in {sw.Elapsed.TotalSeconds:N1}s.");
        }
        catch (OperationCanceledException)
        {
            // Service stopping: the hourly retention pass finishes the clean-up.
        }
        catch (Exception ex)
        {
            try { await audit.LogAsync("ERROR", "RunDelete", $"FAILED: removing the stored rows of deleted run(s): {ex.GetType().Name}: {ex.Message}. The hourly retention pass will try again.", ex.ToString()); } catch { }
        }
        finally
        {
            runCleanupLock.Release();
        }
    });

    return Results.NoContent();
});

// 10. Export JSON
app.MapGet("/api/runs/{id}/export/json", async (
    string id,
    HttpContext http,
    IScanRunRepository runRepo,
    IDifferenceRepository diffRepo,
    IAuditLogRepository audit,
    [FromQuery] bool includeGracePeriod = true) =>
{
    var run = await runRepo.GetByIdAsync(id);
    if (run == null) return Error(404, $"Run '{id}' not found.");

    var snapshots = await runRepo.GetMetadataSnapshotsAsync(id);
    string shortId = run.Id.Length >= 8 ? run.Id[..8] : run.Id;
    string filename = $"s3compare_report_{SanitizeFileNamePart(run.JobName)}_{shortId}.json";
    var ct = http.RequestAborted;
    return Results.Stream(
        stream => LoggedExportAsync(audit, run, "JSON", () => ReportExporter.ExportToJsonStreamAsync(stream, run, diffRepo.StreamAllForRunAsync(id, includeGracePeriod ? null : false, ct), snapshots, includeGracePeriod, ct), ct),
        "application/json",
        filename);
});

// 10b. Live diagnostics of an active scan (phase, planner, per-bucket request stats, partition table, in-flight operations)
app.MapGet("/api/runs/{id}/diagnostics", (string id, ScanExecutionCoordinator coordinator) =>
{
    var ctx = coordinator.GetActiveScan(id);
    return ctx == null ? Error(404, $"Run '{id}' is not active.") : Results.Ok(Diagnose(ctx, true));
});

// 1d. Next run as the scheduler sees it. The body is the job as edited in the UI (saved or not); the schedule is computed
// by the scheduler's own code (ScanSchedulerService.ComputeSchedule) with the stored run history of that job id, so the UI
// shows exactly how the service reads the cron expression or interval.
app.MapPost("/api/schedule/preview", async (ComparisonJob job, IJobRepository jobRepo, IScanRunRepository runRepo, ScanExecutionCoordinator coordinator) =>
{
    var now = DateTime.UtcNow;
    var stored = string.IsNullOrEmpty(job.Id) ? null : await jobRepo.GetByIdAsync(job.Id);
    if (stored != null)
    {
        // History is server-owned: use the stored values, not whatever the client sent.
        job.LastRunTimeUtc = stored.LastRunTimeUtc;
        job.CreatedAtUtc = stored.CreatedAtUtc;
    }

    bool running = stored != null && coordinator.IsJobRunning(job.Id);
    DateTime? lastStart = stored != null && job.ScheduleType == JobScheduleType.IntervalMinutes
        ? await runRepo.GetLatestStartTimeAsync(job.Id)
        : null;

    string? error = null;
    bool isDue = false;
    DateTime? next = null;
    try
    {
        if (job.ScheduleType == JobScheduleType.CronExpression && string.IsNullOrWhiteSpace(job.CronExpression))
            error = "No cron expression entered.";
        else
            (isDue, next) = ScanSchedulerService.ComputeSchedule(job, now, lastStart);
    }
    catch (Exception ex) when (ex is CronFormatException or ArgumentException)
    {
        error = $"Invalid cron expression: {ex.Message}";
    }

    // The occurrence after the next one shows the cadence (cron only; interval is next + interval).
    DateTime? following = null;
    if (error == null && next.HasValue && job.ScheduleType == JobScheduleType.CronExpression)
    {
        try { following = CronExpression.Parse(job.CronExpression).GetNextOccurrence(next.Value, TimeZoneInfo.Utc); } catch { }
    }
    else if (next.HasValue && job.ScheduleType == JobScheduleType.IntervalMinutes)
    {
        following = next.Value.AddMinutes(job.IntervalMinutes);
    }

    return Results.Ok(new
    {
        NowUtc = now,
        ScheduleType = job.ScheduleType.ToString(),
        job.IsEnabled,
        IsSaved = stored != null,
        MatchesSaved = stored != null && stored.ScheduleType == job.ScheduleType && stored.IsEnabled == job.IsEnabled
            && stored.IntervalMinutes == job.IntervalMinutes
            && string.Equals((stored.CronExpression ?? "").Trim(), (job.CronExpression ?? "").Trim(), StringComparison.Ordinal),
        IsRunning = running,
        IsDue = isDue,
        NextRunUtc = next,
        FollowingRunUtc = following,
        StoredNextRunUtc = stored?.NextRunTimeUtc,
        LastRunUtc = stored?.LastRunTimeUtc,
        Error = error
    });
});

// 1c. The effective service-wide scan settings (what an empty per-job override falls back to)
app.MapGet("/api/settings/scan-defaults", (ScanOptions options) => Results.Ok(new
{
    options.MaxParallelPartitions,
    options.PrefetchPages,
    options.MaxListRequestsPerSecond,
    options.MaxObjectsPerSecond,
    options.MaxConcurrentContentChecks,
    options.MaxDiscoveryRequests,
    options.MaxPlanningSeconds,
    options.MaxRecordedDifferencesPerRun
}));

// 11. Run Controls (Pause, Resume, Cancel): 404 when the run is not active, 409 when the state does not allow it
app.MapPost("/api/runs/{id}/pause", (string id, ScanExecutionCoordinator coordinator) =>
{
    var ctx = coordinator.GetActiveScan(id);
    if (ctx == null) return Error(404, $"Run '{id}' is not active.");
    if (ctx.Engine.IsPaused) return Error(409, "The run is already paused.");
    return coordinator.PauseScan(id) ? Results.Ok(new { Status = "Paused" }) : Error(404, $"Run '{id}' is not active.");
});

app.MapPost("/api/runs/{id}/resume", (string id, ScanExecutionCoordinator coordinator) =>
{
    var ctx = coordinator.GetActiveScan(id);
    if (ctx == null) return Error(404, $"Run '{id}' is not active.");
    if (!ctx.Engine.IsPaused) return Error(409, "The run is not paused.");
    return coordinator.ResumeScan(id) ? Results.Ok(new { Status = "Resumed" }) : Error(404, $"Run '{id}' is not active.");
});

app.MapPost("/api/runs/{id}/cancel", (string id, ScanExecutionCoordinator coordinator) =>
{
    if (coordinator.IsStopping) return Error(409, "The service is shutting down; the run will be resumed at next start.");
    return coordinator.CancelScan(id) ? Results.Ok(new { Status = "Cancelling" }) : Error(404, $"Run '{id}' is not active.");
});

// 12. Audit Logs
app.MapGet("/api/logs", async (IAuditLogRepository repo, [FromQuery] int count = 100, [FromQuery] string? level = null) =>
{
    var logs = await repo.GetRecentLogsAsync(Clamp(count, 1, MaxPageSize), level);
    return Results.Ok(logs);
});

// 13. Alert Testing. Masked secrets are resolved from the stored job named by ?jobId=.
static async Task<IResult?> UnmaskAlertAsync(JobAlertConfig config, string? jobId, IJobRepository jobs)
{
    if (!SecretMask.IsMask(config.SmtpPassword) && !SecretMask.IsMask(config.AzureWebhookUrl) && !SecretMask.IsMask(config.AzureAppInsightsConnectionString))
        return null;
    var job = string.IsNullOrWhiteSpace(jobId) ? null : await jobs.GetByIdAsync(jobId);
    if (job == null)
        return Error(400, "The secrets are masked and no stored job was identified; re-enter the secret values.");
    SecretMask.MergeMaskedSecrets(config, job.AlertConfig);
    return null;
}

app.MapPost("/api/alerts/test-smtp", async ([FromBody] JobAlertConfig config, IAlertNotificationService alertService, IJobRepository jobs, [FromQuery] string? jobId) =>
{
    var err = await UnmaskAlertAsync(config, jobId, jobs);
    if (err != null) return err;
    var (success, message) = await alertService.TestSmtpConnectionAsync(config);
    return Results.Ok(new { Success = success, Message = message });
});

app.MapPost("/api/alerts/test-azure-webhook", async ([FromBody] JobAlertConfig config, IAlertNotificationService alertService, IJobRepository jobs, [FromQuery] string? jobId) =>
{
    var err = await UnmaskAlertAsync(config, jobId, jobs);
    if (err != null) return err;
    var (success, message) = await alertService.TestAzureWebhookAsync(config);
    return Results.Ok(new { Success = success, Message = message });
});

app.MapPost("/api/alerts/test-daily-digest", async ([FromBody] JobAlertConfig config, IAlertNotificationService alertService, IJobRepository jobs, [FromQuery] string? jobId) =>
{
    var err = await UnmaskAlertAsync(config, jobId, jobs);
    if (err != null) return err;
    var sampleJob = new ComparisonJob
    {
        Name = "Test Daily Digest Job",
        AlertConfig = config
    };
    var (success, message) = await alertService.SendTestDailyDigestAsync(config, sampleJob);
    return Results.Ok(new { Success = success, Message = message });
});

app.Run();

/// <summary>Entry-point marker so integration tests can use WebApplicationFactory&lt;Program&gt;.</summary>
public partial class Program { }
