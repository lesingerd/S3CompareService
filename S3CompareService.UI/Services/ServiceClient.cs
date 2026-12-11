using System.IO;
using System.Net.Http;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text.Json;
using S3CompareService.Core.Engine;
using S3CompareService.Core.IdleMon;
using S3CompareService.Core.Models;
using S3CompareService.Core.Storage;

namespace S3CompareService.UI.Services;

public class ServiceStatusDto
{
    public string Service { get; set; } = string.Empty;
    public string Version { get; set; } = string.Empty;
    public string Status { get; set; } = "Offline";
    public string Uptime { get; set; } = "-";
    public double MemoryMB { get; set; }
    public string DatabasePath { get; set; } = string.Empty;
    public int ActiveScanCount { get; set; }
    public List<ActiveScanDto> ActiveScans { get; set; } = new();
}

public class ActiveScanDto
{
    public string ScanRunId { get; set; } = string.Empty;
    public string JobId { get; set; } = string.Empty;
    public string JobName { get; set; } = string.Empty;
    public DateTime StartTimeUtc { get; set; }
    public bool IsPaused { get; set; }
    public string Duration { get; set; } = string.Empty;
    public long ObjectsCompared { get; set; }
    public long MatchedCount { get; set; }
    public long TotalDifferences { get; set; }
    public long FilteredDifferencesCount { get; set; }
    public long InFlightDifferencesCount { get; set; }
    public double ItemsPerSecond { get; set; }
    public string CurrentKeyA { get; set; } = "-";
    public string CurrentKeyB { get; set; } = "-";
    public long BucketAObjectsRead { get; set; }
    public long BucketBObjectsRead { get; set; }
    public long BucketAExcludedObjects { get; set; }
    public long BucketBExcludedObjects { get; set; }
    public bool HasExclusions => BucketAExcludedObjects > 0 || BucketBExcludedObjects > 0;
    public int PartitionsTotal { get; set; }
    public int PartitionsCompleted { get; set; }
    public int PartitionsActive { get; set; }
    public string PartitionsDisplay => PartitionsTotal > 0 ? $"{PartitionsCompleted}/{PartitionsTotal} ({PartitionsActive} active)" : "-";

    // Live phase information (service 1.1+; empty when talking to an older service)
    public string Phase { get; set; } = string.Empty;
    public string PhaseText { get; set; } = string.Empty;
    public string Operation { get; set; } = string.Empty;
    public string? LastError { get; set; }
    public double? CancelRequestedSeconds { get; set; }
    public int PartitionsQueued { get; set; }
    public PlannerStats? Planner { get; set; }
    public InFlightInfo? OldestS3 { get; set; }
    public InFlightInfo? OldestDb { get; set; }

    public bool HasPhaseText => !string.IsNullOrEmpty(PhaseText);
    public IssueSummary? Issues { get; set; }
    public string? IssuesText { get; set; }
    public ScanIssueInfo? TopIssue { get; set; }
    /// <summary>"Issues: 0 failed · 2 recovered · 1 skipped · 0 degraded"; empty from a service that does not classify errors.</summary>
    public string IssuesLine => Issues?.Text ?? IssuesText ?? string.Empty;
    public bool HasIssuesLine => Issues != null;
    /// <summary>The most severe recent issue, with its marker ("✓ RECOVERED (attempt 2): ...").</summary>
    public string TopIssueText => TopIssue == null ? string.Empty : TopIssue.Glyph + " " + TopIssue.Display;
    public bool HasTopIssue => TopIssue != null;
    public string TopIssueOutcome => TopIssue?.Outcome ?? string.Empty;
    public bool IsCancelling => CancelRequestedSeconds != null;
    /// <summary>The oldest S3 request and database call in flight, with their age; empty when none.</summary>
    public string InFlightText
    {
        get
        {
            var parts = new List<string>();
            if (OldestS3 != null) parts.Add("S3 " + OldestS3.ToString().Substring(4));
            if (OldestDb != null) parts.Add("DB " + OldestDb.ToString().Substring(4));
            return parts.Count == 0 ? string.Empty : "Oldest in flight - " + string.Join("   |   ", parts);
        }
    }
    public bool HasInFlight => OldestS3 != null || OldestDb != null;
}

/// <summary>The effective service-wide scan settings; an empty per-job override falls back to them. Defaults are the ScanOptions constants, used when the service cannot be asked.</summary>
public class ScanDefaultsDto
{
    public int MaxParallelPartitions { get; set; } = ScanOptions.DefaultMaxParallelPartitions;
    public int PrefetchPages { get; set; } = ScanOptions.DefaultPrefetchPages;
    public double MaxListRequestsPerSecond { get; set; } = ScanOptions.DefaultMaxListRequestsPerSecond;
    public double MaxObjectsPerSecond { get; set; } = ScanOptions.DefaultMaxObjectsPerSecond;
    public int MaxConcurrentContentChecks { get; set; } = ScanOptions.DefaultMaxConcurrentContentChecks;
    public int MaxDiscoveryRequests { get; set; } = ScanOptions.DefaultMaxDiscoveryRequests;
    public int MaxPlanningSeconds { get; set; } = ScanOptions.DefaultMaxPlanningSeconds;
    public long MaxRecordedDifferencesPerRun { get; set; } = ScanOptions.DefaultMaxRecordedDifferencesPerRun;

    public string MaxParallelPartitionsHint => $"default: {MaxParallelPartitions}";
    public string PrefetchPagesHint => $"default: {PrefetchPages}";
    public string MaxListRequestsPerSecondHint => MaxListRequestsPerSecond > 0 ? $"default: {MaxListRequestsPerSecond:0.##}" : "default: unlimited";
    public string MaxObjectsPerSecondHint => MaxObjectsPerSecond > 0 ? $"default: {MaxObjectsPerSecond:0.##}" : "default: unlimited";
    public string MaxConcurrentContentChecksHint => $"default: {MaxConcurrentContentChecks}";
    public string MaxDiscoveryRequestsHint => $"default: {MaxDiscoveryRequests}";
    public string MaxPlanningSecondsHint => MaxPlanningSeconds > 0 ? $"default: {MaxPlanningSeconds}" : "default: no limit";
    public string MaxRecordedDifferencesPerRunHint => MaxRecordedDifferencesPerRun > 0 ? $"default: {MaxRecordedDifferencesPerRun:N0}" : "default: unlimited";
}

/// <summary>GET /api/about.</summary>
public class ServiceAboutDto
{
    public string Version { get; set; } = string.Empty;
    public string Commit { get; set; } = string.Empty;
    public string BuildTimeUtc { get; set; } = string.Empty;
    public DateTime? StartedAtUtc { get; set; }
    public string? ServiceAccount { get; set; }
    public string? ChangesDate { get; set; }
    public string? Changes { get; set; }
}

/// <summary>The service's view of a job's next run (POST /api/schedule/preview).</summary>
public class SchedulePreviewDto
{
    public DateTime NowUtc { get; set; }
    public string ScheduleType { get; set; } = string.Empty;
    public bool IsEnabled { get; set; }
    public bool IsSaved { get; set; }
    public bool MatchesSaved { get; set; }
    public bool IsRunning { get; set; }
    public bool IsDue { get; set; }
    public DateTime? NextRunUtc { get; set; }
    public DateTime? FollowingRunUtc { get; set; }
    public DateTime? StoredNextRunUtc { get; set; }
    public DateTime? LastRunUtc { get; set; }
    public string? Error { get; set; }

    private static string When(DateTime utc)
    {
        utc = DateTime.SpecifyKind(utc, DateTimeKind.Utc);
        return $"{utc:yyyy-MM-dd HH:mm} UTC ({utc.ToLocalTime():ddd HH:mm} local)";
    }

    private static string In(TimeSpan t)
    {
        if (t <= TimeSpan.Zero) return "now";
        if (t.TotalDays >= 1) return $"in {(int)t.TotalDays}d {t.Hours}h";
        if (t.TotalHours >= 1) return $"in {(int)t.TotalHours}h {t.Minutes}m";
        if (t.TotalMinutes >= 1) return $"in {(int)t.TotalMinutes}m";
        return $"in {Math.Max(1, (int)t.TotalSeconds)}s";
    }

    /// <summary>One line for the job editor, e.g. "Next run: 2026-12-02 14:00 UTC (Wed 09:00 local), in 1h 12m · then 2026-12-03 ...".</summary>
    public string Describe()
    {
        if (Error != null) return $"Next run: none. {Error}";
        string suffix = !MatchesSaved ? "  (preview of the edited schedule: the service applies it once saved)" : string.Empty;
        if (ScheduleType == "Manual") return "Next run: none (Manual Only: runs only when you press Run Now)." + suffix;
        string running = IsRunning ? "A scan is running now. " : string.Empty;

        string next;
        if (NextRunUtc is DateTime n)
        {
            next = IsDue
                ? $"{When(n)}: due now, starts at the scheduler's next check (every ~10 s)"
                : $"{When(n)}, {In(n - NowUtc)}";
            if (FollowingRunUtc is DateTime f) next += $"  ·  then {When(f)}";
        }
        else if (IsDue)
        {
            next = "due now (first run): starts at the scheduler's next check (every ~10 s)";
        }
        else
        {
            next = "none (the schedule produces no future time)";
        }

        string disabled = IsEnabled ? string.Empty : "  ·  JOB DISABLED: the scheduler will not start it until enabled";
        return $"{running}Next run: {next}{disabled}{suffix}";
    }
}

public class DifferencePageResult
{
    public int TotalCount { get; set; }
    public int Skip { get; set; }
    public int Take { get; set; }
    public List<RecordedDifference> Items { get; set; } = new();
}

/// <summary>Thrown when the service could not be reached at all (connection refused).</summary>
public class ServiceOfflineException : Exception
{
    public ServiceOfflineException(string message, Exception? inner = null) : base(message, inner) { }
}

/// <summary>Thrown when the service replied with an error, or the request failed in a way that is not "offline".</summary>
public class ServiceApiException : Exception
{
    public System.Net.HttpStatusCode? StatusCode { get; }
    public ServiceApiException(string message, System.Net.HttpStatusCode? statusCode = null, Exception? inner = null)
        : base(message, inner) { StatusCode = statusCode; }
}

public class ServiceClient
{
    public const string DefaultBaseUrl = "http://localhost:5088";
    public const string SecretMask = "********";
    private const string OfflineWriteMessage = "The S3CompareService background service is not reachable. The service must be running to change jobs or control scans.";

    private readonly HttpClient _http;      // short calls
    private readonly HttpClient _longHttp;  // exports / large downloads
    private readonly SqliteConnectionFactory _directDbFactory;
    private readonly DatabaseMigrator _directMigrator;
    private readonly JobRepository _directJobRepo;
    private readonly ScanRunRepository _directScanRunRepo;
    private readonly DifferenceRepository _directDiffRepo;
    private readonly AuditLogRepository _directAuditRepo;
    private readonly SemaphoreSlim _directDbInitLock = new(1, 1);
    private volatile bool _directDbInitialized;

    public string BaseUrl { get; }

    public ServiceClient(string? baseUrl = null)
    {
        BaseUrl = (string.IsNullOrWhiteSpace(baseUrl) ? ResolveBaseUrl() : baseUrl).TrimEnd('/');

        var handler = new SocketsHttpHandler { PooledConnectionLifetime = TimeSpan.FromMinutes(5) };
        _http = CreateClient(handler, TimeSpan.FromSeconds(15));
        _longHttp = CreateClient(handler, TimeSpan.FromMinutes(30));

        _directDbFactory = new SqliteConnectionFactory();
        _directMigrator = new DatabaseMigrator(_directDbFactory);
        _directJobRepo = new JobRepository(_directDbFactory);
        _directScanRunRepo = new ScanRunRepository(_directDbFactory);
        _directDiffRepo = new DifferenceRepository(_directDbFactory);
        _directAuditRepo = new AuditLogRepository(_directDbFactory);
    }

    private HttpClient CreateClient(HttpMessageHandler handler, TimeSpan timeout)
    {
        var client = new HttpClient(handler, disposeHandler: false) { BaseAddress = new Uri(BaseUrl), Timeout = timeout };
        client.DefaultRequestHeaders.Add("X-S3Compare-Client", "ui");
        return client;
    }

    /// <summary>Order: env S3COMPARE_SERVICE_URL, then "ServiceUrl" in ui-settings.json next to the exe, then the default.</summary>
    public static string ResolveBaseUrl()
    {
        static bool Valid(string? v) =>
            Uri.TryCreate(v, UriKind.Absolute, out var u) && (u.Scheme == Uri.UriSchemeHttp || u.Scheme == Uri.UriSchemeHttps);

        var env = Environment.GetEnvironmentVariable("S3COMPARE_SERVICE_URL");
        if (Valid(env)) return env!.Trim();

        try
        {
            var path = Path.Combine(AppContext.BaseDirectory, "ui-settings.json");
            if (File.Exists(path))
            {
                using var doc = JsonDocument.Parse(File.ReadAllText(path),
                    new JsonDocumentOptions { AllowTrailingCommas = true, CommentHandling = JsonCommentHandling.Skip });
                foreach (var prop in doc.RootElement.EnumerateObject())
                {
                    if (prop.Name.Equals("ServiceUrl", StringComparison.OrdinalIgnoreCase) && prop.Value.ValueKind == JsonValueKind.String)
                    {
                        var v = prop.Value.GetString();
                        if (Valid(v)) return v!.Trim();
                    }
                }
            }
        }
        catch
        {
            // Ignore malformed settings; use the default.
        }
        return DefaultBaseUrl;
    }

    private async Task EnsureDirectDbInitializedAsync()
    {
        if (_directDbInitialized) return;
        await _directDbInitLock.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_directDbInitialized) return;
            await _directMigrator.MigrateAsync().ConfigureAwait(false);
            _directDbInitialized = true;
        }
        finally
        {
            _directDbInitLock.Release();
        }
    }

    // ---------- HTTP plumbing ----------

    private static bool IsConnectionRefused(Exception ex) =>
        ex is HttpRequestException { InnerException: SocketException { SocketErrorCode: SocketError.ConnectionRefused } };

    private async Task<HttpResponseMessage> SendAsync(HttpClient http, HttpRequestMessage request, HttpCompletionOption option = HttpCompletionOption.ResponseContentRead)
    {
        HttpResponseMessage resp;
        try
        {
            resp = await http.SendAsync(request, option).ConfigureAwait(false);
        }
        catch (HttpRequestException ex) when (IsConnectionRefused(ex))
        {
            throw new ServiceOfflineException($"Could not connect to the service at {BaseUrl} (connection refused).", ex);
        }
        catch (HttpRequestException ex)
        {
            throw new ServiceApiException($"Could not communicate with the service at {BaseUrl}: {ex.Message}", null, ex);
        }
        catch (TaskCanceledException ex)
        {
            throw new ServiceApiException($"The request to the service at {BaseUrl} timed out.", null, ex);
        }

        if (!resp.IsSuccessStatusCode)
        {
            string message = await ReadErrorAsync(resp).ConfigureAwait(false);
            var code = resp.StatusCode;
            resp.Dispose();
            throw new ServiceApiException(message, code);
        }
        return resp;
    }

    private static async Task<string> ReadErrorAsync(HttpResponseMessage resp)
    {
        string fallback = $"HTTP {(int)resp.StatusCode} {resp.ReasonPhrase}";
        string body;
        try { body = (await resp.Content.ReadAsStringAsync().ConfigureAwait(false)).Trim(); }
        catch { return fallback; }
        if (body.Length == 0) return fallback;

        string? extracted = null;
        try
        {
            using var doc = JsonDocument.Parse(body);
            if (doc.RootElement.ValueKind == JsonValueKind.Object)
            {
                foreach (var key in new[] { "message", "error", "detail", "title" })
                {
                    foreach (var prop in doc.RootElement.EnumerateObject())
                    {
                        if (prop.Name.Equals(key, StringComparison.OrdinalIgnoreCase)
                            && prop.Value.ValueKind == JsonValueKind.String
                            && !string.IsNullOrWhiteSpace(prop.Value.GetString()))
                        {
                            extracted = prop.Value.GetString();
                            break;
                        }
                    }
                    if (extracted != null) break;
                }
                if (extracted == null && doc.RootElement.TryGetProperty("errors", out var errs)) extracted = errs.ToString();
            }
        }
        catch (JsonException)
        {
            // plain-text body
        }

        string text = extracted ?? body;
        if (text.Length > 1000) text = text[..1000] + "...";
        return $"{fallback}: {text}";
    }

    private async Task<T> GetJsonAsync<T>(string url) where T : class
    {
        using var req = new HttpRequestMessage(HttpMethod.Get, url);
        using var resp = await SendAsync(_http, req).ConfigureAwait(false);
        var result = await resp.Content.ReadFromJsonAsync<T>().ConfigureAwait(false);
        return result ?? throw new ServiceApiException("The service returned an empty response.");
    }

    private async Task<HttpResponseMessage> SendJsonAsync<TBody>(HttpMethod method, string url, TBody body)
    {
        using var req = new HttpRequestMessage(method, url) { Content = JsonContent.Create(body) };
        return await SendAsync(_http, req).ConfigureAwait(false);
    }

    /// <summary>Write operation: never falls back to the database; an offline service becomes a clear error.</summary>
    private async Task<HttpResponseMessage> SendWriteAsync<TBody>(HttpMethod method, string url, TBody? body) where TBody : class
    {
        using var req = new HttpRequestMessage(method, url);
        if (body != null) req.Content = JsonContent.Create(body);
        try { return await SendAsync(_http, req).ConfigureAwait(false); }
        catch (ServiceOfflineException ex) { throw new ServiceApiException(OfflineWriteMessage, null, ex); }
    }

    private Task<HttpResponseMessage> SendWriteAsync(HttpMethod method, string url) => SendWriteAsync<object>(method, url, null);

    private static string MessageFromJson(JsonElement doc)
    {
        if (doc.ValueKind == JsonValueKind.Object)
            foreach (var prop in doc.EnumerateObject())
                if (prop.Name.Equals("message", StringComparison.OrdinalIgnoreCase) && prop.Value.ValueKind == JsonValueKind.String)
                    return prop.Value.GetString() ?? string.Empty;
        return string.Empty;
    }

    private static bool HasMask(string? v) => v == SecretMask;

    private static void MaskSecrets(ComparisonJob job)
    {
        if (!string.IsNullOrEmpty(job.BucketA?.SecretKey)) job.BucketA!.SecretKey = SecretMask;
        if (!string.IsNullOrEmpty(job.BucketB?.SecretKey)) job.BucketB!.SecretKey = SecretMask;
        if (job.AlertConfig != null)
        {
            if (!string.IsNullOrEmpty(job.AlertConfig.SmtpPassword)) job.AlertConfig.SmtpPassword = SecretMask;
            if (!string.IsNullOrEmpty(job.AlertConfig.AzureWebhookUrl)) job.AlertConfig.AzureWebhookUrl = SecretMask;
            if (!string.IsNullOrEmpty(job.AlertConfig.AzureAppInsightsConnectionString)) job.AlertConfig.AzureAppInsightsConnectionString = SecretMask;
        }
    }

    // ---------- Status / presets ----------

    /// <summary>
    /// The running service's version (GET /api/about). Null when offline; a DTO with Version "older than 1.22.0" when the
    /// service is reachable but predates the endpoint (404).
    /// </summary>
    public async Task<ServiceAboutDto?> GetAboutAsync()
    {
        try { return await GetJsonAsync<ServiceAboutDto>("/api/about").ConfigureAwait(false); }
        catch (ServiceApiException) { return new ServiceAboutDto { Version = "older than 1.22.0 (no version reporting)", Commit = "unknown", BuildTimeUtc = "unknown" }; }
        catch (Exception ex) when (ex is ServiceOfflineException or HttpRequestException or TaskCanceledException or JsonException) { return null; }
    }

    /// <summary>Live diagnostics of an active scan, or null when it is not active (or the service is unreachable).</summary>
    public async Task<ScanDiagnosticsSnapshot?> GetDiagnosticsAsync(string runId)
    {
        try { return await GetJsonAsync<ScanDiagnosticsSnapshot>($"/api/runs/{Uri.EscapeDataString(runId)}/diagnostics").ConfigureAwait(false); }
        catch (Exception ex) when (ex is ServiceOfflineException or ServiceApiException) { return null; }
    }

    /// <summary>The effective scan settings of the service; the built-in defaults when it is offline or too old to know the endpoint.</summary>
    public async Task<ScanDefaultsDto> GetScanDefaultsAsync()
    {
        try { return await GetJsonAsync<ScanDefaultsDto>("/api/settings/scan-defaults").ConfigureAwait(false); }
        catch (Exception ex) when (ex is ServiceOfflineException or ServiceApiException) { return new ScanDefaultsDto(); }
    }

    public async Task<ServiceStatusDto> GetStatusAsync()
    {
        try
        {
            return await GetJsonAsync<ServiceStatusDto>("/api/status").ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is ServiceOfflineException or ServiceApiException)
        {
            return new ServiceStatusDto
            {
                Service = "S3CompareService",
                Status = ex is ServiceOfflineException ? "Stopped / Offline" : "Unreachable",
                DatabasePath = DatabaseConfig.GetDefaultDatabasePath()
            };
        }
    }

    /// <summary>Reads the IdleMon reporter status. Returns null when the service cannot be reached or has no such endpoint.</summary>
    public async Task<IdleMonStatusDto?> GetIdleMonStatusAsync()
    {
        try
        {
            return await GetJsonAsync<IdleMonStatusDto>("/api/idlemon/status").ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is ServiceOfflineException or ServiceApiException or JsonException or NotSupportedException)
        {
            return null;
        }
    }

    public async Task<List<S3EndpointPreset>> GetPresetsAsync()
    {
        try { return await GetJsonAsync<List<S3EndpointPreset>>("/api/presets").ConfigureAwait(false); }
        catch (ServiceOfflineException) { return S3CompareService.Core.Engine.S3ClientFactory.GetWasabiEndpoints(); }
    }

    public async Task<(bool Success, string Message)> TestConnectionAsync(S3BucketConfig config, string? jobId = null, bool isBucketA = true)
    {
        try
        {
            using var resp = await SendJsonAsync(HttpMethod.Post, BucketTestUrl(jobId, isBucketA), config).ConfigureAwait(false);
            var doc = await resp.Content.ReadFromJsonAsync<JsonElement>().ConfigureAwait(false);
            bool ok = doc.TryGetProperty("success", out var s) && s.ValueKind == JsonValueKind.True;
            return (ok, MessageFromJson(doc));
        }
        catch (ServiceApiException ex)
        {
            return (false, ex.Message);
        }
        catch (ServiceOfflineException)
        {
            if (HasMask(config.SecretKey))
                return (false, "The service is offline and the stored secret key cannot be used for a direct test. Start the service or re-enter the secret key.");
            return await S3CompareService.Core.Engine.S3ClientFactory.TestConnectionAsync(config);
        }
    }

    // ---------- Jobs ----------

    /// <summary>
    /// The next run of a job as the service's scheduler computes it, for the schedule fields as currently edited. Only the
    /// schedule fields are sent (no credentials). Returns null when the service is not reachable.
    /// </summary>
    public async Task<SchedulePreviewDto?> PreviewScheduleAsync(ComparisonJob job)
    {
        var body = new ComparisonJob
        {
            Id = job.Id,
            Name = job.Name,
            ScheduleType = job.ScheduleType,
            CronExpression = job.CronExpression,
            IntervalMinutes = job.IntervalMinutes,
            IsEnabled = job.IsEnabled
        };
        try
        {
            using var resp = await SendJsonAsync(HttpMethod.Post, "/api/schedule/preview", body).ConfigureAwait(false);
            return await resp.Content.ReadFromJsonAsync<SchedulePreviewDto>().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is ServiceOfflineException or ServiceApiException or HttpRequestException or TaskCanceledException or JsonException)
        {
            return null;
        }
    }

    public async Task<List<ComparisonJob>> GetJobsAsync()
    {
        try
        {
            return await GetJsonAsync<List<ComparisonJob>>("/api/jobs").ConfigureAwait(false);
        }
        catch (ServiceOfflineException)
        {
            // Read-only fallback; secrets are masked client-side so they are never displayed or re-saved.
            await EnsureDirectDbInitializedAsync().ConfigureAwait(false);
            var jobs = await _directJobRepo.GetAllAsync().ConfigureAwait(false);
            foreach (var j in jobs) MaskSecrets(j);
            return jobs;
        }
    }

    /// <summary>Saves via the service only. Throws ServiceApiException (with the server's error text) on failure.</summary>
    public async Task SaveJobAsync(ComparisonJob job)
    {
        using var resp = await SendWriteAsync(HttpMethod.Put, $"/api/jobs/{Uri.EscapeDataString(job.Id)}", job).ConfigureAwait(false);
    }

    public async Task DeleteJobAsync(string id)
    {
        using var resp = await SendWriteAsync(HttpMethod.Delete, $"/api/jobs/{Uri.EscapeDataString(id)}").ConfigureAwait(false);
    }

    public async Task<(bool Success, string Message)> TriggerJobAsync(string jobId)
    {
        try
        {
            using var resp = await SendWriteAsync(HttpMethod.Post, $"/api/jobs/{Uri.EscapeDataString(jobId)}/run").ConfigureAwait(false);
            string msg = string.Empty;
            try { msg = MessageFromJson(await resp.Content.ReadFromJsonAsync<JsonElement>().ConfigureAwait(false)); } catch { }
            return (true, msg);
        }
        catch (ServiceApiException ex)
        {
            return (false, ex.Message);
        }
    }

    // ---------- Runs / differences / logs ----------

    public async Task<List<ScanRun>> GetRunsAsync(string? jobId = null, int count = 50)
    {
        try
        {
            string url = string.IsNullOrWhiteSpace(jobId) ? $"/api/runs?count={count}" : $"/api/runs?jobId={Uri.EscapeDataString(jobId)}&count={count}";
            return await GetJsonAsync<List<ScanRun>>(url).ConfigureAwait(false);
        }
        catch (ServiceOfflineException)
        {
            await EnsureDirectDbInitializedAsync().ConfigureAwait(false);
            return await _directScanRunRepo.GetRecentRunsAsync(count, jobId).ConfigureAwait(false);
        }
    }

    public async Task<List<BucketMetadataSnapshot>> GetSnapshotsAsync(string runId)
    {
        try
        {
            return await GetJsonAsync<List<BucketMetadataSnapshot>>($"/api/runs/{Uri.EscapeDataString(runId)}/snapshots").ConfigureAwait(false);
        }
        catch (ServiceOfflineException)
        {
            await EnsureDirectDbInitializedAsync().ConfigureAwait(false);
            return await _directScanRunRepo.GetMetadataSnapshotsAsync(runId).ConfigureAwait(false);
        }
    }

    public async Task<DifferencePageResult> GetDifferencesAsync(
        string runId,
        DifferenceType? type = null,
        bool? withinGracePeriod = null,
        string? searchKey = null,
        int skip = 0,
        int take = 50)
    {
        try
        {
            string url = $"/api/runs/{Uri.EscapeDataString(runId)}/differences?skip={skip}&take={take}";
            if (type.HasValue) url += $"&type={type.Value}";
            if (withinGracePeriod.HasValue) url += $"&withinGracePeriod={withinGracePeriod.Value}";
            if (!string.IsNullOrWhiteSpace(searchKey)) url += $"&searchKey={Uri.EscapeDataString(searchKey)}";

            return await GetJsonAsync<DifferencePageResult>(url).ConfigureAwait(false);
        }
        catch (ServiceOfflineException)
        {
            await EnsureDirectDbInitializedAsync().ConfigureAwait(false);
            var items = await _directDiffRepo.GetDifferencesAsync(runId, type, withinGracePeriod, searchKey, skip, take).ConfigureAwait(false);
            int total = await _directDiffRepo.GetDifferenceCountAsync(runId, type, withinGracePeriod, searchKey).ConfigureAwait(false);
            return new DifferencePageResult { TotalCount = total, Skip = skip, Take = take, Items = items };
        }
    }

    /// <summary>Streams the server-generated CSV/JSON export to <paramref name="destinationPath"/> (long timeout).</summary>
    public Task ExportRunAsync(string runId, bool json, bool includeGracePeriod, string destinationPath)
    {
        string url = $"/api/runs/{Uri.EscapeDataString(runId)}/export/{(json ? "json" : "csv")}?includeGracePeriod={(includeGracePeriod ? "true" : "false")}";
        return DownloadExportAsync(url, json ? "JSON" : "CSV", destinationPath);
    }

    /// <summary>
    /// Streams the Disparity Explorer's current view (same filter as <see cref="GetDifferencesAsync"/>, all pages) as CSV to
    /// <paramref name="destinationPath"/>.
    /// </summary>
    public Task ExportViewCsvAsync(string runId, DifferenceType? type, bool? withinGracePeriod, string? searchKey, string destinationPath)
    {
        var query = new List<string>();
        if (type.HasValue) query.Add($"type={type.Value}");
        if (withinGracePeriod.HasValue) query.Add($"withinGracePeriod={(withinGracePeriod.Value ? "true" : "false")}");
        if (!string.IsNullOrWhiteSpace(searchKey)) query.Add($"searchKey={Uri.EscapeDataString(searchKey)}");
        string url = $"/api/runs/{Uri.EscapeDataString(runId)}/export/view-csv" + (query.Count > 0 ? "?" + string.Join("&", query) : string.Empty);
        return DownloadExportAsync(url, "CSV", destinationPath);
    }

    private async Task DownloadExportAsync(string url, string format, string destinationPath)
    {
        bool json = format == "JSON";
        string tempPath = destinationPath + ".part";
        try
        {
            using var req = new HttpRequestMessage(HttpMethod.Get, url);
            using var resp = await SendAsync(_longHttp, req, HttpCompletionOption.ResponseHeadersRead).ConfigureAwait(false);
            long received = 0;
            try
            {
                await using var src = await resp.Content.ReadAsStreamAsync().ConfigureAwait(false);
                await using var dst = File.Create(tempPath);
                var chunk = new byte[81920];
                int n;
                while ((n = await src.ReadAsync(chunk).ConfigureAwait(false)) > 0)
                {
                    await dst.WriteAsync(chunk.AsMemory(0, n)).ConfigureAwait(false);
                    received += n;
                }
            }
            catch (Exception ex) when (ex is HttpRequestException or IOException)
            {
                // The service sent the headers, then stopped: an error while it was generating the file (it is in the
                // service's log), or the service stopped. Say so instead of the bare transport message.
                throw new ServiceApiException(
                    $"The service stopped sending the {(json ? "JSON" : "CSV")} export after {received / 1024.0 / 1024.0:N1} MB, so the file was not saved. "
                    + $"It probably hit an error while generating the file (see the service's log), or the service was stopped. Details: {ex.Message}", null, ex);
            }
            File.Move(tempPath, destinationPath, overwrite: true);
        }
        catch (ServiceOfflineException ex)
        {
            throw new ServiceApiException("The service must be running to export reports.", null, ex);
        }
        finally
        {
            try { if (File.Exists(tempPath)) File.Delete(tempPath); } catch { }
        }
    }

    public async Task<List<ServiceAuditLog>> GetLogsAsync(int count = 100)
    {
        try
        {
            return await GetJsonAsync<List<ServiceAuditLog>>($"/api/logs?count={count}").ConfigureAwait(false);
        }
        catch (ServiceOfflineException)
        {
            await EnsureDirectDbInitializedAsync().ConfigureAwait(false);
            return await _directAuditRepo.GetRecentLogsAsync(count).ConfigureAwait(false);
        }
    }

    // ---------- Scan controls ----------

    private async Task<(bool Success, string Message)> PostRunActionAsync(string runId, string action)
    {
        try
        {
            using var resp = await SendWriteAsync(HttpMethod.Post, $"/api/runs/{Uri.EscapeDataString(runId)}/{action}").ConfigureAwait(false);
            return (true, string.Empty);
        }
        catch (ServiceApiException ex)
        {
            return (false, ex.Message);
        }
    }

    /// <summary>Deletes a finished run (its stored differences are removed by the service in the background).</summary>
    public async Task<(bool Success, string Message)> DeleteRunAsync(string runId)
    {
        try
        {
            using var resp = await SendWriteAsync(HttpMethod.Delete, $"/api/runs/{Uri.EscapeDataString(runId)}").ConfigureAwait(false);
            return (true, string.Empty);
        }
        catch (ServiceOfflineException)
        {
            return (false, "The service must be running to delete runs.");
        }
        catch (ServiceApiException ex)
        {
            return (false, ex.Message);
        }
    }

    public Task<(bool Success, string Message)> PauseRunAsync(string runId) => PostRunActionAsync(runId, "pause");
    public Task<(bool Success, string Message)> ResumeRunAsync(string runId) => PostRunActionAsync(runId, "resume");
    public Task<(bool Success, string Message)> CancelRunAsync(string runId) => PostRunActionAsync(runId, "cancel");

    // ---------- Alert tests ----------

    private static bool AlertHasMaskedSecrets(JobAlertConfig c) =>
        HasMask(c.SmtpPassword) || HasMask(c.AzureWebhookUrl) || HasMask(c.AzureAppInsightsConnectionString);

    private static string BucketTestUrl(string? jobId, bool isBucketA)
    {
        string query = JobQuery(jobId);
        return query.Length == 0 ? "/api/test-connection" : $"/api/test-connection{query}&bucket={(isBucketA ? "A" : "B")}";
    }

    // Lets the service resolve masked secrets from the stored job.
    private static string JobQuery(string? jobId) =>
        string.IsNullOrWhiteSpace(jobId) ? "" : "?jobId=" + Uri.EscapeDataString(jobId);

    private async Task<(bool Success, string Message)> TestAlertAsync(
        string endpoint,
        string? jobId,
        JobAlertConfig config,
        Func<S3CompareService.Core.Notifications.AlertNotificationService, Task<(bool Success, string Message)>> direct)
    {
        try
        {
            using var resp = await SendJsonAsync(HttpMethod.Post, endpoint + JobQuery(jobId), config).ConfigureAwait(false);
            var result = await resp.Content.ReadFromJsonAsync<AlertTestResponse>().ConfigureAwait(false);
            return result != null ? (result.Success, result.Message) : (false, "The service returned an empty response.");
        }
        catch (ServiceApiException ex)
        {
            return (false, ex.Message);
        }
        catch (ServiceOfflineException)
        {
            if (AlertHasMaskedSecrets(config))
                return (false, "The service is offline and stored secrets cannot be used for a direct test. Start the service or re-enter the secret values.");
            return await direct(new S3CompareService.Core.Notifications.AlertNotificationService());
        }
    }

    public Task<(bool Success, string Message)> TestSmtpAsync(JobAlertConfig config, string? jobId = null) =>
        TestAlertAsync("/api/alerts/test-smtp", jobId, config, s => s.TestSmtpConnectionAsync(config));

    public Task<(bool Success, string Message)> TestAzureWebhookAsync(JobAlertConfig config, string? jobId = null) =>
        TestAlertAsync("/api/alerts/test-azure-webhook", jobId, config, s => s.TestAzureWebhookAsync(config));

    public Task<(bool Success, string Message)> TestDailyDigestAsync(JobAlertConfig config, ComparisonJob job) =>
        TestAlertAsync("/api/alerts/test-daily-digest", job.Id, config, s => s.SendTestDailyDigestAsync(config, job));
}

public class AlertTestResponse
{
    public bool Success { get; set; }
    public string Message { get; set; } = string.Empty;
}
