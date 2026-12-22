using System.Collections.ObjectModel;
using System.Diagnostics;
using System.IO;
using System.Windows;
using System.Windows.Threading;
using Microsoft.Win32;
using S3CompareService.Core.Engine;
using S3CompareService.Core.IdleMon;
using S3CompareService.Core.Models;
using S3CompareService.Core.Storage;
using S3CompareService.UI.Common;
using S3CompareService.UI.Services;

namespace S3CompareService.UI.ViewModels;

public class MainViewModel : ViewModelBase
{
    private readonly ServiceClient _client;
    private readonly DispatcherTimer _timer;
    private readonly DispatcherTimer _scheduleTimer;

    // Service Status
    private ServiceStatusDto _serviceStatus = new();
    public ServiceStatusDto ServiceStatus
    {
        get => _serviceStatus;
        set => SetField(ref _serviceStatus, value);
    }

    // IdleMon card (read-only; refreshed on the same cycle as the service status)
    private IdleMonCardView _idleMon = IdleMonCardView.From(null, DateTime.UtcNow);
    public IdleMonCardView IdleMon
    {
        get => _idleMon;
        private set => SetField(ref _idleMon, value);
    }

    // Scan Diagnostics tab (polled with the status while a scan is active)
    private ScanDiagnosticsSnapshot? _diagnostics;
    public ScanDiagnosticsSnapshot? Diagnostics
    {
        get => _diagnostics;
        private set
        {
            if (SetField(ref _diagnostics, value))
            {
                OnPropertyChanged(nameof(DiagnosticsSummary));
                OnPropertyChanged(nameof(DiagnosticsPartitionsNote));
                OnPropertyChanged(nameof(DiagnosticsIssuesText));
            }
        }
    }
    public string DiagnosticsSummary => _diagnostics == null
        ? "No scan is active. Start a scan (Comparison Jobs, Run Now) and this tab shows its phase, planner, request rates, partitions and in-flight operations."
        : ScanDiagnosticsFormatter.Summary(_diagnostics, includeRecentIssues: false);
    public string DiagnosticsIssuesText => _diagnostics == null ? string.Empty : _diagnostics.Issues.Text;
    public ObservableCollection<ScanIssueInfo> DiagnosticsRecentIssues { get; } = new();
    public string DiagnosticsPartitionsNote => _diagnostics == null || _diagnostics.PartitionsOmitted <= 0
        ? string.Empty
        : $"Showing {_diagnostics.Partitions.Count} of {_diagnostics.PartitionsTotal} partitions (active first, then queued, then the most recently finished); {_diagnostics.PartitionsOmitted} not shown.";
    public ObservableCollection<PartitionRow> DiagnosticsPartitions { get; } = new();

    // Effective service defaults, shown as grey hints in empty job performance boxes
    private ScanDefaultsDto _scanDefaults = new();
    public ScanDefaultsDto ScanDefaults
    {
        get => _scanDefaults;
        private set => SetField(ref _scanDefaults, value);
    }
    private bool _scanDefaultsFromService;
    private int _logRefreshTicks;

    private ActiveScanDto? _currentActiveScan;
    public ActiveScanDto? CurrentActiveScan
    {
        get => _currentActiveScan;
        set
        {
            if (SetField(ref _currentActiveScan, value))
            {
                OnPropertyChanged(nameof(HasActiveScan));
                RaiseScanCommandsChanged();
            }
        }
    }
    public bool HasActiveScan => _currentActiveScan != null;

    private void RaiseScanCommandsChanged()
    {
        PauseActiveScanCommand?.RaiseCanExecuteChanged();
        ResumeActiveScanCommand?.RaiseCanExecuteChanged();
        CancelActiveScanCommand?.RaiseCanExecuteChanged();
    }

    private void RaiseJobCommandsChanged()
    {
        DeleteJobCommand?.RaiseCanExecuteChanged();
        RunJobNowCommand?.RaiseCanExecuteChanged();
        SaveJobCommand?.RaiseCanExecuteChanged();
    }

    // Jobs created in the UI that the service has not stored yet
    private readonly HashSet<string> _unsavedJobIds = new();
    private bool IsSelectedJobUnsaved => SelectedJob != null && _unsavedJobIds.Contains(SelectedJob.Id);

    private string _statusMessage = "Ready";
    public string StatusMessage
    {
        get => _statusMessage;
        set => SetField(ref _statusMessage, value);
    }

    // Jobs
    public ObservableCollection<ComparisonJob> Jobs { get; } = new();

    private ComparisonJob? _selectedJob;
    public ComparisonJob? SelectedJob
    {
        get => _selectedJob;
        set
        {
            if (value != null && value.AlertConfig == null)
            {
                value.AlertConfig = new JobAlertConfig();
            }
            if (SetField(ref _selectedJob, value))
            {
                OnPropertyChanged(nameof(HasSelectedJob));
                SyncPresetSelection();
                RaiseJobCommandsChanged();
                UpdateCurrentActiveScan();
            }
        }
    }
    public bool HasSelectedJob => SelectedJob != null;

    // ---------- About tab ----------
    private static readonly S3CompareService.Core.BuildInfo UiBuild = S3CompareService.Core.BuildInfo.For(typeof(MainViewModel).Assembly);
    public string AboutUiVersion => UiBuild.Display;

    private string _aboutServiceVersion = "checking...";
    public string AboutServiceVersion { get => _aboutServiceVersion; set => SetField(ref _aboutServiceVersion, value); }

    private string _aboutMatch = string.Empty;
    public string AboutMatch { get => _aboutMatch; set => SetField(ref _aboutMatch, value); }

    private string _aboutMatchColor = "#888888";
    public string AboutMatchColor { get => _aboutMatchColor; set => SetField(ref _aboutMatchColor, value); }

    private string _aboutCurrentChanges = string.Empty;
    public string AboutCurrentChanges { get => _aboutCurrentChanges; set => SetField(ref _aboutCurrentChanges, value); }

    public string AboutHistory { get; } = string.Join("\n\n",
        S3CompareService.Core.Changelog.Entries.Select(e => $"{e.Version}  ({e.Date})\n{e.Changes}"));

    public RelayCommand RefreshAboutCommand { get; private set; } = null!;
    private int _aboutTicks;

    private async Task RefreshAboutAsync()
    {
        var about = await _client.GetAboutAsync();
        string version;
        if (about == null)
        {
            AboutServiceVersion = "unknown: the service is not reachable";
            AboutMatch = "Cannot compare: service offline.";
            AboutMatchColor = "#F48771";
            version = UiBuild.Version;
        }
        else
        {
            AboutServiceVersion = $"{about.Version} (commit {about.Commit}, built {about.BuildTimeUtc} UTC)"
                + (about.StartedAtUtc is DateTime s ? $"\nService started {DateTime.SpecifyKind(s, DateTimeKind.Utc):yyyy-MM-dd HH:mm:ss} UTC ({DateTime.SpecifyKind(s, DateTimeKind.Utc).ToLocalTime():yyyy-MM-dd HH:mm} local)" : string.Empty)
                + (string.IsNullOrEmpty(about.ServiceAccount) ? string.Empty : $", running as {about.ServiceAccount}");
            version = about.Version;
            if (about.Version == UiBuild.Version && about.Commit == UiBuild.Commit)
            {
                AboutMatch = $"✔ UI and service are the same build ({UiBuild.Version}, commit {UiBuild.Commit}).";
                AboutMatchColor = "#81C784";
            }
            else if (about.Version == UiBuild.Version)
            {
                AboutMatch = $"✔ Same version {UiBuild.Version}, built from different commits (UI {UiBuild.Commit}, service {about.Commit}).";
                AboutMatchColor = "#FFD166";
            }
            else
            {
                AboutMatch = $"⚠ VERSION MISMATCH: UI {UiBuild.Version}, service {about.Version}. Deploy both from the same publish.";
                AboutMatchColor = "#F48771";
            }
        }
        // Changes of the running service's version: from the service when it reports them, else from the UI's own copy.
        string? changes = about?.Changes ?? S3CompareService.Core.Changelog.For(version)?.Changes;
        AboutCurrentChanges = changes != null ? $"Changes in {version}:\n{changes}" : $"No change notes for {version}.";
    }

    // Next run as the service sees it (POST /api/schedule/preview), refreshed after edits and every 15 s.
    private string _nextRunDisplay = string.Empty;
    public string NextRunDisplay
    {
        get => _nextRunDisplay;
        set => SetField(ref _nextRunDisplay, value);
    }

    private string _nextRunColor = "#9CDCFE";
    public string NextRunColor
    {
        get => _nextRunColor;
        set => SetField(ref _nextRunColor, value);
    }

    private string? _scheduleSignature;
    private DateTime _scheduleEditedAt = DateTime.MinValue, _scheduleFetchedAt = DateTime.MinValue;
    private bool _schedulePreviewBusy;

    private static string ScheduleSignature(ComparisonJob j) =>
        $"{j.Id}|{j.ScheduleType}|{j.CronExpression}|{j.IntervalMinutes}|{j.IsEnabled}";

    private async Task OnScheduleTickAsync()
    {
        var job = SelectedJob;
        if (job == null) { _scheduleSignature = null; NextRunDisplay = string.Empty; return; }
        if (_schedulePreviewBusy) return;

        var now = DateTime.UtcNow;
        var sig = ScheduleSignature(job);
        if (sig != _scheduleSignature)
        {
            bool sameJob = _scheduleSignature?.Split('|')[0] == job.Id;
            _scheduleSignature = sig;
            _scheduleEditedAt = sameJob ? now : DateTime.MinValue; // switching jobs refreshes at once; typing waits
            _scheduleFetchedAt = DateTime.MinValue;
            if (sameJob) NextRunDisplay = "Next run: checking with the service...";
        }
        bool settled = now - _scheduleEditedAt >= TimeSpan.FromMilliseconds(600);
        bool stale = now - _scheduleFetchedAt >= TimeSpan.FromSeconds(15);
        if (!settled || !stale && _scheduleFetchedAt != DateTime.MinValue) return;

        _schedulePreviewBusy = true;
        try
        {
            var preview = await _client.PreviewScheduleAsync(job);
            _scheduleFetchedAt = DateTime.UtcNow;
            if (!ReferenceEquals(job, SelectedJob) || ScheduleSignature(job) != _scheduleSignature) return; // edited meanwhile
            if (preview == null)
            {
                NextRunDisplay = "Next run: unknown (service offline or not responding)";
                NextRunColor = "#F48771";
                return;
            }
            NextRunDisplay = preview.Describe();
            NextRunColor = preview.Error != null ? "#F48771"
                : !preview.IsEnabled && preview.ScheduleType != "Manual" ? "#FFD166"
                : "#9CDCFE";
        }
        finally { _schedulePreviewBusy = false; }
    }

    // Presets
    public ObservableCollection<S3EndpointPreset> PresetsA { get; } = new();
    public ObservableCollection<S3EndpointPreset> PresetsB { get; } = new();

    private S3EndpointPreset? _selectedPresetA;
    public S3EndpointPreset? SelectedPresetA
    {
        get => _selectedPresetA;
        set
        {
            // Only a user pick (not a display sync) may change the job's endpoint/region.
            if (SetField(ref _selectedPresetA, value) && !_syncingPresets && value != null && SelectedJob != null
                && !string.IsNullOrWhiteSpace(value.Url))
            {
                SelectedJob.BucketA.EndpointUrl = value.Url;
                SelectedJob.BucketA.Region = value.Region;
            }
        }
    }

    private S3EndpointPreset? _selectedPresetB;
    public S3EndpointPreset? SelectedPresetB
    {
        get => _selectedPresetB;
        set
        {
            if (SetField(ref _selectedPresetB, value) && !_syncingPresets && value != null && SelectedJob != null
                && !string.IsNullOrWhiteSpace(value.Url))
            {
                SelectedJob.BucketB.EndpointUrl = value.Url;
                SelectedJob.BucketB.Region = value.Region;
            }
        }
    }

    // Runs History
    public ObservableCollection<ScanRun> Runs { get; } = new();

    /// <summary>One entry of the run history's job filter; JobId null = all jobs.</summary>
    public sealed record RunJobFilter(string? JobId, string Name)
    {
        public override string ToString() => Name;
    }

    public static readonly RunJobFilter AllJobsFilter = new(null, "All jobs");

    /// <summary>"All jobs", then every saved job and every job that still has runs (a deleted job shows "(deleted)").</summary>
    public ObservableCollection<RunJobFilter> RunJobFilters { get; } = new() { AllJobsFilter };

    private RunJobFilter _selectedRunJobFilter = AllJobsFilter;
    private bool _rebuildingRunJobFilters;
    public RunJobFilter? SelectedRunJobFilter
    {
        get => _selectedRunJobFilter;
        set
        {
            // While the list is rebuilt the ComboBox briefly clears its selection: keep the filter.
            if (_rebuildingRunJobFilters || value == null) return;
            if (SetField(ref _selectedRunJobFilter, value))
                _ = SafeAsync(LoadRunsAsync, "filter runs");
        }
    }

    // Job names seen in runs (kept so a deleted job with runs stays in the filter).
    private readonly Dictionary<string, string> _jobNamesFromRuns = new();

    private void RebuildRunJobFilters()
    {
        var names = new Dictionary<string, string>();
        foreach (var kv in _jobNamesFromRuns) names[kv.Key] = kv.Value + " (deleted)";
        foreach (var j in Jobs.Where(j => !_unsavedJobIds.Contains(j.Id))) names[j.Id] = j.Name;
        var desired = new List<RunJobFilter> { AllJobsFilter };
        desired.AddRange(names.OrderBy(kv => kv.Value, StringComparer.CurrentCultureIgnoreCase).Select(kv => new RunJobFilter(kv.Key, kv.Value)));
        if (desired.SequenceEqual(RunJobFilters)) return;

        string? keepId = _selectedRunJobFilter.JobId;
        _rebuildingRunJobFilters = true;
        try
        {
            RunJobFilters.Clear();
            foreach (var f in desired) RunJobFilters.Add(f);
            _selectedRunJobFilter = RunJobFilters.FirstOrDefault(f => f.JobId == keepId)
                ?? (keepId == null ? AllJobsFilter : new RunJobFilter(keepId, "(job no longer listed)"));
            if (!RunJobFilters.Contains(_selectedRunJobFilter)) RunJobFilters.Add(_selectedRunJobFilter);
        }
        finally
        {
            _rebuildingRunJobFilters = false;
        }
        OnPropertyChanged(nameof(SelectedRunJobFilter));
    }

    /// <summary>
    /// Exports the run history for the selected job filter (all jobs or one) as CSV: one row per run with its timing,
    /// status and counts, without any difference rows. Up to the newest 1,000 runs, which is more than the grid shows.
    /// </summary>
    private async Task ExportRunHistoryAsync()
    {
        var filter = _selectedRunJobFilter;
        string scope = filter.JobId == null ? "all_jobs" : SanitizeFileName(filter.Name);
        var dlg = new SaveFileDialog
        {
            FileName = $"s3compare_run_history_{scope}_{DateTime.Now:yyyyMMdd_HHmm}.csv",
            Filter = "CSV Files (*.csv)|*.csv",
            Title = $"Export run history ({filter.Name})"
        };
        if (dlg.ShowDialog() != true) return;

        try
        {
            StatusMessage = $"Exporting run history ({filter.Name})...";
            var runs = await _client.GetRunsAsync(filter.JobId, RunHistoryExportLimit);
            await File.WriteAllTextAsync(dlg.FileName, RunHistoryExporter.ToCsv(runs), new System.Text.UTF8Encoding(true));
            StatusMessage = $"Exported {runs.Count:N0} run(s) to {dlg.FileName}";
            string limitNote = runs.Count >= RunHistoryExportLimit ? $"\n\nOnly the newest {RunHistoryExportLimit:N0} runs are exported." : string.Empty;
            MessageBox.Show($"Exported the run history to {dlg.FileName}\n\nJobs: {filter.Name}\nRuns: {runs.Count:N0} (newest first, no scan result rows){limitNote}",
                "Export History", MessageBoxButton.OK, MessageBoxImage.Information);
        }
        catch (Exception ex)
        {
            StatusMessage = "Export of the run history failed.";
            MessageBox.Show($"Export failed:\n{ex.Message}", "Export History", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    private const int RunHistoryExportLimit = 1000;

    private ScanRun? _selectedRun;
    public ScanRun? SelectedRun
    {
        get => _selectedRun;
        set
        {
            if (SetField(ref _selectedRun, value))
            {
                OnPropertyChanged(nameof(HasSelectedRun));
                if (value?.Id != _storedCountRunId) { _storedDifferenceCount = -1; _storedCountRunId = null; }
                RaiseTruncationWarning();
                if (!_suppressRunReload) _ = SafeAsync(() => LoadRunDetailsAsync(value), "load run details");
                UpdateCurrentActiveScan();
            }
        }
    }
    private bool _suppressRunReload;
    public bool HasSelectedRun => SelectedRun != null;

    // ---- Stored-differences limit: a run that hit it holds only the first N rows ----
    private long _storedDifferenceCount = -1;
    private string? _storedCountRunId;

    /// <summary>True when the selected run hit the stored-differences limit (its list and exports are incomplete).</summary>
    public bool ShowTruncationWarning => SelectedRun?.DifferencesTruncated == true;

    /// <summary>"Only 100,000 of 1,000,000 differences were stored ..." for the Disparity Explorer banner and the export dialog.</summary>
    public string TruncationWarning
    {
        get
        {
            var run = SelectedRun;
            if (run == null || !run.DifferencesTruncated) return string.Empty;
            string stored = _storedDifferenceCount >= 0 && _storedCountRunId == run.Id ? _storedDifferenceCount.ToString("N0") : "only some";
            var m = System.Text.RegularExpressions.Regex.Match(run.ScanWindowNotes ?? string.Empty, @"only the first ([\d,.Â â€¯ ]+) differences");
            string cap = m.Success ? $" (limit: {m.Groups[1].Value.Trim()} stored differences per run)" : string.Empty;
            return $"âš  LIMIT REACHED: {stored} of {run.TotalDifferences:N0} differences were stored for this run{cap}. "
                + "The counters are exact, but this list and the CSV/JSON exports contain only the stored rows (with parallel scanning, the first ones found, not the first by key). "
                + "To keep them all, raise \"Max Stored Differences\" for this job (Comparison Jobs > Performance / Throttling; 0 = unlimited) or S3Compare:MaxRecordedDifferencesPerRun for the service, then run a new scan.";
        }
    }

    private void RaiseTruncationWarning()
    {
        OnPropertyChanged(nameof(ShowTruncationWarning));
        OnPropertyChanged(nameof(TruncationWarning));
    }

    /// <summary>Counts the rows stored for a truncated run (unfiltered), for the banner.</summary>
    private async Task LoadStoredDifferenceCountAsync(ScanRun run)
    {
        if (!run.DifferencesTruncated || _storedCountRunId == run.Id) return;
        var page = await _client.GetDifferencesAsync(run.Id, null, null, null, 0, 1);
        if (SelectedRun?.Id != run.Id) return;
        _storedDifferenceCount = page.TotalCount;
        _storedCountRunId = run.Id;
        RaiseTruncationWarning();
    }

    public ObservableCollection<BucketMetadataSnapshot> SelectedRunSnapshots { get; } = new();

    // Differences Explorer
    public ObservableCollection<RecordedDifference> Differences { get; } = new();

    private RecordedDifference? _selectedDifference;
    public RecordedDifference? SelectedDifference
    {
        get => _selectedDifference;
        set
        {
            // Ignore the transient null the grid reports while items are replaced.
            if (value == null && _isUpdatingDifferences) return;
            if (SetField(ref _selectedDifference, value))
            {
                OnPropertyChanged(nameof(SelectedFullKeyA));
                OnPropertyChanged(nameof(SelectedFullKeyB));
                OnPropertyChanged(nameof(SelectedBucketNameA));
                OnPropertyChanged(nameof(SelectedBucketNameB));
            }
        }
    }
    private bool _isUpdatingDifferences;

    /// <summary>
    /// Copies the explorer rows selected in the grid (the command parameter is the grid's SelectedItems) to the clipboard as
    /// tab-separated text with a header line, in the grid's order. Export View is unaffected by the selection.
    /// </summary>
    private void CopySelectedDifferences(object? parameter)
    {
        if (parameter is not System.Collections.IList selected || selected.Count == 0) return;
        var rows = selected.OfType<RecordedDifference>().OrderBy(d => Differences.IndexOf(d)).ToList();
        try
        {
            Clipboard.SetText(DifferenceClipboardFormatter.Format(rows));
            StatusMessage = $"Copied {rows.Count:N0} row(s) with headers to the clipboard.";
        }
        catch (Exception ex)
        {
            StatusMessage = $"Copy to clipboard failed: {ex.Message}";
        }
    }

    // Differences store keys relative to each bucket's prefix; the detail card shows the full object key per bucket
    // (the job's current prefix + key) so it can be copied straight into an S3 browser.
    private ComparisonJob? SelectedRunJob => SelectedRun == null ? null : Jobs.FirstOrDefault(j => j.Id == SelectedRun.JobId);
    public string SelectedBucketNameA => SelectedRunJob?.BucketA.BucketName ?? string.Empty;
    public string SelectedBucketNameB => SelectedRunJob?.BucketB.BucketName ?? string.Empty;
    public string SelectedFullKeyA => SelectedDifference == null ? string.Empty : (SelectedRunJob?.BucketA.Prefix ?? string.Empty) + SelectedDifference.Key;
    public string SelectedFullKeyB => SelectedDifference == null ? string.Empty : (SelectedRunJob?.BucketB.Prefix ?? string.Empty) + SelectedDifference.Key;

    private DifferenceType? _filterType = null;
    public DifferenceType? FilterType
    {
        get => _filterType;
        set
        {
            if (SetField(ref _filterType, value))
            {
                OnPropertyChanged(nameof(FilterTypeTag));
                _diffPageIndex = 0;
                _ = SafeAsync(LoadDifferencesAsync, "load differences");
            }
        }
    }

    public string FilterTypeTag
    {
        get => _filterType?.ToString() ?? "All";
        set
        {
            if (string.IsNullOrEmpty(value) || value == "All")
                FilterType = null;
            else if (Enum.TryParse<DifferenceType>(value, out var parsed))
                FilterType = parsed;
        }
    }

    private int _gracePeriodFilterMode = 0; // 0 = Confirmed Disparities Only, 1 = All Raw Differences, 2 = In-Flight Only
    public int GracePeriodFilterMode
    {
        get => _gracePeriodFilterMode;
        set
        {
            if (SetField(ref _gracePeriodFilterMode, value))
            {
                _diffPageIndex = 0;
                _ = SafeAsync(LoadDifferencesAsync, "load differences");
            }
        }
    }

    private CancellationTokenSource? _searchDebounceCts;
    private string _filterSearchKey = string.Empty;
    public string FilterSearchKey
    {
        get => _filterSearchKey;
        set
        {
            if (SetField(ref _filterSearchKey, value))
            {
                _diffPageIndex = 0;
                _ = DebouncedLoadDifferencesAsync();
            }
        }
    }

    private async Task DebouncedLoadDifferencesAsync()
    {
        _searchDebounceCts?.Cancel();
        _searchDebounceCts?.Dispose();
        var cts = new CancellationTokenSource();
        _searchDebounceCts = cts;

        try
        {
            await Task.Delay(200, cts.Token);
            await SafeAsync(LoadDifferencesAsync, "load differences");
        }
        catch (OperationCanceledException)
        {
        }
    }

    private int _diffPageIndex = 0;
    private int _diffPageSize = 50;
    private int _diffTotalCount = 0;
    private long _diffRequestVersion = 0;
    private bool _isPolling = false;
    private bool _wasScanActive = false;

    public string PaginationDisplay => _diffTotalCount == 0 ? "0 / 0" : $"{_diffPageIndex * _diffPageSize + 1} - {Math.Min((_diffPageIndex + 1) * _diffPageSize, _diffTotalCount)} of {_diffTotalCount:N0}";

    // Audit Logs
    public ObservableCollection<ServiceAuditLog> AuditLogs { get; } = new();

    // Commands
    public RelayCommand RefreshStatusCommand { get; }
    public RelayCommand StartServiceCommand { get; }
    public RelayCommand StopServiceCommand { get; }
    public RelayCommand RestartServiceCommand { get; }

    public RelayCommand PauseActiveScanCommand { get; }
    public RelayCommand ResumeActiveScanCommand { get; }
    public RelayCommand CancelActiveScanCommand { get; }

    public RelayCommand NewJobCommand { get; }
    public RelayCommand SaveJobCommand { get; }
    public RelayCommand DeleteJobCommand { get; }
    public RelayCommand RunJobNowCommand { get; }
    public RelayCommand TestConnectionACommand { get; }
    public RelayCommand TestConnectionBCommand { get; }
    public RelayCommand TestSmtpCommand { get; }
    public RelayCommand TestAzureWebhookCommand { get; }
    public RelayCommand TestDailyDigestCommand { get; }

    public RelayCommand RefreshRunsCommand { get; }
    public RelayCommand DeleteRunsCommand { get; }
    public RelayCommand ExportRunHistoryCommand { get; }
    public RelayCommand RefreshDifferencesCommand { get; }
    public RelayCommand NextDiffPageCommand { get; }
    public RelayCommand PrevDiffPageCommand { get; }

    public RelayCommand ExportCsvCommand { get; }
    public RelayCommand ExportJsonCommand { get; }
    public RelayCommand ExportViewCsvCommand { get; }
    public RelayCommand CopySelectedDifferencesCommand { get; }
    public RelayCommand RefreshLogsCommand { get; }

    public MainViewModel()
    {
        _client = new ServiceClient();

        RefreshStatusCommand = new RelayCommand(async () => await RefreshStatusAsync());
        StartServiceCommand = new RelayCommand(() => RunServiceControl("start"));
        StopServiceCommand = new RelayCommand(() => RunServiceControl("stop"));
        RestartServiceCommand = new RelayCommand(() => RunServiceControl("restart"));

        PauseActiveScanCommand = new RelayCommand(
            async () => await RunScanActionAsync(_client.PauseRunAsync, "pause"),
            () => CurrentActiveScan != null && !CurrentActiveScan.IsPaused);
        ResumeActiveScanCommand = new RelayCommand(
            async () => await RunScanActionAsync(_client.ResumeRunAsync, "resume"),
            () => CurrentActiveScan != null && CurrentActiveScan.IsPaused);
        CancelActiveScanCommand = new RelayCommand(
            async () => await RunScanActionAsync(_client.CancelRunAsync, "cancel"),
            () => CurrentActiveScan != null);

        NewJobCommand = new RelayCommand(CreateNewJob);
        SaveJobCommand = new RelayCommand(async () => await SaveJobAsync(), () => SelectedJob != null);
        DeleteJobCommand = new RelayCommand(async () => await DeleteJobAsync(), () => SelectedJob != null);
        RunJobNowCommand = new RelayCommand(async () => await TriggerSelectedJobAsync(), () => SelectedJob != null && !IsSelectedJobUnsaved);

        TestConnectionACommand = new RelayCommand(async () => await TestConnectionAsync(true));
        TestConnectionBCommand = new RelayCommand(async () => await TestConnectionAsync(false));
        TestSmtpCommand = new RelayCommand(async () => await TestSmtpAsync());
        TestAzureWebhookCommand = new RelayCommand(async () => await TestAzureWebhookAsync());
        TestDailyDigestCommand = new RelayCommand(async () => await TestDailyDigestAsync());

        RefreshRunsCommand = new RelayCommand(async () => await SafeAsync(LoadRunsAsync, "load runs"));
        DeleteRunsCommand = new RelayCommand(async p => await DeleteRunsAsync(p));
        ExportRunHistoryCommand = new RelayCommand(async () => await ExportRunHistoryAsync());
        RefreshDifferencesCommand = new RelayCommand(async () => await SafeAsync(LoadDifferencesAsync, "load differences"));
        NextDiffPageCommand = new RelayCommand(async () =>
        {
            if ((_diffPageIndex + 1) * _diffPageSize < _diffTotalCount)
            {
                _diffPageIndex++;
                await SafeAsync(LoadDifferencesAsync, "load differences");
            }
        });
        PrevDiffPageCommand = new RelayCommand(async () =>
        {
            if (_diffPageIndex > 0)
            {
                _diffPageIndex--;
                await SafeAsync(LoadDifferencesAsync, "load differences");
            }
        });

        ExportCsvCommand = new RelayCommand(async () => await ExportReportAsync(false));
        ExportJsonCommand = new RelayCommand(async () => await ExportReportAsync(true));
        ExportViewCsvCommand = new RelayCommand(async () => await ExportCurrentViewAsync());
        CopySelectedDifferencesCommand = new RelayCommand(CopySelectedDifferences, p => p is System.Collections.IList { Count: > 0 });
        RefreshLogsCommand = new RelayCommand(async () => await SafeAsync(LoadLogsAsync, "load logs"));

        // Initialize presets
        var presets = S3ClientFactory.GetWasabiEndpoints();
        foreach (var p in presets)
        {
            PresetsA.Add(p);
            PresetsB.Add(p);
        }

        // Timer for periodic polling
        _timer = new DispatcherTimer { Interval = TimeSpan.FromSeconds(1.5) };
        _timer.Tick += async (_, _) => await OnTimerTickAsync();
        _timer.Start();

        _scheduleTimer = new DispatcherTimer { Interval = TimeSpan.FromSeconds(1) };
        _scheduleTimer.Tick += async (_, _) =>
        {
            try { await OnScheduleTickAsync(); } catch (Exception ex) { NextRunDisplay = $"Next run: error ({ex.Message})"; }
            if (++_aboutTicks % 30 == 0) { try { await RefreshAboutAsync(); } catch { } } // picks up a redeployed service
        };
        RefreshAboutCommand = new RelayCommand(async () => { try { await RefreshAboutAsync(); } catch (Exception ex) { AboutServiceVersion = $"error: {ex.Message}"; } });
        _scheduleTimer.Start();

        _ = InitializeAsync();
    }

    private async Task InitializeAsync()
    {
        await RefreshStatusAsync();
        await SafeAsync(LoadJobsAsync, "load jobs");
        await SafeAsync(LoadRunsAsync, "load runs");
        await SafeAsync(LoadLogsAsync, "load logs");
        await SafeAsync(RefreshAboutAsync, "read the service version");
    }

    /// <summary>Runs a load operation, reporting failures in the status bar instead of crashing the UI thread.</summary>
    private async Task SafeAsync(Func<Task> action, string what)
    {
        try { await action(); }
        catch (Exception ex) { StatusMessage = $"Failed to {what}: {ex.Message}"; }
    }

    private async Task RunScanActionAsync(Func<string, Task<(bool Success, string Message)>> call, string verb)
    {
        var scan = CurrentActiveScan;
        if (scan == null) return;
        var (ok, msg) = await call(scan.ScanRunId);
        if (!ok)
        {
            MessageBox.Show($"Could not {verb} the scan:\n{msg}", "Scan Control", MessageBoxButton.OK, MessageBoxImage.Warning);
        }
        await RefreshStatusAsync();
    }

    // Last seen counters of the active scan whose differences are displayed; used to skip no-op refreshes.
    private string? _lastPolledScanId;
    private long _lastPolledTotal = -1, _lastPolledFiltered = -1, _lastPolledInFlight = -1;

    private async Task OnTimerTickAsync()
    {
        if (_isPolling) return;
        _isPolling = true;
        try
        {
            await RefreshStatusAsync();
            var active = CurrentActiveScan;
            bool isScanActiveNow = active != null;
            await SafeAsync(() => RefreshDiagnosticsAsync(active), "refresh diagnostics");
            if (active != null && ++_logRefreshTicks % 4 == 0) await SafeAsync(LoadLogsAsync, "refresh logs");

            if (active != null)
            {
                // Viewing differences of an active scan: refresh only when its counters actually changed
                if (SelectedRun != null && SelectedRun.Id == active.ScanRunId)
                {
                    bool changed = _lastPolledScanId != active.ScanRunId
                        || _lastPolledTotal != active.TotalDifferences
                        || _lastPolledFiltered != active.FilteredDifferencesCount
                        || _lastPolledInFlight != active.InFlightDifferencesCount;
                    if (changed)
                    {
                        _lastPolledScanId = active.ScanRunId;
                        _lastPolledTotal = active.TotalDifferences;
                        _lastPolledFiltered = active.FilteredDifferencesCount;
                        _lastPolledInFlight = active.InFlightDifferencesCount;
                        await SafeAsync(LoadDifferencesAsync, "refresh differences");
                    }
                }
            }
            else if (_wasScanActive)
            {
                // Active scan just finished: auto-refresh runs (and its differences) and audit logs
                _lastPolledScanId = null;
                await SafeAsync(LoadRunsAsync, "refresh runs");
                await SafeAsync(LoadDifferencesAsync, "refresh differences");
                await SafeAsync(LoadLogsAsync, "refresh logs");
            }

            _wasScanActive = isScanActiveNow;
        }
        finally
        {
            _isPolling = false;
        }
    }

    private async Task RefreshDiagnosticsAsync(ActiveScanDto? active)
    {
        if (active == null)
        {
            if (Diagnostics != null) { Diagnostics = null; DiagnosticsPartitions.Clear(); DiagnosticsRecentIssues.Clear(); }
            return;
        }
        var d = await _client.GetDiagnosticsAsync(active.ScanRunId);
        if (d == null) return;
        Diagnostics = d;
        // Replace the rows in place so the grid keeps its scroll position and selection.
        for (int i = 0; i < d.Partitions.Count; i++)
        {
            if (i < DiagnosticsPartitions.Count) DiagnosticsPartitions[i] = d.Partitions[i];
            else DiagnosticsPartitions.Add(d.Partitions[i]);
        }
        while (DiagnosticsPartitions.Count > d.Partitions.Count) DiagnosticsPartitions.RemoveAt(DiagnosticsPartitions.Count - 1);
        for (int i = 0; i < d.RecentIssues.Count; i++)
        {
            if (i < DiagnosticsRecentIssues.Count) DiagnosticsRecentIssues[i] = d.RecentIssues[i];
            else DiagnosticsRecentIssues.Add(d.RecentIssues[i]);
        }
        while (DiagnosticsRecentIssues.Count > d.RecentIssues.Count) DiagnosticsRecentIssues.RemoveAt(DiagnosticsRecentIssues.Count - 1);
    }

    private ServiceStatusDto? _lastStatusForScan;

    public async Task RefreshStatusAsync()
    {
        var status = await _client.GetStatusAsync();
        ServiceStatus = status;
        if (!_scanDefaultsFromService && status.Status == "Running")
        {
            ScanDefaults = await _client.GetScanDefaultsAsync();
            _scanDefaultsFromService = true;
        }
        // Do not ask a second time when the service is already known to be unreachable.
        var idleMon = status.Status == "Running" ? await _client.GetIdleMonStatusAsync() : null;
        IdleMon = IdleMonCardView.From(idleMon, DateTime.UtcNow);
        _lastStatusForScan = status;
        UpdateCurrentActiveScan();
    }

    /// <summary>Prefers the scan for the selected run, then the selected job, then the first active scan.</summary>
    private void UpdateCurrentActiveScan()
    {
        var scans = _lastStatusForScan?.ActiveScans;
        ActiveScanDto? pick = null;
        if (scans != null && scans.Count > 0)
        {
            if (SelectedRun != null) pick = scans.FirstOrDefault(s => s.ScanRunId == SelectedRun.Id);
            if (pick == null && SelectedJob != null) pick = scans.FirstOrDefault(s => s.JobId == SelectedJob.Id);
            pick ??= scans[0];
        }
        CurrentActiveScan = pick;
        RaiseScanCommandsChanged();
    }

    public async Task LoadJobsAsync()
    {
        string? prevSelectedId = SelectedJob?.Id;
        var jobs = await _client.GetJobsAsync();

        // Keep jobs created in the UI that have not been saved yet
        var unsaved = Jobs.Where(j => _unsavedJobIds.Contains(j.Id) && jobs.All(s => s.Id != j.Id)).ToList();
        _unsavedJobIds.IntersectWith(unsaved.Select(j => j.Id));

        Jobs.Clear();
        foreach (var j in unsaved) Jobs.Add(j);
        foreach (var j in jobs) Jobs.Add(j);

        if (prevSelectedId != null)
        {
            SelectedJob = Jobs.FirstOrDefault(j => j.Id == prevSelectedId) ?? Jobs.FirstOrDefault();
        }
        else if (SelectedJob == null && Jobs.Count > 0)
        {
            SelectedJob = Jobs[0];
        }
        RaiseJobCommandsChanged();
        RebuildRunJobFilters();
    }

    private void CreateNewJob()
    {
        var job = new ComparisonJob
        {
            Name = $"Compare Job {Jobs.Count + 1}",
            ScheduleType = JobScheduleType.IntervalMinutes,
            IntervalMinutes = 60,
            ReplicationGracePeriodMinutes = 15,
            DetectSequenceGaps = true,
            Mode = ComparisonMode.ListingOnly
        };
        job.BucketA.EndpointUrl = "https://s3.wasabisys.com";
        job.BucketB.EndpointUrl = "https://s3.wasabisys.com";
        _unsavedJobIds.Add(job.Id);
        Jobs.Insert(0, job);
        SelectedJob = job;
        RaiseJobCommandsChanged();
    }

    public async Task SaveJobAsync()
    {
        var job = SelectedJob;
        if (job == null) return;
        try
        {
            await _client.SaveJobAsync(job);
            _unsavedJobIds.Remove(job.Id);
            StatusMessage = $"Saved job '{job.Name}'.";
            // Reload so the UI shows fresh server-owned values (next run, last status, masked secrets, ...)
            await LoadJobsAsync();
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Failed to save job:\n{ex.Message}", "Save Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    public async Task DeleteJobAsync()
    {
        var job = SelectedJob;
        if (job == null) return;
        var res = MessageBox.Show($"Are you sure you want to delete job '{job.Name}'?", "Confirm Delete", MessageBoxButton.YesNo, MessageBoxImage.Warning);
        if (res != MessageBoxResult.Yes) return;

        try
        {
            if (_unsavedJobIds.Contains(job.Id))
            {
                // Never stored: just discard locally
                _unsavedJobIds.Remove(job.Id);
            }
            else
            {
                await _client.DeleteJobAsync(job.Id);
            }
            StatusMessage = $"Deleted job '{job.Name}'.";
            Jobs.Remove(job);
            SelectedJob = null;
            await LoadJobsAsync();
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Failed to delete job:\n{ex.Message}", "Delete Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    public async Task TriggerSelectedJobAsync()
    {
        if (SelectedJob == null || IsSelectedJobUnsaved) return;
        var (success, msg) = await _client.TriggerJobAsync(SelectedJob.Id);
        if (success)
        {
            StatusMessage = $"Triggered scan for '{SelectedJob.Name}'.";
            await RefreshStatusAsync();
            await SafeAsync(LoadRunsAsync, "refresh runs");
        }
        else
        {
            MessageBox.Show(msg, "Trigger Scan", MessageBoxButton.OK, MessageBoxImage.Warning);
        }
    }

    public async Task TestConnectionAsync(bool isBucketA)
    {
        if (SelectedJob == null) return;
        var config = isBucketA ? SelectedJob.BucketA : SelectedJob.BucketB;
        string sideName = isBucketA ? "Bucket A" : "Bucket B";

        StatusMessage = $"Testing connection to {sideName} ({config.BucketName})...";
        var (ok, msg) = await _client.TestConnectionAsync(config, SelectedJob.Id, isBucketA);

        if (ok)
        {
            MessageBox.Show($"[SUCCESS] {sideName} connection verified:\n{msg}", $"{sideName} Test", MessageBoxButton.OK, MessageBoxImage.Information);
            StatusMessage = $"{sideName} connection successful.";
        }
        else
        {
            MessageBox.Show($"[FAILED] {sideName} connection failed:\n{msg}", $"{sideName} Test", MessageBoxButton.OK, MessageBoxImage.Error);
            StatusMessage = $"{sideName} test failed.";
        }
    }

    public async Task TestSmtpAsync()
    {
        if (SelectedJob == null) return;
        StatusMessage = "Sending test alert via SMTP...";
        var (ok, msg) = await _client.TestSmtpAsync(SelectedJob.AlertConfig, SelectedJob.Id);
        if (ok)
        {
            MessageBox.Show($"[SUCCESS] SMTP alert test succeeded:\n{msg}", "SMTP Alert Test", MessageBoxButton.OK, MessageBoxImage.Information);
            StatusMessage = "SMTP alert test successful.";
        }
        else
        {
            MessageBox.Show($"[FAILED] SMTP alert test failed:\n{msg}", "SMTP Alert Test", MessageBoxButton.OK, MessageBoxImage.Error);
            StatusMessage = "SMTP alert test failed.";
        }
    }

    public async Task TestAzureWebhookAsync()
    {
        if (SelectedJob == null) return;
        StatusMessage = "Sending test payload to Azure webhook...";
        var (ok, msg) = await _client.TestAzureWebhookAsync(SelectedJob.AlertConfig, SelectedJob.Id);
        if (ok)
        {
            MessageBox.Show($"[SUCCESS] Azure alert test succeeded:\n{msg}", "Azure Webhook Test", MessageBoxButton.OK, MessageBoxImage.Information);
            StatusMessage = "Azure webhook test successful.";
        }
        else
        {
            MessageBox.Show($"[FAILED] Azure alert test failed:\n{msg}", "Azure Webhook Test", MessageBoxButton.OK, MessageBoxImage.Error);
            StatusMessage = "Azure webhook test failed.";
        }
    }

    public async Task TestDailyDigestAsync()
    {
        if (SelectedJob == null) return;
        StatusMessage = "Sending test daily all-clear digest report...";
        var (ok, msg) = await _client.TestDailyDigestAsync(SelectedJob.AlertConfig, SelectedJob);
        if (ok)
        {
            MessageBox.Show($"[SUCCESS] Daily all-clear digest report sent:\n{msg}", "Daily Digest Test", MessageBoxButton.OK, MessageBoxImage.Information);
            StatusMessage = "Daily digest test successful.";
        }
        else
        {
            MessageBox.Show($"[FAILED] Daily all-clear digest report failed:\n{msg}", "Daily Digest Test", MessageBoxButton.OK, MessageBoxImage.Error);
            StatusMessage = "Daily digest test failed.";
        }
    }

    /// <summary>Deletes the runs selected in the Audit Runs grid (parameter: the grid's SelectedItems) after a confirmation.</summary>
    private async Task DeleteRunsAsync(object? parameter)
    {
        var runs = (parameter as System.Collections.IList)?.OfType<ScanRun>().ToList() ?? new List<ScanRun>();
        if (runs.Count == 0 && SelectedRun != null) runs.Add(SelectedRun);
        if (runs.Count == 0)
        {
            MessageBox.Show("Select one or more runs first (Ctrl+click or Shift+click to select several).", "Delete Runs", MessageBoxButton.OK, MessageBoxImage.Information);
            return;
        }

        var active = runs.Where(r => r.Status is RunStatus.Running or RunStatus.Paused or RunStatus.Pending).ToList();
        var deletable = runs.Except(active).ToList();
        if (deletable.Count == 0)
        {
            MessageBox.Show("The selected run(s) are still active. Cancel a scan before deleting it.", "Delete Runs", MessageBoxButton.OK, MessageBoxImage.Information);
            return;
        }

        long rows = deletable.Sum(r => r.TotalDifferences);
        string list = string.Join("\n", deletable.Take(10).Select(r => $"  • {r.StartTimeUtc:yyyy-MM-dd HH:mm}  {r.JobName}  ({r.Status}, {r.TotalDifferences:N0} differences)"));
        if (deletable.Count > 10) list += $"\n  … and {deletable.Count - 10} more";
        string skipped = active.Count > 0 ? $"\n\n{active.Count} active run(s) in the selection will be skipped." : string.Empty;
        var answer = MessageBox.Show(
            $"Permanently delete {deletable.Count} run(s) and their stored differences (up to {rows:N0} rows)?\n\n{list}{skipped}\n\nThis cannot be undone. Audit log lines about these runs are kept.",
            "Confirm Delete Runs", MessageBoxButton.YesNo, MessageBoxImage.Warning, MessageBoxResult.No);
        if (answer != MessageBoxResult.Yes) return;

        int ok = 0;
        var failures = new List<string>();
        foreach (var run in deletable)
        {
            StatusMessage = $"Deleting run {ok + failures.Count + 1} of {deletable.Count}...";
            var (success, message) = await _client.DeleteRunAsync(run.Id);
            if (success) ok++;
            else failures.Add($"{run.StartTimeUtc:yyyy-MM-dd HH:mm} {run.JobName}: {message}");
        }

        if (SelectedRun != null && deletable.Any(r => r.Id == SelectedRun.Id)) SelectedRun = null;
        await SafeAsync(LoadRunsAsync, "refresh runs");
        StatusMessage = $"Deleted {ok} run(s). Their stored differences are being removed in the background (see Service Audit Logs, category RunDelete).";
        if (failures.Count > 0)
            MessageBox.Show($"Deleted {ok} run(s). {failures.Count} could not be deleted:\n\n{string.Join("\n", failures.Take(10))}", "Delete Runs", MessageBoxButton.OK, MessageBoxImage.Warning);
    }

    public async Task LoadRunsAsync()
    {
        string? prevSelectedRunId = SelectedRun?.Id;
        string? filterJobId = _selectedRunJobFilter.JobId;
        var runs = await _client.GetRunsAsync(filterJobId);
        if (filterJobId != _selectedRunJobFilter.JobId) return; // the filter changed meanwhile: that load shows its runs

        // Remember job names of runs whose job was deleted, so they stay in the filter list.
        foreach (var r in runs)
            if (!string.IsNullOrEmpty(r.JobId) && Jobs.All(j => j.Id != r.JobId)) _jobNamesFromRuns[r.JobId] = r.JobName;
        foreach (var id in _jobNamesFromRuns.Keys.Where(id => Jobs.Any(j => j.Id == id)).ToList()) _jobNamesFromRuns.Remove(id);
        RebuildRunJobFilters();

        // Update in place (keyed by Id) so the grid keeps its scroll position and selection.
        _suppressRunReload = true;
        try
        {
            for (int i = 0; i < runs.Count; i++)
            {
                var fresh = runs[i];
                if (i < Runs.Count && Runs[i].Id == fresh.Id)
                {
                    Runs[i] = fresh;
                    continue;
                }
                int existing = -1;
                for (int j = i + 1; j < Runs.Count; j++) if (Runs[j].Id == fresh.Id) { existing = j; break; }
                if (existing >= 0)
                {
                    Runs.Move(existing, i);
                    Runs[i] = fresh;
                }
                else
                {
                    Runs.Insert(i, fresh);
                }
            }
            while (Runs.Count > runs.Count) Runs.RemoveAt(Runs.Count - 1);

            // Replacing items clears the grid selection; restore the same run (new instance) without reloading details.
            if (prevSelectedRunId != null)
            {
                var again = Runs.FirstOrDefault(r => r.Id == prevSelectedRunId);
                if (again != null)
                {
                    if (!ReferenceEquals(_selectedRun, again)) { _selectedRun = again; OnPropertyChanged(nameof(SelectedRun)); }
                }
            }
        }
        finally
        {
            _suppressRunReload = false;
        }

        if (prevSelectedRunId == null || Runs.All(r => r.Id != prevSelectedRunId))
        {
            // Selected run vanished (or none selected yet): fall back to the newest run and load it
            SelectedRun = Runs.FirstOrDefault();
        }
    }

    private async Task LoadRunDetailsAsync(ScanRun? run)
    {
        SelectedRunSnapshots.Clear();
        if (run == null)
        {
            Differences.Clear();
            return;
        }

        var snapshots = await _client.GetSnapshotsAsync(run.Id);
        foreach (var s in snapshots) SelectedRunSnapshots.Add(s);
        await SafeAsync(() => LoadStoredDifferenceCountAsync(run), "count stored differences");

        _diffPageIndex = 0;
        await SafeAsync(LoadDifferencesAsync, "load differences");
    }

    public async Task LoadDifferencesAsync()
    {
        if (SelectedRun == null)
        {
            Differences.Clear();
            return;
        }

        long version = ++_diffRequestVersion;

        bool? withinGrace = GracePeriodFilterMode switch
        {
            0 => false, // Confirmed disparities only (exclude grace period)
            1 => null,  // All raw records
            2 => true,  // In-flight replication lag items only
            _ => null
        };

        var page = await _client.GetDifferencesAsync(
            SelectedRun.Id,
            FilterType,
            withinGrace,
            FilterSearchKey,
            _diffPageIndex * _diffPageSize,
            _diffPageSize);

        if (version != _diffRequestVersion)
            return;

        _diffTotalCount = page.TotalCount;

        // Merge in place keyed by Id so selection and scroll position survive auto-refresh.
        var selectedId = SelectedDifference?.Id;
        _isUpdatingDifferences = true;
        try
        {
            var items = page.Items;
            for (int i = 0; i < items.Count; i++)
            {
                if (i < Differences.Count && Differences[i].Id == items[i].Id) continue;
                int existing = -1;
                for (int j = i + 1; j < Differences.Count; j++) if (Differences[j].Id == items[i].Id) { existing = j; break; }
                if (existing >= 0) Differences.Move(existing, i);
                else Differences.Insert(i, items[i]);
            }
            while (Differences.Count > items.Count) Differences.RemoveAt(Differences.Count - 1);

        }
        finally
        {
            _isUpdatingDifferences = false;
        }

        // Items with an unchanged Id keep their instance (and so their selection); drop selection if it left the page.
        if (selectedId.HasValue && Differences.All(d => d.Id != selectedId.Value))
            SelectedDifference = null;

        OnPropertyChanged(nameof(PaginationDisplay));
    }

    public async Task LoadLogsAsync()
    {
        var logs = await _client.GetLogsAsync();
        AuditLogs.Clear();
        foreach (var l in logs) AuditLogs.Add(l);
    }

    private static string SanitizeFileName(string input)
    {
        if (string.IsNullOrWhiteSpace(input)) return "job";
        var invalid = Path.GetInvalidFileNameChars();
        return new string(input.Select(c => invalid.Contains(c) ? '_' : c).ToArray());
    }

    private bool? CurrentGraceFilter => GracePeriodFilterMode switch
    {
        0 => false,
        2 => true,
        _ => null
    };

    /// <summary>Exports what the Disparity Explorer shows (current type, in-flight and key filters), every page, as CSV.</summary>
    private async Task ExportCurrentViewAsync()
    {
        if (SelectedRun == null)
        {
            MessageBox.Show("Please select a scan run first.", "Export View", MessageBoxButton.OK, MessageBoxImage.Information);
            return;
        }

        var run = SelectedRun;
        var type = FilterType;
        var grace = CurrentGraceFilter;
        string search = FilterSearchKey;
        int expected = _diffTotalCount;
        string filter = S3CompareService.Core.Engine.ReportExporter.DescribeViewFilter(type, grace, search);

        string shortId = run.Id.Length >= 8 ? run.Id[..8] : run.Id;
        var dlg = new SaveFileDialog
        {
            FileName = $"s3compare_view_{SanitizeFileName(run.JobName)}_{shortId}{(type.HasValue ? "_" + type.Value : string.Empty)}.csv",
            Filter = "CSV Files (*.csv)|*.csv",
            Title = $"Export current view ({expected:N0} rows: {filter})"
        };
        if (dlg.ShowDialog() != true) return;

        try
        {
            StatusMessage = $"Exporting current view ({expected:N0} rows)...";
            await _client.ExportViewCsvAsync(run.Id, type, grace, search, dlg.FileName);
            StatusMessage = $"Exported current view to {dlg.FileName}";
            string message = $"Exported the current view to {dlg.FileName}\n\nFilter: {filter}\nRows in view: {expected:N0} (all pages)";
            if (run.DifferencesTruncated) message += $"\n\nNote: {TruncationWarning}";
            MessageBox.Show(message, "Export View Completed", MessageBoxButton.OK,
                run.DifferencesTruncated ? MessageBoxImage.Warning : MessageBoxImage.Information);
        }
        catch (Exception ex)
        {
            StatusMessage = "Export of current view failed.";
            MessageBox.Show($"Export failed:\n{ex.Message}", "Export View", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    private async Task ExportReportAsync(bool isJson)
    {
        if (SelectedRun == null)
        {
            MessageBox.Show("Please select a scan run first to export its results.", "Export", MessageBoxButton.OK, MessageBoxImage.Information);
            return;
        }

        if (SelectedRun.DifferencesTruncated)
        {
            var answer = MessageBox.Show(TruncationWarning + "\n\nExport the stored rows anyway?", "Export: stored-differences limit reached",
                MessageBoxButton.YesNo, MessageBoxImage.Warning);
            if (answer != MessageBoxResult.Yes) return;
        }

        string safeJobName = SanitizeFileName(SelectedRun.JobName);
        string shortId = SelectedRun.Id.Length >= 8 ? SelectedRun.Id[..8] : SelectedRun.Id;

        var dlg = new SaveFileDialog
        {
            FileName = isJson
                ? $"s3compare_audit_{safeJobName}_{shortId}.json"
                : $"s3compare_audit_{safeJobName}_{shortId}.csv",
            Filter = isJson ? "JSON Files (*.json)|*.json" : "CSV Files (*.csv)|*.csv"
        };

        if (dlg.ShowDialog() == true)
        {
            bool includeGrace = GracePeriodFilterMode != 0;
            try
            {
                StatusMessage = "Exporting report from service...";
                // Use the service's streaming export endpoint (all rows, long timeout) instead of paging.
                await _client.ExportRunAsync(SelectedRun.Id, isJson, includeGrace, dlg.FileName);
                StatusMessage = $"Exported report to {dlg.FileName}";
                MessageBox.Show(SelectedRun?.DifferencesTruncated == true
                        ? $"Exported report to {dlg.FileName}\n\nIt contains only the stored rows: {TruncationWarning}"
                        : $"Exported report to {dlg.FileName}",
                    "Export Completed", MessageBoxButton.OK, SelectedRun?.DifferencesTruncated == true ? MessageBoxImage.Warning : MessageBoxImage.Information);
            }
            catch (Exception ex)
            {
                StatusMessage = "Export failed.";
                MessageBox.Show($"Export failed:\n{ex.Message}", "Export", MessageBoxButton.OK, MessageBoxImage.Error);
            }
        }
    }

    private void RunServiceControl(string action)
    {
        try
        {
            string psCommand = action.ToLowerInvariant() switch
            {
                "start" => "Start-Service -Name 'S3CompareService'",
                "stop" => "Stop-Service -Name 'S3CompareService' -Force",
                "restart" => "Restart-Service -Name 'S3CompareService' -Force",
                _ => $"sc.exe {action} S3CompareService"
            };

            var psi = new ProcessStartInfo
            {
                FileName = "powershell.exe",
                Arguments = $"-NoProfile -WindowStyle Hidden -Command \"{psCommand}\"",
                Verb = "runas",
                UseShellExecute = true
            };
            Process.Start(psi);
            StatusMessage = $"Requested service {action}...";
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Failed to request service {action}: {ex.Message}", "Service Control", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    private void SyncPresetSelection()
    {
        if (SelectedJob == null) return;
        // Display-only sync: must never write back into the job.
        _syncingPresets = true;
        try
        {
            SelectedPresetA = PresetsA.FirstOrDefault(p => !string.IsNullOrEmpty(p.Url) && string.Equals(p.Url, SelectedJob.BucketA.EndpointUrl, StringComparison.OrdinalIgnoreCase));
            SelectedPresetB = PresetsB.FirstOrDefault(p => !string.IsNullOrEmpty(p.Url) && string.Equals(p.Url, SelectedJob.BucketB.EndpointUrl, StringComparison.OrdinalIgnoreCase));
        }
        finally
        {
            _syncingPresets = false;
        }
    }

    private bool _syncingPresets;
}
