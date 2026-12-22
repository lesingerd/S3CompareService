# Changelog

Version scheme: `1.<pull request number>.<patch>`. Each section is shown on the UI's About tab and returned by
`GET /api/about`. Add a section (and bump `<Version>` in `Directory.Build.props`) with every pull request.

## 1.27.0 - 2026-12-22
- Disparity Explorer: rows can be multi-selected (Ctrl+click, Shift+click, Ctrl+A for the page). New "Copy Selected"
  button (and Ctrl+C in the grid) copies the selected rows with a header line as tab-separated text, in grid order, so
  they paste into Excel. Export View (CSV) is unchanged and still exports the whole current view regardless of selection.

## 1.26.0 - 2026-12-15
- Fix: a scan could fail with RegexMatchTimeoutException in the exclusion filter. Wildcard patterns were matched with a
  regular expression limited to 1 s, which a busy machine could exceed. They now use a simple linear matcher with no
  time limit.
- Run history: new "Excluded A" and "Excluded B" columns (objects left out by the exclusion patterns), stored with each
  run (database schema 6) and included in Export History.
- Alert email: new option "Attach confirmed disparities as CSV" (with "Max rows", default 10,000). When a run has
  confirmed disparities, the alert email carries them as a CSV file with the same columns as the CSV export; the email
  and the file say when rows were left out.

## 1.25.0 - 2026-12-15
- Audit Runs & History: a "Job" drop-down filters the run list to one job or all jobs (a deleted job that still has runs
  is listed as "(deleted)").
- "Export History" saves the run history for the selected filter as CSV: one row per run with its times, status, counts,
  errors and notes, without the scan's difference rows (up to the newest 1,000 runs).

## 1.24.0 - 2026-12-11
- Per-side exclusions: each bucket in a job has a new "Exclude objects matching" box (one pattern per line, ignoring
  case). A plain pattern such as `manifest` excludes keys that contain it; one with `*` or `?` such as `*/manifest.json`
  must match the whole key. Excluded objects are left out of every count, difference, metadata snapshot and export. The
  audit log lists the patterns at scan start and the excluded totals at the end, and the live scan bar shows
  "Excluded A/B". A pattern that would exclude everything (such as `*`) is rejected when the job is saved.

## 1.23.0 - 2026-12-03
- Fix: when a planning or range-split request timed out, it was not cancelled. It kept retrying in the background for
  the whole outage window (5 min), holding a connection and logging "gave up after 9 attempts" ERROR lines long after the
  scan had moved on. These optional requests are now cancelled when they time out; the scan results were never affected.

## 1.22.0 - 2026-12-03
- New About tab (next to Scan Diagnostics): the UI's and the running service's version, git commit and build time, a
  match/mismatch check, the changes in the running version and the full history.
- Versioning: one version for the service and the UI (`Directory.Build.props`), stamped with the git commit and build
  time. `GET /api/about` returns it; `GET /api/status` reports the real version instead of a fixed "1.0.0".

## 1.21.0 - 2026-12-03
- Network check in the audit log at the start of every scan and again after a connection failure: the account the service
  runs as and the open user desktop sessions, proxy, DNS, TCP connect, TLS protocol and the certificate issuer and trust.
  Diagnoses scheduled scans that fail with a connection reset when no user is logged on.

## 1.20.0 - 2026-12-03
- Scans ride out network or provider outages: after 3 quick attempts, a failing S3 request is retried with a back-off of up
  to 30 s for `S3Compare:TransientRetrySeconds` (default 300, 0 = off) before the scan fails.
- Audit log: WARN when the wait starts (rate-limited), INFO when the request recovers, ERROR if it gives up.

## 1.19.0 - 2026-12-02
- Docs: Azure Logic Apps setup guide for webhook alerts (`docs/Azure-Logic-Apps-Guide.md`).

## 1.18.0 - 2026-12-02
- Job editor: "Next run" line in the schedule block, computed live by the service's scheduler (UTC and local time,
  following run, invalid cron errors, disabled-job warning, unsaved-edit preview). New `POST /api/schedule/preview`.

## 1.17.0 - 2026-12-01
- CSV export: each header line stays in one cell (numbers with thousands separators were split across columns).

## 1.16.0 - 2026-11-25
- Stored differences are deduplicated across scans of a job: an unchanged difference is stored once. Deleting any run
  keeps the others complete.

## 1.15.0 - 2026-11-25
- Delete runs (including Cancelled and Interrupted) from Audit Runs & History.

## 1.14.0 - 2026-11-25
- Disparity Explorer: Export View (CSV) exports every page of the current filtered view.
- Interrupted runs that cannot be resumed are closed as Failed once instead of re-recovering at every start.
- Clipped Window column always shows its full text.

## 1.13.0 - 2026-11-25
- Stored-differences limit: per-job setting and visible warnings; the settings load is logged.

## 1.12.0 - 2026-11-24
- Fix JSON export cut off mid-response.

## 1.11.0 - 2026-11-23
- Balance uneven scans: deeper planning, and idle workers split running ranges.

## 1.9.0 - 2026-11-23
- Disparity Explorer: copyable keys and paths.

## 1.8.0 - 2026-11-23
- Scan errors are classified by outcome, so harmless issues are not shown in red.

## 1.7.0 - 2026-11-23
- Scan visibility: phases, planner diagnostics, planning time box, cancel watchdog.

## 1.6.0 - 2026-11-21
- Parallel scanning: prefetch, key-range partitioning, throttling.

## 1.5.0 - 2026-11-17
- IdleMon: self-reported process metrics.

## 1.4.0 - 2026-11-06
- Long-run hardening (tier 2): notification dispatcher with per-channel timeouts.

## 1.3.0 - 2026-11-06
- Long-run hardening (tier 1): retention, run index, heartbeat isolation, spool, priority and rate limit.

## 1.2.0 - 2026-11-05
- IdleMon settings survive updates; IdleMon status card in the UI.

## 1.1.0 - 2026-11-05
- IdleMon reporter (off by default).
