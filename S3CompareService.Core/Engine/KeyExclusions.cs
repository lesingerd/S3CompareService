using S3CompareService.Core.Models;

namespace S3CompareService.Core.Engine;

/// <summary>
/// A bucket side's exclusion list (<see cref="S3BucketConfig.ExcludePatterns"/>): object keys it matches are skipped by the
/// scan as if they were not in the bucket, so they are in no count, difference or export.
/// <para>
/// One pattern per line (or separated by ';'). A pattern is matched against the full object key, ignoring case. A plain
/// pattern matches when the key contains it anywhere, such as <c>manifest</c>; with <c>*</c> (any characters, including '/')
/// or <c>?</c> (one character) it must match the whole key, such as <c>*/manifest.json</c> or <c>*.tmp</c>.
/// </para>
/// </summary>
public sealed class KeyExclusionFilter
{
    private readonly string[] _contains;
    private readonly string[] _globs;

    private KeyExclusionFilter(IReadOnlyList<string> patterns)
    {
        Patterns = patterns;
        _contains = patterns.Where(p => !IsGlob(p)).ToArray();
        _globs = patterns.Where(IsGlob).ToArray();
    }

    /// <summary>The patterns, trimmed, without empty entries or duplicates.</summary>
    public IReadOnlyList<string> Patterns { get; }

    /// <summary>The filter for a pattern list, or null when it has no patterns (nothing is excluded).</summary>
    public static KeyExclusionFilter? Parse(string? patterns)
    {
        var list = Split(patterns);
        return list.Count == 0 ? null : new KeyExclusionFilter(list);
    }

    /// <summary>Patterns of a list as stored in the job: one per line or separated by ';', trimmed, empty ones and duplicates dropped.</summary>
    public static List<string> Split(string? patterns)
    {
        var list = new List<string>();
        if (string.IsNullOrWhiteSpace(patterns)) return list;
        foreach (var raw in patterns.Split(new[] { '\r', '\n', ';' }, StringSplitOptions.RemoveEmptyEntries))
        {
            string p = raw.Trim();
            if (p.Length > 0 && !list.Contains(p, StringComparer.OrdinalIgnoreCase)) list.Add(p);
        }
        return list;
    }

    /// <summary>A problem with the list (shown when the job is saved), or null when it is valid.</summary>
    public static string? Validate(string? patterns)
    {
        foreach (var p in Split(patterns))
        {
            if (p.Trim('*', '?').Length == 0)
                return $"Exclusion pattern '{p}' would exclude every object. Use part of a key, such as 'manifest' or '*.json'.";
        }
        return null;
    }

    public bool IsExcluded(string key)
    {
        foreach (var c in _contains)
            if (key.Contains(c, StringComparison.OrdinalIgnoreCase)) return true;
        foreach (var g in _globs)
            if (WildcardMatch(g, key)) return true;
        return false;
    }

    /// <summary>"'manifest', '*.tmp'" for logs.</summary>
    public string Describe() => string.Join(", ", Patterns.Select(p => $"'{p}'"));

    private static bool IsGlob(string p) => p.IndexOfAny(new[] { '*', '?' }) >= 0;

    /// <summary>
    /// Whole-string wildcard match ignoring case: * = any characters (including none), ? = one character. Greedy with one
    /// backtrack point, so at most O(pattern x key) steps and no timeout: a regular expression with a time limit could fail
    /// the scan when a busy machine paused the matching thread past that limit (1.24.0).
    /// </summary>
    public static bool WildcardMatch(string pattern, string text)
    {
        int p = 0, t = 0, star = -1, mark = 0;
        while (t < text.Length)
        {
            if (p < pattern.Length && (pattern[p] == '?' || SameChar(pattern[p], text[t]))) { p++; t++; }
            else if (p < pattern.Length && pattern[p] == '*') { star = p++; mark = t; }
            else if (star >= 0) { p = star + 1; t = ++mark; }
            else return false;
        }
        while (p < pattern.Length && pattern[p] == '*') p++;
        return p == pattern.Length;
    }

    private static bool SameChar(char a, char b) => a == b || char.ToUpperInvariant(a) == char.ToUpperInvariant(b);
}

/// <summary>Running totals of the objects one bucket side's filter skipped (shared by all partitions of a scan).</summary>
public sealed class ExclusionCounter
{
    private long _objects, _bytes;
    public long Objects => Interlocked.Read(ref _objects);
    public long Bytes => Interlocked.Read(ref _bytes);

    public void Add(long size)
    {
        Interlocked.Increment(ref _objects);
        Interlocked.Add(ref _bytes, size);
    }

    /// <summary>Restores totals from a checkpoint when a scan resumes.</summary>
    public void Seed(long objects, long bytes)
    {
        Interlocked.Exchange(ref _objects, objects);
        Interlocked.Exchange(ref _bytes, bytes);
    }
}

/// <summary>
/// Skips the objects a <see cref="KeyExclusionFilter"/> matches. Counts, storage classes and modification times are of the
/// objects passed on only; the skipped ones are added to an <see cref="ExclusionCounter"/>.
/// </summary>
public sealed class ExcludingObjectStream : IS3ObjectStream
{
    private readonly IS3ObjectStream _inner;
    private readonly KeyExclusionFilter _filter;
    private readonly ExclusionCounter _excluded;
    private readonly bool _ownsInner;
    private readonly Dictionary<string, long> _storageClassCounts = new(StringComparer.OrdinalIgnoreCase);
    private long _objects, _bytes;
    private DateTime? _oldest, _newest;

    public ExcludingObjectStream(IS3ObjectStream inner, KeyExclusionFilter filter, ExclusionCounter excluded, bool ownsInner = true)
    {
        _inner = inner ?? throw new ArgumentNullException(nameof(inner));
        _filter = filter ?? throw new ArgumentNullException(nameof(filter));
        _excluded = excluded ?? throw new ArgumentNullException(nameof(excluded));
        _ownsInner = ownsInner;
    }

    public S3ObjectSummary? Current { get; private set; }
    public long TotalObjectsRead => _objects;
    public long TotalBytesRead => _bytes;
    public DateTime? OldestLastModifiedUtc => _oldest;
    public DateTime? NewestLastModifiedUtc => _newest;
    public IReadOnlyDictionary<string, long> StorageClassCounts => _storageClassCounts;
    public bool HasMore => _inner.HasMore;

    public async Task<bool> MoveNextAsync(CancellationToken cancellationToken = default)
    {
        while (await _inner.MoveNextAsync(cancellationToken).ConfigureAwait(false))
        {
            var item = _inner.Current!;
            if (_filter.IsExcluded(item.Key))
            {
                _excluded.Add(item.Size);
                continue;
            }
            Current = item;
            _objects++;
            _bytes += item.Size;
            string cls = string.IsNullOrEmpty(item.StorageClass) ? "STANDARD" : item.StorageClass;
            _storageClassCounts.TryGetValue(cls, out long n);
            _storageClassCounts[cls] = n + 1;
            if (item.LastModified != default)
            {
                if (_oldest == null || item.LastModified < _oldest) _oldest = item.LastModified;
                if (_newest == null || item.LastModified > _newest) _newest = item.LastModified;
            }
            return true;
        }
        Current = null;
        return false;
    }

    public ValueTask DisposeAsync() => _ownsInner ? _inner.DisposeAsync() : ValueTask.CompletedTask;
}
