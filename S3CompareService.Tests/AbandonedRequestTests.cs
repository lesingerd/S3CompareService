using S3CompareService.Core.Engine;
using S3CompareService.Core.Models;

namespace S3CompareService.Tests;

/// <summary>
/// The planner and the range splitter give up on a slow request after their own timeout. The abandoned call must then be
/// cancelled; otherwise the lister keeps retrying it in the background for the whole outage window.
/// </summary>
[TestClass]
public class AbandonedRequestTests
{
    /// <summary>Hangs every call until its token is cancelled, and counts the calls that were cancelled.</summary>
    private sealed class HangingLister : IS3Lister
    {
        private int _started, _cancelled;
        public int Started => Volatile.Read(ref _started);
        public int Cancelled => Volatile.Read(ref _cancelled);

        public async Task<S3ListPage> ListPageAsync(string bucket, string? prefix, string? startAfter, string? continuationToken, string? delimiter, int maxKeys, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _started);
            try
            {
                await Task.Delay(Timeout.Infinite, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                Interlocked.Increment(ref _cancelled);
                throw;
            }
            throw new InvalidOperationException("unreachable");
        }
    }

    private static async Task WaitForAsync(Func<bool> condition)
    {
        for (int i = 0; i < 100 && !condition(); i++) await Task.Delay(50);
    }

    [TestMethod]
    public async Task Planner_CancelsARequestItGaveUpOn()
    {
        var hang = new HangingLister();
        var planner = new PartitionPlanner(hang, "a", null, null, hang, "b", null, null, 8, 1, 20, null,
            requestTimeout: TimeSpan.FromMilliseconds(200));

        await planner.PlanAsync(CancellationToken.None);
        await WaitForAsync(() => hang.Cancelled >= hang.Started);

        Assert.IsTrue(hang.Started > 0);
        Assert.AreEqual(hang.Started, hang.Cancelled, "every request the planner timed out must be cancelled, not left running");
    }

    [TestMethod]
    public async Task Splitter_CancelsARequestItGaveUpOn()
    {
        var hang = new HangingLister();
        var splitter = new RangeSplitter(new RangeSplitter.Side(hang, "a", "", null), new RangeSplitter.Side(hang, "b", "", null),
            TimeSpan.FromMilliseconds(200));

        Assert.IsNull(await splitter.FindSplitAsync("d/CV/V_010/CHUNK_1/data", null, CancellationToken.None));
        await WaitForAsync(() => hang.Cancelled >= hang.Started);

        Assert.IsTrue(hang.Started > 0);
        Assert.AreEqual(hang.Started, hang.Cancelled, "every split listing that timed out must be cancelled, not left running");
    }
}
