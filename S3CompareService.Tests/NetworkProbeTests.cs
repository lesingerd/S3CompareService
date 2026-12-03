using S3CompareService.Core.Engine;
using S3CompareService.Core.Models;

namespace S3CompareService.Tests;

[TestClass]
public class NetworkProbeTests
{
    [TestMethod]
    public void EndpointUri_FollowsTheClientFactoryRules()
    {
        Assert.AreEqual("https://s3.eu-central-1.wasabisys.com/", NetworkProbe.EndpointUri(new S3BucketConfig { EndpointUrl = "s3.eu-central-1.wasabisys.com" }).ToString());
        Assert.AreEqual("http://minio.local:9000/", NetworkProbe.EndpointUri(new S3BucketConfig { EndpointUrl = " http://minio.local:9000 " }).ToString());
        Assert.AreEqual("https://s3.us-west-2.amazonaws.com/", NetworkProbe.EndpointUri(new S3BucketConfig { EndpointUrl = "", Region = "us-west-2" }).ToString());
    }

    [TestMethod]
    public void SessionContext_NamesTheAccount_AndTheDesktopSessions()
    {
        var text = NetworkProbe.DescribeSessionContext();
        StringAssert.StartsWith(text, "Process runs as ");
        Assert.IsTrue(text.Contains("desktop session") || text.Contains("NO user logged on"), text);
    }

    [TestMethod]
    public async Task Probe_OfAnUnresolvableHost_StopsAtDns_WithoutThrowing()
    {
        var report = await NetworkProbe.ProbeAsync(new Uri("https://no-such-host.invalid"), CancellationToken.None);
        StringAssert.Contains(report, "RESULT: FAILED at DNS");
    }

    [TestMethod]
    public async Task Probe_OfAClosedPort_StopsAtTcp_WithoutThrowing()
    {
        var report = await NetworkProbe.ProbeAsync(new Uri("https://127.0.0.1:1"), CancellationToken.None);
        StringAssert.Contains(report, "RESULT: FAILED at TCP connect");
    }
}
