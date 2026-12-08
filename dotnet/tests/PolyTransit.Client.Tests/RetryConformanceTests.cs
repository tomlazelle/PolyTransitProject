using System.Text.Json;
using PolyTransit.Transport;
using Xunit;

namespace PolyTransit.Client.Tests;

/// <summary>Runs conformance/retry against <see cref="RetrySchedule"/>.</summary>
public class RetryConformanceTests
{
    private static string Dir()
    {
        for (var d = new DirectoryInfo(AppContext.BaseDirectory); d is not null; d = d.Parent)
            if (Directory.Exists(Path.Combine(d.FullName, "conformance", "retry"))) return Path.Combine(d.FullName, "conformance", "retry");
        throw new DirectoryNotFoundException("conformance/retry not found");
    }

    public static IEnumerable<object[]> Cases() => Directory.GetFiles(Dir(), "*.json").OrderBy(f => f).Select(f => new object[] { Path.GetFileName(f) });

    [Theory]
    [MemberData(nameof(Cases))]
    public void Retry_case(string file)
    {
        var c = JsonDocument.Parse(File.ReadAllText(Path.Combine(Dir(), file))).RootElement;
        var g = c.GetProperty("config");
        var s = new RetrySchedule(g.GetProperty("maxAttempts").GetInt32(), TimeSpan.FromSeconds(g.GetProperty("initialDelaySeconds").GetDouble()),
            TimeSpan.FromSeconds(g.GetProperty("maxDelaySeconds").GetDouble()), g.GetProperty("backoffFactor").GetDouble(), g.GetProperty("jitter").GetBoolean());
        foreach (var step in c.GetProperty("plan").EnumerateArray())
        {
            if (step.GetProperty("action").GetString() == "error-queue") continue;
            var n = step.GetProperty("failedAttempt").GetInt32();
            Assert.Equal(step.GetProperty("delayMs").GetInt64(), s.BaseDelayMs(n));
            if (step.TryGetProperty("jitteredDelayMs", out var j))
            {
                Assert.Equal(j.GetProperty("random<0.5").GetInt64(), s.DelayMs(n, () => 0.1));
                Assert.Equal(j.GetProperty("random>=0.5").GetInt64(), s.DelayMs(n, () => 0.9));
            }
        }
        Assert.Equal(c.GetProperty("tiersMs").EnumerateArray().Select(e => e.GetInt64()), s.Tiers());
    }
}
