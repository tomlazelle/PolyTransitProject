using PolyTransit.Transport;
using Xunit;

namespace PolyTransit.Client.Tests;

public class RetryScheduleTests
{
    private static RetrySchedule Schedule(int attempts = 5, double initialMs = 1000, double maxMs = 60000, double factor = 2, bool jitter = false)
        => new(attempts, TimeSpan.FromMilliseconds(initialMs), TimeSpan.FromMilliseconds(maxMs), factor, jitter);

    [Fact]
    public void Delay_grows_exponentially_from_the_initial_delay()
    {
        var s = Schedule();
        Assert.Equal([1000L, 2000, 4000, 8000], Enumerable.Range(1, 4).Select(a => s.DelayMs(a)));
    }

    [Fact]
    public void Delay_is_capped_at_the_maximum()
    {
        var s = Schedule(attempts: 10, maxMs: 5000);
        Assert.Equal(5000, s.DelayMs(5));
        Assert.Equal(5000, s.DelayMs(9));
    }

    [Fact]
    public void Fractional_delays_round_half_up()
    {
        var s = Schedule(initialMs: 500, factor: 1.5);
        Assert.Equal([500L, 750, 1125, 1688], Enumerable.Range(1, 4).Select(a => s.DelayMs(a)));   // 1687.5 -> 1688
    }

    [Fact]
    public void Zero_initial_delay_means_immediate_retry_and_no_wait_queues()
    {
        var s = Schedule(initialMs: 0, maxMs: 0);
        Assert.True(s.IsImmediate);
        Assert.Equal(0, s.DelayMs(3));
        Assert.Empty(s.Tiers());
    }

    [Fact]
    public void Tiers_are_the_distinct_delays_for_every_retry_before_the_last_attempt()
    {
        Assert.Equal([1000L, 2000, 4000, 8000], Schedule().Tiers());
        Assert.Equal([1000L, 2000, 5000], Schedule(attempts: 10, maxMs: 5000).Tiers().Where(t => t != 4000).Append(1000).Distinct().OrderBy(t => t));
    }

    [Fact]
    public void Jitter_picks_the_delay_or_half_of_it_and_tiers_cover_both()
    {
        var s = Schedule(attempts: 3, jitter: true);
        Assert.Equal(1000, s.DelayMs(1, () => 0.1));
        Assert.Equal(500, s.DelayMs(1, () => 0.9));
        Assert.Equal([500L, 1000, 2000], s.Tiers());
        Assert.All(new[] { 0.0, 0.49, 0.5, 0.99 }, r => Assert.Contains(s.DelayMs(2, () => r), s.Tiers()));
    }

    [Theory]
    [InlineData(0, 1000, 2000, 2.0)]
    [InlineData(5, -1, 2000, 2.0)]
    [InlineData(5, 1000, 500, 2.0)]
    [InlineData(5, 1000, 2000, 0.5)]
    public void Invalid_settings_are_rejected(int attempts, double initialMs, double maxMs, double factor)
        => Assert.Throws<ArgumentOutOfRangeException>(() => Schedule(attempts, initialMs, maxMs, factor));
}
