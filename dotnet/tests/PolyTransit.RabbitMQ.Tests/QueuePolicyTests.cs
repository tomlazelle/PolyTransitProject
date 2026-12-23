using System.Text.Json;
using Microsoft.Extensions.Configuration;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.RabbitMQ.Topology;

namespace PolyTransit.RabbitMQ.Tests;

/// <summary>conformance/topology/queue-policy.json plus option validation (docs/topology.md).</summary>
public class QueuePolicyTests
{
    private static JsonElement Fixture()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            var path = Path.Combine(dir.FullName, "conformance", "topology", "queue-policy.json");
            if (File.Exists(path)) return JsonDocument.Parse(File.ReadAllText(path)).RootElement.Clone();
        }
        throw new FileNotFoundException("conformance/topology/queue-policy.json");
    }

    public static TheoryData<string> QueueTypeCases()
    {
        var data = new TheoryData<string>();
        foreach (var c in Fixture().GetProperty("queueTypes").EnumerateArray()) data.Add(c.GetProperty("name").GetString()!);
        return data;
    }

    public static TheoryData<string> PrefetchCases()
    {
        var data = new TheoryData<string>();
        foreach (var c in Fixture().GetProperty("prefetch").EnumerateArray()) data.Add(c.GetProperty("name").GetString()!);
        return data;
    }

    [Theory]
    [MemberData(nameof(QueueTypeCases))]
    public void Queue_type_vector(string name)
    {
        var c = Fixture().GetProperty("queueTypes").EnumerateArray().Single(x => x.GetProperty("name").GetString() == name);
        var type = c.GetProperty("queueType").GetString()!;
        var valid = c.GetProperty("valid").GetBoolean();
        Assert.Equal(valid, RabbitMqTopology.ValidQueueType(type));
        if (!valid)
        {
            Assert.Throws<ArgumentException>(() => new RabbitMqOptions { QueueType = type }.Validate());
            return;
        }
        var expected = c.GetProperty("arguments").EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetString());
        var actual = RabbitMqTopology.QueueArguments(type)?.ToDictionary(p => p.Key, p => (string?)p.Value) ?? new Dictionary<string, string?>();
        Assert.Equal(expected, actual);
    }

    [Theory]
    [MemberData(nameof(PrefetchCases))]
    public void Prefetch_vector(string name)
    {
        var c = Fixture().GetProperty("prefetch").EnumerateArray().Single(x => x.GetProperty("name").GetString() == name);
        var value = c.GetProperty("value").GetInt32();
        var valid = c.GetProperty("valid").GetBoolean();
        if (value is < 0 or > ushort.MaxValue)
        {
            // Not representable in the ushort option: the type itself refuses it, and configuration binding throws (see Configuration_*).
            Assert.False(valid);
            var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["PrefetchCount"] = value.ToString() }).Build();
            Assert.Throws<ArgumentException>(() => new RabbitMqOptions().ReadFrom(config));
            return;
        }
        var options = new RabbitMqOptions { PrefetchCount = (ushort)value, ConsumerConcurrency = 1 };
        if (valid) options.Validate(); else Assert.Throws<ArgumentException>(options.Validate);
    }

    [Fact]
    public void Configuration_binds_queue_policy_prefetch_and_concurrency()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Host"] = "broker", ["QueueType"] = "quorum", ["PrefetchCount"] = "32", ["ConsumerConcurrency"] = "4",
            ["ContractQueueTypes:orders.order-submitted"] = "classic",
        }).Build();
        var o = new RabbitMqOptions();
        o.ReadFrom(config);
        Assert.Equal("broker", o.Host);
        Assert.Equal("quorum", o.QueueType);
        Assert.Equal((ushort)32, o.PrefetchCount);
        Assert.Equal((ushort)4, o.ConsumerConcurrency);
        Assert.Equal("classic", o.QueueTypeFor("orders.order-submitted"));
        Assert.Equal("quorum", o.QueueTypeFor("orders.order-cancelled"));
    }

    [Fact]
    public void Configuration_with_an_unusable_value_throws_instead_of_being_ignored()
    {
        var bad = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["ConsumerConcurrency"] = "many" }).Build();
        Assert.Throws<ArgumentException>(() => new RabbitMqOptions().ReadFrom(bad));
        var typo = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["QueueType"] = "Quorum" }).Build();
        var o = new RabbitMqOptions();
        o.ReadFrom(typo);
        Assert.Throws<ArgumentException>(o.Validate);
    }

    [Fact]
    public void Configuration_binds_confirm_timeout_shutdown_timeout_and_fail_on_unroutable()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConfirmTimeout"] = "00:00:07", ["ShutdownTimeout"] = "00:01:30", ["FailOnUnroutable"] = "true",
        }).Build();
        var o = new RabbitMqOptions();
        o.ReadFrom(config);
        Assert.Equal(TimeSpan.FromSeconds(7), o.ConfirmTimeout);
        Assert.Equal(TimeSpan.FromSeconds(90), o.ShutdownTimeout);
        Assert.True(o.FailOnUnroutable);
        var defaults = new RabbitMqOptions();
        defaults.ReadFrom(new ConfigurationBuilder().Build());
        Assert.Equal(TimeSpan.FromSeconds(30), defaults.ConfirmTimeout);
        Assert.False(defaults.FailOnUnroutable);
    }

    [Fact]
    public void Configuration_accepts_a_zero_shutdown_timeout_and_binds_the_other_spans()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ShutdownTimeout"] = "00:00:00", ["NetworkRecoveryInterval"] = "00:00:02", ["ConnectionTimeout"] = "00:00:09",
        }).Build();
        var o = new RabbitMqOptions();
        o.ReadFrom(config);
        o.Validate();
        Assert.Equal(TimeSpan.Zero, o.ShutdownTimeout);
        Assert.Equal(TimeSpan.FromSeconds(2), o.NetworkRecoveryInterval);
        Assert.Equal(TimeSpan.FromSeconds(9), o.ConnectionTimeout);
    }

    [Fact]
    public void A_zero_confirm_timeout_set_in_code_is_refused() =>
        Assert.Throws<ArgumentException>(() => new RabbitMqOptions { ConfirmTimeout = TimeSpan.Zero }.Validate());

    [Theory]
    [InlineData("ConfirmTimeout", "soon")]
    [InlineData("ConfirmTimeout", "00:00:00")]
    [InlineData("ShutdownTimeout", "-00:00:01")]
    [InlineData("ConfirmTimeout", "30")]
    [InlineData("ConfirmTimeout", "30s")]
    [InlineData("ConfirmTimeout", "30.00:00:00")]
    [InlineData("NetworkRecoveryInterval", "00:00:00")]
    [InlineData("ConnectionTimeout", "soon")]
    [InlineData("FailOnUnroutable", "yes")]
    public void Configuration_with_an_unusable_timeout_or_flag_throws(string key, string value)
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { [key] = value }).Build();
        Assert.Throws<ArgumentException>(() => new RabbitMqOptions().ReadFrom(config));
    }

    [Fact]
    public void Defaults_are_valid_and_classic() { var o = new RabbitMqOptions(); o.Validate(); Assert.Equal("classic", o.QueueType); }

    [Fact]
    public void Concurrency_above_prefetch_is_refused() =>
        Assert.Throws<ArgumentException>(() => new RabbitMqOptions { PrefetchCount = 2, ConsumerConcurrency = 3 }.Validate());

    [Fact]
    public void Zero_concurrency_is_refused() =>
        Assert.Throws<ArgumentException>(() => new RabbitMqOptions { ConsumerConcurrency = 0 }.Validate());

    [Fact]
    public void An_override_key_must_be_the_lower_case_contract_name() =>
        Assert.Throws<ArgumentException>(() => new RabbitMqOptions { ContractQueueTypes = { ["Orders.Order-Submitted"] = "quorum" } }.Validate());

    [Fact]
    public void A_contract_override_wins_and_is_validated()
    {
        var o = new RabbitMqOptions { QueueType = "classic", ContractQueueTypes = { ["orders.order-submitted"] = "quorum" } };
        o.Validate();
        Assert.Equal("quorum", o.QueueTypeFor("orders.order-submitted"));
        Assert.Equal("classic", o.QueueTypeFor("orders.order-cancelled"));
        o.ContractQueueTypes["x.y"] = "stream";
        Assert.Throws<ArgumentException>(o.Validate);
    }
}
