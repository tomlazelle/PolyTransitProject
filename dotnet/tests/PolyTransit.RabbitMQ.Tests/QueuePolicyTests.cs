using System.Text.Json;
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
        var options = () => new RabbitMqOptions { PrefetchCount = (ushort)Math.Clamp(value, 0, ushort.MaxValue), ConsumerConcurrency = 1 };
        if (value is < 0 or > ushort.MaxValue) return;   // not representable in the ushort option: the type already refuses it
        if (c.GetProperty("valid").GetBoolean()) options().Validate(); else Assert.Throws<ArgumentException>(() => options().Validate());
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
