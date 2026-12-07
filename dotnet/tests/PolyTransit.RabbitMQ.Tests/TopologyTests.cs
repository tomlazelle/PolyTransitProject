using PolyTransit.RabbitMQ.Topology;

namespace PolyTransit.RabbitMQ.Tests;

public class TopologyTests
{
    [Fact]
    public void Exchange_name_matches_spec() =>
        Assert.Equal("message.orders.order-submitted", RabbitMqTopology.ExchangeName("orders.order-submitted"));

    [Fact]
    public void Queue_name_matches_spec() =>
        Assert.Equal("sample-consumer.orders.order-submitted",
            RabbitMqTopology.QueueName("sample-consumer", "orders.order-submitted"));

    [Fact]
    public void Invalid_queue_name_matches_spec() =>
        Assert.Equal("sample-consumer.orders.order-submitted._invalid",
            RabbitMqTopology.InvalidQueueName("sample-consumer.orders.order-submitted"));
}
