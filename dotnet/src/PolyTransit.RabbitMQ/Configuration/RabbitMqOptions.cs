namespace PolyTransit.RabbitMQ.Configuration;

public sealed class RabbitMqOptions
{
    public string Host { get; set; } = "localhost";
    public int Port { get; set; } = 5672;
    public string VirtualHost { get; set; } = "/";
    public string UserName { get; set; } = "guest";
    public string Password { get; set; } = "guest";

    /// <summary>Unacknowledged deliveries a consumer may hold at once.</summary>
    public ushort PrefetchCount { get; set; } = 16;

    /// <summary>How long startup waits for the broker before failing.</summary>
    public TimeSpan ConnectionTimeout { get; set; } = TimeSpan.FromSeconds(15);
}
