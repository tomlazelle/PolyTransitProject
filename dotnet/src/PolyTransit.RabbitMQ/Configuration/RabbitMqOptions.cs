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

    /// <summary>Messages a consumer may process at the same time per queue. 1 preserves per-queue ordering.</summary>
    public ushort ConsumerConcurrency { get; set; } = 1;

    /// <summary>Wait between automatic reconnection attempts after the broker connection is lost.</summary>
    public TimeSpan NetworkRecoveryInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>On shutdown, how long in-flight handlers may finish before they are cancelled (their messages are redelivered).</summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>How long startup waits for the broker before failing.</summary>
    public TimeSpan ConnectionTimeout { get; set; } = TimeSpan.FromSeconds(15);
}
