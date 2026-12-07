namespace PolyTransit.Transport;

/// <summary>Thrown by a transport that cannot reach its broker. Startup treats this as transient (it may be retried).</summary>
public sealed class TransportUnavailableException : Exception
{
    public TransportUnavailableException(string message, Exception? inner = null) : base(message, inner) { }
}

/// <summary>Optional capability: a transport that can report whether its broker connection is currently usable.</summary>
public interface ITransportStatus
{
    /// <summary>False while the connection is down (for example, while automatic recovery is in progress).</summary>
    bool IsConnected { get; }
}
