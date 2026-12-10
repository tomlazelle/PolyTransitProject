namespace PolyTransit.Transport;

/// <summary>
/// A queue already exists on the broker with settings that differ from the configured topology policy (for example a classic queue where a quorum
/// queue was requested). The SDK never deletes or rewrites an existing queue; migrate it yourself (docs/topology.md).
/// </summary>
public sealed class TopologyConflictException(string queue, string requested, string message, Exception? inner = null) : Exception(message, inner)
{
    public string Queue { get; } = queue;

    /// <summary>The queue type the configuration asked for.</summary>
    public string Requested { get; } = requested;
}
