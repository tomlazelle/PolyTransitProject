namespace PolyTransit.Client.Consuming;

/// <summary>Thrown by a consumer adapter when the message itself is unusable and will fail the same way on every attempt: it goes straight to the invalid queue, not through the retry schedule.</summary>
public sealed class InvalidMessageException(string message) : Exception(message);
