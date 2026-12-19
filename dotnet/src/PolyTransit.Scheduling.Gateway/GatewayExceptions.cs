namespace PolyTransit.Scheduling.Gateway;

/// <summary>Base of the failures specific to the HTTP scheduling gateway. Nothing was scheduled or changed unless the specific exception says otherwise.</summary>
public abstract class SchedulingGatewayException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>The gateway refused the request: bad credentials (401), a missing scope, namespace or owner (403), or a token that cannot be sent.</summary>
public sealed class SchedulerAuthException(string message, Exception? inner = null) : SchedulingGatewayException(message, inner);

/// <summary>The gateway rejected the request itself (400, 404 on a write path, 413, 422 with a code other than a contract violation): the call is wrong, repeating it will not help.</summary>
public sealed class ScheduleRejectedException(string code, string message) : SchedulingGatewayException($"The scheduling gateway rejected the request ({code}): {message}")
{
    public string Code { get; } = code;
}

/// <summary>
/// The gateway could not be reached or failed. <see cref="MaybeApplied"/> is false when the request provably never took effect (not sent, or the gateway said it failed before changing
/// anything): the call is safe to repeat. It is true when the outcome is unknown (a timeout or a lost response after the request was sent): the schedule may exist, so repeat a create only
/// with an idempotency key, and check the status before repeating a cancel or reschedule.
/// </summary>
public sealed class SchedulerUnavailableException(string message, bool maybeApplied = false, Exception? inner = null) : SchedulingGatewayException(message, inner)
{
    public bool MaybeApplied { get; } = maybeApplied;
}

/// <summary>The gateway dispatches to another broker than the one this application uses (<see cref="GatewaySchedulingOptions.ExpectedTransport"/>): scheduled messages would never arrive. Nothing was scheduled.</summary>
public sealed class SchedulerTransportMismatchException(string expected, string gateway)
    : SchedulingGatewayException($"This application uses the '{expected}' transport but the scheduling gateway dispatches to '{gateway}'. Point the scheduler at a gateway for '{expected}'.")
{
    public string Expected { get; } = expected;
    public string Gateway { get; } = gateway;
}
