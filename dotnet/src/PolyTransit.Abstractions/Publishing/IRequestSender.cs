using System.Text.RegularExpressions;

namespace PolyTransit.Publishing;

/// <summary>Per-request settings.</summary>
public sealed class RequestOptions
{
    /// <summary>How long to wait for the response (default 30 s; greater than zero, at most one hour). A timeout says nothing about whether the handler ran.</summary>
    public TimeSpan Timeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>The business workflow the request belongs to. Empty means "not set" (see <see cref="PublishOptions"/>).</summary>
    public string? CorrelationId { get; init; }

    /// <summary>The <c>messageId</c> of the message that caused this request. Empty means "not set".</summary>
    public string? CausationId { get; init; }
}

/// <summary>
/// Request/response (docs/request-response.md): send a request to a logical endpoint (like a command) and get the typed response of a second
/// contract back. Raises <see cref="RequestTimeoutException"/>, <see cref="RequestFailedException"/>, <see cref="InvalidResponseException"/> and everything
/// <see cref="ICommandSender"/> raises (including <see cref="PolyTransit.Transport.EndpointNotFoundException"/>). Cancelling abandons the request: it may still be processed.
/// </summary>
public interface IRequestSender
{
    Task<TResponse> RequestAsync<TRequest, TResponse>(
        string endpoint, TRequest request, RequestOptions? options = null, CancellationToken cancellationToken = default);
}

/// <summary>The caller's response did not arrive within <see cref="RequestOptions.Timeout"/>. The handler may still have run.</summary>
public sealed class RequestTimeoutException(string message) : Exception(message);

/// <summary>The responder answered with an error: <see cref="Code"/> is <c>handler-failed</c>, <c>invalid-request</c> or an application code.</summary>
public sealed class RequestFailedException(string code, string reason) : Exception($"Request failed ({code}): {reason}")
{
    public string Code { get; } = code;
    public string Reason { get; } = reason;
}

/// <summary>A reply arrived but is not a valid response (malformed, wrong contract, or failed its schema).</summary>
public sealed class InvalidResponseException(string message) : Exception(message);

/// <summary>
/// Throw from a request handler to reject the request on purpose: the caller gets a failed response with this code and message at once, and nothing is
/// retried. <c>handler-failed</c> and <c>invalid-request</c> are reserved.
/// </summary>
public sealed class RequestFailureException : Exception
{
    public RequestFailureException(string code, string? reason = null) : base(reason is { Length: > 0 } ? reason : code)
    {
        if (!ReplyAddresses.IsValidFailureCode(code) || code is ReplyAddresses.HandlerFailed or ReplyAddresses.InvalidRequest)
            throw new ArgumentException(
                $"'{code}' is not a usable failure code: lower-case letters, digits and '-', starting with a letter, up to 64; " +
                $"{ReplyAddresses.HandlerFailed} and {ReplyAddresses.InvalidRequest} are reserved.", nameof(code));
        if (reason is not null && !ReplyAddresses.IsValidFailureText(reason)) throw new ArgumentException("reason is longer than 1024 characters", nameof(reason));
        Code = code;
        Reason = string.IsNullOrEmpty(reason) ? code : reason;
    }

    public string Code { get; }
    public string Reason { get; }
}

/// <summary>Reply addresses and error codes (conformance/requests/reply-address.json, docs/adr/003-request-response.md).</summary>
public static partial class ReplyAddresses
{
    public const string HandlerFailed = "handler-failed";
    public const string InvalidRequest = "invalid-request";

    /// <summary><c>&lt;application&gt;._reply.&lt;32 lower-case hex&gt;</c>: the private reply queue of one caller process.</summary>
    public static string QueueName(string application, string instanceId) => $"{application}._reply.{instanceId}";

    /// <summary>Whether a responder may publish a reply to <paramref name="address"/>: only ever a reply queue, never any other queue.</summary>
    public static bool IsValid(string? address)
    {
        if (address is null) return false;
        var m = ReplyPattern().Match(address);
        return m.Success && CommandEndpoints.IsValid(m.Groups["app"].Value) && !address.StartsWith("amq.", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>A failure message is at most 1024 Unicode code points (not UTF-16 units: the same text must pass in every SDK).</summary>
    public static bool IsValidFailureText(string? text) => text is not null && text.EnumerateRunes().Count() <= 1024;

    public static bool IsValidFailureCode(string? code) => code is not null && FailureCodePattern().IsMatch(code);

    [GeneratedRegex(@"\A(?<app>.+)\._reply\.[0-9a-f]{32}\z", RegexOptions.Singleline)]
    private static partial Regex ReplyPattern();

    [GeneratedRegex(@"\A[a-z][a-z0-9-]{0,63}\z")]
    private static partial Regex FailureCodePattern();
}

/// <summary>Answers requests of one contract: the returned value is sent back as the response (validated against its contract first).</summary>
public interface IRequestHandler<TRequest, TResponse>
{
    Task<TResponse> HandleAsync(PolyTransit.Consumers.MessageContext<TRequest> context, CancellationToken cancellationToken);
}
