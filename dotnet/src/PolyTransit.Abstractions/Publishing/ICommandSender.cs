using System.Text.RegularExpressions;

namespace PolyTransit.Publishing;

/// <summary>
/// Point-to-point messaging: a command goes to one logical endpoint (the receiving application's name) and is processed by exactly one
/// of its workers. Unlike <see cref="IMessagePublisher"/>, a command to an endpoint that does not exist is always an error
/// (<see cref="PolyTransit.Transport.EndpointNotFoundException"/>). See docs/commands.md.
/// </summary>
public interface ICommandSender
{
    Task SendAsync<T>(string endpoint, T command, CancellationToken cancellationToken = default);

    /// <summary>Sends with explicit correlation / causation ids (anything unset is derived, see docs/observability.md).</summary>
    Task SendAsync<T>(string endpoint, T command, PublishOptions publishOptions, CancellationToken cancellationToken = default);
}

/// <summary>Logical endpoint names (conformance/commands/addressing.json).</summary>
public static partial class CommandEndpoints
{
    public static bool IsValid(string? endpoint) => endpoint is not null && EndpointPattern().IsMatch(endpoint);

    /// <summary>Throws <see cref="ArgumentException"/> unless <paramref name="endpoint"/> is a valid endpoint name.</summary>
    public static string Validate(string? endpoint, string paramName = "endpoint") =>
        IsValid(endpoint) ? endpoint! : throw new ArgumentException(
            $"'{endpoint}' is not a valid endpoint name. Use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit.", paramName);

    /// <summary>The command queue for an endpoint and contract name: <c>&lt;endpoint&gt;.&lt;contract-name&gt;._command</c>. The one place this name is built.</summary>
    public static string QueueName(string endpoint, string contractName) => $"{endpoint}.{contractName}._command";

    // Names starting with "amq." are reserved by RabbitMQ (declaring such a queue is refused), so they are not valid endpoints.
    [GeneratedRegex(@"\A(?!amq\.)[A-Za-z0-9][A-Za-z0-9._-]{0,127}\z", RegexOptions.IgnoreCase)]
    private static partial Regex EndpointPattern();
}
