using System.Text.RegularExpressions;
using PolyTransit.Transport;

namespace PolyTransit.AzureServiceBus;

/// <summary>
/// The mapping from PolyTransit's logical names to Service Bus entities, with the namespace limits it must respect: one <b>topic per event contract</b> (named exactly like the contract) and one
/// <b>subscription per consuming application</b> on that topic (named exactly like the application). A topic name may be 260 characters and a subscription name 50.
/// </summary>
public static partial class AzureServiceBusNames
{
    public const int MaxTopicLength = 260;
    public const int MaxSubscriptionLength = 50;

    /// <summary>The routing property that addresses a redelivered copy to one application's subscription. A subscription rule uses it as an optimisation; the transport also enforces it on receive.</summary>
    public const string TargetApplicationProperty = "x-target-application";

    /// <summary>The name of the subscription rule that admits untargeted messages and copies addressed to this application.</summary>
    public const string TargetRuleName = "polytransit-target";

    // Both must start and end with a letter or digit. A topic may contain '/', a subscription may not.
    [GeneratedRegex(@"^[A-Za-z0-9]([A-Za-z0-9._/-]*[A-Za-z0-9])?\z")]
    private static partial Regex ValidTopic();

    [GeneratedRegex(@"^[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?\z")]
    private static partial Regex ValidSubscription();

    public static string TopicFor(string contractName)
    {
        if (contractName.Length > MaxTopicLength || !ValidTopic().IsMatch(contractName))
            throw new TransportResourceMissingException(contractName,
                $"The contract name '{contractName}' cannot be a Service Bus topic name (letters, digits, '.', '_', '-', '/', at most {MaxTopicLength} characters, starting and ending with a letter or digit).");
        return contractName;
    }

    public static string SubscriptionFor(string applicationName)
    {
        if (applicationName.Length > MaxSubscriptionLength || !ValidSubscription().IsMatch(applicationName))
            throw new TransportResourceMissingException(applicationName,
                $"The application name '{applicationName}' cannot be a Service Bus subscription name (letters, digits, '.', '_', '-', at most {MaxSubscriptionLength} characters, starting and ending with a letter or digit). Shorten ApplicationName.");
        return applicationName;
    }

    /// <summary>Commands, unlike the shared <c>CommandEndpoints.QueueName</c>, use '/' between endpoint and contract: an endpoint cannot contain it, so <c>a.b/c</c> and <c>a/b.c</c> never name the same queue.</summary>
    public const string CommandQueueSuffix = "._command";

    /// <summary>The queue for commands of <paramref name="contractName"/> addressed to <paramref name="endpoint"/>: <c>&lt;endpoint&gt;/&lt;contract&gt;._command</c>, at most 260 characters.</summary>
    public static string CommandQueueFor(string endpoint, string contractName)
    {
        var name = $"{endpoint}/{contractName}{CommandQueueSuffix}";
        if (name.Length > MaxTopicLength || !ValidTopic().IsMatch(name))
            throw new TransportResourceMissingException(name,
                $"The endpoint '{endpoint}' and contract '{contractName}' cannot be a Service Bus queue name (letters, digits, '.', '_', '-', '/', at most {MaxTopicLength} characters, starting and ending with a letter or digit).");
        return name;
    }

    /// <summary>The session-enabled reply queue of an application (docs/request-response-cloud-design.md): <c>&lt;application&gt;._reply</c>; each process receives the session named by its reply address.</summary>
    public const string ReplyQueueSuffix = "._reply";

    public static string ReplyQueueFor(string application)
    {
        var name = application + ReplyQueueSuffix;
        if (name.Length > MaxTopicLength || !ValidTopic().IsMatch(name))
            throw new TransportResourceMissingException(name,
                $"The application '{application}' cannot own a Service Bus reply queue (letters, digits, '.', '_', '-', '/', at most {MaxTopicLength} characters, starting and ending with a letter or digit).");
        return name;
    }

    /// <summary>
    /// The queue and session a validated reply address names. The address is the protocol string <c>&lt;application&gt;._reply.&lt;32 hex&gt;</c>; the broker entity is derived from it,
    /// so a hostile <c>x-reply-to</c> can name nothing but the reply queue of an application.
    /// </summary>
    public static (string Queue, string SessionId) ReplyTargetFor(string replyAddress)
    {
        if (!PolyTransit.Publishing.ReplyAddresses.IsValid(replyAddress))
            throw new ArgumentException($"'{replyAddress}' is not a valid reply address.", nameof(replyAddress));
        var split = replyAddress.Length - 33;   // '.' + 32 hex
        return (ReplyQueueFor(replyAddress[..(split - "._reply".Length)]), replyAddress[(split + 1)..]);
    }

    /// <summary>The SQL filter of the target rule for <paramref name="applicationName"/>.</summary>
    public static string TargetFilter(string applicationName) =>
        $"[{TargetApplicationProperty}] IS NULL OR [{TargetApplicationProperty}] = '{applicationName.Replace("'", "''")}'";
}
