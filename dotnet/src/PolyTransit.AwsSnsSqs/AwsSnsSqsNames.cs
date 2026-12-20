using System.Text;
using System.Text.RegularExpressions;
using PolyTransit.Transport;

namespace PolyTransit.AwsSnsSqs;

/// <summary>
/// The mapping from PolyTransit's logical names to SNS topics and SQS queues, with AWS's naming limits: names are letters, digits, hyphens and underscores only (a topic up to 256 characters, a queue
/// up to 80), so the dots and slashes of a contract name need an <b>injective escape</b>: <c>_</c> becomes <c>_u</c>, <c>.</c> becomes <c>_p</c>, <c>/</c> becomes <c>_s</c>. Two different contracts can therefore never
/// share a topic. A configurable prefix (default <c>pt-</c>) scopes everything to one environment and lets an IAM policy name <c>arn:aws:sns:*:*:pt-*</c>.
/// </summary>
public static partial class AwsSnsSqsNames
{
    public const int MaxTopicLength = 256;
    public const int MaxQueueLength = 80;

    /// <summary>The suffix of a queue's parking queue (the SQS dead-letter queue). A queue name holds exactly one <c>__</c>, a parking queue name two, so no queue can ever be another's parking queue.</summary>
    public const string ParkingSuffix = "__dlq";

    /// <summary>The suffix of an event subscription's dead-letter queue (messages SNS could not deliver). An event queue name holds one <c>__</c> and its other queues two, ending in <c>__dlq</c>, <c>__cmd</c> or <c>__sdl</c>, so none can equal another.</summary>
    public const string SubscriptionDeadLetterSuffix = "__sdl";

    /// <summary>The separator between the application and the contract in a queue name. An escaped name never contains two underscores in a row, so it cannot occur inside either part.</summary>
    public const string Separator = "__";

    [GeneratedRegex(@"^[A-Za-z0-9_-]+\z")]
    private static partial Regex ValidPrefix();

    public static string Escape(string name)
    {
        var sb = new StringBuilder(name.Length + 4);
        foreach (var c in name)
            sb.Append(c switch { '_' => "_u", '.' => "_p", '/' => "_s", _ => c.ToString() });
        return sb.ToString();
    }

    public static string TopicFor(string prefix, string contractName)
    {
        var name = prefix + Escape(contractName);
        Check(name, MaxTopicLength, contractName, "an SNS topic");
        return name;
    }

    public static string QueueFor(string prefix, string applicationName, string contractName)
    {
        var name = prefix + Escape(applicationName) + Separator + Escape(contractName);
        Check(name, MaxQueueLength - Math.Max(ParkingSuffix.Length, SubscriptionDeadLetterSuffix.Length), $"{applicationName} / {contractName}", "an SQS queue (and its parking queue)");
        return name;
    }

    /// <summary>The suffix that marks a command queue. Event queues hold one <c>__</c> and their parking queues end in <c>__dlq</c>, so a command queue (two, ending in <c>__cmd</c>) never equals either.</summary>
    public const string CommandSuffix = "__cmd";

    /// <summary>The queue for commands of <paramref name="contractName"/> addressed to <paramref name="endpoint"/>: <c>&lt;prefix&gt;&lt;endpoint&gt;__&lt;contract&gt;__cmd</c>. SNS is not involved.</summary>
    public static string CommandQueueFor(string prefix, string endpoint, string contractName)
    {
        var name = prefix + Escape(endpoint) + Separator + Escape(contractName) + CommandSuffix;
        Check(name, MaxQueueLength - Math.Max(ParkingSuffix.Length, SubscriptionDeadLetterSuffix.Length), $"{endpoint} / {contractName}", "an SQS command queue (and its parking queue)");
        return name;
    }

    /// <summary>Separates the application from the instance id in a reply queue name: <c>&lt;prefix&gt;&lt;application&gt;__reply__&lt;32 hex&gt;</c>. It holds two <c>__</c> and ends in hex, so it is none of the other queue kinds.</summary>
    public const string ReplyInfix = "__reply__";

    /// <summary>The name every reply queue of <paramref name="applicationName"/> starts with (what the janitor lists).</summary>
    public static string ReplyQueuePrefixFor(string prefix, string applicationName) => prefix + Escape(applicationName) + ReplyInfix;

    /// <summary>
    /// The queue and nothing else a validated reply address names: the protocol string <c>&lt;application&gt;._reply.&lt;32 hex&gt;</c> maps to <c>&lt;prefix&gt;&lt;application&gt;__reply__&lt;hex&gt;</c>,
    /// so a hostile <c>x-reply-to</c> can name only a reply queue.
    /// </summary>
    public static string ReplyQueueFor(string prefix, string replyAddress)
    {
        if (!PolyTransit.Publishing.ReplyAddresses.IsValid(replyAddress))
            throw new ArgumentException($"'{replyAddress}' is not a valid reply address.", nameof(replyAddress));
        var split = replyAddress.Length - 33;   // '.' + 32 hex
        var application = replyAddress[..(split - "._reply".Length)];
        var name = ReplyQueuePrefixFor(prefix, application) + replyAddress[(split + 1)..];
        Check(name, MaxQueueLength, application, "an SQS reply queue");
        return name;
    }

    /// <summary>Separates the application from the instance id in a contract-notification queue name: <c>&lt;prefix&gt;&lt;application&gt;__contracts__&lt;16 hex&gt;</c> (two <c>__</c>, ends in hex: none of the other queue kinds).</summary>
    public const string NotificationInfix = "__contracts__";

    /// <summary>The name every notification queue of <paramref name="applicationName"/> starts with (what the janitor lists).</summary>
    public static string NotificationQueuePrefixFor(string prefix, string applicationName) => prefix + Escape(applicationName) + NotificationInfix;

    /// <summary>The queue one running instance owns to receive the registry's contract-published announcements.</summary>
    public static string NotificationQueueFor(string prefix, string applicationName, string instance)
    {
        var name = NotificationQueuePrefixFor(prefix, applicationName) + instance;
        Check(name, MaxQueueLength, applicationName, "an SQS contract-notification queue");
        return name;
    }

    public static string ParkingQueueFor(string queueName) => queueName + ParkingSuffix;

    /// <summary>The dead-letter queue of the subscription of <paramref name="queueName"/> (an event queue) to its topic.</summary>
    public static string SubscriptionDeadLetterQueueFor(string queueName) => queueName + SubscriptionDeadLetterSuffix;

    public static void ValidatePrefix(string prefix)
    {
        if (prefix.Length > 0 && (!ValidPrefix().IsMatch(prefix) || prefix.Contains(Separator, StringComparison.Ordinal)))
            throw new ArgumentException("AwsSnsSqsOptions.NamePrefix may contain only letters, digits, '-' and '_' (no two underscores in a row).");
    }

    private static void Check(string name, int max, string logical, string kind)
    {
        // Escaped contract and application names only contain [A-Za-z0-9_-] unless the logical name itself had something else.
        if (name.Length > max || !ValidPrefix().IsMatch(name))
            throw new TransportResourceMissingException(logical,
                $"'{logical}' cannot be {kind} name here ('{name}': letters, digits, '-' and '_' only after escaping, at most {max} characters). Shorten the name or the prefix.");
    }
}
