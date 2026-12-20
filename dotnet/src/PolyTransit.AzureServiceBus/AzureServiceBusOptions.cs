using Azure.Core;
using PolyTransit.Transport;

namespace PolyTransit.AzureServiceBus;

/// <summary>Configuration of the Azure Service Bus transport (docs/azure-service-bus.md, ADR 016).</summary>
public sealed class AzureServiceBusOptions
{
    /// <summary>A namespace connection string (shared access key or the development emulator). Mutually exclusive with <see cref="FullyQualifiedNamespace"/>.</summary>
    public string? ConnectionString { get; set; }

    /// <summary>The namespace host (for example <c>mynamespace.servicebus.windows.net</c>), used with <see cref="Credential"/> (managed identity or Microsoft Entra ID).</summary>
    public string? FullyQualifiedNamespace { get; set; }

    /// <summary>The credential for <see cref="FullyQualifiedNamespace"/>.</summary>
    public TokenCredential? Credential { get; set; }

    /// <summary>
    /// <see cref="TransportProvisioningMode.VerifyExisting"/> (default): topics and subscriptions are created by your infrastructure code; the transport needs Send and Listen only and fails at startup naming
    /// anything missing. <see cref="TransportProvisioningMode.CreateIfMissing"/>: the transport creates missing topics and subscriptions (idempotent, never altered afterwards) and needs Manage.
    /// </summary>
    public TransportProvisioningMode ProvisioningMode { get; set; } = TransportProvisioningMode.VerifyExisting;

    /// <summary>
    /// Use the management (administration) API: to create resources in <see cref="TransportProvisioningMode.CreateIfMissing"/> and to check that a topic exists at startup in
    /// <see cref="TransportProvisioningMode.VerifyExisting"/>. Needs Manage rights for the check; set false for the local emulator, which has no management API (a missing topic then
    /// shows at the first publish).
    /// </summary>
    public bool UseManagementApi { get; set; } = true;

    /// <summary>
    /// Contract notifications (<c>UseAzureContractNotifications</c>): the name of an existing subscription on the topic <c>polytransit.contracts</c> to listen on. Without it the listener creates
    /// a subscription of its own per running instance (needs <see cref="TransportProvisioningMode.CreateIfMissing"/> and Manage on that topic) and deletes it at a graceful stop. A named
    /// subscription is shared by every instance that names it, so only one of them receives each announcement; the others rely on the periodic refresh.
    /// </summary>
    public string? NotificationSubscription { get; set; }

    /// <summary>Messages one subscription may handle at once.</summary>
    public int MaxConcurrentCalls { get; set; } = 1;

    /// <summary>Messages fetched ahead per subscription. 0 disables prefetch (best for long handlers: a prefetched message's lock is already running).</summary>
    public int PrefetchCount { get; set; }

    /// <summary>
    /// How long the message lock is renewed while a handler runs. A handler still running after this loses its lock and the message is delivered again, so set it above your longest handler.
    /// </summary>
    public TimeSpan MaxAutoLockRenewalDuration { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>Lock duration of subscriptions this transport creates (the transport renews it, so this is the renewal cadence, not a handler limit).</summary>
    public TimeSpan LockDuration { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>Deliveries of one message before the broker dead-letters it, on subscriptions this transport creates. Applies to infrastructure failures (abandons); handler results are settled explicitly.</summary>
    public int MaxDeliveryCount { get; set; } = 10;

    /// <summary>How long one broker operation (a send) may take before it fails. Past it, a send's outcome is unknown (<see cref="PublishOutcomeUnknownException"/>).</summary>
    public TimeSpan OperationTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Retries of a broker operation inside the SDK before the failure is reported.</summary>
    public int MaxRetries { get; set; } = 3;

    /// <summary>On shutdown, how long in-flight handlers may finish before they are cancelled (their messages are delivered again).</summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Throws <see cref="ArgumentException"/> for settings that cannot work. Called at configuration time, before any connection.</summary>
    public void Validate()
    {
        if (NotificationSubscription is { Length: > 50 }) throw new ArgumentException("AzureServiceBusOptions.NotificationSubscription must be at most 50 characters (a Service Bus subscription name limit).");
        var hasConnectionString = !string.IsNullOrWhiteSpace(ConnectionString);
        var hasNamespace = !string.IsNullOrWhiteSpace(FullyQualifiedNamespace);
        if (hasConnectionString == hasNamespace)
            throw new ArgumentException("Set either AzureServiceBusOptions.ConnectionString or FullyQualifiedNamespace with Credential (exactly one).");
        if (hasNamespace && Credential is null)
            throw new ArgumentException("AzureServiceBusOptions.FullyQualifiedNamespace needs a Credential (for example new DefaultAzureCredential()).");
        if (hasConnectionString && Credential is not null)
            throw new ArgumentException("AzureServiceBusOptions.Credential is only used with FullyQualifiedNamespace; do not set it together with ConnectionString.");
        if (ProvisioningMode == TransportProvisioningMode.CreateIfMissing && !UseManagementApi)
            throw new ArgumentException("AzureServiceBusOptions.ProvisioningMode CreateIfMissing needs the management API (UseManagementApi = true); with no management API (the emulator) use VerifyExisting.");
        if (MaxConcurrentCalls < 1) throw new ArgumentException("AzureServiceBusOptions.MaxConcurrentCalls must be at least 1.");
        if (PrefetchCount < 0) throw new ArgumentException("AzureServiceBusOptions.PrefetchCount must not be negative.");
        if (MaxAutoLockRenewalDuration < TimeSpan.Zero) throw new ArgumentException("AzureServiceBusOptions.MaxAutoLockRenewalDuration must not be negative.");
        if (LockDuration < TimeSpan.FromSeconds(5) || LockDuration > TimeSpan.FromMinutes(5)) throw new ArgumentException("AzureServiceBusOptions.LockDuration must be between 5 seconds and 5 minutes (Service Bus limit).");
        if (MaxDeliveryCount < 1) throw new ArgumentException("AzureServiceBusOptions.MaxDeliveryCount must be at least 1.");
        if (OperationTimeout <= TimeSpan.Zero) throw new ArgumentException("AzureServiceBusOptions.OperationTimeout must be positive.");
        if (MaxRetries < 0) throw new ArgumentException("AzureServiceBusOptions.MaxRetries must not be negative.");
        if (ShutdownTimeout < TimeSpan.Zero) throw new ArgumentException("AzureServiceBusOptions.ShutdownTimeout must not be negative.");
    }

    /// <summary>Reads the settings from an "AzureServiceBus" configuration section. A value that is present but unusable throws. Credentials of type <see cref="TokenCredential"/> are code-only.</summary>
    public void ReadFrom(Microsoft.Extensions.Configuration.IConfiguration section)
    {
        if (section["ConnectionString"] is { Length: > 0 } cs) ConnectionString = cs;
        if (section["FullyQualifiedNamespace"] is { Length: > 0 } ns) FullyQualifiedNamespace = ns;
        if (section["ProvisioningMode"] is { Length: > 0 } mode)
            ProvisioningMode = Enum.TryParse<TransportProvisioningMode>(mode, true, out var parsed) ? parsed
                : throw new ArgumentException($"AzureServiceBus:ProvisioningMode '{mode}' must be CreateIfMissing or VerifyExisting.");
        if (section["NotificationSubscription"] is { Length: > 0 } notificationSubscription) NotificationSubscription = notificationSubscription;
        if (section["UseManagementApi"] is { Length: > 0 } api) UseManagementApi = bool.TryParse(api, out var b) ? b : throw new ArgumentException($"AzureServiceBus:UseManagementApi '{api}' must be true or false.");
        if (section["MaxConcurrentCalls"] is { Length: > 0 } calls) MaxConcurrentCalls = int.TryParse(calls, out var c) ? c : throw new ArgumentException($"AzureServiceBus:MaxConcurrentCalls '{calls}' must be an integer.");
        if (section["PrefetchCount"] is { Length: > 0 } prefetch) PrefetchCount = int.TryParse(prefetch, out var p) ? p : throw new ArgumentException($"AzureServiceBus:PrefetchCount '{prefetch}' must be an integer.");
        if (section["MaxAutoLockRenewalDuration"] is { Length: > 0 } renewal) MaxAutoLockRenewalDuration = TimeSpan.TryParse(renewal, out var r) ? r : throw new ArgumentException($"AzureServiceBus:MaxAutoLockRenewalDuration '{renewal}' must be a time span.");
        if (section["LockDuration"] is { Length: > 0 } lockDuration) LockDuration = TimeSpan.TryParse(lockDuration, out var l) ? l : throw new ArgumentException($"AzureServiceBus:LockDuration '{lockDuration}' must be a time span.");
        if (section["MaxDeliveryCount"] is { Length: > 0 } deliveries) MaxDeliveryCount = int.TryParse(deliveries, out var d) ? d : throw new ArgumentException($"AzureServiceBus:MaxDeliveryCount '{deliveries}' must be an integer.");
        if (section["MaxRetries"] is { Length: > 0 } retries) MaxRetries = int.TryParse(retries, out var m) ? m : throw new ArgumentException($"AzureServiceBus:MaxRetries '{retries}' must be an integer.");
        if (section["OperationTimeout"] is { Length: > 0 } timeout) OperationTimeout = TimeSpan.TryParse(timeout, out var t) ? t : throw new ArgumentException($"AzureServiceBus:OperationTimeout '{timeout}' must be a time span.");
        if (section["ShutdownTimeout"] is { Length: > 0 } shutdown) ShutdownTimeout = TimeSpan.TryParse(shutdown, out var s) ? s : throw new ArgumentException($"AzureServiceBus:ShutdownTimeout '{shutdown}' must be a time span.");
    }
}
