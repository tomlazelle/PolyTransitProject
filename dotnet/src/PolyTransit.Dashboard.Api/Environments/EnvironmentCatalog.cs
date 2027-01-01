using Azure.Identity;
using PolyTransit.AwsSnsSqs;
using PolyTransit.AwsSnsSqs.Admin;
using PolyTransit.AzureServiceBus;
using PolyTransit.AzureServiceBus.Admin;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Providers;

namespace PolyTransit.Dashboard.Api.Environments;

/// <summary>Builds the facade provider for one configured provider. Tests replace it so no broker is needed.</summary>
public interface IFailedMessageProviderFactory
{
    /// <summary>Returns the provider and anything that must be disposed with it.</summary>
    (IFailedMessageProvider Provider, IDisposable? Owned, IAsyncDisposable? OwnedAsync) Create(string environment, DashboardProviderConfig config);
}

/// <summary>The real factory. No broker is contacted when a provider is created: each admin connects when it is first used.</summary>
public sealed class FailedMessageProviderFactory : IFailedMessageProviderFactory
{
    public (IFailedMessageProvider Provider, IDisposable? Owned, IAsyncDisposable? OwnedAsync) Create(string environment, DashboardProviderConfig config)
    {
        var options = new FailedMessageProviderOptions(environment, config.Destinations, config.AllowReplay,
            config.AllowReplay ? null : "This environment is configured with a read-only identity.");
        switch (config.Type)
        {
            case DashboardProviderConfig.RabbitMq:
                return (new RabbitMqFailedMessageProvider(new RabbitMqFailedMessageClient(new Uri(config.AmqpUri!)), options), null, null);

            case DashboardProviderConfig.AzureServiceBus:
                var azure = new AzureServiceBusOptions { UseManagementApi = config.UseManagementApi };
                if (config.ConnectionString is { Length: > 0 } cs) azure.ConnectionString = cs;
                else { azure.FullyQualifiedNamespace = config.FullyQualifiedNamespace; azure.Credential = new DefaultAzureCredential(); }
                var azureAdmin = new AzureFailedMessageAdmin(azure);
                return (new AzureServiceBusFailedMessageProvider(new AzureServiceBusFailedMessageClient(azureAdmin), options), null, azureAdmin);

            case DashboardProviderConfig.AwsSnsSqs:
                var aws = new AwsSnsSqsOptions { Region = config.Region, ServiceUrl = config.ServiceUrl, NamePrefix = config.NamePrefix, SubscriptionDeadLetterQueue = config.SubscriptionDeadLetterQueue };
                var awsAdmin = new AwsFailedMessageAdmin(aws);
                return (new AwsSnsSqsFailedMessageProvider(new AwsSnsSqsFailedMessageClient(awsAdmin), options, config.NamePrefix, config.SubscriptionDeadLetterQueue), awsAdmin, null);

            default:
                throw new InvalidOperationException("Unknown provider type.");
        }
    }
}

/// <summary>One environment as the API serves it.</summary>
public sealed record EnvironmentEntry(string Name, IReadOnlyList<string> VisibleToRoles, IReadOnlyList<IFailedMessageProvider> Providers, DashboardRegistryConfig? Registry = null, Failed.PayloadRedactor? Redaction = null, int ReplayBatchLimit = DashboardEnvironment.DefaultReplayBatchLimit)
{
    /// <summary>What is redacted from payloads revealed in this environment (nothing when no path is configured).</summary>
    public Failed.PayloadRedactor Redactor => Redaction ?? Failed.PayloadRedactor.None;

    /// <summary>Visible to a user holding at least one reader role, and, when the environment lists roles, at least one of those.</summary>
    public bool IsVisibleTo(IReadOnlyCollection<string> roles) =>
        roles.Any(r => DashboardRoles.Readers.Contains(r)) && (VisibleToRoles.Count == 0 || VisibleToRoles.Any(roles.Contains));
}

/// <summary>
/// The allowlist of environments and destinations. Nothing a caller sends is ever turned into a broker address: a request names an environment and a destination id, and only configured ones exist.
/// </summary>
public sealed class EnvironmentCatalog : IAsyncDisposable
{
    private readonly Dictionary<string, EnvironmentEntry> _environments;
    private readonly List<IDisposable> _owned = [];
    private readonly List<IAsyncDisposable> _ownedAsync = [];

    public EnvironmentCatalog(DashboardOptions options, IFailedMessageProviderFactory factory)
    {
        _environments = new Dictionary<string, EnvironmentEntry>(StringComparer.Ordinal);
        foreach (var env in options.Environments)
        {
            var providers = new List<IFailedMessageProvider>();
            for (var i = 0; i < env.Providers.Count; i++)
            {
                try
                {
                    var (provider, owned, ownedAsync) = factory.Create(env.Name, env.Providers[i]);
                    providers.Add(provider);
                    if (owned is not null) _owned.Add(owned);
                    if (ownedAsync is not null) _ownedAsync.Add(ownedAsync);
                }
                catch (Exception ex) when (ex is ArgumentException or InvalidOperationException or UriFormatException)
                {
                    // The provider's own message may name a destination id or a setting; it never carries a secret.
                    throw new InvalidOperationException($"Dashboard:Environments:{env.Name}: provider {i} ({env.Providers[i].Type}) is not configured correctly: {ex.Message}", ex);
                }
            }
            _environments[env.Name] = new EnvironmentEntry(env.Name, env.VisibleToRoles, providers, env.Registry, RedactorFor(env), env.ReplayBatchLimit);
        }
    }

    private static Failed.PayloadRedactor RedactorFor(DashboardEnvironment env) =>
        new(env.RedactPaths is { Count: > 0 } paths ? [.. paths.Select(p => Failed.RedactionPath.TryParse(p, out var path, out _) ? path! : throw new InvalidOperationException("A redaction path is not valid."))] : []);

    public IEnumerable<EnvironmentEntry> VisibleTo(IReadOnlyCollection<string> roles) => _environments.Values.Where(e => e.IsVisibleTo(roles)).OrderBy(e => e.Name, StringComparer.Ordinal);

    /// <summary>The environment, or null when it is not configured or this user may not see it. The two cases are indistinguishable on purpose.</summary>
    public EnvironmentEntry? Find(string name, IReadOnlyCollection<string> roles) =>
        name is not null && _environments.TryGetValue(name, out var e) && e.IsVisibleTo(roles) ? e : null;

    public async ValueTask DisposeAsync()
    {
        foreach (var o in _owned) o.Dispose();
        foreach (var o in _ownedAsync) await o.DisposeAsync();
    }
}
