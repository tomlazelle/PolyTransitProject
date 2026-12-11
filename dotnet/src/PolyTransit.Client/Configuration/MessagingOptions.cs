using PolyTransit.Consumers;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace PolyTransit.Client.Configuration;

public enum ConsumerFailureBehavior
{
    /// <summary>Redeliver up to <see cref="MessagingOptions.MaxConsumerAttempts"/> times, then move the message to the error queue.</summary>
    Retry,

    /// <summary>Drop the message.</summary>
    Discard,
}

/// <summary><paramref name="ResponseType"/> is set for a request handler (a command handler whose return value is the response).</summary>
public sealed record ConsumerRegistration(Type MessageType, Type ConsumerType, bool IsCommand = false, Type? ResponseType = null);

/// <summary>A request type and the response type this application expects back.</summary>
public sealed record RequestRegistration(Type RequestType, Type ResponseType);

/// <summary>Declares what this application publishes and consumes; this determines which contracts are loaded at startup.</summary>
public sealed class MessagingOptions
{
    private readonly List<Type> _publishers = [];
    private readonly List<Type> _commandSenders = [];
    private readonly List<ConsumerRegistration> _consumers = [];
    private readonly List<RequestRegistration> _requestSenders = [];
    private readonly List<Action<IServiceCollection>> _serviceRegistrations = [];

    /// <summary>Used in queue names and as the envelope <c>source</c>. Defaults to the host application name.</summary>
    public string? ApplicationName { get; set; }

    /// <summary>The "Messaging" configuration section when <c>AddMessaging(IConfiguration, ...)</c> was used; transports read their own subsections from it.</summary>
    public IConfiguration? Configuration { get; internal set; }

    public string? ContractRegistryBaseUrl { get; private set; }

    /// <summary>What happens to a message whose consumer throws. Contract-invalid messages never use this (they go to the invalid queue).</summary>
    public ConsumerFailureBehavior OnConsumerFailure { get; set; } = ConsumerFailureBehavior.Retry;

    /// <summary>Total delivery attempts (first try included) before a failing message is moved to the error queue.</summary>
    public int MaxConsumerAttempts { get; set; } = 5;

    /// <summary>
    /// How long to wait before the first retry of a failing message. The wait happens in the broker (a TTL queue that
    /// dead-letters back), not in the process. <c>TimeSpan.Zero</c> redelivers immediately.
    /// </summary>
    public TimeSpan RetryInitialDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>The longest wait between retries (the exponential backoff is capped here).</summary>
    public TimeSpan RetryMaxDelay { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>Multiplier applied to the delay after each failed attempt.</summary>
    public double RetryBackoffFactor { get; set; } = 2.0;

    /// <summary>Spread retries: each waits either its full delay or half of it, chosen at random (avoids synchronized retry storms).</summary>
    public bool RetryJitter { get; set; } = true;

    /// <summary>The configured retry policy. Validates the settings.</summary>
    public PolyTransit.Transport.RetrySchedule CreateRetrySchedule() =>
        new(MaxConsumerAttempts, RetryInitialDelay, RetryMaxDelay, RetryBackoffFactor, RetryJitter);

    /// <summary>
    /// How long startup keeps retrying when the registry or broker is not reachable yet (for example while containers
    /// boot). Zero (the default) fails immediately. Only transient unavailability is retried; a missing contract or an
    /// invalid schema always fails at once.
    /// </summary>
    public TimeSpan StartupRetryTimeout { get; set; } = TimeSpan.Zero;

    /// <summary>
    /// Bearer token sent to the Contract Registry (docs/registry-security.md). Prefer
    /// <see cref="UseContractRegistryTokenProvider"/> when tokens are short-lived: it is asked before every request, so a
    /// rotated token is picked up. The token is never logged or included in exception messages.
    /// </summary>
    public string? ContractRegistryToken { get; set; }

    internal Func<CancellationToken, ValueTask<string?>>? ContractRegistryTokenProvider { get; private set; }

    public MessagingOptions UseContractRegistryTokenProvider(Func<CancellationToken, ValueTask<string?>> provider)
    {
        ContractRegistryTokenProvider = provider;
        return this;
    }

    /// <summary>
    /// Reconcile every configured contract with the registry this often: load the missing ones, flag any that differ from what is
    /// loaded (docs/contract-refresh.md). <see cref="TimeSpan.Zero"/> (the default) turns the timer off.
    /// </summary>
    public TimeSpan ContractRefreshInterval { get; set; } = TimeSpan.Zero;

    /// <summary>
    /// Emit publish / receive / handler spans (<c>ActivitySource</c> "PolyTransit.Client") and write and read the W3C <c>traceparent</c>
    /// header. <c>false</c> turns all of it off; correlation and causation ids still work (docs/observability.md). With the default
    /// (<c>true</c>) nothing happens unless something listens to the source.
    /// </summary>
    public bool Tracing { get; set; } = true;

    private readonly Dictionary<Type, List<string>> _acceptedVersions = [];

    /// <summary>Extra contract versions each consumed message type also accepts (see <see cref="AcceptContractVersions{TMessage}"/>).</summary>
    public IReadOnlyDictionary<Type, IReadOnlyList<string>> AcceptedVersions =>
        _acceptedVersions.ToDictionary(kv => kv.Key, kv => (IReadOnlyList<string>)kv.Value);

    /// <summary>
    /// The consumer of <typeparamref name="TMessage"/> also accepts these other versions of its contract, e.g. <c>"1.1"</c>. They are
    /// loaded from the registry when they exist and picked up later (refresh, notification) when they do not yet; a version that is not
    /// listed stays rejected. You are asserting that the message type can read those versions' payloads.
    /// </summary>
    public MessagingOptions AcceptContractVersions<TMessage>(params string[] versions)
    {
        if (!_acceptedVersions.TryGetValue(typeof(TMessage), out var list)) _acceptedVersions[typeof(TMessage)] = list = [];
        foreach (var v in versions.Where(v => !list.Contains(v))) list.Add(v);
        return this;
    }

    private readonly HashSet<Type> _unvalidated = [];

    /// <summary>Message types explicitly declared without validation (see <see cref="AllowUnvalidated{TMessage}"/>).</summary>
    public IReadOnlySet<Type> UnvalidatedTypes => _unvalidated;

    /// <summary>
    /// Explicit opt-in: <typeparamref name="TMessage"/> is published and consumed WITHOUT a registered schema. Nothing is fetched from
    /// the registry and nothing is validated, on publish or on receipt (the payload must still be JSON). Use it for prototypes or while no
    /// contract has been registered yet. Without this call a message type's contract must be registered first and startup fails when it
    /// is not. The registry URL is only required when at least one type is still validated. Cannot be combined with
    /// <see cref="AcceptContractVersions{TMessage}"/>.
    /// </summary>
    public MessagingOptions AllowUnvalidated<TMessage>()
    {
        _unvalidated.Add(typeof(TMessage));
        return this;
    }

    public TimeSpan ContractRegistryTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Opt in to duplicate suppression: a message id a consumer has already processed is acknowledged without running its
    /// handler. <typeparamref name="TStore"/> is resolved from DI. See docs/idempotency.md for what this does and does not guarantee.
    /// </summary>
    public MessagingOptions UseInbox<TStore>(Action<PolyTransit.Client.Inbox.InboxOptions>? configure = null)
        where TStore : class, PolyTransit.Inbox.IInboxStore =>
        UseInbox(services => services.TryAddSingleton<PolyTransit.Inbox.IInboxStore, TStore>(), configure);

    /// <summary>Opt in to duplicate suppression with a store you register yourself (for example a Postgres one).</summary>
    public MessagingOptions UseInbox(Action<IServiceCollection> registerStore, Action<PolyTransit.Client.Inbox.InboxOptions>? configure = null)
    {
        var inbox = new PolyTransit.Client.Inbox.InboxOptions();
        configure?.Invoke(inbox);
        return ConfigureServices(services =>
        {
            registerStore(services);
            services.TryAddSingleton(inbox);
            services.TryAddSingleton<PolyTransit.Client.Inbox.InboxGuard>();
        });
    }

    private readonly List<PolyTransit.Contracts.ContractIdentity> _dynamicContracts = [];

    /// <summary>
    /// Contracts loaded from the registry and validated against without a local .NET type (the scheduling gateway, tools). Not for ordinary services:
    /// they declare typed publishers and consumers.
    /// </summary>
    public IReadOnlyList<PolyTransit.Contracts.ContractIdentity> DynamicContracts => _dynamicContracts;

    public MessagingOptions AddDynamicContract(string name, string version)
    {
        var identity = new PolyTransit.Contracts.ContractIdentity(name, version);
        if (!_dynamicContracts.Contains(identity)) _dynamicContracts.Add(identity);
        return this;
    }

    public IReadOnlyList<Type> Publishers => _publishers;

    /// <summary>Message types this application sends as commands to a named endpoint (docs/commands.md).</summary>
    public IReadOnlyList<Type> CommandSenders => _commandSenders;

    public IReadOnlyList<ConsumerRegistration> Consumers => _consumers;

    /// <summary>Request / response pairs this application asks with <see cref="PolyTransit.Publishing.IRequestSender"/> (docs/request-response.md).</summary>
    public IReadOnlyList<RequestRegistration> RequestSenders => _requestSenders;

    /// <summary>Extension point for transports: registrations applied to the service collection by AddMessaging.</summary>
    public MessagingOptions ConfigureServices(Action<IServiceCollection> registration)
    {
        _serviceRegistrations.Add(registration);
        return this;
    }

    internal IReadOnlyList<Action<IServiceCollection>> ServiceRegistrations => _serviceRegistrations;

    public MessagingOptions UseContractRegistry(string baseUrl)
    {
        ContractRegistryBaseUrl = baseUrl;
        return this;
    }

    public MessagingOptions AddPublisher<TMessage>()
    {
        if (!_publishers.Contains(typeof(TMessage))) _publishers.Add(typeof(TMessage));
        return this;
    }

    /// <summary>This application sends <typeparamref name="TMessage"/> as a command to a named endpoint with <see cref="PolyTransit.Publishing.ICommandSender"/>.</summary>
    public MessagingOptions AddCommandSender<TMessage>()
    {
        if (!_commandSenders.Contains(typeof(TMessage))) _commandSenders.Add(typeof(TMessage));
        return this;
    }

    /// <summary>
    /// This application handles <typeparamref name="TMessage"/> commands addressed to its own name. Workers sharing the application name
    /// compete: each command is processed by one of them. A message type is an event consumer or a command handler, not both.
    /// </summary>
    public MessagingOptions AddCommandHandler<TMessage, TConsumer>() where TConsumer : class, IMessageConsumer<TMessage>
    {
        var registration = new ConsumerRegistration(typeof(TMessage), typeof(TConsumer), IsCommand: true);
        if (!_consumers.Contains(registration)) _consumers.Add(registration);
        return this;
    }

    /// <summary>This application asks <typeparamref name="TRequest"/> requests with <see cref="PolyTransit.Publishing.IRequestSender"/> and expects <typeparamref name="TResponse"/> back.</summary>
    public MessagingOptions AddRequestSender<TRequest, TResponse>()
    {
        var registration = new RequestRegistration(typeof(TRequest), typeof(TResponse));
        if (!_requestSenders.Contains(registration)) _requestSenders.Add(registration);
        return this;
    }

    /// <summary>
    /// This application answers <typeparamref name="TRequest"/> requests addressed to its own name with <typeparamref name="THandler"/>. It is a command
    /// handler whose result is sent back as <typeparamref name="TResponse"/>; workers sharing the application name compete.
    /// </summary>
    public MessagingOptions AddRequestHandler<TRequest, TResponse, THandler>() where THandler : class, PolyTransit.Publishing.IRequestHandler<TRequest, TResponse>
    {
        var registration = new ConsumerRegistration(
            typeof(TRequest), typeof(Consuming.RequestHandlerAdapter<TRequest, TResponse, THandler>), IsCommand: true, ResponseType: typeof(TResponse));
        if (!_consumers.Contains(registration)) _consumers.Add(registration);
        return ConfigureServices(services => services.TryAddScoped<THandler>());
    }

    public MessagingOptions AddConsumer<TMessage, TConsumer>() where TConsumer : class, IMessageConsumer<TMessage>
    {
        var registration = new ConsumerRegistration(typeof(TMessage), typeof(TConsumer));
        if (!_consumers.Contains(registration)) _consumers.Add(registration);
        return this;
    }
}
