using PolyTransit.Client.Configuration;
using PolyTransit.Client.Consuming;
using PolyTransit.Client.Contracts;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.Contracts;
using PolyTransit.Transport;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Runtime.ExceptionServices;
using PolyTransit.Notifications;
using Microsoft.Extensions.Logging;
using Polly;
using Polly.Registry;
using Polly.Timeout;

namespace PolyTransit.Client.Runtime;

public enum MessagingRuntimeState { NotStarted, Starting, Ready, Faulted, Stopping, Stopped }

/// <summary>
/// Long-lived singleton owning the contract cache and (from M4) the transport. Constructed synchronously by DI;
/// all asynchronous work happens in <see cref="StartAsync"/>, driven by the hosted service.
/// </summary>
public sealed class MessagingRuntime
{
    private readonly MessagingOptions _options;
    private readonly IContractRegistryClient _registry;
    private readonly IMessageTransport? _transport;
    private readonly IConsumerEndpointFactory? _consumerEndpoints;
    private readonly ResiliencePipelineProvider<string>? _resiliencePipelines;
    private readonly Publishing.RequestCorrelator? _requests;
    private readonly ILogger<MessagingRuntime> _logger;
    private volatile ContractCache _cache = ContractCache.Empty;
    private IReadOnlyDictionary<Type, ContractIdentity> _typeContracts = new Dictionary<Type, ContractIdentity>();
    private int _state = (int)MessagingRuntimeState.NotStarted;
    private readonly object _swap = new();
    private readonly ConcurrentDictionary<ContractIdentity, Lazy<Task<RefreshResult>>> _refreshing = new();
    private IReadOnlyDictionary<Type, IReadOnlyList<ContractIdentity>> _accepted = new Dictionary<Type, IReadOnlyList<ContractIdentity>>();
    private HashSet<ContractIdentity> _wanted = [];
    private CancellationTokenSource? _reconcileCts;
    private Task? _reconcileLoop;

    /// <summary>Meter name for the metrics this runtime emits.</summary>
    public const string MeterName = "PolyTransit.Client";

    /// <summary>The <c>ActivitySource</c> name of the publish / receive / handler spans (docs/observability.md).</summary>
    public const string ActivitySourceName = Diagnostics.MessagingTelemetry.SourceName;

    private static readonly Meter Metrics = new(MeterName);

    /// <summary>One increment per refresh, tagged <c>outcome</c> (loaded, unchanged, conflict, ...) and <c>contract</c>.</summary>
    private static readonly Counter<long> RefreshCounter = Metrics.CreateCounter<long>(
        "polytransit.contract.refresh", description: "Runtime contract refreshes by outcome");

    public MessagingRuntime(
        MessagingOptions options,
        IContractRegistryClient registry,
        ILogger<MessagingRuntime> logger,
        IMessageTransport? transport = null,
        IConsumerEndpointFactory? consumerEndpoints = null,
        ResiliencePipelineProvider<string>? resiliencePipelines = null,
        Publishing.RequestCorrelator? requests = null)
    {
        _requests = requests;
        _resiliencePipelines = resiliencePipelines;
        _consumerEndpoints = consumerEndpoints;
        _options = options;
        _registry = registry;
        _logger = logger;
        _transport = transport;
    }

    public MessagingRuntimeState State => (MessagingRuntimeState)Volatile.Read(ref _state);

    /// <summary>Why the runtime is <see cref="MessagingRuntimeState.Faulted"/>; null otherwise.</summary>
    public string? FailureMessage { get; private set; }

    public int LoadedContractCount => _cache.Count;

    public bool IsReady => State == MessagingRuntimeState.Ready;

    /// <summary>Contracts loaded at startup. Empty until the runtime is ready.</summary>
    public IContractCache Contracts => _cache;

    /// <summary>Which contract each declared local message type implements.</summary>
    public IReadOnlyDictionary<Type, ContractIdentity> TypeContracts => _typeContracts;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        if (Interlocked.CompareExchange(ref _state, (int)MessagingRuntimeState.Starting,
                (int)MessagingRuntimeState.NotStarted) != (int)MessagingRuntimeState.NotStarted)
            throw new InvalidOperationException($"Messaging runtime cannot start from state {State}.");

        _logger.LogInformation("Messaging runtime starting for application {Application}", _options.ApplicationName);
        try
        {
            var failures = new List<InitializationFailure>();
            ValidateOptions(failures);
            var required = ResolveRequiredContracts(failures);
            ValidateRegistryEndpoint(required.Any(kv => !IsUnvalidated(kv.Value)), failures);
            if (failures.Count > 0) throw new MessagingInitializationException(failures);

            var descriptors = await LoadContractsAsync(required, failures, cancellationToken);
            if (failures.Count > 0) throw new MessagingInitializationException(failures);

            _cache = new ContractCache(descriptors);
            _wanted = [.. required.Where(kv => !IsUnvalidated(kv.Value)).Select(kv => kv.Key), .. _accepted.Values.SelectMany(v => v)];   // only registry-backed contracts can be refreshed
            await LoadAcceptedVersionsAsync(failures, cancellationToken);
            if (failures.Count > 0) throw new MessagingInitializationException(failures);
            _typeContracts = required
                .SelectMany(kv => kv.Value.Select(type => (type, identity: kv.Key)))
                .ToDictionary(x => x.type, x => x.identity);
            _logger.LogInformation("Contract cache populated with {Count} contract(s)", _cache.Count);

            if (_transport is not null) await StartTransportAsync(cancellationToken);
            else if (_options.Consumers.Count > 0)
                throw new MessagingInitializationException([new("Consumers are registered but no message transport is configured.")]);

            Volatile.Write(ref _state, (int)MessagingRuntimeState.Ready);
            StartReconcileLoop();
            _logger.LogInformation("Messaging runtime ready");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            FailureMessage = ex.Message;
            Volatile.Write(ref _state, (int)MessagingRuntimeState.Faulted);
            _cache = ContractCache.Empty;
            _logger.LogError(ex, "Messaging runtime failed to start");
            throw;
        }
        catch
        {
            Volatile.Write(ref _state, (int)MessagingRuntimeState.Faulted);
            throw;
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        var previous = (MessagingRuntimeState)Interlocked.Exchange(ref _state, (int)MessagingRuntimeState.Stopping);
        await StopReconcileLoopAsync();
        _requests?.FailAll(new TransportUnavailableException("Messaging stopped while waiting for a response."));
        if (previous == MessagingRuntimeState.Ready && _transport is not null)
        {
            try { await _transport.StopAsync(cancellationToken); }
            finally { Volatile.Write(ref _state, (int)MessagingRuntimeState.Stopped); }
        }
        else
        {
            Volatile.Write(ref _state, (int)MessagingRuntimeState.Stopped);
        }
        _logger.LogInformation("Messaging runtime stopped");
    }

    // -- runtime refresh (docs/contract-refresh.md) ---------------------------------------------------------------

    /// <summary>The extra versions the consumer of <paramref name="messageType"/> accepts, or null when it has none.</summary>
    public IAcceptedContractVersions? AcceptedVersionsFor(Type messageType) =>
        _accepted.TryGetValue(messageType, out var list) && list.Count > 0 ? new AcceptedVersions(this, list.ToHashSet()) : null;

    private sealed class AcceptedVersions(MessagingRuntime runtime, HashSet<ContractIdentity> identities) : IAcceptedContractVersions
    {
        public ContractDescriptor? Lookup(ContractIdentity identity) =>
            identities.Contains(identity) && runtime._cache.TryGet(identity, out var d) ? d : null;

        public bool IsConfigured(ContractIdentity identity) => identities.Contains(identity);

        public void Nudge(ContractIdentity identity) => runtime.Nudge(identity);
    }

    /// <summary>
    /// Fetches <paramref name="identity"/> from the registry now and adds it to the loaded contracts. Only a contract this
    /// application is configured for can be refreshed (anything else throws, so an unknown version stays rejected). A registry problem
    /// is an outcome, not an exception: on any failure what is loaded is exactly as before. A loaded version is never changed;
    /// different content in the registry is a <see cref="RefreshOutcome.Conflict"/>. Concurrent calls for one contract share one fetch.
    /// </summary>
    public Task<RefreshResult> RefreshContractAsync(ContractIdentity identity, string? expectedHash = null, CancellationToken cancellationToken = default)
    {
        if (!_wanted.Contains(identity))
            throw new ArgumentException($"{identity} is not configured for this application (a publisher, a consumer or an accepted version), or it was declared with AllowUnvalidated and has no registry version to refresh.", nameof(identity));
        var shared = _refreshing.GetOrAdd(identity, id => new Lazy<Task<RefreshResult>>(async () =>
        {
            try { return await RefreshCoreAsync(id, expectedHash); }
            finally { _refreshing.TryRemove(id, out _); }
        }));
        return CheckCallerHashAsync(shared.Value, identity, expectedHash, cancellationToken);
    }

    /// <summary>
    /// The fetch is shared, but each caller keeps its own check: a notification that announced hash X must not receive a success for a
    /// registry answer with hash Y just because a reconcile fetched it first. The caller's wait (not the shared fetch) is cancelled.
    /// </summary>
    private async Task<RefreshResult> CheckCallerHashAsync(Task<RefreshResult> shared, ContractIdentity identity, string? expectedHash, CancellationToken ct)
    {
        var result = await shared.WaitAsync(ct);
        if (expectedHash is null || !result.Ok || result.Hash is null || result.Hash == expectedHash) return result;
        var rejected = new RefreshResult(identity, RefreshOutcome.Rejected,
            $"The hash for {identity} differs from the one in the notification (notification {expectedHash}, registry {result.Hash}).", result.Hash);
        Record(rejected);
        return rejected;
    }

    /// <summary>Checks every configured contract against the registry: loads the missing ones, flags any that differ. Also runs on a timer and after a reconnect.</summary>
    public async Task<IReadOnlyList<RefreshResult>> ReconcileContractsAsync(CancellationToken cancellationToken = default) =>
        await Task.WhenAll(_wanted.OrderBy(i => i.ToString(), StringComparer.Ordinal).Select(i => RefreshContractAsync(i, null, cancellationToken)));

    /// <summary>Refreshes the contract a notification names, if this application is configured for it. The notification is only a hint.</summary>
    public async Task OnContractPublishedAsync(ContractPublished published, CancellationToken cancellationToken = default)
    {
        ContractIdentity identity;
        try { identity = new ContractIdentity(published.Name, published.Version); }
        catch (ArgumentException) { return; }
        if (_wanted.Contains(identity)) await RefreshContractAsync(identity, published.Hash, cancellationToken);
    }

    private void Nudge(ContractIdentity identity)
    {
        if (_refreshing.ContainsKey(identity)) return;
        _ = Task.Run(async () =>
        {
            try { await RefreshContractAsync(identity); }
            catch (Exception ex) { _logger.LogError(ex, "Background refresh of {Contract} failed", identity); }
        });
    }

    private async Task<RefreshResult> RefreshCoreAsync(ContractIdentity identity, string? expectedHash)
    {
        RefreshResult result;
        try
        {
            var contract = await _registry.GetContractAsync(identity, CancellationToken.None);
            if (contract is null)
                result = new(identity, RefreshOutcome.NotFound, $"{identity} is not registered in the contract registry.");
            else
            {
                var loaded = _cache.TryGet(identity, out var held) ? held.Hash : null;
                var d = ContractRefresh.Decide(identity, loaded, contract.Identity.Name, contract.Identity.Version,
                    contract.SchemaType, contract.SchemaVersion, contract.Hash, contract.Schema, expectedHash);
                if (d.Outcome == RefreshOutcome.Loaded && d.Validator is not null)
                {
                    var descriptor = new ContractDescriptor(identity, contract.SchemaType, contract.SchemaVersion, contract.Hash, d.Validator);
                    lock (_swap) _cache = _cache.With(descriptor);   // the single publishing step: readers see the old or the new snapshot
                }
                result = new(identity, d.Outcome, d.Reason, contract.Hash);
            }
        }
        catch (MalformedContractException ex) { result = new(identity, RefreshOutcome.Rejected, ex.Message); }
        catch (Exception ex) when (ex is ContractRegistryException or TimeoutRejectedException or HttpRequestException or TaskCanceledException)
        {
            result = new(identity, RefreshOutcome.Unavailable, ex.Message);
        }

        Record(result);
        return result;
    }

    private void Record(RefreshResult result)
    {
        var identity = result.Identity;
        RefreshCounter.Add(1, new KeyValuePair<string, object?>("outcome", result.OutcomeName),
            new KeyValuePair<string, object?>("contract", identity.ToString()));
        var level = result.Outcome switch
        {
            RefreshOutcome.Loaded or RefreshOutcome.Unchanged => LogLevel.Information,
            RefreshOutcome.NotFound or RefreshOutcome.Unavailable => LogLevel.Warning,
            _ => LogLevel.Error,
        };
        _logger.Log(level, "Contract refresh of {Contract}: {Outcome} {Reason}", identity, result.OutcomeName, result.Reason);
    }

    /// <summary>Accepted versions may legitimately not exist yet: load those that do, pick the rest up later. Anything wrong with one that exists fails startup.</summary>
    private async Task LoadAcceptedVersionsAsync(List<InitializationFailure> failures, CancellationToken ct)
    {
        var results = await Task.WhenAll(_accepted.Values.SelectMany(v => v).Distinct().Select(i => RefreshContractAsync(i, null, ct)));
        foreach (var r in results.Where(r => r.Outcome is RefreshOutcome.Rejected or RefreshOutcome.InvalidSchema or RefreshOutcome.Conflict))
            failures.Add(new("An accepted contract version cannot be used.", r.Identity.ToString(), Detail: r.Reason));
    }

    private void StartReconcileLoop()
    {
        if (_options.ContractRefreshInterval <= TimeSpan.Zero) return;
        _reconcileCts = new CancellationTokenSource();
        var token = _reconcileCts.Token;
        _reconcileLoop = Task.Run(async () =>
        {
            using var timer = new PeriodicTimer(_options.ContractRefreshInterval);
            try
            {
                while (await timer.WaitForNextTickAsync(token))
                {
                    try { await ReconcileContractsAsync(token); }
                    catch (OperationCanceledException) when (token.IsCancellationRequested) { throw; }
                    catch (Exception ex) { _logger.LogError(ex, "Periodic contract reconcile failed"); }
                }
            }
            catch (OperationCanceledException) { }
        });
    }

    private async Task StopReconcileLoopAsync()
    {
        if (_reconcileCts is null) return;
        _reconcileCts.Cancel();
        if (_reconcileLoop is not null) await _reconcileLoop;
        _reconcileCts.Dispose();
        _reconcileCts = null;
    }

    /// <summary>True when the transport lacks the capability. A transport that declares its capabilities inconsistently is reported as a failure (returning false) instead of escaping validation.</summary>
    private static bool Lacks(IMessageTransport transport, TransportCapabilities capability, List<InitializationFailure> failures)
    {
        try { return !transport.Supports(capability); }
        catch (UnsupportedTransportCapabilityException ex)
        {
            failures.Add(new(ex.Message, Detail: transport.ProviderName()));
            return false;
        }
    }

    private void ValidateOptions(List<InitializationFailure> failures)
    {
        if (string.IsNullOrWhiteSpace(_options.ApplicationName))
            failures.Add(new("Application name is not configured.", Detail: "Set Messaging:ApplicationName."));
    }

    /// <summary>The registry is only needed for contracts that are validated, so it is checked once those are known.</summary>
    private void ValidateRegistryEndpoint(bool anyValidated, List<InitializationFailure> failures)
    {
        if (anyValidated && (string.IsNullOrWhiteSpace(_options.ContractRegistryBaseUrl)
            || !Uri.TryCreate(_options.ContractRegistryBaseUrl, UriKind.Absolute, out _)))
            failures.Add(new("Contract Registry endpoint is not configured or is not an absolute URL.",
                Detail: (_options.ContractRegistryBaseUrl ?? "(none)") + ". Set it, or declare every message type with AllowUnvalidated<T>()."));
    }

    /// <summary>A contract is unvalidated only when every local type implementing it was declared with AllowUnvalidated.</summary>
    private bool IsUnvalidated(List<Type> localTypes) => localTypes.Count > 0 && localTypes.All(_options.UnvalidatedTypes.Contains);

    private sealed class AcceptAnyPayload : IMessageValidator
    {
        public static readonly AcceptAnyPayload Instance = new();
        public ValidationResult Validate(ReadOnlyMemory<byte> payload) => ValidationResult.Valid;
    }

    /// <summary>Maps each required contract to the local types implementing it; reports metadata problems and conflicts.</summary>
    private Dictionary<ContractIdentity, List<Type>> ResolveRequiredContracts(List<InitializationFailure> failures)
    {
        var required = new Dictionary<ContractIdentity, List<Type>>();
        var types = _options.Publishers.Concat(_options.CommandSenders).Concat(_options.Consumers.Select(c => c.MessageType))
            .Concat(_options.RequestSenders.SelectMany(r => new[] { r.RequestType, r.ResponseType }))
            .Concat(_options.Consumers.Where(c => c.ResponseType is not null).Select(c => c.ResponseType!)).Distinct();

        foreach (var type in types)
        {
            ContractIdentity identity;
            try { identity = ContractMetadata.GetIdentity(type); }
            catch (InvalidOperationException ex)
            {
                failures.Add(new("A registered message type lacks valid contract metadata.",
                    LocalType: type.FullName, Detail: ex.Message));
                continue;
            }
            if (!required.TryGetValue(identity, out var list)) required[identity] = list = [];
            list.Add(type);
        }

        foreach (var identity in _options.DynamicContracts)
            if (!required.ContainsKey(identity)) required[identity] = [];   // loaded and refreshed like the others, but with no local type

        foreach (var (identity, list) in required.Where(kv => kv.Value.Count > 1))
            failures.Add(new("Conflicting local registrations: several message types implement the same contract.",
                Contract: identity.ToString(), LocalType: string.Join(", ", list.Select(t => t.FullName))));

        // The queue is named <application>.<contract-name>, so two consumers of one contract name would share a queue.
        foreach (var group in _options.Consumers
                     .GroupBy(c => ContractNameOrNull(c.MessageType))
                     .Where(g => g.Key is not null && g.Select(c => c.MessageType).Distinct().Count() > 1))
            failures.Add(new("Conflicting local registrations: several message types of one contract name are consumed " +
                             "by this application, which would share a queue.",
                Contract: group.Key, LocalType: string.Join(", ", group.Select(c => c.MessageType.FullName).Distinct())));

        var accepted = new Dictionary<Type, IReadOnlyList<ContractIdentity>>();
        foreach (var (type, versions) in _options.AcceptedVersions)
        {
            if (_options.UnvalidatedTypes.Contains(type))
            {
                failures.Add(new("Accepted contract versions cannot be combined with AllowUnvalidated: an unvalidated contract has no registry versions.",
                    LocalType: type.FullName));
                continue;
            }
            if (!_options.Consumers.Any(c => c.MessageType == type))
            {
                failures.Add(new("Accepted contract versions were configured for a message type that has no consumer.",
                    LocalType: type.FullName));
                continue;
            }
            ContractIdentity primary;
            try { primary = ContractMetadata.GetIdentity(type); }
            catch (InvalidOperationException) { continue; }   // already reported above
            var list = new List<ContractIdentity>();
            foreach (var version in versions)
            {
                try
                {
                    var id = new ContractIdentity(primary.Name, version);
                    if (id == primary) failures.Add(new("An accepted contract version is the consumed version itself.", id.ToString(), type.FullName));
                    else list.Add(id);
                }
                catch (ArgumentException ex)
                {
                    failures.Add(new("An accepted contract version is invalid.", Detail: ex.Message, LocalType: type.FullName));
                }
            }
            accepted[type] = list;
        }
        _accepted = accepted;

        foreach (var group in _options.Consumers.GroupBy(c => c.MessageType).Where(g => g.Select(c => c.IsCommand).Distinct().Count() > 1))
            failures.Add(new("A message type is registered both as an event consumer and as a command handler; use one.",
                LocalType: group.Key.FullName));

        if (_options.Consumers.Any(c => c.IsCommand) && !PolyTransit.Publishing.CommandEndpoints.IsValid(_options.ApplicationName))
            failures.Add(new("Command handlers are registered but the application name is not a valid endpoint name.",
                Detail: $"'{_options.ApplicationName}' must be 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit."));

        if (_transport is not null && (_options.CommandSenders.Count > 0 || _options.Consumers.Any(c => c.IsCommand)) && Lacks(_transport, TransportCapabilities.Commands, failures))
            failures.Add(new("Commands are registered but the configured transport does not support point-to-point commands (it does not implement ICommandTransport).",
                Detail: _transport.ProviderName()));

        if (_transport is not null && (_options.RequestSenders.Count > 0 || _options.Consumers.Any(c => c.ResponseType is not null)) && Lacks(_transport, TransportCapabilities.RequestReply, failures))
            failures.Add(new("Requests are registered but the configured transport does not support request/response (it does not implement IRequestTransport).",
                Detail: _transport.ProviderName()));
        if (_options.RequestSenders.Count > 0
            && !PolyTransit.Publishing.ReplyAddresses.IsValid(PolyTransit.Publishing.ReplyAddresses.QueueName(_options.ApplicationName ?? "", new string('0', 32))))
            failures.Add(new("Request senders are registered but the application name cannot own a reply queue.",
                Detail: $"'{_options.ApplicationName}' must be 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit."));
        foreach (var pair in _options.RequestSenders.Where(p => ContractNameOrNull(p.RequestType) is { } a && a == ContractNameOrNull(p.ResponseType)))
            failures.Add(new("A request and its response must be different contracts.", LocalType: $"{pair.RequestType.FullName}, {pair.ResponseType.FullName}"));
        foreach (var reg in _options.Consumers.Where(c => c.ResponseType is not null && ContractNameOrNull(c.MessageType) is { } a && a == ContractNameOrNull(c.ResponseType!)))
            failures.Add(new("A request and its response must be different contracts.", LocalType: $"{reg.MessageType.FullName}, {reg.ResponseType!.FullName}"));

        foreach (var group in _options.Consumers.GroupBy(c => c.MessageType).Where(g => g.Count() > 1 && g.Select(c => c.IsCommand).Distinct().Count() == 1))
            failures.Add(new("Conflicting local registrations: several consumers are registered for one message type.",
                LocalType: group.Key.FullName,
                Detail: string.Join(", ", group.Select(c => c.ConsumerType.FullName))));

        return required;
    }

    private static string? ContractNameOrNull(Type type)
    {
        try { return ContractMetadata.GetIdentity(type).Name; }
        catch (InvalidOperationException) { return null; }
    }

    private async Task<List<ContractDescriptor>> LoadContractsAsync(
        Dictionary<ContractIdentity, List<Type>> required,
        List<InitializationFailure> failures,
        CancellationToken ct)
    {
        var results = await Task.WhenAll(required.Select(kv => IsUnvalidated(kv.Value)
            ? Task.FromResult<(ContractDescriptor?, InitializationFailure?)>((UnvalidatedDescriptor(kv.Key), null))
            : LoadOneAsync(kv.Key, kv.Value, ct)));
        var descriptors = new List<ContractDescriptor>();
        foreach (var (descriptor, failure) in results)
        {
            if (descriptor is not null) descriptors.Add(descriptor);
            if (failure is not null) failures.Add(failure);
        }
        return descriptors;
    }

    private ContractDescriptor UnvalidatedDescriptor(ContractIdentity identity)
    {
        _logger.LogWarning("Contract {Contract} is used without validation: it has no registered schema, so its messages are not checked", identity);
        return new ContractDescriptor(identity, "none", "none", "", AcceptAnyPayload.Instance);
    }

    private async Task<(ContractDescriptor?, InitializationFailure?)> LoadOneAsync(
        ContractIdentity identity, List<Type> localTypes, CancellationToken ct)
    {
        var local = string.Join(", ", localTypes.Select(t => t.FullName));
        _logger.LogInformation("Requesting contract {Contract}", identity);
        try
        {
            var contract = await RetryTransientAsync(
                token => _registry.GetContractAsync(identity, token),
                ContractRegistryUnavailable, ct);
            if (contract is null)
                return (null, new("Required contract was not found.", identity.ToString(), local,
                    "It is not registered. Applications never create contracts: publish it first (polytransit-contracts publish), " +
                    "check the name and version, and that the token may read this namespace. To run without validation instead, declare the type with " +
                    "AllowUnvalidated<T>() (explicit opt-in)."));

            if (contract.SchemaType != "json-schema" || contract.SchemaVersion != "2020-12")
                return (null, new("Contract uses an unsupported schema type or version.", identity.ToString(), local,
                    $"{contract.SchemaType} {contract.SchemaVersion}; supported: json-schema 2020-12."));

            var validator = JsonSchemaMessageValidator.Create(contract.Schema);
            _logger.LogInformation("Contract {Contract} loaded (hash {Hash})", identity, contract.Hash);
            return (new ContractDescriptor(identity, contract.SchemaType, contract.SchemaVersion, contract.Hash, validator), null);
        }
        catch (ContractRegistryUnavailableException ex)
        {
            return (null, new("Contract Registry is unavailable.", identity.ToString(), local, ex.Message));
        }
        catch (MalformedContractException ex)
        {
            return (null, new("Contract Registry returned malformed contract data.", identity.ToString(), local, ex.Message));
        }
        catch (TimeoutRejectedException ex)
        {
            return (null, new("Contract Registry did not respond within the startup window.", identity.ToString(), local, ex.Message));
        }
        catch (InvalidContractSchemaException ex)
        {
            return (null, new("Contract Registry returned an invalid JSON Schema.", identity.ToString(), local, ex.Message));
        }
        catch (ContractRegistryException ex)
        {
            return (null, new("Contract could not be retrieved from the registry.", identity.ToString(), local, ex.Message));
        }
    }

    private static bool ContractRegistryUnavailable(Exception ex) => ex is ContractRegistryUnavailableException;

    private static bool TransportUnavailable(Exception ex) => ex is TransportUnavailableException;

    /// <summary>
    /// Runs a startup dependency call through the startup resilience pipeline (see <see cref="MessagingResilience"/>).
    /// If the pipeline gives up because its deadline passed, the last real failure is rethrown, not a bare timeout.
    /// </summary>
    private async Task<T> RetryTransientAsync<T>(
        Func<CancellationToken, Task<T>> operation, Func<Exception, bool> isTransient, CancellationToken ct)
    {
        var pipeline = ResolveStartupPipeline();
        Exception? lastTransient = null;
        try
        {
            return await pipeline.ExecuteAsync(async token =>
            {
                try { return await operation(token); }
                catch (Exception ex) when (isTransient(ex)) { lastTransient = ex; throw; }
            }, ct);
        }
        catch (TimeoutRejectedException) when (lastTransient is not null)
        {
            ExceptionDispatchInfo.Capture(lastTransient).Throw();
            throw;
        }
    }

    private ResiliencePipeline ResolveStartupPipeline() =>
        _resiliencePipelines is not null && _resiliencePipelines.TryGetPipeline(MessagingResilience.StartupPipelineKey, out var custom)
            ? custom
            : MessagingResilience.CreateDefaultStartupPipeline(_options, _logger);

    private async Task StartTransportAsync(CancellationToken ct)
    {
        try
        {
            await RetryTransientAsync(
                async token => { await _transport!.StartAsync(token); return true; },
                TransportUnavailable, ct);
            if (_options.Consumers.Count > 0)
            {
                if (_transport is not IConsumerTransport consumerTransport || _consumerEndpoints is null)
                    throw new InvalidOperationException("The configured transport cannot consume messages.");
                await consumerTransport.StartConsumingAsync(_consumerEndpoints.Create(_cache), ct);
            }
            if (_options.RequestSenders.Count > 0)
            {
                if (_transport is not IRequestTransport requestTransport || _requests is null)
                    throw new InvalidOperationException("The configured transport cannot carry request/response.");
                _requests.ReplyAddress = await requestTransport.StartReplyConsumerAsync(_requests.OnReplyAsync, ct);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw new MessagingInitializationException(
                [new("Message transport failed to start.", Detail: ex.Message)], ex);
        }
    }
}
