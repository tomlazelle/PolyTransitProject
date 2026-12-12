using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.Client.Configuration;
using PolyTransit.Outbox;

namespace PolyTransit.Client.Outbox;

/// <summary>Collects the storage provider of the outbox (ADR 014). A provider package offers an extension method that calls <see cref="UseProvider"/>.</summary>
public sealed class OutboxBuilder
{
    internal OutboxBuilder(IServiceCollection services, OutboxOptions options) { Services = services; Options = options; }

    /// <summary>For provider-specific registrations (a data source, a schema initializer).</summary>
    public IServiceCollection Services { get; }

    public OutboxOptions Options { get; }

    internal bool HasProvider { get; private set; }

    /// <summary>
    /// Registers the provider's two halves. Both are singletons and must use the same scope. The provider must not require the application's transaction
    /// to be resolved from DI: callers pass it to <see cref="IMessageOutbox"/> per call.
    /// </summary>
    public OutboxBuilder UseProvider(Func<IServiceProvider, IOutboxStore> store, Func<IServiceProvider, IOutboxWriter> writer)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(writer);
        if (HasProvider) throw new InvalidOperationException("An outbox storage provider is already configured; an outbox has exactly one.");
        HasProvider = true;
        Services.AddSingleton(store);
        Services.AddSingleton(writer);
        return this;
    }
}

public static class OutboxRegistrationExtensions
{
    /// <summary>
    /// Adds the transactional outbox with the storage provider chosen in <paramref name="useProvider"/> (docs/outbox.md, ADR 014): <see cref="IMessageOutbox"/>
    /// for your code and a hosted dispatcher that publishes committed messages through the configured transport. Without this call nothing outbox-related
    /// is registered or started. <see cref="OutboxOptions.Mode"/> selects the writer, the dispatcher or both. Provider packages wrap this (for example <c>UseOutboxPostgres</c>).
    /// </summary>
    public static MessagingOptions UseOutbox(this MessagingOptions options, Action<OutboxBuilder> useProvider, Action<OutboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(useProvider);
        var outbox = new OutboxOptions();
        configure?.Invoke(outbox);
        outbox.Validate();
        return options.ConfigureServices(services =>
        {
            if (services.Any(d => d.ServiceType == typeof(IOutboxStore)))
                throw new InvalidOperationException("The outbox is already configured; call UseOutbox (or a provider's UseOutbox...) once.");
            var builder = new OutboxBuilder(services, outbox);
            useProvider(builder);
            if (!builder.HasProvider) throw new InvalidOperationException("UseOutbox needs a storage provider: call UseProvider(...) or use a provider package such as UseOutboxPostgres.");
            services.TryAddSingleton(outbox);
            if (outbox.Mode != OutboxMode.DispatcherOnly)
            {
                services.TryAddSingleton<IMessageOutbox, MessageOutbox>();
                services.AddHostedService(sp => new OutboxStartupCheck(sp));   // fail fast on a mismatched provider, not at the first enqueue
            }
            if (outbox.Mode != OutboxMode.WriterOnly)
            {
                services.TryAddSingleton<OutboxDispatcherStatus>();
                services.TryAddSingleton<OutboxBatchPublisher>();
                services.AddHostedService<OutboxDispatcher>();
            }
        });
    }
}

/// <summary>Resolves the outbox at startup so a misconfigured provider (writer and store on different scopes) stops the host immediately.</summary>
internal sealed class OutboxStartupCheck(IServiceProvider services) : Microsoft.Extensions.Hosting.IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        _ = services.GetRequiredService<IMessageOutbox>();
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
