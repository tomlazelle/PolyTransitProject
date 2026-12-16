using Azure;
using Azure.Identity;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Microsoft.Extensions.DependencyInjection;
using PolyTransit.Client.Scheduling;
using PolyTransit.Scheduling;

namespace PolyTransit.Scheduling.BodyStore.Azure;

/// <summary>Settings for <see cref="AzureBlobBodyStore"/>. Give a <see cref="ConnectionString"/>, or a <see cref="ServiceUri"/> to use the ambient Azure identity.</summary>
public sealed class AzureBlobBodyStoreOptions
{
    /// <summary>A storage account connection string (or the Azurite development string). Prefer <see cref="ServiceUri"/> with a managed identity in production.</summary>
    public string? ConnectionString { get; set; }

    /// <summary>The account's blob endpoint, for example <c>https://myaccount.blob.core.windows.net</c>. Authenticates with <c>DefaultAzureCredential</c> (managed identity, workload identity, developer sign-in).</summary>
    public Uri? ServiceUri { get; set; }

    /// <summary>The container the bodies live in. Default <c>polytransit-schedule-bodies</c>.</summary>
    public string Container { get; set; } = "polytransit-schedule-bodies";

    /// <summary>Create the container on first use when it is missing. Needs permission to create containers; when the identity lacks it (HTTP 403) the container is assumed to exist. Turn off when it is provisioned for you. Default true.</summary>
    public bool CreateContainerIfMissing { get; set; } = true;
}

/// <summary>
/// Keeps scheduled bodies as block blobs in an Azure Storage container (configuration type <c>azure-blob</c>). A blob upload is atomic: a reader sees the whole
/// body or none of it. Give the identity <i>Storage Blob Data Contributor</i> on the container (read, write, delete and list).
/// </summary>
public sealed class AzureBlobBodyStore : IScheduledBodyStore
{
    public const string TypeName = "azure-blob";
    private readonly BlobContainerClient _container;
    private readonly bool _create;
    private readonly SemaphoreSlim _ensure = new(1, 1);
    private volatile bool _ready;

    public AzureBlobBodyStore(AzureBlobBodyStoreOptions options) : this(Client(options), options.CreateContainerIfMissing) { }

    public AzureBlobBodyStore(BlobContainerClient container, bool createContainerIfMissing = true)
    {
        _container = container ?? throw new ArgumentNullException(nameof(container));
        _create = createContainerIfMissing;
    }

    public string Type => TypeName;

    private static BlobContainerClient Client(AzureBlobBodyStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.Container)) throw new InvalidOperationException("The azure-blob body store needs a container name.");
        if (!string.IsNullOrWhiteSpace(options.ConnectionString)) return new BlobContainerClient(options.ConnectionString, options.Container);
        if (options.ServiceUri is not null) return new BlobServiceClient(options.ServiceUri, new DefaultAzureCredential()).GetBlobContainerClient(options.Container);
        throw new InvalidOperationException("The azure-blob body store needs Scheduling:BodyStore:Azure:ConnectionString or :ServiceUri.");
    }

    private async Task EnsureAsync(CancellationToken cancellationToken)
    {
        if (_ready || !_create) return;
        await _ensure.WaitAsync(cancellationToken);
        try
        {
            if (_ready) return;
            try { await _container.CreateIfNotExistsAsync(cancellationToken: cancellationToken); }
            catch (RequestFailedException ex) when (ex.Status == 403) { }   // an identity scoped to a provisioned container cannot create containers; the upload reports any real problem
            _ready = true;
        }
        finally { _ensure.Release(); }
    }

    public async Task WriteAsync(string key, ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        await EnsureAsync(cancellationToken);
        var data = BinaryData.FromBytes(body);
        try { await _container.GetBlobClient(key).UploadAsync(data, overwrite: true, cancellationToken); }
        catch (RequestFailedException ex) when (ex.Status == 404 && _create)
        {
            _ready = false;   // the container was removed while we ran: create it again and retry once
            await EnsureAsync(cancellationToken);
            await _container.GetBlobClient(key).UploadAsync(data, overwrite: true, cancellationToken);
        }
    }

    public async Task<byte[]?> ReadAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            var response = await _container.GetBlobClient(key).DownloadContentAsync(cancellationToken);
            return response.Value.Content.ToArray();
        }
        catch (RequestFailedException ex) when (ex.Status == 404) { return null; }   // no blob, or no container yet
    }

    public async Task DeleteAsync(string key, CancellationToken cancellationToken)
    {
        try { await _container.GetBlobClient(key).DeleteIfExistsAsync(cancellationToken: cancellationToken); }
        catch (RequestFailedException ex) when (ex.Status == 404) { }   // the container itself is missing
    }

    public async IAsyncEnumerable<StoredBodyInfo> ListAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var pages = _container.GetBlobsAsync(BlobTraits.None, BlobStates.None, prefix: null, cancellationToken: cancellationToken).AsPages().GetAsyncEnumerator(cancellationToken);
        try
        {
            while (true)
            {
                try { if (!await pages.MoveNextAsync()) yield break; }
                catch (RequestFailedException ex) when (ex.Status == 404) { yield break; }   // no container yet: nothing stored
                foreach (var blob in pages.Current.Values)
                    yield return new StoredBodyInfo(blob.Name, blob.Properties.LastModified ?? DateTimeOffset.UtcNow);   // Azure always sets it; if it ever did not, the body counts as new, never as old
            }
        }
        finally { await pages.DisposeAsync(); }
    }
}

public static class AzureBlobBodyStoreServiceCollectionExtensions
{
    /// <summary>Keeps large scheduled bodies in an Azure Blob container. See <see cref="SchedulingServiceCollectionExtensions.AddScheduledBodyStore"/> for where to register it.</summary>
    public static IServiceCollection AddAzureBlobBodyStore(this IServiceCollection services, Action<AzureBlobBodyStoreOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var options = new AzureBlobBodyStoreOptions();
        configure(options);
        return services.AddScheduledBodyStore(_ => new AzureBlobBodyStore(options));
    }
}
