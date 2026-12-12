using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using PolyTransit.Scheduling;
using PolyTransit.Scheduling.BodyStore.Aws;
using PolyTransit.Scheduling.BodyStore.Azure;
using PolyTransit.Scheduling.BodyStore.FileSystem;

namespace PolyTransit.IntegrationTests;

/// <summary>What every <see cref="IScheduledBodyStore"/> must do (docs/adr/013-scheduled-body-storage.md), run once per store.</summary>
public abstract class BodyStoreContractTests
{
    protected abstract IScheduledBodyStore NewStore();

    private static string Key() => "6f726465722d73657276696365.sch_" + Guid.NewGuid().ToString("N");

    [Fact]
    public async Task A_body_round_trips_and_a_rewrite_replaces_it()
    {
        var store = NewStore();
        var key = Key();
        Assert.Null(await store.ReadAsync(key, default));
        await store.WriteAsync(key, new byte[] { 1, 2, 3 }, default);
        Assert.Equal(new byte[] { 1, 2, 3 }, await store.ReadAsync(key, default));
        await store.WriteAsync(key, new byte[] { 9 }, default);
        Assert.Equal(new byte[] { 9 }, await store.ReadAsync(key, default));
    }

    [Fact]
    public async Task A_large_body_and_an_empty_one_round_trip_intact()
    {
        var store = NewStore();
        var big = new byte[6 * 1024 * 1024];
        new Random(42).NextBytes(big);
        var bigKey = Key();
        var emptyKey = Key();
        await store.WriteAsync(bigKey, big, default);
        await store.WriteAsync(emptyKey, ReadOnlyMemory<byte>.Empty, default);

        Assert.Equal(big, await store.ReadAsync(bigKey, default));
        Assert.Empty((await store.ReadAsync(emptyKey, default))!);
    }

    [Fact]
    public async Task Deleting_removes_the_body_and_deleting_a_missing_body_is_not_an_error()
    {
        var store = NewStore();
        var key = Key();
        await store.DeleteAsync(key, default);
        await store.WriteAsync(key, new byte[] { 1 }, default);
        await store.DeleteAsync(key, default);
        await store.DeleteAsync(key, default);
        Assert.Null(await store.ReadAsync(key, default));
    }

    [Fact]
    public async Task Listing_returns_every_body_with_its_key_and_a_recent_write_time()
    {
        var store = NewStore();
        var keys = new[] { Key(), Key(), Key() };
        foreach (var k in keys) await store.WriteAsync(k, new byte[] { 1 }, default);

        var listed = new List<StoredBodyInfo>();
        await foreach (var b in store.ListAsync(default)) listed.Add(b);
        foreach (var k in keys)
        {
            var found = Assert.Single(listed, b => b.Key == k);
            Assert.InRange(found.WrittenAtUtc, DateTimeOffset.UtcNow.AddMinutes(-10), DateTimeOffset.UtcNow.AddMinutes(10));
        }
    }

    [Fact]
    public async Task Concurrent_writes_of_the_same_key_leave_one_whole_body()
    {
        var store = NewStore();
        var key = Key();
        var a = Enumerable.Repeat((byte)1, 300_000).ToArray();
        var b = Enumerable.Repeat((byte)2, 300_000).ToArray();
        await Task.WhenAll(Enumerable.Range(0, 8).Select(i => store.WriteAsync(key, i % 2 == 0 ? a : b, default)));

        var read = (await store.ReadAsync(key, default))!;
        Assert.True(read.SequenceEqual(a) || read.SequenceEqual(b));   // never a mix
    }
}

public sealed class FileSystemBodyStoreContractTests : BodyStoreContractTests, IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pt-contract-" + Guid.NewGuid().ToString("N"));
    protected override IScheduledBodyStore NewStore() => new FileSystemBodyStore(new FileSystemBodyStoreOptions { Path = _dir });
    public void Dispose() { if (Directory.Exists(_dir)) Directory.Delete(_dir, true); }
}

/// <summary>An Azurite (the Azure Storage emulator) container; its well-known development account is public and the container is thrown away.</summary>
public sealed class AzuriteFixture : IAsyncLifetime
{
    private readonly IContainer _container = new ContainerBuilder("mcr.microsoft.com/azure-storage/azurite:3.34.0")
        .WithPortBinding(10000, true)
        .WithCommand("azurite-blob", "--blobHost", "0.0.0.0", "--skipApiVersionCheck")
        .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("Azurite Blob service successfully listens"))
        .Build();

    public string ConnectionString =>
        "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;" +
        $"BlobEndpoint=http://{_container.Hostname}:{_container.GetMappedPublicPort(10000)}/devstoreaccount1;";

    public Task InitializeAsync() => _container.StartAsync();
    public Task DisposeAsync() => _container.DisposeAsync().AsTask();
}

public sealed class AzureBlobBodyStoreContractTests(AzuriteFixture azurite) : BodyStoreContractTests, IClassFixture<AzuriteFixture>
{
    protected override IScheduledBodyStore NewStore() =>
        new AzureBlobBodyStore(new AzureBlobBodyStoreOptions { ConnectionString = azurite.ConnectionString, Container = "contract-" + Guid.NewGuid().ToString("N")[..12] });

    [Fact]
    public async Task A_missing_container_reads_as_empty_and_is_created_on_first_write()
    {
        var store = new AzureBlobBodyStore(new AzureBlobBodyStoreOptions { ConnectionString = azurite.ConnectionString, Container = "late-" + Guid.NewGuid().ToString("N")[..12] });
        Assert.Null(await store.ReadAsync("sch_x", default));
        await store.DeleteAsync("sch_x", default);
        await foreach (var _ in store.ListAsync(default)) Assert.Fail("an uncreated container holds nothing");

        await store.WriteAsync("sch_x", new byte[] { 1 }, default);
        Assert.Equal(new byte[] { 1 }, await store.ReadAsync("sch_x", default));
    }

    [Fact]
    public async Task A_container_removed_while_running_is_created_again_on_the_next_write()
    {
        var name = "gone-" + Guid.NewGuid().ToString("N")[..12];
        var store = new AzureBlobBodyStore(new AzureBlobBodyStoreOptions { ConnectionString = azurite.ConnectionString, Container = name });
        await store.WriteAsync("k", new byte[] { 1 }, default);
        await new Azure.Storage.Blobs.BlobContainerClient(azurite.ConnectionString, name).DeleteAsync();

        await store.WriteAsync("k", new byte[] { 2 }, default);
        Assert.Equal(new byte[] { 2 }, await store.ReadAsync("k", default));
    }

    [Fact]
    public void Credentials_are_required() =>
        Assert.Throws<InvalidOperationException>(() => new AzureBlobBodyStore(new AzureBlobBodyStoreOptions()));
}

/// <summary>A Scality CloudServer container (a real S3-compatible server, not a mock) with a fixed key pair.</summary>
public sealed class S3Fixture : IAsyncLifetime
{
    public const string AccessKey = "test-access-key", SecretKey = "test-secret-key";
    private readonly IContainer _container = new ContainerBuilder("zenko/cloudserver@sha256:b53e57829cf7df357323e60a19c9f98d2218f1b7ccb1d7cea5761a5a227a9ee3")
        .WithEnvironment("SCALITY_ACCESS_KEY_ID", AccessKey).WithEnvironment("SCALITY_SECRET_ACCESS_KEY", SecretKey)
        .WithEnvironment("REMOTE_MANAGEMENT_DISABLE", "1")
        .WithPortBinding(8000, true)
        .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(8000).ForPath("/").ForStatusCodeMatching(c => (int)c < 500)))
        .Build();

    public Uri ServiceUrl => new($"http://{_container.Hostname}:{_container.GetMappedPublicPort(8000)}");

    public async Task<AwsS3BodyStoreOptions> NewBucketAsync(string prefix = "")
    {
        var options = new AwsS3BodyStoreOptions
        {
            Bucket = "bodies-" + Guid.NewGuid().ToString("N")[..12], Prefix = prefix, ServiceUrl = ServiceUrl, ForcePathStyle = true,
            Region = "us-east-1", AccessKey = AccessKey, SecretKey = SecretKey,
        };
        using var admin = new Amazon.S3.AmazonS3Client(new Amazon.Runtime.BasicAWSCredentials(AccessKey, SecretKey),
            new Amazon.S3.AmazonS3Config
            {
                ServiceURL = ServiceUrl.ToString(), ForcePathStyle = true,
                RequestChecksumCalculation = Amazon.Runtime.RequestChecksumCalculation.WHEN_REQUIRED, ResponseChecksumValidation = Amazon.Runtime.ResponseChecksumValidation.WHEN_REQUIRED,
            });
        await admin.PutBucketAsync(options.Bucket);
        return options;
    }

    public Task InitializeAsync() => _container.StartAsync();
    public Task DisposeAsync() => _container.DisposeAsync().AsTask();
}

public sealed class AwsS3BodyStoreContractTests(S3Fixture s3) : BodyStoreContractTests, IClassFixture<S3Fixture>
{
    protected override IScheduledBodyStore NewStore() => new AwsS3BodyStore(s3.NewBucketAsync().GetAwaiter().GetResult());

    [Fact]
    public async Task A_prefix_scopes_the_store_to_its_own_keys()
    {
        var options = await s3.NewBucketAsync("polytransit/bodies/");
        var scoped = new AwsS3BodyStore(options);
        var whole = new AwsS3BodyStore(new AwsS3BodyStoreOptions
        {
            Bucket = options.Bucket, ServiceUrl = options.ServiceUrl, ForcePathStyle = true, Region = "us-east-1", AccessKey = S3Fixture.AccessKey, SecretKey = S3Fixture.SecretKey,
        });
        await whole.WriteAsync("foreign-object", new byte[] { 1 }, default);
        await scoped.WriteAsync("mine", new byte[] { 2 }, default);

        var listed = new List<string>();
        await foreach (var b in scoped.ListAsync(default)) listed.Add(b.Key);
        Assert.Equal(new[] { "mine" }, listed);
        Assert.Equal(new byte[] { 2 }, await whole.ReadAsync("polytransit/bodies/mine", default));
    }

    [Fact]
    public async Task A_prefix_without_a_slash_does_not_match_a_sibling_prefix_and_a_missing_bucket_is_an_error()
    {
        var options = await s3.NewBucketAsync("app/bodies");
        var scoped = new AwsS3BodyStore(options);
        var sibling = new AwsS3BodyStore(await WithPrefix(options, "app/bodies-archive/"));
        await sibling.WriteAsync("report", new byte[] { 1 }, default);
        await scoped.WriteAsync("mine", new byte[] { 2 }, default);

        var listed = new List<string>();
        await foreach (var b in scoped.ListAsync(default)) listed.Add(b.Key);
        Assert.Equal(new[] { "mine" }, listed);

        var missing = new AwsS3BodyStore(await WithPrefix(options, "", "no-such-bucket-" + Guid.NewGuid().ToString("N")[..8]));
        await Assert.ThrowsAsync<Amazon.S3.AmazonS3Exception>(() => missing.ReadAsync("k", default));
    }

    private static Task<AwsS3BodyStoreOptions> WithPrefix(AwsS3BodyStoreOptions o, string prefix, string? bucket = null) => Task.FromResult(new AwsS3BodyStoreOptions
    {
        Bucket = bucket ?? o.Bucket, Prefix = prefix, ServiceUrl = o.ServiceUrl, ForcePathStyle = true, Region = o.Region, AccessKey = o.AccessKey, SecretKey = o.SecretKey,
    });

    [Fact]
    public void A_bucket_and_a_complete_key_pair_are_required()
    {
        Assert.Throws<InvalidOperationException>(() => new AwsS3BodyStore(new AwsS3BodyStoreOptions()));
        Assert.Throws<InvalidOperationException>(() => new AwsS3BodyStore(new AwsS3BodyStoreOptions { Bucket = "b", AccessKey = "only-one" }));
    }
}
