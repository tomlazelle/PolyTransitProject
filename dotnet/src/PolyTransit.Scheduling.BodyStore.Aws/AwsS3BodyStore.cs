using System.Net;
using Amazon;
using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;
using Microsoft.Extensions.DependencyInjection;
using PolyTransit.Client.Scheduling;
using PolyTransit.Scheduling;

namespace PolyTransit.Scheduling.BodyStore.Aws;

/// <summary>Settings for <see cref="AwsS3BodyStore"/>. Credentials come from the standard AWS chain (environment, shared profile, IAM role, IRSA) unless a key pair is given.</summary>
public sealed class AwsS3BodyStoreOptions
{
    /// <summary>The bucket the bodies live in. Required; it must already exist.</summary>
    public string Bucket { get; set; } = "";

    /// <summary>An optional key prefix (for example <c>polytransit/bodies/</c>; a trailing <c>/</c> is added if missing), so a bucket can be shared. Only keys under it are listed, read or removed, and the sweeper removes anything under it that it can attribute to no live schedule: give PolyTransit a prefix of its own.</summary>
    public string Prefix { get; set; } = "";

    /// <summary>The AWS region, for example <c>eu-west-1</c>. Falls back to the ambient region configuration when empty.</summary>
    public string? Region { get; set; }

    /// <summary>The endpoint of an S3-compatible service (MinIO, Ceph, ...). Leave empty for AWS.</summary>
    public Uri? ServiceUrl { get; set; }

    /// <summary>Address buckets as <c>host/bucket</c> rather than <c>bucket.host</c>. Usually needed with <see cref="ServiceUrl"/>.</summary>
    public bool ForcePathStyle { get; set; }

    /// <summary>An explicit access key (with <see cref="SecretKey"/>), for S3-compatible services. On AWS prefer a role.</summary>
    public string? AccessKey { get; set; }
    public string? SecretKey { get; set; }
}

/// <summary>
/// Keeps scheduled bodies as S3 objects (configuration type <c>aws-s3</c>). An S3 PUT is atomic and S3 is strongly consistent for reads after writes, so a
/// reader sees the whole body or none. The identity needs <c>s3:PutObject</c>, <c>s3:GetObject</c>, <c>s3:DeleteObject</c> and <c>s3:ListBucket</c>
/// on the bucket (and <c>s3:ListBucket</c> is also what makes a missing object read as 404 rather than 403).
/// </summary>
public sealed class AwsS3BodyStore : IScheduledBodyStore, IDisposable
{
    public const string TypeName = "aws-s3";
    private readonly IAmazonS3 _s3;
    private readonly string _bucket;
    private readonly string _prefix;
    private readonly bool _ownsClient;

    public AwsS3BodyStore(AwsS3BodyStoreOptions options) : this(Client(options), options.Bucket, options.Prefix) { _ownsClient = true; }

    public AwsS3BodyStore(IAmazonS3 s3, string bucket, string prefix = "")
    {
        _s3 = s3 ?? throw new ArgumentNullException(nameof(s3));
        if (string.IsNullOrWhiteSpace(bucket)) throw new InvalidOperationException("The aws-s3 body store needs a bucket name.");
        _bucket = bucket;
        prefix ??= "";
        if (prefix.StartsWith('/')) throw new InvalidOperationException("The aws-s3 body store prefix must not start with '/'.");
        _prefix = prefix.Length == 0 || prefix.EndsWith('/') ? prefix : prefix + "/";   // never match a sibling such as "bodies-old/"
    }

    public void Dispose() { if (_ownsClient) _s3.Dispose(); }

    public string Type => TypeName;

    private static IAmazonS3 Client(AwsS3BodyStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.Bucket)) throw new InvalidOperationException("The aws-s3 body store needs a bucket name.");
        if (!string.IsNullOrWhiteSpace(options.AccessKey) != !string.IsNullOrWhiteSpace(options.SecretKey))
            throw new InvalidOperationException("The aws-s3 body store needs both AccessKey and SecretKey, or neither.");
        var config = new AmazonS3Config { ForcePathStyle = options.ForcePathStyle };
        if (options.ServiceUrl is not null)
        {
            config.ServiceURL = options.ServiceUrl.ToString();
            // Only add the newer default checksum trailers when S3 requires them: many S3-compatible servers reject them with a misleading authentication error.
            config.RequestChecksumCalculation = RequestChecksumCalculation.WHEN_REQUIRED;
            config.ResponseChecksumValidation = ResponseChecksumValidation.WHEN_REQUIRED;
        }
        if (!string.IsNullOrWhiteSpace(options.Region))
        {
            // With a custom endpoint the region only names the signing region; a region endpoint would also reshape the request.
            if (options.ServiceUrl is not null) config.AuthenticationRegion = options.Region;
            else config.RegionEndpoint = RegionEndpoint.GetBySystemName(options.Region);
        }
        return string.IsNullOrWhiteSpace(options.AccessKey)
            ? new AmazonS3Client(config)
            : new AmazonS3Client(new BasicAWSCredentials(options.AccessKey, options.SecretKey), config);
    }

    private string ObjectKey(string key) => _prefix + key;

    public async Task WriteAsync(string key, ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        using var content = new MemoryStream(body.ToArray(), writable: false);
        await _s3.PutObjectAsync(new PutObjectRequest { BucketName = _bucket, Key = ObjectKey(key), InputStream = content, ContentType = "application/json", AutoCloseStream = false, UseChunkEncoding = false }, cancellationToken);
    }

    public async Task<byte[]?> ReadAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            using var response = await _s3.GetObjectAsync(_bucket, ObjectKey(key), cancellationToken);
            using var buffer = new MemoryStream();
            await response.ResponseStream.CopyToAsync(buffer, cancellationToken);
            return buffer.ToArray();
        }
        catch (AmazonS3Exception ex) when (ex.StatusCode == HttpStatusCode.NotFound && ex.ErrorCode == "NoSuchKey") { return null; }   // a missing bucket is a configuration error and must surface
    }

    public async Task DeleteAsync(string key, CancellationToken cancellationToken) =>
        await _s3.DeleteObjectAsync(_bucket, ObjectKey(key), cancellationToken);   // S3 deletes of a missing key succeed

    // AWSSDK.S3 v4 reports LastModified as nullable. An object with no date is treated as modified now, so an age-based
    // cleanup never deletes a body it cannot date.
    private static DateTimeOffset ModifiedAt(DateTime? lastModified) =>
        lastModified is { } t
            ? new DateTimeOffset(t.Kind == DateTimeKind.Unspecified ? DateTime.SpecifyKind(t, DateTimeKind.Utc) : t.ToUniversalTime())
            : DateTimeOffset.UtcNow;

    public async IAsyncEnumerable<StoredBodyInfo> ListAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        string? token = null;
        do
        {
            var page = await _s3.ListObjectsV2Async(new ListObjectsV2Request { BucketName = _bucket, Prefix = _prefix, ContinuationToken = token }, cancellationToken);
            foreach (var o in page.S3Objects ?? [])
                yield return new StoredBodyInfo(o.Key[_prefix.Length..], ModifiedAt(o.LastModified));
            token = page.IsTruncated == true ? page.NextContinuationToken : null;
        }
        while (token is not null);
    }
}

public static class AwsS3BodyStoreServiceCollectionExtensions
{
    /// <summary>Keeps large scheduled bodies in an S3 bucket. See <see cref="SchedulingServiceCollectionExtensions.AddScheduledBodyStore"/> for where to register it.</summary>
    public static IServiceCollection AddAwsS3BodyStore(this IServiceCollection services, Action<AwsS3BodyStoreOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var options = new AwsS3BodyStoreOptions();
        configure(options);
        return services.AddScheduledBodyStore(_ => new AwsS3BodyStore(options));
    }
}
