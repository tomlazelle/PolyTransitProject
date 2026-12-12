using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using PolyTransit.Client.Scheduling;
using PolyTransit.Scheduling;

namespace PolyTransit.Scheduling.BodyStore.FileSystem;

/// <summary>Settings for <see cref="FileSystemBodyStore"/>.</summary>
public sealed class FileSystemBodyStoreOptions
{
    /// <summary>
    /// The directory bodies are written under (created if missing). It must be durable and visible to every process that schedules or dispatches:
    /// a mounted volume, a shared drive, or a persistent volume claim. A container's writable layer is not enough.
    /// </summary>
    public string Path { get; set; } = "";
}

/// <summary>
/// Keeps scheduled bodies as files in a directory (configuration type <c>server-storage</c>). Each write goes to a temporary file that is flushed
/// to disk and then renamed into place, so a reader sees the whole body or none of it, on Windows and Linux alike.
/// </summary>
public sealed class FileSystemBodyStore : IScheduledBodyStore
{
    public const string TypeName = "server-storage";
    private readonly string _root;

    public FileSystemBodyStore(FileSystemBodyStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.Path))
            throw new InvalidOperationException("The server-storage body store needs a directory: set Scheduling:BodyStore:Path.");
        _root = System.IO.Path.GetFullPath(options.Path);
        Directory.CreateDirectory(_root);
    }

    public string Type => TypeName;

    public async Task WriteAsync(string key, ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        var path = PathFor(key);
        Directory.CreateDirectory(System.IO.Path.GetDirectoryName(path)!);
        var temp = path + "." + Guid.NewGuid().ToString("N") + ".tmp";
        try
        {
            await using (var file = new FileStream(temp, FileMode.CreateNew, FileAccess.Write, FileShare.None, 4096, FileOptions.Asynchronous | FileOptions.WriteThrough))
            {
                await file.WriteAsync(body, cancellationToken);
                await file.FlushAsync(cancellationToken);
                file.Flush(flushToDisk: true);
            }
            File.Move(temp, path, overwrite: true);
        }
        catch
        {
            try { File.Delete(temp); } catch (IOException) { } catch (UnauthorizedAccessException) { }
            throw;
        }
    }

    public async Task<byte[]?> ReadAsync(string key, CancellationToken cancellationToken)
    {
        try { return await File.ReadAllBytesAsync(PathFor(key), cancellationToken); }
        catch (FileNotFoundException) { return null; }
        catch (DirectoryNotFoundException) { return null; }
    }

    public async IAsyncEnumerable<StoredBodyInfo> ListAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await Task.Yield();
        if (!Directory.Exists(_root)) yield break;
        foreach (var file in Directory.EnumerateFiles(_root, "*.body", SearchOption.AllDirectories))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (Unescape(System.IO.Path.GetFileNameWithoutExtension(file)) is not { } key) continue;
            var info = new FileInfo(file);
            if (!info.Exists) continue;   // deleted since it was listed
            yield return new StoredBodyInfo(key, new DateTimeOffset(info.LastWriteTimeUtc, TimeSpan.Zero));
        }
    }

    private static string? Unescape(string name)
    {
        var key = new StringBuilder(name.Length);
        for (var i = 0; i < name.Length; i++)
        {
            if (name[i] != '%') { key.Append(name[i]); continue; }
            if (i + 5 > name.Length || !int.TryParse(name.AsSpan(i + 1, 4), System.Globalization.NumberStyles.HexNumber, null, out var code)) return null;
            key.Append((char)code);
            i += 4;
        }
        return key.ToString();
    }

    public Task DeleteAsync(string key, CancellationToken cancellationToken)
    {
        try { File.Delete(PathFor(key)); }   // a missing file is not an error
        catch (DirectoryNotFoundException) { }
        return Task.CompletedTask;
    }

    /// <summary>A key may hold any character a schedule id allows; everything outside <c>[a-z0-9_-]</c> (including upper case, so case-insensitive volumes cannot merge two keys) is escaped so no key can name a path, a dot-file or a reserved name.</summary>
    private string PathFor(string key)
    {
        ArgumentException.ThrowIfNullOrEmpty(key);
        var name = new StringBuilder(key.Length);
        foreach (var ch in key)
        {
            if (ch is (>= 'a' and <= 'z') or (>= '0' and <= '9') or '_' or '-') name.Append(ch);
            else name.Append('%').Append(((int)ch).ToString("X4"));
        }
        if (name.Length > 240) throw new ArgumentException($"The body key is too long for a file name ({name.Length} characters after escaping).", nameof(key));
        var shard = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(key)), 0, 1).ToLowerInvariant();
        return System.IO.Path.Combine(_root, shard, name + ".body");
    }
}

public static class FileSystemBodyStoreServiceCollectionExtensions
{
    /// <summary>Keeps large scheduled bodies in a directory. See <see cref="SchedulingServiceCollectionExtensions.AddScheduledBodyStore"/> for where to register it.</summary>
    public static IServiceCollection AddFileSystemBodyStore(this IServiceCollection services, Action<FileSystemBodyStoreOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var options = new FileSystemBodyStoreOptions();
        configure(options);
        return services.AddScheduledBodyStore(_ => new FileSystemBodyStore(options));
    }
}
