using System.Text.Json;
using PolyTransit.ContractRegistry.Api.Models;

namespace PolyTransit.ContractRegistry.Api.Services;

/// <summary>
/// Development/bootstrap seeding from a folder of canonical JSON Schema files:
/// <c>&lt;root&gt;/&lt;domain&gt;/&lt;message-name&gt;/&lt;version&gt;.json</c> defines <c>domain.message-name:version</c>.
/// Re-running is safe; a file whose content differs from the registered version fails loudly (versions are immutable).
/// </summary>
public sealed class ContractSeeder(ContractService service, ILogger<ContractSeeder> logger)
{
    public async Task<int> SeedAsync(string root, CancellationToken ct)
    {
        if (!Directory.Exists(root))
            throw new DirectoryNotFoundException($"Contract seed directory '{root}' does not exist.");

        // Each contract is seeded in numeric version order (1.9 before 1.10) so compatibility is judged against the true predecessor.
        var entries = new List<(string File, string Relative, string Name, string Version)>();
        foreach (var file in Directory.EnumerateFiles(root, "*.json", SearchOption.AllDirectories))
        {
            var relative = Path.GetRelativePath(root, file);
            var segments = relative.Split(Path.DirectorySeparatorChar);
            if (segments.Length < 3)
                throw new InvalidOperationException(
                    $"Seed file '{relative}' must be at <domain>/<message-name>/<version>.json.");
            entries.Add((file, relative, string.Join('.', segments[..^1]), Path.GetFileNameWithoutExtension(segments[^1])));
        }
        var ordered = entries.OrderBy(e => e.Name, StringComparer.Ordinal)
            .ThenBy(e => e.Version, Comparer<string>.Create(SafeCompare)).ThenBy(e => e.Version, StringComparer.Ordinal);

        var count = 0;
        foreach (var (file, relative, name, version) in ordered)
        {
            using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(file, ct));

            var result = await service.RegisterAsync(new RegisterContractRequest(
                name, version, ContractService.SupportedSchemaType, ContractService.SupportedSchemaVersion,
                doc.RootElement.Clone()), ct);

            switch (result.Outcome)
            {
                case RegisterOutcome.Created:
                    logger.LogInformation("Seeded contract {Name}:{Version}", name, version);
                    count++;
                    break;
                case RegisterOutcome.AlreadyRegistered:
                    logger.LogInformation("Contract {Name}:{Version} already registered", name, version);
                    break;
                default:
                    throw new InvalidOperationException(
                        $"Seeding '{relative}' failed: {string.Join(" ", result.Errors ?? [])}");
            }
        }
        return count;
    }

    // Folder names that are not dotted numbers are rejected by registration with a proper message; just keep them ordered.
    private static int SafeCompare(string x, string y)
    {
        try { return Compatibility.CompatibilityChecker.CompareVersions(x, y); }
        catch (FormatException) { return string.CompareOrdinal(x, y); }
    }
}
