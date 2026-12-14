using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace PolyTransit.ContractCli;

/// <summary>Exit codes: 0 ok, 1 a check failed, 2 usage error, 3 registry unavailable or unreadable.</summary>
public static class ContractCliApp
{
    public const int Ok = 0, Failed = 1, Usage = 2, Unavailable = 3;

    private const string UsageText = """
        polytransit-contracts <command> [options]

        Commands (all read contract files from <domain>/<message-name>/<version>.json):
          lint            check the files offline: layout, JSON, $id, $schema, valid JSON Schema 2020-12
          validate        lint, then ask the registry (dry run) whether each file would be accepted
          diff            show how each unpublished version differs from its published predecessor (always exit 0 unless it cannot run)
          compatibility   like diff, but exit 1 when a version is not compatible
          verify          check that each file is published with identical content, and print the registry's content hash
          publish         register versions in the registry; --dry-run checks everything and stores nothing
          generate        write C#, Python, TypeScript or Go model types from the files (offline); --check fails when they are out of date

        Options:
          --contracts DIR     contracts folder (default: contracts)
          --registry-url URL  registry base URL (default: $POLYTRANSIT_REGISTRY_URL)
          --mode MODE         compatibility mode: none, backward, forward, full (default: the registry's configured mode for the
                              contract, or backward when that is none)
          --token-file PATH   file holding a registry bearer token (default: $POLYTRANSIT_REGISTRY_TOKEN). There is no --token
                              option on purpose: command lines show up in process lists and CI logs.
          --dry-run           publish: store nothing
          --language LANG     generate: csharp, python, typescript or go
          --out DIR           generate: the folder for the generated files
          --namespace NS      generate (csharp): the namespace (default: Contracts)
          --package NAME      generate (go): the package name (default: contracts)
          --check             generate: write nothing; exit 1 when the files in --out differ from what would be generated
          --json              print one machine-readable JSON document instead of text

        Exit codes: 0 ok, 1 a check failed (including 403: not allowed to publish or read that contract), 2 usage error,
        3 registry unavailable or the credentials were rejected (401).
        """;

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    private sealed record Options(string Command, string Contracts, string? RegistryUrl, string? Mode, bool DryRun, bool AsJson, string? TokenFile,
        string? Language = null, string? Out = null, string? Namespace = null, bool Check = false);

    public sealed record FileResult(string Contract, string File, string Status, bool Ok, IReadOnlyList<string> Errors, JsonElement? Compatibility = null, string? Hash = null);

    public static async Task<int> RunAsync(string[] args, TextWriter stdout, TextWriter stderr, HttpClient? httpClient, CancellationToken ct)
    {
        if (!TryParse(args, out var o, out var problem))
        {
            stderr.WriteLine(problem is null ? UsageText : $"error: {problem}\n\n{UsageText}");
            return Usage;
        }

        IReadOnlyList<ContractFile> files;
        try { files = ContractFiles.Load(o.Contracts); }
        catch (DirectoryNotFoundException ex) { stderr.WriteLine($"error: {ex.Message}"); return Usage; }

        var results = new List<FileResult>();
        HttpClient? owned = null;
        try
        {
            if (o.Command is not ("lint" or "generate"))
            {
                var url = o.RegistryUrl ?? Environment.GetEnvironmentVariable("POLYTRANSIT_REGISTRY_URL");
                if (httpClient is null)
                {
                    if (url is null) { stderr.WriteLine("error: a registry URL is required (--registry-url or POLYTRANSIT_REGISTRY_URL)."); return Usage; }
                    if (!Uri.TryCreate(url.TrimEnd('/') + "/", UriKind.Absolute, out var baseUri) || baseUri.Scheme is not ("http" or "https"))
                    {
                        stderr.WriteLine($"error: '{url}' is not an http(s) URL.");
                        return Usage;
                    }
                    httpClient = owned = new HttpClient { BaseAddress = baseUri, Timeout = TimeSpan.FromSeconds(30) };
                    string? token;
                    try { token = o.TokenFile is null ? Environment.GetEnvironmentVariable("POLYTRANSIT_REGISTRY_TOKEN") : File.ReadAllText(o.TokenFile); }
                    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { stderr.WriteLine($"error: cannot read the token file: {ex.Message}"); return Usage; }
                    token = token?.Trim(); // a mounted secret usually ends in a newline
                    if (!string.IsNullOrEmpty(token))
                    {
                        if (token.Any(c => c <= ' ' || c > '~'))
                        {
                            stderr.WriteLine("error: the registry token contains whitespace or non-ASCII characters; it is not a valid bearer token.");
                            return Usage;
                        }
                        httpClient.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", token);
                    }
                }
            }

            try
            {
                switch (o.Command)
                {
                    case "lint": results.AddRange(files.Select(Lint)); break;
                    case "generate": results.AddRange(CodeGen.Generator.Run(files, CodeGen.Generator.CreateEmitter(o.Language!, o.Namespace), o.Out!, o.Check)
                        .Select(g => new FileResult(g.Contract, g.File, g.Status, g.Ok, g.Errors))); break;
                    case "validate": await ValidateAsync(files, httpClient!, o, results, ct); break;
                    case "diff" or "compatibility": await CompareAsync(files, httpClient!, o, results, ct); break;
                    case "publish": await PublishAsync(files, httpClient!, o, results, ct); break;
                    case "verify": await VerifyAsync(files, httpClient!, results, ct); break;
                }
            }
            catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException)
            {
                if (ct.IsCancellationRequested) { stderr.WriteLine("cancelled."); return Failed; }
                stderr.WriteLine($"error: the contract registry is unavailable or returned something unexpected: {ex.Message}");
                return Unavailable;
            }
        }
        finally { owned?.Dispose(); }

        var ok = results.All(r => r.Ok);
        // diff is informational: only an inability to compare (a failed lint, a conflict) fails it.
        if (o.AsJson) stdout.WriteLine(JsonSerializer.Serialize(new { command = o.Command, ok, dryRun = o.DryRun ? true : (bool?)null, results }, Json));
        else Print(o, results, stdout);
        return ok ? Ok : Failed;
    }

    // ---- commands ----

    private static FileResult Lint(ContractFile f) =>
        new(f.Identity, f.Relative, f.Errors.Count == 0 ? "ok" : "invalid", f.Errors.Count == 0, f.Errors);

    private static async Task ValidateAsync(IReadOnlyList<ContractFile> files, HttpClient http, Options o, List<FileResult> results, CancellationToken ct)
    {
        var published = await GetPublishedAsync(http, ct);
        foreach (var f in files)
        {
            if (f.Errors.Count > 0) { results.Add(Lint(f)); continue; }
            results.Add(await DryRunAsync(f, files, published, http, o, ct));
        }
    }

    /// <summary>
    /// A dry run stores nothing, so an earlier version in the same change is not "published" yet. After the registry accepts the
    /// file, also compare it with that unpublished predecessor so a chain such as a new 1.0 and an incompatible 2.0 is caught.
    /// </summary>
    private static async Task<FileResult> DryRunAsync(ContractFile f, IReadOnlyList<ContractFile> files,
        List<Published> published, HttpClient http, Options o, CancellationToken ct)
    {
        var result = await RegisterAsync(f, http, dryRun: true, ct);
        if (result.Status != "wouldCreate") return result;
        var (version, schema, isPublished) = Predecessor(f, files, published);
        if (version is null || isPublished) return result; // the registry already compared with a published predecessor
        return await CompareWithAsync(f, version, schema!.Value, http, o.Mode, "validate", ct, okStatus: "wouldCreate");
    }

    private static async Task PublishAsync(IReadOnlyList<ContractFile> files, HttpClient http, Options o, List<FileResult> results, CancellationToken ct)
    {
        // Nothing is published unless every file lints, so a half-valid change never lands partially.
        if (files.Any(f => f.Errors.Count > 0))
        {
            results.AddRange(files.Select(Lint));
            return;
        }
        var published = o.DryRun ? await GetPublishedAsync(http, ct) : [];
        foreach (var f in files)
        {
            var r = o.DryRun ? await DryRunAsync(f, files, published, http, o, ct) : await RegisterAsync(f, http, false, ct);
            results.Add(r);
            if (!r.Ok) break; // later versions would be judged against a missing predecessor
        }
    }

    private static async Task<FileResult> RegisterAsync(ContractFile f, HttpClient http, bool dryRun, CancellationToken ct)
    {
        var body = new { name = f.Name, version = f.Version, schemaType = "json-schema", schemaVersion = "2020-12", schema = f.Schema };
        using var response = await http.PostAsJsonAsync("contracts" + (dryRun ? "?dryRun=true" : ""), body, ct);
        var text = await response.Content.ReadAsStringAsync(ct);
        Reject(response);
        switch (response.StatusCode)
        {
            case HttpStatusCode.Forbidden:
                return new(f.Identity, f.Relative, "forbidden", false, [Problem(text) ?? "The token may not publish this contract."]);
            case HttpStatusCode.Created: return new(f.Identity, f.Relative, "created", true, [], Hash: HashOf(text));
            case HttpStatusCode.OK:
                using (var doc = JsonDocument.Parse(text))
                {
                    var created = dryRun && doc.RootElement.TryGetProperty("outcome", out var oc) && oc.GetString() == "created";
                    return new(f.Identity, f.Relative, created ? "wouldCreate" : "alreadyPublished", true, [], Hash: HashOf(text));
                }
            case HttpStatusCode.Conflict:
                using (var doc = JsonDocument.Parse(text))
                {
                    var root = doc.RootElement;
                    var incompatible = root.TryGetProperty("code", out var code) && code.GetString() == "incompatible-contract";
                    var detail = root.TryGetProperty("detail", out var d) ? d.GetString() ?? "" : "";
                    JsonElement? report = incompatible && root.TryGetProperty("compatibility", out var c) ? c.Clone() : null;
                    return new(f.Identity, f.Relative, incompatible ? "incompatible" : "conflict", false, [detail], report);
                }
            default:
                return new(f.Identity, f.Relative, "invalid", false, [Problem(text) ?? $"The registry answered {(int)response.StatusCode}."]);
        }
    }

    private static string? HashOf(string json)
    {
        try
        {
            using var doc = JsonDocument.Parse(json);
            return doc.RootElement.TryGetProperty("hash", out var h) ? h.GetString() : null;
        }
        catch (JsonException) { return null; }
    }

    /// <summary>
    /// The step between publishing and deploying: each local file must be in the registry with the same content, and the registry's
    /// content hash is printed so a pipeline can record or compare it. A missing or different version fails.
    /// </summary>
    private static async Task VerifyAsync(IReadOnlyList<ContractFile> files, HttpClient http, List<FileResult> results, CancellationToken ct)
    {
        foreach (var f in files)
        {
            if (f.Errors.Count > 0) { results.Add(Lint(f)); continue; }
            using var response = await http.GetAsync($"contracts/{Uri.EscapeDataString(f.Name)}/{Uri.EscapeDataString(f.Version)}", ct);
            var text = await response.Content.ReadAsStringAsync(ct);
            Reject(response);
            switch (response.StatusCode)
            {
                case HttpStatusCode.Forbidden:
                    results.Add(new(f.Identity, f.Relative, "forbidden", false, [Problem(text) ?? "The token may not read this contract."]));
                    break;
                case HttpStatusCode.NotFound:
                    results.Add(new(f.Identity, f.Relative, "missing", false, [$"{f.Identity} is not published. Publish it before deploying services that use it."]));
                    break;
                case HttpStatusCode.OK:
                    using (var doc = JsonDocument.Parse(text))
                    {
                        var root = doc.RootElement;
                        if (root.ValueKind != JsonValueKind.Object || !root.TryGetProperty("schema", out var schema) || !root.TryGetProperty("hash", out var h))
                        {
                            results.Add(new(f.Identity, f.Relative, "invalid", false, ["The registry's answer is not a contract (no schema or hash)."]));
                            break;
                        }
                        var hash = h.GetString();
                        results.Add(JsonEqual(schema, f.Schema!.Value)
                            ? new(f.Identity, f.Relative, "verified", true, [], Hash: hash)
                            : new(f.Identity, f.Relative, "mismatch", false,
                                [$"{f.Identity} is published with different content than this file. Versions are immutable; add a new version."], Hash: hash));
                    }
                    break;
                default:
                    results.Add(new(f.Identity, f.Relative, "invalid", false, [Problem(text) ?? $"The registry answered {(int)response.StatusCode}."]));
                    break;
            }
        }
    }

    /// <summary>Server errors and rejected credentials mean the registry cannot be used at all: exit 3, never a per-file verdict.</summary>
    private static void Reject(HttpResponseMessage response)
    {
        if ((int)response.StatusCode >= 500) throw new HttpRequestException($"the registry answered {(int)response.StatusCode}");
        if (response.StatusCode == HttpStatusCode.Unauthorized)
            throw new HttpRequestException(
                "the registry rejected the credentials (HTTP 401): set POLYTRANSIT_REGISTRY_TOKEN or --token-file to a valid, unexpired token");
    }

    private sealed record Published(string Name, string Version, JsonElement Schema);

    private static async Task<List<Published>> GetPublishedAsync(HttpClient http, CancellationToken ct)
    {
        using var list = await http.GetAsync("contracts", ct);
        Reject(list);
        if (list.StatusCode == HttpStatusCode.Forbidden)
            throw new HttpRequestException("the token may not read contracts (HTTP 403): it needs the contracts:read scope");
        list.EnsureSuccessStatusCode();
        return (await list.Content.ReadFromJsonAsync<List<JsonElement>>(ct))!
            .Select(c => new Published(c.GetProperty("name").GetString()!, c.GetProperty("version").GetString()!, c.GetProperty("schema")))
            .ToList();
    }

    /// <summary>The highest earlier version of the same contract, from the registry or, failing that, from this change's files.</summary>
    private static (string? Version, JsonElement? Schema, bool IsPublished) Predecessor(
        ContractFile f, IReadOnlyList<ContractFile> files, List<Published> published)
    {
        var candidates = new Dictionary<string, (JsonElement Schema, bool IsPublished)>(StringComparer.Ordinal);
        foreach (var p in published.Where(p => p.Name == f.Name && ContractFiles.CompareVersions(p.Version, f.Version) < 0))
            candidates[p.Version] = (p.Schema, true);
        foreach (var l in files.Where(l => l.Name == f.Name && l.Errors.Count == 0 && ContractFiles.CompareVersions(l.Version, f.Version) < 0))
            candidates.TryAdd(l.Version, (l.Schema!.Value, false));
        if (candidates.Count == 0) return (null, null, false);
        var best = candidates.OrderBy(c => c.Key, Comparer<string>.Create(ContractFiles.CompareVersions)).Last();
        return (best.Key, best.Value.Schema, best.Value.IsPublished);
    }

    private static async Task CompareAsync(IReadOnlyList<ContractFile> files, HttpClient http, Options o, List<FileResult> results, CancellationToken ct)
    {
        var published = await GetPublishedAsync(http, ct);
        foreach (var f in files)
        {
            if (f.Errors.Count > 0) { results.Add(Lint(f)); continue; }
            var same = published.FirstOrDefault(p => p.Name == f.Name && p.Version == f.Version);
            if (same is null)
            {
                // The list only holds what the token may read, so absence there proves nothing: ask for this contract itself.
                using var one = await http.GetAsync($"contracts/{Uri.EscapeDataString(f.Name)}/{Uri.EscapeDataString(f.Version)}", ct);
                Reject(one);
                if (one.StatusCode == HttpStatusCode.Forbidden)
                {
                    results.Add(new(f.Identity, f.Relative, "forbidden", false,
                        [Problem(await one.Content.ReadAsStringAsync(ct)) ?? "The token may not read this contract."]));
                    continue;
                }
                if (one.StatusCode == HttpStatusCode.OK)
                {
                    using var doc = JsonDocument.Parse(await one.Content.ReadAsStringAsync(ct));
                    same = new Published(f.Name, f.Version, doc.RootElement.GetProperty("schema").Clone());
                    published.Add(same);
                }
            }
            if (same is not null)
            {
                var identical = JsonEqual(same.Schema, f.Schema!.Value);
                results.Add(identical
                    ? new(f.Identity, f.Relative, "published", true, [])
                    : new(f.Identity, f.Relative, "conflict", false,
                        [$"{f.Identity} is already published with different content. Versions are immutable; add a new version."]));
                continue;
            }
            var (version, schema, _) = Predecessor(f, files, published);
            if (version is null) { results.Add(new(f.Identity, f.Relative, "new", true, [])); continue; }
            results.Add(await CompareWithAsync(f, version, schema!.Value, http, o.Mode, o.Command, ct));
        }
    }

    private static async Task<FileResult> CompareWithAsync(ContractFile f, string againstVersion, JsonElement previous, HttpClient http,
        string? mode, string command, CancellationToken ct, string okStatus = "compatible")
    {
        using var response = await http.PostAsJsonAsync($"contracts/{f.Name}/compatibility",
            new { schema = f.Schema, against = againstVersion, previousSchema = previous, mode }, ct);
        var text = await response.Content.ReadAsStringAsync(ct);
        Reject(response);
        if (response.StatusCode == HttpStatusCode.Forbidden)
            return new(f.Identity, f.Relative, "forbidden", false, [Problem(text) ?? "The token may not read this contract."]);
        if (!response.IsSuccessStatusCode)
            return new(f.Identity, f.Relative, "invalid", false, [Problem(text) ?? $"The registry answered {(int)response.StatusCode}."]);
        using var doc = JsonDocument.Parse(text);
        var verdict = doc.RootElement.GetProperty("verdict").GetString()!;
        var good = verdict == "compatible" || command == "diff";
        var status = verdict == "compatible" ? okStatus : verdict;
        return new(f.Identity, f.Relative, status, good, [], doc.RootElement.Clone());
    }

    // ---- output ----

    private static void Print(Options o, List<FileResult> results, TextWriter w)
    {
        foreach (var r in results)
        {
            w.WriteLine($"{(r.Ok ? "ok  " : "FAIL")} {r.Contract}  [{r.Status}]  ({r.File})");
            if (r.Hash is not null) w.WriteLine($"       hash {r.Hash}");
            foreach (var e in r.Errors) w.WriteLine($"       {e}");
            if (r.Compatibility is { } c && c.TryGetProperty("findings", out var findings))
            {
                if (c.TryGetProperty("against", out var against))
                    w.WriteLine($"       compared with {against.GetString()} ({c.GetProperty("mode").GetString()})");
                foreach (var f in findings.EnumerateArray())
                    w.WriteLine($"       - [{f.GetProperty("verdict").GetString()}] {f.GetProperty("direction").GetString()} " +
                                $"{(f.GetProperty("path").GetString() is { Length: > 0 } p ? p : "/")} {f.GetProperty("code").GetString()}: {f.GetProperty("message").GetString()}");
            }
        }
        var failed = results.Count(r => !r.Ok);
        w.WriteLine(failed == 0 ? $"{o.Command}: {results.Count} contract file(s) ok." : $"{o.Command}: {failed} of {results.Count} contract file(s) failed.");
    }

    private static string? Problem(string text)
    {
        try
        {
            using var doc = JsonDocument.Parse(text);
            var sb = new StringBuilder();
            if (doc.RootElement.TryGetProperty("detail", out var d)) sb.Append(d.GetString());
            if (doc.RootElement.TryGetProperty("errors", out var errors) && errors.ValueKind == JsonValueKind.Object)
                foreach (var e in errors.EnumerateObject().SelectMany(p => p.Value.EnumerateArray()))
                    sb.Append(sb.Length > 0 ? " " : "").Append(e.GetString());
            return sb.Length > 0 ? sb.ToString() : null;
        }
        catch (JsonException) { return null; }
    }

    private static bool JsonEqual(JsonElement a, JsonElement b)
    {
        if (a.ValueKind != b.ValueKind) return false;
        return a.ValueKind switch
        {
            JsonValueKind.Object => a.EnumerateObject().Count() == b.EnumerateObject().Count()
                && a.EnumerateObject().All(p => b.TryGetProperty(p.Name, out var q) && JsonEqual(p.Value, q)),
            JsonValueKind.Array => a.GetArrayLength() == b.GetArrayLength() && a.EnumerateArray().Zip(b.EnumerateArray()).All(t => JsonEqual(t.First, t.Second)),
            JsonValueKind.Number => a.GetRawText() == b.GetRawText(), // the registry hashes number text, so 1 and 1.0 are different content
            JsonValueKind.String => a.GetString() == b.GetString(),
            _ => true,
        };
    }

    private static bool TryParse(string[] args, out Options o, out string? problem)
    {
        o = null!;
        problem = null;
        string? command = null, contracts = "contracts", url = null, mode = null, tokenFile = null, language = null, outDir = null, ns = null, pkg = null;
        bool dryRun = false, asJson = false, check = false;
        for (var i = 0; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--contracts" or "--registry-url" or "--mode" or "--token-file" or "--language" or "--out" or "--namespace" or "--package":
                    if (i + 1 >= args.Length) { problem = $"{args[i]} needs a value."; return false; }
                    var value = args[++i];
                    if (args[i - 1] == "--contracts") contracts = value;
                    else if (args[i - 1] == "--registry-url") url = value;
                    else if (args[i - 1] == "--token-file") tokenFile = value;
                    else if (args[i - 1] == "--language") language = value.ToLowerInvariant();
                    else if (args[i - 1] == "--out") outDir = value;
                    else if (args[i - 1] == "--namespace") ns = value;
                    else if (args[i - 1] == "--package") pkg = value;
                    else mode = value.ToLowerInvariant();
                    break;
                case "--dry-run": dryRun = true; break;
                case "--json": asJson = true; break;
                case "--check": check = true; break;
                case "-h" or "--help": return false;
                default:
                    if (args[i].StartsWith('-')) { problem = $"unknown option {args[i]}."; return false; }
                    if (command is not null) { problem = $"unexpected argument '{args[i]}'."; return false; }
                    command = args[i];
                    break;
            }
        }
        if (command is not ("lint" or "validate" or "diff" or "compatibility" or "publish" or "verify" or "generate")) { problem = command is null ? null : $"unknown command '{command}'."; return false; }
        if (mode is not null and not ("none" or "backward" or "forward" or "full")) { problem = "--mode must be none, backward, forward or full."; return false; }
        if (dryRun && command != "publish") { problem = "--dry-run only applies to publish (validate never stores anything)."; return false; }
        if (command == "generate")
        {
            if (language is not ("csharp" or "python" or "typescript" or "go")) { problem = "generate needs --language csharp, python, typescript or go."; return false; }
            if (outDir is null) { problem = "generate needs --out DIR."; return false; }
            if (ns is not null && (language != "csharp" || !System.Text.RegularExpressions.Regex.IsMatch(ns, @"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$")
                || ns.Split('.').Any(CodeGen.CSharpEmitter.IsKeyword)))
            { problem = "--namespace applies to csharp only and must be a dotted identifier that is not a C# keyword."; return false; }
        }
        if (command == "generate" && pkg is not null)
        {
            if (language != "go" || ns is not null) { problem = "--package applies to go only (csharp uses --namespace)."; return false; }
            if (!CodeGen.GoEmitter.IsValidPackage(pkg)) { problem = "--package must be a lower-case Go package name (letters, digits and underscores, starting with a letter, not a Go keyword)."; return false; }
            ns = pkg;
        }
        if (command != "generate" && (language is not null || outDir is not null || ns is not null || pkg is not null || check)) { problem = "--language, --out, --namespace, --package and --check only apply to generate."; return false; }
        o = new Options(command, contracts, url, mode, dryRun, asJson, tokenFile, language, outDir, ns, check);
        return true;
    }
}
