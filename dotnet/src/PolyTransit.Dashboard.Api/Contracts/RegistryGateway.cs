using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using PolyTransit.Contracts;
using PolyTransit.Dashboard.Api.Configuration;

namespace PolyTransit.Dashboard.Api.Contracts;

/// <summary>How a call to the Contract Registry ended. The dashboard answers from this, never from the registry's own words (except the findings it explains a refusal with).</summary>
public enum RegistryOutcome
{
    Ok,
    NotFound,
    /// <summary>The registry answered 401: the dashboard's own token is missing, expired or wrong. Not the signed-in user's fault, so it is never passed on as a 401.</summary>
    CredentialRejected,
    /// <summary>The registry answered 403: the dashboard's token lacks a scope or the contract's namespace.</summary>
    AccessRefused,
    /// <summary>The registry could not be reached, timed out on a read, errored, or sent something unreadable.</summary>
    Unavailable,
    /// <summary>A write was sent and its answer never arrived: the contract may or may not exist now.</summary>
    Unknown,
    /// <summary>The registry refused the contract as malformed (400, 422, 413).</summary>
    Invalid,
    Incompatible,
    /// <summary>The version already exists with different content.</summary>
    VersionExists,
}

/// <param name="Messages">What the registry said was wrong, trimmed. It can quote the schema, so it is shown as text only.</param>
public sealed record RegistryReply<T>(RegistryOutcome Outcome, T? Value = default, IReadOnlyList<string>? Messages = null, RegistryCompatibility? Compatibility = null)
{
    public bool IsOk => Outcome == RegistryOutcome.Ok;

    public RegistryReply<TOther> As<TOther>() => new(Outcome, default, Messages, Compatibility);
}

public sealed record ContractSummary(string Name, string Version, string SchemaType, string SchemaVersion, string Hash);
public sealed record ContractDetail(string Name, string Version, string SchemaType, string SchemaVersion, string Hash, JsonElement Schema);
public sealed record ContractExample(JsonElement Example, string? Source, bool? Verified);
public sealed record RegistryFinding(string? Direction, string? Path, string? Code, string? Verdict, string? Message);
public sealed record RegistryCompatibility(string? Mode, string? Against, string? Verdict, IReadOnlyList<RegistryFinding> Findings);
public sealed record ChangeSummary(IReadOnlyList<string> PropertiesAdded, IReadOnlyList<string> PropertiesRemoved, IReadOnlyList<string> RequiredAdded, IReadOnlyList<string> RequiredRemoved);
public sealed record VersionChange(string Version, string Hash, string? Previous, ChangeSummary? Summary, RegistryCompatibility? Compatibility);
public sealed record DryRunResult(string Outcome, string Hash);
public sealed record PublishResult(bool Created, string Hash);

/// <summary>A contract a user wants to publish, after the dashboard checked it. The registry still validates and enforces compatibility; this only keeps garbage from being sent.</summary>
public sealed record ContractCandidate(ContractIdentity Identity, string SchemaType, string SchemaVersion, JsonElement Schema);

/// <summary>
/// The dashboard's only way to the Contract Registry (US-011): the registry's HTTP API, with the dashboard's own token, and nothing else. It never touches registry storage.
/// Every answer is read within a size and time bound, redirects are never followed (the token must not leave for another address), and what comes back is checked before it is used.
/// </summary>
public sealed class RegistryGateway(IHttpClientFactory httpClients, ILogger<RegistryGateway> log)
{
    public const string ClientName = "dashboard-registry";

    /// <summary>The largest answer read from the registry. The list carries every schema, so it is the one that can be big.</summary>
    public const int MaxResponseBytes = 16 * 1024 * 1024;
    private const int MaxMessages = 20;
    private const int MaxText = 500;
    private const int MaxFindings = 200;

    public async Task<RegistryReply<IReadOnlyList<ContractSummary>>> ListAsync(DashboardRegistryConfig registry, CancellationToken ct)
    {
        using var raw = await SendAsync(registry, HttpMethod.Get, "contracts", null, write: false, ct);
        if (raw.Outcome != RegistryOutcome.Ok) return raw.Fail<IReadOnlyList<ContractSummary>>();
        if (raw.Json!.RootElement.ValueKind != JsonValueKind.Array) return Malformed<IReadOnlyList<ContractSummary>>("list");
        var items = new List<ContractSummary>();
        foreach (var e in raw.Json.RootElement.EnumerateArray())
        {
            var summary = SummaryOf(e);
            if (summary is null) return Malformed<IReadOnlyList<ContractSummary>>("list");
            items.Add(summary);
        }
        return new(RegistryOutcome.Ok, items);
    }

    public async Task<RegistryReply<ContractDetail>> GetAsync(DashboardRegistryConfig registry, ContractIdentity identity, CancellationToken ct)
    {
        using var raw = await SendAsync(registry, HttpMethod.Get, $"contracts/{Segment(identity.Name)}/{Segment(identity.Version)}", null, write: false, ct);
        if (raw.Outcome != RegistryOutcome.Ok) return raw.Fail<ContractDetail>();
        var e = raw.Json!.RootElement;
        // The registry must answer for what was asked: anything else is not shown as that contract.
        if (SummaryOf(e) is not { } s || s.Name != identity.Name || s.Version != identity.Version || !e.TryGetProperty("schema", out var schema)) return Malformed<ContractDetail>("contract");
        return new(RegistryOutcome.Ok, new ContractDetail(s.Name, s.Version, s.SchemaType, s.SchemaVersion, s.Hash, schema.Clone()));
    }

    public async Task<RegistryReply<ContractExample>> ExampleAsync(DashboardRegistryConfig registry, ContractIdentity identity, CancellationToken ct)
    {
        using var raw = await SendAsync(registry, HttpMethod.Get, $"contracts/{Segment(identity.Name)}/{Segment(identity.Version)}/example", null, write: false, ct);
        if (raw.Outcome != RegistryOutcome.Ok) return raw.Fail<ContractExample>();
        var e = raw.Json!.RootElement;
        if (e.ValueKind != JsonValueKind.Object || !e.TryGetProperty("example", out var example)) return Malformed<ContractExample>("example");
        return new(RegistryOutcome.Ok, new ContractExample(example.Clone(), Text(e, "source"), e.TryGetProperty("verified", out var v) && v.ValueKind is JsonValueKind.True or JsonValueKind.False ? v.GetBoolean() : null));
    }

    public async Task<RegistryReply<IReadOnlyList<VersionChange>>> ChangesAsync(DashboardRegistryConfig registry, string name, CancellationToken ct)
    {
        using var raw = await SendAsync(registry, HttpMethod.Get, $"contracts/{Segment(name)}/changes", null, write: false, ct);
        if (raw.Outcome != RegistryOutcome.Ok) return raw.Fail<IReadOnlyList<VersionChange>>();
        var e = raw.Json!.RootElement;
        if (e.ValueKind != JsonValueKind.Object || !e.TryGetProperty("versions", out var versions) || versions.ValueKind != JsonValueKind.Array) return Malformed<IReadOnlyList<VersionChange>>("changes");
        var list = new List<VersionChange>();
        foreach (var v in versions.EnumerateArray())
        {
            if (v.ValueKind != JsonValueKind.Object || Text(v, "version") is not { } version || Text(v, "hash") is not { } hash) return Malformed<IReadOnlyList<VersionChange>>("changes");
            list.Add(new VersionChange(version, hash, Text(v, "previous"),
                v.TryGetProperty("summary", out var sum) && sum.ValueKind == JsonValueKind.Object ? new ChangeSummary(Names(sum, "propertiesAdded"), Names(sum, "propertiesRemoved"), Names(sum, "requiredAdded"), Names(sum, "requiredRemoved")) : null,
                v.TryGetProperty("compatibility", out var c) && c.ValueKind == JsonValueKind.Object ? CompatibilityOf(c) : null));
        }
        return new(RegistryOutcome.Ok, list);
    }

    /// <summary>Everything the registry would check on publishing (validity, immutability, compatibility), with nothing stored.</summary>
    public async Task<RegistryReply<DryRunResult>> DryRunAsync(DashboardRegistryConfig registry, ContractCandidate candidate, CancellationToken ct)
    {
        using var raw = await SendAsync(registry, HttpMethod.Post, "contracts?dryRun=true", Body(candidate), write: false, ct);
        if (raw.Outcome != RegistryOutcome.Ok) return raw.Fail<DryRunResult>();
        var e = raw.Json!.RootElement;
        var outcome = Text(e, "outcome");
        if (outcome is not ("created" or "alreadyRegistered") || Text(e, "hash") is not { } hash) return Malformed<DryRunResult>("preview");
        return new(RegistryOutcome.Ok, new DryRunResult(outcome, hash));
    }

    /// <summary>Compares the candidate with one published version (<paramref name="against"/>), without storing anything.</summary>
    public async Task<RegistryReply<RegistryCompatibility>> CompareAsync(DashboardRegistryConfig registry, ContractCandidate candidate, string against, CancellationToken ct)
    {
        using var content = JsonContent.Create(new { schema = candidate.Schema, against });
        using var raw = await SendAsync(registry, HttpMethod.Post, $"contracts/{Segment(candidate.Identity.Name)}/compatibility", content, write: false, ct);
        if (raw.Outcome != RegistryOutcome.Ok) return raw.Fail<RegistryCompatibility>();
        return raw.Json!.RootElement.ValueKind == JsonValueKind.Object ? new(RegistryOutcome.Ok, CompatibilityOf(raw.Json.RootElement)) : Malformed<RegistryCompatibility>("compatibility");
    }

    /// <summary>The one write. A transport failure here is <see cref="RegistryOutcome.Unknown"/>, never "failed": the registry may have stored the contract.</summary>
    public async Task<RegistryReply<PublishResult>> PublishAsync(DashboardRegistryConfig registry, ContractCandidate candidate, CancellationToken ct)
    {
        using var raw = await SendAsync(registry, HttpMethod.Post, "contracts", Body(candidate), write: true, ct);
        if (raw.Outcome != RegistryOutcome.Ok) return raw.Fail<PublishResult>();
        var e = raw.Json!.RootElement;
        if (SummaryOf(e) is not { } s || s.Name != candidate.Identity.Name || s.Version != candidate.Identity.Version) return Malformed<PublishResult>("publish", unknown: true);
        return new(RegistryOutcome.Ok, new PublishResult(raw.Status == (int)HttpStatusCode.Created, s.Hash));
    }

    // ---- the HTTP call ---------------------------------------------------------------------------------------------------------------------

    private static string Segment(string value) => Uri.EscapeDataString(value);

    private static JsonContent Body(ContractCandidate c) => JsonContent.Create(new { name = c.Identity.Name, version = c.Identity.Version, schemaType = c.SchemaType, schemaVersion = c.SchemaVersion, schema = c.Schema });

    private async Task<Raw> SendAsync(DashboardRegistryConfig registry, HttpMethod method, string path, HttpContent? content, bool write, CancellationToken ct)
    {
        using var _ = content;
        // A relative path from the configured address: nothing a caller sends decides which server is called.
        using var request = new HttpRequestMessage(method, new Uri(registry.BaseUrl, path)) { Content = content };
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        if (registry.Token is { Length: > 0 } token) request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);

        using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
        limit.CancelAfter(registry.Timeout);
        try
        {
            using var response = await httpClients.CreateClient(ClientName).SendAsync(request, HttpCompletionOption.ResponseHeadersRead, limit.Token);
            var status = (int)response.StatusCode;
            switch (response.StatusCode)
            {
                case HttpStatusCode.Unauthorized: return Raw.Of(RegistryOutcome.CredentialRejected, status);
                case HttpStatusCode.Forbidden: return Raw.Of(RegistryOutcome.AccessRefused, status);
                case HttpStatusCode.NotFound: return Raw.Of(RegistryOutcome.NotFound, status);
            }
            var bytes = response.Content.Headers.ContentLength > MaxResponseBytes ? null : await ReadCappedAsync(response.Content, limit.Token);
            // A write whose answer cannot be read may still have been stored.
            if (bytes is null) return Raw.Of(write && status is (>= 200 and < 300) or >= 500 ? RegistryOutcome.Unknown : RegistryOutcome.Unavailable, status);
            JsonDocument? json = null;
            try { if (bytes.Length > 0) json = JsonDocument.Parse(bytes); }
            catch (JsonException) { /* an answer that is not JSON is judged by its status below */ }

            if (response.IsSuccessStatusCode)
                return json is null ? Raw.Of(write ? RegistryOutcome.Unknown : RegistryOutcome.Unavailable, status) : new Raw(RegistryOutcome.Ok, status, json, [], null);

            using (json) return Refusal(response.StatusCode, status, json, write);
        }
        catch (Exception ex) when (ex is HttpRequestException or IOException or OperationCanceledException && !ct.IsCancellationRequested)
        {
            // Only the type is logged: the exception text can carry the address and, behind a proxy, more.
            log.LogWarning("The contract registry did not answer ({Type}).", ex.GetType().Name);
            return Raw.Of(write ? RegistryOutcome.Unknown : RegistryOutcome.Unavailable, 0);
        }
    }

    private static Raw Refusal(HttpStatusCode code, int status, JsonDocument? json, bool write)
    {
        var root = json is { RootElement.ValueKind: JsonValueKind.Object } ? json.RootElement : (JsonElement?)null;
        var messages = new List<string>();
        string? problemCode = null;
        RegistryCompatibility? compatibility = null;
        if (root is { } r)
        {
            problemCode = Text(r, "code");
            if (r.TryGetProperty("errors", out var errors) && errors.ValueKind == JsonValueKind.Object)
                foreach (var field in errors.EnumerateObject())
                    if (field.Value.ValueKind == JsonValueKind.Array)
                        foreach (var m in field.Value.EnumerateArray()) AddMessage(messages, m);
            if (messages.Count == 0 && r.TryGetProperty("detail", out var detail)) AddMessage(messages, detail);
            if (r.TryGetProperty("compatibility", out var c) && c.ValueKind == JsonValueKind.Object) compatibility = CompatibilityOf(c);
        }
        var outcome = code switch
        {
            HttpStatusCode.Conflict => problemCode == "incompatible-contract" ? RegistryOutcome.Incompatible : RegistryOutcome.VersionExists,
            HttpStatusCode.BadRequest or HttpStatusCode.UnprocessableEntity or HttpStatusCode.RequestEntityTooLarge => RegistryOutcome.Invalid,
            // A server error on a write may come after the registry stored the contract (or from a proxy in front of it): the outcome is not known.
            _ => write && status >= 500 ? RegistryOutcome.Unknown : RegistryOutcome.Unavailable,
        };
        // A server error's text is the registry's business, not the operator's.
        if (outcome is RegistryOutcome.Unavailable or RegistryOutcome.Unknown) messages.Clear();
        return new Raw(outcome, status, null, messages, compatibility);
    }

    private static async Task<byte[]?> ReadCappedAsync(HttpContent content, CancellationToken ct)
    {
        await using var stream = await content.ReadAsStreamAsync(ct);
        using var buffer = new MemoryStream();
        var chunk = new byte[16 * 1024];
        int read;
        while ((read = await stream.ReadAsync(chunk, ct)) > 0)
        {
            if (buffer.Length + read > MaxResponseBytes) return null;
            buffer.Write(chunk, 0, read);
        }
        return buffer.ToArray();
    }

    private sealed class Raw(RegistryOutcome outcome, int status, JsonDocument? json, IReadOnlyList<string> messages, RegistryCompatibility? compatibility) : IDisposable
    {
        public RegistryOutcome Outcome { get; } = outcome;
        public int Status { get; } = status;
        public JsonDocument? Json { get; } = json;
        public static Raw Of(RegistryOutcome outcome, int status) => new(outcome, status, null, [], null);
        public RegistryReply<T> Fail<T>() => new(Outcome, default, messages, compatibility);
        public void Dispose() => Json?.Dispose();
    }

    // ---- reading what came back ------------------------------------------------------------------------------------------------------------

    private RegistryReply<T> Malformed<T>(string what, bool unknown = false)
    {
        log.LogWarning("The contract registry's {What} answer is not in the expected shape.", what);
        return new(unknown ? RegistryOutcome.Unknown : RegistryOutcome.Unavailable);
    }

    private static ContractSummary? SummaryOf(JsonElement e) =>
        e.ValueKind == JsonValueKind.Object && Text(e, "name") is { } name && Text(e, "version") is { } version && ContractIdentity.TryParse($"{name}:{version}", out _)
            && Text(e, "schemaType") is { } type && Text(e, "schemaVersion") is { } schemaVersion && Text(e, "hash") is { } hash
            ? new ContractSummary(name, version, type, schemaVersion, hash) : null;

    private static string? Text(JsonElement e, string property) =>
        e.ValueKind == JsonValueKind.Object && e.TryGetProperty(property, out var v) && v.ValueKind == JsonValueKind.String && v.GetString() is { Length: > 0 } s ? Trim(s) : null;

    private static string Trim(string s) => s.Length <= MaxText ? s : s[..MaxText] + "…";

    private static void AddMessage(List<string> messages, JsonElement e)
    {
        if (messages.Count < MaxMessages && e.ValueKind == JsonValueKind.String && e.GetString() is { Length: > 0 } s) messages.Add(Trim(s));
    }

    private static IReadOnlyList<string> Names(JsonElement e, string property) =>
        e.TryGetProperty(property, out var v) && v.ValueKind == JsonValueKind.Array
            ? [.. v.EnumerateArray().Where(x => x.ValueKind == JsonValueKind.String).Take(MaxFindings).Select(x => Trim(x.GetString()!))] : [];

    private static RegistryCompatibility CompatibilityOf(JsonElement e)
    {
        var findings = new List<RegistryFinding>();
        if (e.TryGetProperty("findings", out var list) && list.ValueKind == JsonValueKind.Array)
            foreach (var f in list.EnumerateArray().Take(MaxFindings))
                findings.Add(new RegistryFinding(Text(f, "direction"), Text(f, "path"), Text(f, "code"), Text(f, "verdict"), Text(f, "message")));
        return new RegistryCompatibility(Text(e, "mode"), Text(e, "against"), Text(e, "verdict"), findings);
    }
}
