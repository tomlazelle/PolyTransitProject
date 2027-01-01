using System.Text.RegularExpressions;
using PolyTransit.Dashboard.Providers;

namespace PolyTransit.Dashboard.Api.Configuration;

public sealed record DashboardAuthOptions(
    string Authority,
    string ClientId,
    string ClientSecret,
    bool RequireHttpsMetadata,
    string RoleClaim,
    IReadOnlyDictionary<string, IReadOnlyList<string>> RoleMap,
    IReadOnlyList<string> Scopes,
    TimeSpan SessionLifetime,
    TimeSpan RoleRefreshInterval)
{
    /// <summary>The application roles an identity-provider claim value grants (the inverse of <see cref="RoleMap"/>).</summary>
    public IReadOnlyList<string> RolesFor(IEnumerable<string> claimValues)
    {
        var granted = new SortedSet<string>(StringComparer.Ordinal);
        var values = new HashSet<string>(claimValues, StringComparer.Ordinal);
        foreach (var (role, idpValues) in RoleMap)
            if (idpValues.Any(values.Contains)) granted.Add(role);
        return [.. granted];
    }
}

public sealed record DashboardLimits(long MaxBodyBytes, int RequestsPerMinute);

/// <summary>
/// The audit store (US-009): the dashboard's database login, the separate login of the retention job, how long records are kept and the keys that protect stored repair diffs.
/// Keys are 32 random bytes, base64 encoded; several may be listed so old records stay readable after <see cref="CurrentKeyId"/> changes.
/// </summary>
public sealed record DashboardAuditOptions(
    string ConnectionString,
    string RetentionConnectionString,
    int RetentionDays,
    TimeSpan RetentionRunInterval,
    IReadOnlyDictionary<string, byte[]> Keys,
    string CurrentKeyId);

public sealed record DashboardProviderConfig(
    string Type,
    bool AllowReplay,
    IReadOnlyList<FailedMessageDestination> Destinations,
    string? AmqpUri = null,
    string? ConnectionString = null,
    string? FullyQualifiedNamespace = null,
    bool UseManagementApi = true,
    string? Region = null,
    string? ServiceUrl = null,
    string NamePrefix = "pt-",
    bool SubscriptionDeadLetterQueue = false)
{
    public const string RabbitMq = "rabbitmq";
    public const string AzureServiceBus = "azureservicebus";
    public const string AwsSnsSqs = "awssnssqs";
}

/// <summary>
/// The Contract Registry an environment's contract pages read and publish through (US-011): its address and the dashboard's own credential, a bearer token kept on the server and never sent to a browser.
/// <see cref="Token"/> is optional only because a development registry may run with authentication disabled.
/// </summary>
public sealed record DashboardRegistryConfig(Uri BaseUrl, string? Token, TimeSpan Timeout)
{
    // The generated ToString would print every member, token included, into any log or message that formats the record.
    private bool PrintMembers(System.Text.StringBuilder builder)
    {
        builder.Append("BaseUrl = ").Append(BaseUrl).Append(", Token = ").Append(Token is null ? "(none)" : "(set)").Append(", Timeout = ").Append(Timeout);
        return true;
    }
}

/// <summary>
/// An optional source of queue metrics for an environment (US-015): the RabbitMQ management API, Azure Monitor or AWS CloudWatch. It has its own read-only identity, separate from anything that replays.
/// Metrics are advisory: nothing waits on them and nothing is gated by them.
/// </summary>
public sealed record DashboardMetricSourceConfig(
    string Name,
    string Type,
    TimeSpan FreshnessLimit,
    TimeSpan Timeout,
    Uri? BaseUrl = null,
    string? Username = null,
    string? Password = null,
    string Vhost = "/",
    string? ResourceId = null,
    string? Region = null,
    string? ServiceUrl = null)
{
    public const string RabbitMqManagement = "rabbitmqmanagement";
    public const string AzureMonitor = "azuremonitor";
    public const string CloudWatch = "cloudwatch";

    public static readonly TimeSpan DefaultRabbitMqFreshness = TimeSpan.FromMinutes(1);
    public static readonly TimeSpan DefaultCloudFreshness = TimeSpan.FromMinutes(5);

    // The generated ToString would print every member, the password included.
    private bool PrintMembers(System.Text.StringBuilder builder)
    {
        builder.Append("Name = ").Append(Name).Append(", Type = ").Append(Type).Append(", Password = ").Append(Password is null ? "(none)" : "(set)");
        return true;
    }
}

/// <summary>A named environment, the roles that may see it (empty: every reader), its providers, when contracts are managed there its registry, and the JSON paths whose values are redacted from revealed payloads (US-012).</summary>
public sealed record DashboardEnvironment(string Name, IReadOnlyList<string> VisibleToRoles, IReadOnlyList<DashboardProviderConfig> Providers, DashboardRegistryConfig? Registry = null, IReadOnlyList<string>? RedactPaths = null, int ReplayBatchLimit = DashboardEnvironment.DefaultReplayBatchLimit, IReadOnlyList<DashboardMetricSourceConfig>? Metrics = null)
{
    /// <summary>The most messages one replay request may name, unless the environment sets its own (US-013).</summary>
    public const int DefaultReplayBatchLimit = 50;

    /// <summary>The hard ceiling for the setting: one request never names more, whatever is configured.</summary>
    public const int MaxReplayBatchLimit = 200;
}

/// <summary>
/// The dashboard's whole configuration, read once at startup. There are no defaults for anything that decides who may do what: a missing or malformed setting fails startup with a message that names the setting
/// (never its value). Secrets (the client secret, connection strings) come from mounted secrets or environment variables, never from files in the repository.
/// </summary>
public sealed class DashboardOptions
{
    private static readonly Regex EnvironmentName = new("^[a-z0-9][a-z0-9-]{0,62}$", RegexOptions.Compiled);

    public required DashboardAuthOptions Auth { get; init; }
    public required DashboardLimits Limits { get; init; }
    public required DashboardAuditOptions Audit { get; init; }
    public required IReadOnlyList<DashboardEnvironment> Environments { get; init; }

    /// <summary>Honour <c>X-Forwarded-For</c> and <c>X-Forwarded-Proto</c>, but only from <see cref="TrustedProxies"/>. Off by default.</summary>
    public bool TrustForwardedHeaders { get; init; }

    /// <summary>The proxies whose forwarded headers are honoured (required when <see cref="TrustForwardedHeaders"/> is on). Anyone else's are ignored.</summary>
    public IReadOnlyList<System.Net.IPAddress> TrustedProxies { get; init; } = [];

    public static DashboardOptions From(IConfiguration configuration)
    {
        var errors = new List<string>();
        var root = configuration.GetSection("Dashboard");

        string? Required(IConfigurationSection s, string key, string path)
        {
            var v = s[key];
            if (string.IsNullOrWhiteSpace(v)) { errors.Add($"{path}:{key} is required."); return null; }
            return v;
        }

        TimeSpan Span(IConfigurationSection s, string key, string path, TimeSpan fallback, TimeSpan min, TimeSpan max)
        {
            if (s[key] is not { Length: > 0 } raw) return fallback;
            if (!TimeSpan.TryParse(raw, System.Globalization.CultureInfo.InvariantCulture, out var t) || t < min || t > max)
            {
                errors.Add($"{path}:{key} must be a time span between {min} and {max}.");
                return fallback;
            }
            return t;
        }

        bool Flag(IConfigurationSection s, string key, string path, bool fallback)
        {
            if (s[key] is not { Length: > 0 } raw) return fallback;
            if (!bool.TryParse(raw, out var b)) { errors.Add($"{path}:{key} must be true or false."); return fallback; }
            return b;
        }

        // ---- authentication ----
        var auth = root.GetSection("Auth");
        var authority = Required(auth, "Authority", "Dashboard:Auth");
        var clientId = Required(auth, "ClientId", "Dashboard:Auth");
        var clientSecret = Required(auth, "ClientSecret", "Dashboard:Auth");
        var roleClaim = Required(auth, "RoleClaim", "Dashboard:Auth");
        var requireHttps = Flag(auth, "RequireHttpsMetadata", "Dashboard:Auth", true);
        if (authority is not null)
        {
            if (!Uri.TryCreate(authority, UriKind.Absolute, out var uri) || (uri.Scheme != Uri.UriSchemeHttps && uri.Scheme != Uri.UriSchemeHttp))
                errors.Add("Dashboard:Auth:Authority must be an absolute http(s) URL.");
            else if (uri.Scheme == Uri.UriSchemeHttp && requireHttps)
                errors.Add("Dashboard:Auth:Authority must use https (set Dashboard:Auth:RequireHttpsMetadata=false for local development only).");
        }

        var roleMap = new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal);
        foreach (var entry in auth.GetSection("RoleMap").GetChildren())
        {
            if (!DashboardRoles.All.Contains(entry.Key, StringComparer.Ordinal))
            {
                errors.Add($"Dashboard:Auth:RoleMap:{entry.Key} is not a dashboard role (one of {string.Join(", ", DashboardRoles.All)}).");
                continue;
            }
            var values = entry.Value is { Length: > 0 } single ? [single] : entry.GetChildren().Select(c => c.Value).Where(v => !string.IsNullOrWhiteSpace(v)).Select(v => v!).ToList();
            if (values.Count == 0) errors.Add($"Dashboard:Auth:RoleMap:{entry.Key} needs at least one identity-provider value.");
            else roleMap[entry.Key] = values;
        }
        if (roleMap.Count == 0) errors.Add("Dashboard:Auth:RoleMap is required: map identity-provider claim values to dashboard roles.");

        var scopes = auth.GetSection("Scopes").GetChildren().Select(c => c.Value).Where(v => !string.IsNullOrWhiteSpace(v)).Select(v => v!).ToList();
        if (scopes.Count == 0) scopes = ["openid", "profile"];
        if (!scopes.Contains("openid")) errors.Add("Dashboard:Auth:Scopes must include openid.");
        var session = Span(auth, "SessionLifetime", "Dashboard:Auth", TimeSpan.FromHours(8), TimeSpan.FromMinutes(5), TimeSpan.FromHours(24));
        var refresh = Span(auth, "RoleRefreshInterval", "Dashboard:Auth", TimeSpan.FromMinutes(5), TimeSpan.FromSeconds(1), TimeSpan.FromHours(1));

        // ---- limits ----
        var limits = root.GetSection("Limits");
        long maxBody = 64 * 1024;
        if (limits["MaxBodyBytes"] is { Length: > 0 } rawBody && (!long.TryParse(rawBody, out maxBody) || maxBody is < 1 or > 10 * 1024 * 1024))
            errors.Add("Dashboard:Limits:MaxBodyBytes must be between 1 and 10485760.");
        var perMinute = 120;
        if (limits["RequestsPerMinute"] is { Length: > 0 } rawRate && (!int.TryParse(rawRate, out perMinute) || perMinute is < 1 or > 100_000))
            errors.Add("Dashboard:Limits:RequestsPerMinute must be between 1 and 100000.");

        // ---- audit store ----
        var audit = root.GetSection("Audit");
        var auditConnection = Required(audit, "ConnectionString", "Dashboard:Audit");
        var retentionConnection = Required(audit, "RetentionConnectionString", "Dashboard:Audit");
        if (auditConnection is not null && auditConnection == retentionConnection)
            errors.Add("Dashboard:Audit:RetentionConnectionString must be a different login from Dashboard:Audit:ConnectionString (only the retention login may delete records).");
        var retentionDays = 0;
        if (Required(audit, "RetentionDays", "Dashboard:Audit") is { } rawDays && (!int.TryParse(rawDays, out retentionDays) || retentionDays is < 1 or > 36500))
            errors.Add("Dashboard:Audit:RetentionDays must be between 1 and 36500.");
        var retentionInterval = Span(audit, "RetentionRunInterval", "Dashboard:Audit", TimeSpan.FromHours(1), TimeSpan.FromSeconds(1), TimeSpan.FromDays(7));
        var keys = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        foreach (var k in audit.GetSection("Keys").GetChildren())
        {
            var buffer = new byte[64];
            if (k.Value is { Length: > 0 } b64 && Convert.TryFromBase64String(b64, buffer, out var written) && written == PolyTransit.Dashboard.Audit.AuditCipher.KeyBytes) keys[k.Key] = buffer[..written];
            else errors.Add($"Dashboard:Audit:Keys:{k.Key} must be 32 bytes, base64 encoded.");
        }
        var currentKey = Required(audit, "CurrentKeyId", "Dashboard:Audit");
        if (currentKey is not null && !audit.GetSection("Keys").GetChildren().Any(k => k.Key == currentKey)) errors.Add("Dashboard:Audit:CurrentKeyId must name one of Dashboard:Audit:Keys.");
        if (!audit.GetSection("Keys").GetChildren().Any()) errors.Add("Dashboard:Audit:Keys is required: at least one encryption key.");

        // ---- environments ----
        var environments = new List<DashboardEnvironment>();
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var env in root.GetSection("Environments").GetChildren())
        {
            var path = $"Dashboard:Environments:{env.Key}";
            var name = Required(env, "Name", path);
            if (name is not null && !EnvironmentName.IsMatch(name)) { errors.Add($"{path}:Name must be lower-case letters, digits and hyphens (at most 63 characters)."); name = null; }
            if (name is not null && !names.Add(name)) errors.Add($"{path}:Name is used by another environment.");
            var visible = env.GetSection("Roles").GetChildren().Select(c => c.Value).Where(v => !string.IsNullOrWhiteSpace(v)).Select(v => v!).ToList();
            foreach (var r in visible.Where(r => !DashboardRoles.All.Contains(r, StringComparer.Ordinal))) errors.Add($"{path}:Roles lists an unknown dashboard role.");
            if (visible.Count > 0 && !visible.Any(r => DashboardRoles.Readers.Contains(r, StringComparer.Ordinal))) errors.Add($"{path}:Roles lists no role that may read failed messages, so nobody could see this environment.");
            var providers = new List<DashboardProviderConfig>();
            foreach (var p in env.GetSection("Providers").GetChildren())
            {
                var ppath = $"{path}:Providers:{p.Key}";
                var type = Required(p, "Type", ppath)?.ToLowerInvariant();
                if (type is not (DashboardProviderConfig.RabbitMq or DashboardProviderConfig.AzureServiceBus or DashboardProviderConfig.AwsSnsSqs))
                {
                    if (type is not null) errors.Add($"{ppath}:Type must be one of rabbitmq, azureservicebus, awssnssqs.");
                    continue;
                }
                var destinations = new List<FailedMessageDestination>();
                foreach (var d in p.GetSection("Destinations").GetChildren())
                {
                    var dpath = $"{ppath}:Destinations:{d.Key}";
                    var id = Required(d, "Id", dpath);
                    if (!Enum.TryParse<MessageKind>(d["Kind"], ignoreCase: true, out var kind) || !Enum.IsDefined(kind)) { errors.Add($"{dpath}:Kind must be event or command."); continue; }
                    var source = FailureSource.ConsumerParking;
                    if (d["Source"] is { Length: > 0 } rawSource && (!Enum.TryParse(rawSource, ignoreCase: true, out source) || !Enum.IsDefined(source))) { errors.Add($"{dpath}:Source must be consumerParking, transferDeadLetter or subscriptionDeliveryDeadLetter."); continue; }
                    if (id is not null) destinations.Add(new FailedMessageDestination(id, kind, source, d["Contract"], d["Application"], d["Queue"]));
                }
                if (destinations.Count == 0) errors.Add($"{ppath}:Destinations needs at least one destination.");
                if (type == DashboardProviderConfig.RabbitMq) Required(p, "AmqpUri", ppath);
                var config = new DashboardProviderConfig(
                    type, Flag(p, "AllowReplay", ppath, false), destinations,
                    AmqpUri: p["AmqpUri"], ConnectionString: p["ConnectionString"], FullyQualifiedNamespace: p["FullyQualifiedNamespace"],
                    UseManagementApi: Flag(p, "UseManagementApi", ppath, true), Region: p["Region"], ServiceUrl: p["ServiceUrl"],
                    NamePrefix: p["NamePrefix"] ?? "pt-", SubscriptionDeadLetterQueue: Flag(p, "SubscriptionDeadLetterQueue", ppath, false));
                if (type == DashboardProviderConfig.AzureServiceBus && string.IsNullOrWhiteSpace(config.ConnectionString) == string.IsNullOrWhiteSpace(config.FullyQualifiedNamespace))
                    errors.Add($"{ppath}: set exactly one of ConnectionString or FullyQualifiedNamespace.");
                if (type == DashboardProviderConfig.AwsSnsSqs && string.IsNullOrWhiteSpace(config.Region) && string.IsNullOrWhiteSpace(config.ServiceUrl))
                    errors.Add($"{ppath}:Region is required.");
                providers.Add(config);
            }
            if (providers.Count == 0) errors.Add($"{path}:Providers needs at least one provider.");

            DashboardRegistryConfig? registry = null;
            var registrySection = env.GetSection("Registry");
            if (registrySection.GetChildren().Any())
            {
                var rpath = $"{path}:Registry";
                var baseUrl = Required(registrySection, "BaseUrl", rpath);
                var allowHttp = Flag(registrySection, "AllowInsecureHttp", rpath, false);
                var token = registrySection["Token"] is { Length: > 0 } t ? t : null;
                var timeout = Span(registrySection, "Timeout", rpath, TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(1), TimeSpan.FromMinutes(2));
                if (baseUrl is not null)
                {
                    if (!Uri.TryCreate(baseUrl, UriKind.Absolute, out var uri) || (uri.Scheme != Uri.UriSchemeHttps && uri.Scheme != Uri.UriSchemeHttp))
                        errors.Add($"{rpath}:BaseUrl must be an absolute http(s) URL.");
                    else if (uri.UserInfo.Length > 0 || uri.Query.Length > 0 || uri.Fragment.Length > 0)
                        errors.Add($"{rpath}:BaseUrl must not contain credentials, a query or a fragment (the token is a separate setting).");
                    else if (uri.Scheme == Uri.UriSchemeHttp && !allowHttp)
                        errors.Add($"{rpath}:BaseUrl must use https, because the registry token travels with every request (set {rpath}:AllowInsecureHttp=true for local development only).");
                    else
                        registry = new DashboardRegistryConfig(new Uri(uri.AbsoluteUri.EndsWith('/') ? uri.AbsoluteUri : uri.AbsoluteUri + "/"), token, timeout);
                }
            }
            var redact = new List<string>();
            foreach (var r in env.GetSection("RedactPaths").GetChildren())
            {
                if (Failed.RedactionPath.TryParse(r.Value, out _, out var why)) redact.Add(r.Value!.Trim());
                else errors.Add($"{path}:RedactPaths:{r.Key} {why}.");
            }
            if (redact.Count > 200) errors.Add($"{path}:RedactPaths lists more than 200 paths.");
            var batchLimit = DashboardEnvironment.DefaultReplayBatchLimit;
            if (env["ReplayBatchLimit"] is { Length: > 0 } rawLimit && (!int.TryParse(rawLimit, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out batchLimit) || batchLimit is < 1 or > DashboardEnvironment.MaxReplayBatchLimit))
                errors.Add($"{path}:ReplayBatchLimit must be a whole number between 1 and {DashboardEnvironment.MaxReplayBatchLimit}.");

            // ---- optional metric sources (US-015) ----
            var metrics = new List<DashboardMetricSourceConfig>();
            var metricNames = new HashSet<string>(StringComparer.Ordinal);
            foreach (var m in env.GetSection("Metrics").GetChildren())
            {
                var mpath = $"{path}:Metrics:{m.Key}";
                var mname = Required(m, "Name", mpath);
                if (mname is not null && (mname.Length > 64 || mname.Any(char.IsControl))) { errors.Add($"{mpath}:Name must be at most 64 characters with no control characters."); mname = null; }
                if (mname is not null && !metricNames.Add(mname)) errors.Add($"{mpath}:Name is used by another metric source of this environment.");
                var mtype = Required(m, "Type", mpath)?.ToLowerInvariant();
                if (mtype is not (DashboardMetricSourceConfig.RabbitMqManagement or DashboardMetricSourceConfig.AzureMonitor or DashboardMetricSourceConfig.CloudWatch))
                {
                    if (mtype is not null) errors.Add($"{mpath}:Type must be one of rabbitmqmanagement, azuremonitor, cloudwatch.");
                    continue;
                }
                var freshness = Span(m, "FreshnessLimit", mpath, mtype == DashboardMetricSourceConfig.RabbitMqManagement ? DashboardMetricSourceConfig.DefaultRabbitMqFreshness : DashboardMetricSourceConfig.DefaultCloudFreshness, TimeSpan.FromSeconds(10), TimeSpan.FromDays(1));
                var mtimeout = Span(m, "Timeout", mpath, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(1), TimeSpan.FromMinutes(1));
                var insecure = Flag(m, "AllowInsecureHttp", mpath, false);
                Uri? baseUrl = null;
                if (mtype != DashboardMetricSourceConfig.CloudWatch)
                {
                    var rawUrl = mtype == DashboardMetricSourceConfig.AzureMonitor ? m["BaseUrl"] ?? "https://management.azure.com/" : Required(m, "BaseUrl", mpath);
                    if (rawUrl is not null)
                    {
                        if (!Uri.TryCreate(rawUrl, UriKind.Absolute, out var uri) || (uri.Scheme != Uri.UriSchemeHttps && uri.Scheme != Uri.UriSchemeHttp)) errors.Add($"{mpath}:BaseUrl must be an absolute http(s) URL.");
                        else if (uri.UserInfo.Length > 0 || uri.Query.Length > 0 || uri.Fragment.Length > 0) errors.Add($"{mpath}:BaseUrl must not contain credentials, a query or a fragment.");
                        else if (uri.Scheme == Uri.UriSchemeHttp && !insecure) errors.Add($"{mpath}:BaseUrl must use https, because the credential travels with every request (set {mpath}:AllowInsecureHttp=true for local development only).");
                        else baseUrl = new Uri(uri.AbsoluteUri.EndsWith('/') ? uri.AbsoluteUri : uri.AbsoluteUri + "/");
                    }
                }
                string? resourceId = null;
                if (mtype == DashboardMetricSourceConfig.AzureMonitor)
                {
                    resourceId = Required(m, "ResourceId", mpath);
                    if (resourceId is not null && !Regex.IsMatch(resourceId, @"^/subscriptions/[^/\s]+/resourceGroups/[^/\s]+/providers/Microsoft\.ServiceBus/namespaces/[^/\s]+$", RegexOptions.IgnoreCase))
                    { errors.Add($"{mpath}:ResourceId must be the Azure resource id of a Service Bus namespace."); resourceId = null; }
                }
                if (mtype == DashboardMetricSourceConfig.RabbitMqManagement)
                {
                    Required(m, "Username", mpath);
                    Required(m, "Password", mpath);
                }
                if (mtype == DashboardMetricSourceConfig.CloudWatch && string.IsNullOrWhiteSpace(m["Region"]) && string.IsNullOrWhiteSpace(m["ServiceUrl"])) errors.Add($"{mpath}:Region is required.");
                if (mtype == DashboardMetricSourceConfig.CloudWatch && m["ServiceUrl"] is { Length: > 0 } serviceUrl)
                {
                    if (!Uri.TryCreate(serviceUrl, UriKind.Absolute, out var su) || (su.Scheme != Uri.UriSchemeHttps && su.Scheme != Uri.UriSchemeHttp)) errors.Add($"{mpath}:ServiceUrl must be an absolute http(s) URL.");
                    else if (su.UserInfo.Length > 0 || su.Query.Length > 0 || su.Fragment.Length > 0) errors.Add($"{mpath}:ServiceUrl must not contain credentials, a query or a fragment.");
                    else if (su.Scheme == Uri.UriSchemeHttp && !insecure) errors.Add($"{mpath}:ServiceUrl must use https, because the signed requests travel with it (set {mpath}:AllowInsecureHttp=true for local development only).");
                }
                if (mname is not null)
                    metrics.Add(new DashboardMetricSourceConfig(mname, mtype, freshness, mtimeout, baseUrl, m["Username"], m["Password"], m["Vhost"] is { Length: > 0 } vh ? vh : "/", resourceId, m["Region"], m["ServiceUrl"]));
            }
            if (metrics.Count > 8) errors.Add($"{path}:Metrics lists more than 8 sources.");

            if (name is not null) environments.Add(new DashboardEnvironment(name, visible, providers, registry, redact, batchLimit, metrics));
        }
        if (!root.GetSection("Environments").GetChildren().Any()) errors.Add("Dashboard:Environments is required: configure at least one environment.");

        var trustForwarded = Flag(root, "TrustForwardedHeaders", "Dashboard", false);
        var proxies = new List<System.Net.IPAddress>();
        foreach (var c in root.GetSection("TrustedProxies").GetChildren())
        {
            if (System.Net.IPAddress.TryParse(c.Value, out var ip)) proxies.Add(ip);
            else errors.Add($"Dashboard:TrustedProxies:{c.Key} must be an IP address.");
        }
        if (trustForwarded && proxies.Count == 0) errors.Add("Dashboard:TrustedProxies is required when Dashboard:TrustForwardedHeaders is true: name the proxy addresses.");

        if (errors.Count > 0)
            throw new InvalidOperationException("The dashboard is not configured correctly (values are never shown): " + string.Join(" ", errors));

        return new DashboardOptions
        {
            Auth = new DashboardAuthOptions(authority!, clientId!, clientSecret!, requireHttps, roleClaim!, roleMap, scopes, session, refresh),
            Limits = new DashboardLimits(maxBody, perMinute),
            Audit = new DashboardAuditOptions(auditConnection!, retentionConnection!, retentionDays, retentionInterval, keys, currentKey!),
            Environments = environments,
            TrustForwardedHeaders = trustForwarded,
            TrustedProxies = proxies,
        };
    }
}
