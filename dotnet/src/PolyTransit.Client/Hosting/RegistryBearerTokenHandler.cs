using System.Net.Http.Headers;
using PolyTransit.Client.Configuration;

namespace PolyTransit.Client.Hosting;

/// <summary>Adds the registry bearer token to each request. The provider is consulted every time so rotation needs no restart.</summary>
internal sealed class RegistryBearerTokenHandler(MessagingOptions options) : DelegatingHandler
{
    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var token = options.ContractRegistryTokenProvider is { } provider
            ? await provider(cancellationToken)
            : options.ContractRegistryToken;
        if (!string.IsNullOrWhiteSpace(token))
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        return await base.SendAsync(request, cancellationToken);
    }
}
