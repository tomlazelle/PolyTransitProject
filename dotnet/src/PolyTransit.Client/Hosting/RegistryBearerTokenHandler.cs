using System.Net.Http.Headers;
using PolyTransit.Client.Configuration;
using PolyTransit.ContractRegistry.Client.Http;

namespace PolyTransit.Client.Hosting;

/// <summary>Adds the registry bearer token to each request. The provider is consulted every time so rotation needs no restart.</summary>
internal sealed class RegistryBearerTokenHandler(MessagingOptions options) : DelegatingHandler
{
    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var token = options.ContractRegistryTokenProvider is { } provider
            ? await provider(cancellationToken)
            : options.ContractRegistryToken;
        token = token?.Trim(); // a mounted secret usually ends in a newline
        if (!string.IsNullOrEmpty(token))
        {
            // Never let the header machinery see (and report) a bad value: the message must not contain the token.
            if (token.Any(c => c <= ' ' || c > '~'))
                throw new ContractRegistryAccessException(
                    "The configured Contract Registry token contains whitespace or non-ASCII characters and is not a valid bearer token.");
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        }
        return await base.SendAsync(request, cancellationToken);
    }
}
