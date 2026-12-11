// The PolyTransit scheduling gateway (docs/adr/012-scheduling-gateway.md, docs/scheduling-gateway.md): a thin authenticated HTTP/JSON front for the
// .NET scheduling providers, so services in any language can schedule canonical messages. It delegates to the configured provider and never
// implements a scheduler of its own.
namespace PolyTransit.SchedulingGateway;

internal static class GatewayEntryPoint
{
    private static async Task Main(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);
        GatewayApp.Compose(builder);
        var app = builder.Build();
        GatewayApp.Map(app);
        await app.RunAsync();
    }
}
