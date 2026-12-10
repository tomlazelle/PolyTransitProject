using PolyTransit.Consumers;
using PolyTransit.Contracts;
using PolyTransit.Publishing;

namespace Interop.Cli;

public static class DoubleContracts
{
    public const string Request = "interop.double-request";
    public const string Response = "interop.double-response";
    public const string RequestSchema = """{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["n"],"properties":{"n":{"type":"integer"}}}""";
    public const string ResponseSchema = """{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["doubled"],"properties":{"doubled":{"type":"integer"}}}""";
}

[MessageContract(DoubleContracts.Request, Version = "1.0")]
public sealed record DoubleRequest(int N);

[MessageContract(DoubleContracts.Response, Version = "1.0")]
public sealed record DoubleResponse(int Doubled);

public sealed class DoubleHandler : IRequestHandler<DoubleRequest, DoubleResponse>
{
    public Task<DoubleResponse> HandleAsync(MessageContext<DoubleRequest> context, CancellationToken cancellationToken) =>
        Task.FromResult(new DoubleResponse(context.Message.N * 2));
}
