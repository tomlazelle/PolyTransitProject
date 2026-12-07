namespace PolyTransit.Contracts;

public sealed record ContractDescriptor(
    ContractIdentity Identity,
    string SchemaType,
    string SchemaVersion,
    string Hash,
    IMessageValidator Validator);

public interface IContractCache
{
    /// <exception cref="KeyNotFoundException">Contract is not loaded.</exception>
    ContractDescriptor Get(ContractIdentity identity);

    bool TryGet(ContractIdentity identity, out ContractDescriptor descriptor);
}
