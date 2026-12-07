using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Api.Persistence;

public interface IContractRepository
{
    Task<ContractDefinition?> GetAsync(ContractIdentity identity, CancellationToken cancellationToken);

    Task<IReadOnlyCollection<ContractDefinition>> GetAllAsync(CancellationToken cancellationToken);

    /// <exception cref="DuplicateContractException">(name, version) already exists.</exception>
    Task AddAsync(ContractDefinition contract, CancellationToken cancellationToken);
}

public sealed class DuplicateContractException(ContractIdentity identity)
    : Exception($"Contract {identity} already exists.")
{
    public ContractIdentity Identity { get; } = identity;
}
