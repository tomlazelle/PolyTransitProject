using System.Collections.Concurrent;
using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Api.Persistence;

public sealed class InMemoryContractRepository : IContractRepository
{
    private readonly ConcurrentDictionary<ContractIdentity, ContractDefinition> _items = new();

    public Task<ContractDefinition?> GetAsync(ContractIdentity identity, CancellationToken cancellationToken) =>
        Task.FromResult(_items.GetValueOrDefault(identity));

    public Task<IReadOnlyCollection<ContractDefinition>> GetAllAsync(CancellationToken cancellationToken) =>
        Task.FromResult<IReadOnlyCollection<ContractDefinition>>(
            _items.Values.OrderBy(c => c.Identity.Name, StringComparer.Ordinal).ThenBy(c => c.Identity.Version, StringComparer.Ordinal).ToList());

    public Task<IReadOnlyCollection<ContractDefinition>> GetByNameAsync(string name, CancellationToken cancellationToken) =>
        Task.FromResult<IReadOnlyCollection<ContractDefinition>>(_items.Values.Where(c => c.Identity.Name == name).OrderBy(c => c.Identity.Version, StringComparer.Ordinal).ToList());

    public Task AddAsync(ContractDefinition contract, CancellationToken cancellationToken) =>
        _items.TryAdd(contract.Identity, contract)
            ? Task.CompletedTask
            : throw new DuplicateContractException(contract.Identity);
}
