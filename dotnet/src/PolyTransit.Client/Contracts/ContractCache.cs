using System.Collections.Frozen;
using PolyTransit.Contracts;

namespace PolyTransit.Client.Contracts;

/// <summary>Immutable local snapshot of loaded contracts. The publish/consume paths read only from here.</summary>
public sealed class ContractCache : IContractCache
{
    public static ContractCache Empty { get; } = new(Array.Empty<ContractDescriptor>());

    private readonly FrozenDictionary<ContractIdentity, ContractDescriptor> _items;

    public ContractCache(IEnumerable<ContractDescriptor> descriptors) =>
        _items = descriptors.ToFrozenDictionary(d => d.Identity);

    public int Count => _items.Count;

    public ContractDescriptor Get(ContractIdentity identity) =>
        _items.TryGetValue(identity, out var d)
            ? d
            : throw new KeyNotFoundException($"Contract {identity} is not loaded.");

    public bool TryGet(ContractIdentity identity, out ContractDescriptor descriptor) =>
        _items.TryGetValue(identity, out descriptor!);
}
