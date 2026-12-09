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

    private ContractCache(FrozenDictionary<ContractIdentity, ContractDescriptor> items) => _items = items;

    /// <summary>A new snapshot with <paramref name="descriptor"/> added. This snapshot is not changed.</summary>
    public ContractCache With(ContractDescriptor descriptor) =>
        new(_items.Append(new(descriptor.Identity, descriptor)).ToFrozenDictionary());

    public int Count => _items.Count;

    public ContractDescriptor Get(ContractIdentity identity) =>
        _items.TryGetValue(identity, out var d)
            ? d
            : throw new KeyNotFoundException($"Contract {identity} is not loaded.");

    public bool TryGet(ContractIdentity identity, out ContractDescriptor descriptor) =>
        _items.TryGetValue(identity, out descriptor!);
}
