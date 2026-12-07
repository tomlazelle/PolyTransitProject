using System.Reflection;

namespace PolyTransit.Contracts;

public static class ContractMetadata
{
    /// <summary>Resolves the contract identity declared on <paramref name="type"/>.</summary>
    /// <exception cref="InvalidOperationException">Type lacks <see cref="MessageContractAttribute"/>.</exception>
    public static ContractIdentity GetIdentity(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        var attr = type.GetCustomAttribute<MessageContractAttribute>(inherit: false)
            ?? throw new InvalidOperationException(
                $"Message type '{type.FullName}' has no [MessageContract] attribute.");
        try
        {
            return new ContractIdentity(attr.Name, attr.Version);
        }
        catch (ArgumentException ex)
        {
            throw new InvalidOperationException(
                $"Message type '{type.FullName}' declares an invalid contract: {ex.Message}", ex);
        }
    }

    public static ContractIdentity GetIdentity<T>() => GetIdentity(typeof(T));
}
