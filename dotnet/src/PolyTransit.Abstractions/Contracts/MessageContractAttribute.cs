namespace PolyTransit.Contracts;

/// <summary>
/// .NET SDK metadata linking a C# type to a canonical contract. Never part of the wire protocol.
/// </summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, AllowMultiple = false, Inherited = false)]
public sealed class MessageContractAttribute : Attribute
{
    public MessageContractAttribute(string name)
    {
        Name = name;
    }

    public string Name { get; }

    public required string Version { get; init; }
}
