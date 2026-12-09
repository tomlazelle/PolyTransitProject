using PolyTransit.ContractRegistry.Client.Models;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Client.Http;

public interface IContractRegistryClient
{
    /// <summary>Returns the contract, or null if the registry has no such contract.</summary>
    /// <exception cref="ContractRegistryException">Registry unreachable, errored, or returned malformed data.</exception>
    Task<RegistryContract?> GetContractAsync(ContractIdentity identity, CancellationToken cancellationToken);
}

public class ContractRegistryException : Exception
{
    public ContractRegistryException(string message, Exception? inner = null) : base(message, inner) { }
}

/// <summary>The registry could not be reached or answered with a server error.</summary>
public sealed class ContractRegistryUnavailableException : ContractRegistryException
{
    public ContractRegistryUnavailableException(string message, Exception? inner = null) : base(message, inner) { }
}

/// <summary>The registry answered, but the body is not a well-formed contract.</summary>
public sealed class MalformedContractException : ContractRegistryException
{
    public MalformedContractException(string message, Exception? inner = null) : base(message, inner) { }
}

/// <summary>The registry rejected the credentials (401) or the caller may not read the contract (403). Not retried at startup.</summary>
public sealed class ContractRegistryAccessException : ContractRegistryException
{
    public ContractRegistryAccessException(string message, Exception? inner = null) : base(message, inner) { }
}
