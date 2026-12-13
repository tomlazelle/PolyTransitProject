using PolyTransit.ContractRegistry.Api.Persistence;

namespace PolyTransit.ContractRegistry.Tests;

public class InMemoryRepositoryTests : RepositoryContract
{
    private readonly InMemoryContractRepository _repo = new(); // one store: "another instance" of a memory store is the same store

    protected override IContractRepository NewRepository() => _repo;
}
