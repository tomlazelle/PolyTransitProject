using PolyTransit.Client.Configuration;
using PolyTransit.Client.Runtime;
using PolyTransit.Contracts;
using Microsoft.Extensions.Logging.Abstractions;

namespace PolyTransit.Client.Tests;

/// <summary>PT-512: <c>AllowUnvalidated&lt;T&gt;()</c> is the explicit opt-in to use a contract with no registered schema.</summary>
public class UnvalidatedTests
{
    private static MessagingRuntime Runtime(MessagingOptions o, FakeRegistryClient registry) =>
        new(o, registry, NullLogger<MessagingRuntime>.Instance, null, new FakeEndpointFactory());

    private static readonly ContractIdentity Id = new("orders.order-submitted", "1.0");

    [Fact]
    public async Task An_unvalidated_type_starts_with_no_registry_request_no_registry_url_and_accepts_any_payload()
    {
        var registry = new FakeRegistryClient();                       // knows no contracts at all
        var options = new MessagingOptions { ApplicationName = "app" };   // and no registry URL
        options.AddPublisher<OrderSubmitted>().AllowUnvalidated<OrderSubmitted>();
        var rt = Runtime(options, registry);

        await rt.StartAsync(default);

        Assert.Equal(MessagingRuntimeState.Ready, rt.State);
        Assert.Equal(0, registry.Calls);
        var d = rt.Contracts.Get(Id);
        Assert.Equal("", d.Hash);
        Assert.True(d.Validator.Validate(Schemas.Bytes("""{"anything":["goes",1]}""")).IsValid);
    }

    [Fact]
    public async Task A_type_that_is_not_opted_in_still_fails_startup_when_its_contract_is_missing_even_if_another_is_unvalidated()
    {
        var options = new MessagingOptions { ApplicationName = "app" };
        options.UseContractRegistry("http://registry").AddPublisher<OrderSubmitted>().AddPublisher<OrderSubmittedClone2>().AllowUnvalidated<OrderSubmittedClone2>();
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => Runtime(options, new FakeRegistryClient()).StartAsync(default));
        Assert.Contains("Required contract was not found.", ex.Message);
        Assert.Contains("orders.order-submitted:1.0", ex.Message);
    }

    [Fact]
    public async Task A_validated_type_without_a_registry_url_fails_startup_and_names_the_opt_in()
    {
        var options = new MessagingOptions { ApplicationName = "app" };
        options.AddPublisher<OrderSubmitted>();
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => Runtime(options, new FakeRegistryClient()).StartAsync(default));
        Assert.Contains("AllowUnvalidated", ex.Message);
    }

    [Fact]
    public async Task Accepted_versions_cannot_be_combined_with_unvalidated()
    {
        var options = new MessagingOptions { ApplicationName = "app" };
        options.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>().AllowUnvalidated<OrderSubmitted>().AcceptContractVersions<OrderSubmitted>("1.1");
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => Runtime(options, new FakeRegistryClient()).StartAsync(default));
        Assert.Contains("AllowUnvalidated", ex.Message);
    }
}

[MessageContract("orders.other-thing", Version = "1.0")]
public sealed record OrderSubmittedClone2(Guid OrderId);
