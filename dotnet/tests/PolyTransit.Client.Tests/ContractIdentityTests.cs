using PolyTransit.Contracts;

namespace PolyTransit.Client.Tests;

public class ContractIdentityTests
{
    [Fact]
    public void ToString_and_Parse_roundtrip()
    {
        var id = new ContractIdentity("orders.order-submitted", "1.0");
        Assert.Equal("orders.order-submitted:1.0", id.ToString());
        Assert.Equal(id, ContractIdentity.Parse("orders.order-submitted:1.0"));
    }

    [Fact]
    public void Equality_is_by_value() =>
        Assert.Equal(new ContractIdentity("a.b", "1.0"), new ContractIdentity("a.b", "1.0"));

    [Theory]
    [InlineData("", "1.0")]
    [InlineData("orders.order-submitted", "")]
    [InlineData("Orders.Submitted", "1.0")]
    [InlineData("orders", "1.0")]
    [InlineData("orders.order-submitted", "v1")]
    public void Invalid_parts_are_rejected(string name, string version) =>
        Assert.Throws<ArgumentException>(() => new ContractIdentity(name, version));

    [Theory]
    [InlineData("orders.order-submitted")]
    [InlineData("orders.order-submitted:")]
    [InlineData(":1.0")]
    [InlineData(null)]
    public void TryParse_rejects_malformed(string? value) =>
        Assert.False(ContractIdentity.TryParse(value, out _));

    [Fact]
    public void Metadata_discovers_identity() =>
        Assert.Equal(new ContractIdentity("orders.order-submitted", "1.0"),
            ContractMetadata.GetIdentity<OrderSubmitted>());

    [Fact]
    public void Metadata_missing_attribute_fails_with_type_name()
    {
        var ex = Assert.Throws<InvalidOperationException>(() => ContractMetadata.GetIdentity<NoContract>());
        Assert.Contains(nameof(NoContract), ex.Message);
    }

    [Fact]
    public void Metadata_invalid_declaration_fails() =>
        Assert.Throws<InvalidOperationException>(() => ContractMetadata.GetIdentity<BadContract>());

    [Fact]
    public void ValidationException_message_names_contract_and_errors()
    {
        var ex = new ContractValidationException(
            new ContractIdentity("orders.order-submitted", "1.0"), "Sample.OrderSubmitted",
            [new ValidationError("$.orderId", "expected UUID")]);
        Assert.Contains("orders.order-submitted:1.0", ex.Message);
        Assert.Contains("$.orderId - expected UUID", ex.Message);
    }
}
