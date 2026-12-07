using PolyTransit.Client.Contracts;
using PolyTransit.Contracts;

namespace PolyTransit.Client.Tests;

public class ValidatorTests
{
    private readonly IMessageValidator _sut = JsonSchemaMessageValidator.Create(Schemas.Parse(Schemas.OrderSubmitted));

    private const string Good =
        """{"orderId":"f779d3b7-7792-4e25-b93f-90eac0658ef4","total":125.50,"submittedAt":"2026-10-02T20:30:00Z"}""";

    [Fact]
    public void Valid_payload_passes() => Assert.True(_sut.Validate(Schemas.Bytes(Good)).IsValid);

    [Fact]
    public void Missing_required_property_is_reported()
    {
        var r = _sut.Validate(Schemas.Bytes("""{"orderId":"f779d3b7-7792-4e25-b93f-90eac0658ef4","total":1}"""));
        Assert.False(r.IsValid);
        Assert.Contains(r.Errors, e => e.Message.Contains("submittedAt"));
    }

    [Fact]
    public void Format_uuid_is_asserted_and_path_is_reported()
    {
        var r = _sut.Validate(Schemas.Bytes("""{"orderId":"nope","total":1,"submittedAt":"2026-10-02T20:30:00Z"}"""));
        Assert.False(r.IsValid);
        Assert.Contains(r.Errors, e => e.Path == "$.orderId");
    }

    [Fact]
    public void Nested_failure_is_reported_once_at_the_leaf_path()
    {
        var r = _sut.Validate(Schemas.Bytes("""{"orderId":"nope","total":1,"submittedAt":"2026-10-02T20:30:00Z"}"""));
        Assert.Equal("$.orderId", Assert.Single(r.Errors).Path);
    }

    [Fact]
    public void Format_date_time_is_asserted() =>
        Assert.False(_sut.Validate(Schemas.Bytes(
            """{"orderId":"f779d3b7-7792-4e25-b93f-90eac0658ef4","total":1,"submittedAt":"yesterday"}""")).IsValid);

    [Fact]
    public void Wrong_type_is_rejected() =>
        Assert.False(_sut.Validate(Schemas.Bytes(
            """{"orderId":"f779d3b7-7792-4e25-b93f-90eac0658ef4","total":"1","submittedAt":"2026-10-02T20:30:00Z"}""")).IsValid);

    [Fact]
    public void Additional_properties_are_rejected() =>
        Assert.False(_sut.Validate(Schemas.Bytes(Good.TrimEnd('}') + ""","extra":1}""")).IsValid);

    [Fact]
    public void Malformed_json_is_invalid_not_an_exception()
    {
        var r = _sut.Validate(Schemas.Bytes("{not json"));
        Assert.False(r.IsValid);
        Assert.Equal("$", Assert.Single(r.Errors).Path);
    }

    [Theory]
    [InlineData("", "$")]
    [InlineData("/orderId", "$.orderId")]
    [InlineData("/items/0/sku", "$.items[0].sku")]
    public void Json_pointer_converts_to_path(string pointer, string expected) =>
        Assert.Equal(expected, JsonSchemaMessageValidator.ToPath(pointer));

    [Fact]
    public void Same_schema_with_same_id_can_be_compiled_repeatedly()
    {
        // Regression: the library's global registry rejects a second schema with the same $id.
        var a = JsonSchemaMessageValidator.Create(Schemas.Parse(Schemas.OrderSubmitted));
        var b = JsonSchemaMessageValidator.Create(Schemas.Parse(Schemas.OrderSubmitted));
        Assert.True(a.Validate(Schemas.Bytes(Good)).IsValid);
        Assert.True(b.Validate(Schemas.Bytes(Good)).IsValid);
    }

    [Theory]
    [InlineData("""{"type":"not-a-type"}""")]
    [InlineData("""{"$ref":"https://example.invalid/unresolvable.json"}""")]
    [InlineData("42")]
    public void Invalid_schemas_are_rejected_at_creation(string schema) =>
        Assert.Throws<InvalidContractSchemaException>(() => JsonSchemaMessageValidator.Create(Schemas.Parse(schema)));
}

public class ContractCacheTests
{
    private static readonly ContractIdentity Id = new("orders.order-submitted", "1.0");

    [Fact]
    public void Get_and_TryGet_find_loaded_contracts()
    {
        var validator = JsonSchemaMessageValidator.Create(Schemas.Parse("""{"type":"object"}"""));
        var cache = new ContractCache([new ContractDescriptor(Id, "json-schema", "2020-12", "sha256:x", validator)]);
        Assert.Same(validator, cache.Get(Id).Validator);
        Assert.True(cache.TryGet(Id, out _));
        Assert.False(cache.TryGet(new ContractIdentity("orders.other", "1.0"), out _));
        Assert.Throws<KeyNotFoundException>(() => cache.Get(new ContractIdentity("orders.other", "1.0")));
    }
}
