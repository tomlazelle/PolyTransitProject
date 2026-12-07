using System.Text.Json;
using PolyTransit.ContractRegistry.Api.Services;

namespace PolyTransit.ContractRegistry.Tests;

public class SchemaHasherTests
{
    private static string H(string json) => SchemaHasher.Hash(JsonDocument.Parse(json).RootElement);

    [Fact]
    public void Hash_is_deterministic() => Assert.Equal(H("""{"a":1}"""), H("""{"a":1}"""));

    [Fact]
    public void Hash_ignores_whitespace_and_key_order_including_nested() =>
        Assert.Equal(H("""{"a":{"x":1,"y":[1,2]},"b":true}"""), H("""{ "b" : true, "a" : { "y":[1, 2], "x":1 } }"""));

    [Fact]
    public void Array_order_matters() => Assert.NotEqual(H("""{"a":[1,2]}"""), H("""{"a":[2,1]}"""));

    [Fact]
    public void Different_content_gives_different_hash() => Assert.NotEqual(H("""{"a":1}"""), H("""{"a":2}"""));

    [Fact]
    public void Hash_has_known_value() =>
        // sha256 of the canonical text {"a":1}
        Assert.Equal("sha256:015abd7f5cc57a2dd94b7590f04ad8084273905ee33ec5cebeae62276a97f862", H("""{ "a": 1 }"""));

    [Fact]
    public void Special_characters_are_hashed_literally_not_as_unicode_escapes()
    {
        // canonical text: {"pattern":"^a+<é$"}
        var expected = "sha256:" + Convert.ToHexStringLower(
            System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes("{\"pattern\":\"^a+<é$\"}")));
        Assert.Equal(expected, H("{ \"pattern\" : \"^a+<é$\" }"));
    }

    [Fact]
    public void Number_text_is_preserved()
    {
        Assert.NotEqual(H("""{"a":1.0}"""), H("""{"a":1}"""));
        Assert.Equal(H("""{"a":1.0}"""), H("""{ "a" : 1.0 }"""));
    }
}
