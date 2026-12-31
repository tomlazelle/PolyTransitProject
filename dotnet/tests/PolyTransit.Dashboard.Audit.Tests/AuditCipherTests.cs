using System.Security.Cryptography;
using PolyTransit.Dashboard.Audit;

namespace PolyTransit.Dashboard.Audit.Tests;

public class AuditCipherTests
{
    [Fact]
    public void A_value_round_trips_and_each_encryption_is_different()
    {
        var cipher = AuditFixture.CipherA();
        var id = Guid.NewGuid();
        var one = cipher.Encrypt("héllo wörld", id);
        Assert.NotEqual(one, cipher.Encrypt("héllo wörld", id));
        Assert.Equal("héllo wörld", cipher.Decrypt(one, "a", id));
    }

    [Fact]
    public void A_value_is_bound_to_its_record_and_its_key_id_and_cannot_be_altered()
    {
        var cipher = AuditFixture.CipherA();
        var id = Guid.NewGuid();
        var data = cipher.Encrypt("secret", id);
        Assert.ThrowsAny<CryptographicException>(() => cipher.Decrypt(data, "a", Guid.NewGuid()));
        var altered = (byte[])data.Clone();
        altered[^1] ^= 1;
        Assert.ThrowsAny<CryptographicException>(() => cipher.Decrypt(altered, "a", id));
        Assert.Throws<CryptographicException>(() => cipher.Decrypt([1, 2, 3], "a", id));
        Assert.Null(cipher.Decrypt(data, "unknown-key", id));
    }

    [Fact]
    public void Keys_must_be_thirty_two_bytes_and_the_current_one_must_exist()
    {
        Assert.Throws<ArgumentException>(() => new AuditCipher(new Dictionary<string, byte[]> { ["a"] = new byte[16] }, "a"));
        Assert.Throws<ArgumentException>(() => new AuditCipher(new Dictionary<string, byte[]> { ["a"] = AuditFixture.KeyA }, "missing"));
    }
}
