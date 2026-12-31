using System.Security.Cryptography;
using System.Text;

namespace PolyTransit.Dashboard.Audit;

/// <summary>
/// AES-256-GCM for the one piece of message content the audit log keeps (a repair diff). Each value has its own random nonce and is bound to the record and key id it belongs to,
/// so a ciphertext copied to another record does not decrypt. Several keys may be configured so old records stay readable after the current key changes; the key id is stored with the value.
/// Layout: nonce (12) | tag (16) | ciphertext.
/// </summary>
public sealed class AuditCipher
{
    public const int KeyBytes = 32;
    private const int NonceBytes = 12;
    private const int TagBytes = 16;

    private readonly IReadOnlyDictionary<string, byte[]> _keys;

    public string CurrentKeyId { get; }

    public AuditCipher(IReadOnlyDictionary<string, byte[]> keys, string currentKeyId)
    {
        if (!keys.TryGetValue(currentKeyId, out _)) throw new ArgumentException("The current key id is not among the keys.", nameof(currentKeyId));
        foreach (var key in keys.Values) if (key.Length != KeyBytes) throw new ArgumentException($"Every audit key must be {KeyBytes} bytes.", nameof(keys));
        _keys = keys;
        CurrentKeyId = currentKeyId;
    }

    public byte[] Encrypt(string plaintext, Guid recordId)
    {
        var data = Encoding.UTF8.GetBytes(plaintext);
        var output = new byte[NonceBytes + TagBytes + data.Length];
        var nonce = output.AsSpan(0, NonceBytes);
        RandomNumberGenerator.Fill(nonce);
        using var gcm = new AesGcm(_keys[CurrentKeyId], TagBytes);
        gcm.Encrypt(nonce, data, output.AsSpan(NonceBytes + TagBytes), output.AsSpan(NonceBytes, TagBytes), Associated(recordId, CurrentKeyId));
        return output;
    }

    /// <summary>The plaintext, or null when no key with this id is configured. A value that was altered or belongs to another record throws <see cref="CryptographicException"/>.</summary>
    public string? Decrypt(byte[] stored, string keyId, Guid recordId)
    {
        if (!_keys.TryGetValue(keyId, out var key)) return null;
        if (stored.Length < NonceBytes + TagBytes) throw new CryptographicException("The stored value is too short.");
        var plain = new byte[stored.Length - NonceBytes - TagBytes];
        using var gcm = new AesGcm(key, TagBytes);
        gcm.Decrypt(stored.AsSpan(0, NonceBytes), stored.AsSpan(NonceBytes + TagBytes), stored.AsSpan(NonceBytes, TagBytes), plain, Associated(recordId, keyId));
        return Encoding.UTF8.GetString(plain);
    }

    private static byte[] Associated(Guid recordId, string keyId) => [.. recordId.ToByteArray(), .. Encoding.UTF8.GetBytes(keyId)];
}

public static class AuditHash
{
    /// <summary>The SHA-256 of message bytes as lower-case hex: how a repair is recorded without keeping the content.</summary>
    public static string Sha256Hex(ReadOnlySpan<byte> content) => Convert.ToHexStringLower(SHA256.HashData(content));
}
