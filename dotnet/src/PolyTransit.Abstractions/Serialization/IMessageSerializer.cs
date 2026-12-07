namespace PolyTransit.Serialization;

public interface IMessageSerializer
{
    ReadOnlyMemory<byte> Serialize<T>(T value);
    T Deserialize<T>(ReadOnlyMemory<byte> data);
}
