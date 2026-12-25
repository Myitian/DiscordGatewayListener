using System.Buffers;
using System.IO.Compression;

namespace DiscordGatewayListener;

abstract class DecompressorWrapper : IDisposable
{
    public abstract OperationStatus Decompress(scoped ReadOnlySpan<byte> source, scoped Span<byte> destination, out int bytesConsumed, out int bytesWritten);
    public abstract void Dispose();
    public static DecompressorWrapper Create(TransportCompression compression)
    {
        return compression switch
        {
            TransportCompression.None => NoneDecompressorWrapper.Instance,
            TransportCompression.ZlibStream => new DeflateDecompressorWrapper(),
            TransportCompression.ZstdStream => new ZstandardDecompressorWrapper(),
            _ => throw new ArgumentOutOfRangeException(nameof(compression))
        };
    }
}
sealed class NoneDecompressorWrapper : DecompressorWrapper
{
    public static NoneDecompressorWrapper Instance { get; } = new();
    public override OperationStatus Decompress(scoped ReadOnlySpan<byte> source, scoped Span<byte> destination, out int bytesConsumed, out int bytesWritten)
    {
        int toWrite = Math.Min(source.Length, destination.Length);
        source[..toWrite].CopyTo(destination);
        bytesConsumed = toWrite;
        bytesWritten = toWrite;
        return source.Length == toWrite ? OperationStatus.Done : OperationStatus.DestinationTooSmall;
    }
    public override void Dispose()
    {
    }
}
sealed class DeflateDecompressorWrapper : DecompressorWrapper
{
    private readonly DeflateDecoder _decoder = new();
    public override OperationStatus Decompress(scoped ReadOnlySpan<byte> source, scoped Span<byte> destination, out int bytesConsumed, out int bytesWritten)
    {
        return _decoder.Decompress(source, destination, out bytesConsumed, out bytesWritten);
    }
    public override void Dispose()
    {
        _decoder.Dispose();
    }
}
sealed class ZstandardDecompressorWrapper : DecompressorWrapper
{
    private readonly ZstandardDecoder _decoder = new();
    public override OperationStatus Decompress(scoped ReadOnlySpan<byte> source, scoped Span<byte> destination, out int bytesConsumed, out int bytesWritten)
    {
        return _decoder.Decompress(source, destination, out bytesConsumed, out bytesWritten);
    }
    public override void Dispose()
    {
        _decoder.Dispose();
    }
}