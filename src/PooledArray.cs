using System.Buffers;

namespace DiscordGatewayListener;

readonly struct PooledArray<T>(int size) : IDisposable
{
    public T[] Array { get; } = ArrayPool<T>.Shared.Rent(size);
    public void Dispose()
        => ArrayPool<T>.Shared.Return(Array);
    public Span<T> AsSpan()
        => Array;
    public Span<T> AsSpan(int start)
        => Array.AsSpan(start);
    public Span<T> AsSpan(int start, int length)
        => Array.AsSpan(start, length);
    public Memory<T> AsMemory()
        => Array;
    public Memory<T> AsMemory(int start)
        => Array.AsMemory(start);
    public Memory<T> AsMemory(int start, int length)
        => Array.AsMemory(start, length);
}