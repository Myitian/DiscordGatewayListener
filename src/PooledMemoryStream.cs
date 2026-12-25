using System.Buffers;

namespace DiscordGatewayListener;

sealed class PooledMemoryStream : Stream
{
    private readonly ArrayPool<byte> _pool;
    private byte[] _buffer;
    private int _length;
    private int _position;
    private bool _disposed;

    public PooledMemoryStream(byte[] buffer, int length, ArrayPool<byte> pool)
    {
        _pool = pool;
        _buffer = buffer;
        _length = length;
        _position = 0;
    }
    public PooledMemoryStream(int initialCapacity = 256, ArrayPool<byte>? pool = null)
    {
        _pool = pool ?? ArrayPool<byte>.Shared;
        _buffer = _pool.Rent(initialCapacity);
        _length = 0;
        _position = 0;
    }

    public override bool CanRead => !_disposed;
    public override bool CanSeek => !_disposed;
    public override bool CanWrite => !_disposed;

    public override long Length
    {
        get
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return _length;
        }
    }
    public override long Position
    {
        get
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return _position;
        }
        set
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(value, int.MaxValue);
            _position = (int)value;
        }
    }
    public override void Flush()
    {
    }
    public override Task FlushAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }
    public override int Read(byte[] buffer, int offset, int count)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ValidateBufferArguments(buffer, offset, count);
        return Read(buffer.AsSpan(offset, count));
    }
    public override int Read(Span<byte> destination)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        int available = _length - _position;
        if (available <= 0)
            return 0;
        int bytesToRead = Math.Min(destination.Length, available);
        _buffer.AsSpan(_position, bytesToRead).CopyTo(destination);
        _position += bytesToRead;
        return bytesToRead;
    }
    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled<int>(cancellationToken);
        try
        {
            return Task.FromResult(Read(buffer, offset, count));
        }
#pragma warning disable CA1031 // Need to wrap all exceptions into a Task
        catch (Exception ex)
#pragma warning restore CA1031
        {
            return Task.FromException<int>(ex);
        }
    }
    public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled<int>(cancellationToken);
        try
        {
            return ValueTask.FromResult(Read(buffer.Span));
        }
#pragma warning disable CA1031 // Need to wrap all exceptions into a Task
        catch (Exception ex)
#pragma warning restore CA1031
        {
            return ValueTask.FromException<int>(ex);
        }
    }
    public override int ReadByte()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        int available = _length - _position;
        if (available <= 0)
            return -1;
        return _buffer[_position++];
    }
    public override void Write(byte[] buffer, int offset, int count)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ValidateBufferArguments(buffer, offset, count);
        Write(buffer.AsSpan(offset, count));
    }
    public override void Write(ReadOnlySpan<byte> source)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        EnsureCapacity(_position + source.Length);
        source.CopyTo(_buffer.AsSpan(_position));
        _position += source.Length;
        if (_position > _length)
            _length = _position;
    }
    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);
        try
        {
            Write(buffer, offset, count);
            return Task.CompletedTask;
        }
#pragma warning disable CA1031 // Need to wrap all exceptions into a Task
        catch (Exception ex)
#pragma warning restore CA1031
        {
            return Task.FromException(ex);
        }
    }
    public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled(cancellationToken);
        try
        {
            Write(buffer.Span);
            return ValueTask.CompletedTask;
        }
#pragma warning disable CA1031 // Need to wrap all exceptions into a Task
        catch (Exception ex)
#pragma warning restore CA1031
        {
            return ValueTask.FromException(ex);
        }
    }
    public override void WriteByte(byte value)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        EnsureCapacity(_position + 1);
        _buffer[_position++] = value;
        if (_position > _length)
            _length = _position;
    }
    public override long Seek(long offset, SeekOrigin origin)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        long newPosition = origin switch
        {
            SeekOrigin.Begin => offset,
            SeekOrigin.Current => _position + offset,
            SeekOrigin.End => _length + offset,
            _ => throw new ArgumentOutOfRangeException(nameof(origin))
        };
        if (newPosition is < 0 or > int.MaxValue)
            throw new IOException("Invalid seek operation.");
        return _position = (int)newPosition;
    }
    public override void SetLength(long value)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (value < 0 || value > int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(value));
        int newLength = (int)value;
        EnsureCapacity(newLength);
        _length = newLength;
        if (_position > _length)
            _position = _length;
    }
    public byte[] ToArray()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return _buffer[.._length]; // slice on array will make a copy
    }
    public Memory<byte> GetBuffer()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return _buffer.AsMemory(0, _length);
    }
    public void EnsureCapacity(int required)
    {
        if (required <= _buffer.Length)
            return;
        int newCapacity = Math.Max(required, _buffer.Length * 2);
        byte[] newBuffer = _pool.Rent(newCapacity);
        _buffer.CopyTo(newBuffer);
        _pool.Return(_buffer);
        _buffer = newBuffer;
    }
    protected override void Dispose(bool disposing)
    {
        if (!_disposed)
        {
            if (disposing)
                _pool.Return(_buffer);
            _buffer = [];
            _length = 0;
            _position = 0;
            _disposed = true;
            base.Dispose(disposing);
        }
    }
}