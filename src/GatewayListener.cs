using System.Buffers;
using System.Diagnostics;
using System.Net.WebSockets;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;

namespace DiscordGatewayListener;

sealed class GatewayListener : IDisposable
{
    private static ReadOnlySpan<byte> Z_SYNC_FLUSH => [0x00, 0x00, 0xFF, 0xFF];

    private readonly SemaphoreSlim _wsLock = new(1, 1);
    private readonly CancellationTokenSource _cts = new();
    private ClientWebSocket? _ws;
    private Task? _msgRecv;
    private Task? _msgSend;
    private ulong _lastSeq = ulong.MaxValue;
    private long _latency = -1;
    private long _currentHeartbeat = -1;
    private bool _disposed;

    public Uri WebSocketUrl { get; }
    public TransportCompression Compression { get; }
    public long RawLatencyUnits => Interlocked.Read(ref _latency);
    public double LatencyMilliseconds => Interlocked.Read(ref _latency) is long latency and not -1 ?
        (double)(latency * 500) / Stopwatch.Frequency :
        double.NaN;
    public TimeSpan? Latency => Interlocked.Read(ref _latency) is long latency and not -1 ?
        TimeSpan.FromSeconds((double)latency / (Stopwatch.Frequency * 2)) :
        null;
    public event Action<GatewayListener, ReadOnlySpan<byte>, ulong, string>? DispatchEventReceived;
    public event Action<GatewayListener, bool>? InvalidSessionEventReceived;
    public event Action<GatewayListener, ReadOnlySpan<byte>>? ReconnectEventReceived;
    public event Action<GatewayListener, int, ReadOnlySpan<byte>>? GatewayCloseEventReceived;
    public event Action<GatewayListener>? HeartbeatReceived;
    public event Action<GatewayListener>? Closing;

    public GatewayListener(Uri url, int version = 10, TransportCompression compression = TransportCompression.None)
    {
        ArgumentNullException.ThrowIfNull(url);
        if (!Enum.IsDefined(compression))
            throw new ArgumentOutOfRangeException(nameof(compression));
        if (url.Scheme is not ("ws" or "wss"))
            throw new ArgumentException("Expected websocket URL", nameof(url));
        UriBuilder builder = new(url);
        DefaultInterpolatedStringHandler sb = new(0, 0, null, stackalloc char[40]);
        sb.AppendLiteral("?v=");
        sb.AppendFormatted(version);
        sb.AppendLiteral("&encoding=json");
        switch (compression)
        {
            case TransportCompression.ZlibStream:
                sb.AppendLiteral("&compress=zlib-stream");
                break;
            case TransportCompression.ZstdStream:
                sb.AppendLiteral("&compress=zstd-stream");
                break;
        }
        builder.Query = sb.ToStringAndClear();
        WebSocketUrl = builder.Uri;
        Compression = compression;
    }

    public static async ValueTask<GatewayListener> ConnectAsync(
        ClientWebSocket ws,
        Uri url,
        int version = 10,
        TransportCompression compression = TransportCompression.None,
        CancellationToken cancellation = default)
    {
        cancellation.ThrowIfCancellationRequested();
        GatewayListener listener = new(url, version, compression);
        await listener.ConnectAsync(ws, cancellation)
            .ConfigureAwait(false);
        return listener;
    }
    private async ValueTask ConnectAsync(ClientWebSocket ws, CancellationToken cancellation = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        await _wsLock.WaitAsync(cancellation)
            .ConfigureAwait(false);
        try
        {
            if (_ws is not null)
                throw new InvalidOperationException("Already started");
            await ws.ConnectAsync(WebSocketUrl, cancellation)
                .ConfigureAwait(false);
            _ws = ws;
        }
        finally
        {
            _wsLock.Release();
        }
    }
    private async ValueTask HandleClose()
    {
        await _wsLock.WaitAsync()
            .ConfigureAwait(false);
        try
        {
            if (_ws is { State: WebSocketState.CloseReceived })
            {
                try
                {
                    try
                    {
                        Closing?.Invoke(this);
                    }
                    catch
                    {
                    }
                    using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(5));
                    await _ws.CloseOutputAsync(
                        _ws.CloseStatus ?? WebSocketCloseStatus.NormalClosure,
                        _ws.CloseStatusDescription,
                        timeout.Token)
                        .ConfigureAwait(false);
                }
                catch
                {
                    _ws.Abort();
                }
            }
        }
        finally
        {
            _wsLock.Release();
        }
    }
    private async Task MessageReceiver(JsonElement identify)
    {
        try
        {
            await Task.Yield();
            if (_ws is not ClientWebSocket ws)
                throw new InvalidOperationException("WebSocket is not connected");
            using PooledArray<byte> recvBuffer = new(4096);
            using PooledArray<byte> decompBuffer = new(4096);
            using PooledMemoryStream ms = new();
            DecompressorWrapper? decompressor = Compression is TransportCompression.None ?
                null :
                DecompressorWrapper.Create(Compression);
            bool singleSegment = true;
            int remaining = 0;
            while (!_cts.IsCancellationRequested)
            {
                ValueWebSocketReceiveResult result = await ws.ReceiveAsync(recvBuffer.AsMemory(remaining), default)
                    .ConfigureAwait(false);
                if (result.MessageType is WebSocketMessageType.Close)
                {
                    await HandleClose().ConfigureAwait(false);
                    return;
                }
                ReadOnlyMemory<byte> recvMemory = recvBuffer.AsMemory(0, remaining + result.Count);
                bool isComplete = result.EndOfMessage
                    & (Compression is not TransportCompression.ZlibStream || recvMemory.Span.EndsWith(Z_SYNC_FLUSH));
                if (!isComplete)
                    singleSegment = false;
                ReadOnlyMemory<byte> payload = default;
                if (decompressor is null)
                {
                    if (singleSegment)
                        payload = recvMemory;
                    else
                        ms.Write(recvMemory.Span);
                }
                else
                {
                    ReadOnlySpan<byte> remainingSpan = recvMemory.Span;
                    bool done;
                    do
                    {
                        if (!Decompress(
                            decompressor,
                            remainingSpan,
                            decompBuffer.AsSpan(),
                            out int bytesConsumed,
                            out int bytesWritten,
                            out done))
                            throw new InvalidDataException("Failed to decompress data");
                        ms.Write(decompBuffer.AsSpan(0, bytesWritten));
                        remainingSpan = remainingSpan[bytesConsumed..];
                    }
                    while (!done);
                    if (remainingSpan.IsEmpty)
                        remaining = 0;
                    else if (isComplete)
                        throw new InvalidDataException("Received extra data after decompression");
                    else
                    {
                        remainingSpan.CopyTo(recvBuffer.AsSpan());
                        remaining = remainingSpan.Length;
                    }
                }
                if (isComplete)
                {
                    if (payload.IsEmpty)
                        payload = ms.GetBuffer();
                    int? operation = null;
                    ReadOnlyMemory<byte> data = default;
                    ulong? sequence = null;
                    string? eventName = null;
                    try
                    {
                        Utf8JsonReader reader = new(payload.Span);
                        ReadOrThrow(ref reader);
                        if (reader.TokenType is not JsonTokenType.StartObject)
                            throw new JsonException("Expected start of JSON object");
                        while (reader.Read() && reader.TokenType is not JsonTokenType.EndObject)
                        {
                            Debug.Assert(reader.TokenType is JsonTokenType.PropertyName);
                            if (reader.ValueTextEquals("op"u8))
                            {
                                ReadOrThrow(ref reader);
                                operation = reader.GetInt32();
                            }
                            else if (reader.ValueTextEquals("d"u8))
                            {
                                ReadOrThrow(ref reader);
                                int start = (int)reader.TokenStartIndex;
                                reader.Skip();
                                int end = (int)reader.BytesConsumed;
                                data = payload[start..end];
                            }
                            else if (reader.ValueTextEquals("s"u8))
                            {
                                ReadOrThrow(ref reader);
                                sequence = reader.TokenType switch
                                {
                                    JsonTokenType.Null => null,
                                    JsonTokenType.Number => reader.GetUInt64(),
                                    _ => throw new JsonException("Expected number or null value for 's' property"),
                                };
                            }
                            else if (reader.ValueTextEquals("t"u8))
                            {
                                ReadOrThrow(ref reader);
                                eventName = reader.GetString();
                            }
                            else
                            {
                                reader.Skip();
                            }
                        }
                        if (operation is null || data.IsEmpty)
                            throw new JsonException("Missing required fields");
                        if (operation is 0 && (sequence is null || eventName is null))
                            throw new JsonException("Missing required fields for opcode 0");
                    }
                    catch (JsonException ex)
                    {
                        // exception in JSON parsing
                        operation = null;
                    }
                    if (sequence is not null)
                        Interlocked.Exchange(ref _lastSeq, sequence.Value);
                    switch (operation)
                    {
                        case 0: // Dispatch
                            try
                            {
                                DispatchEventReceived?.Invoke(this, data.Span, sequence!.Value, eventName!);
                            }
                            catch (Exception ex)
                            {
                            }
                            break;
                        case 7: // Reconnect
                            await HandleReconnectAsync(data).ConfigureAwait(false);
                            break;
                        case 9: // Invalid Session
                            await HandleInvalidSessionAsync(data).ConfigureAwait(false);
                            break;
                        case 10: // Hello
                            HandleHello(ref identify, data);
                            break;
                        case 11: // Heartbeat ACK
                            long start = Interlocked.Exchange(ref _currentHeartbeat, -1);
                            if (start >= 0)
                                Interlocked.Exchange(ref _latency, Stopwatch.GetTimestamp() - start);
                            try
                            {
                                HeartbeatReceived?.Invoke(this);
                            }
                            catch (Exception ex)
                            {
                            }
                            break;

                        case 1: // Heartbeat
                        case 2: // Identify
                        case 3: // Presence Update
                        case 4: // Voice State Update
                        case 6: // Resume
                        case 8: // Request Guild Members
                        case 31: // Request Soundboard Sounds
                        case 43: // Request Channel Info
                                 // should not be received from the gateway, ignore
                            break;

                        case >= 1000: // Gateway Close
                            await HandleGatewayCloseAsync(operation.Value, data).ConfigureAwait(false);
                            break;

                        case null:
                            // failed to parse JSON, ignore
                            break;

                        default:
                            // unknown opcode, ignore
                            break;
                    }
                    ms.SetLength(0);
                    singleSegment = true;
                }
            }
        }
        catch (Exception ex)
        {
            await CloseAsync().ConfigureAwait(false);
        }
    }
    private async ValueTask HandleReconnectAsync(ReadOnlyMemory<byte> data)
    {
        await CloseAsync().ConfigureAwait(false);
        try
        {
            ReconnectEventReceived?.Invoke(this, data.Span);
        }
        catch (Exception ex)
        {
        }
    }
    private async ValueTask HandleInvalidSessionAsync(ReadOnlyMemory<byte> data)
    {
        await CloseAsync().ConfigureAwait(false);
        Utf8JsonReader reader = new(data.Span);
        ReadOrThrow(ref reader);
        bool reconnect = reader.TokenType switch
        {
            JsonTokenType.True => true,
            JsonTokenType.False => false,
            _ => throw new JsonException("Expected boolean value for opcode 8 (Invalid Session)")
        };
        try
        {
            InvalidSessionEventReceived?.Invoke(this, reconnect);
        }
        catch (Exception ex)
        {
        }
    }
    private async ValueTask HandleGatewayCloseAsync(int operation, ReadOnlyMemory<byte> data)
    {
        await CloseAsync().ConfigureAwait(false);
        try
        {
            GatewayCloseEventReceived?.Invoke(this, operation, data.Span);
        }
        catch (Exception ex)
        {
        }
    }
    private void HandleHello(ref JsonElement identify, ReadOnlyMemory<byte> data)
    {
        int? heartbeatInterval = null;
        Utf8JsonReader reader = new(data.Span);
        ReadOrThrow(ref reader);
        if (reader.TokenType is not JsonTokenType.StartObject)
            throw new JsonException("Expected start of JSON object");
        while (reader.Read() && reader.TokenType is not JsonTokenType.EndObject)
        {
            Debug.Assert(reader.TokenType is JsonTokenType.PropertyName);
            if (reader.ValueTextEquals("heartbeat_interval"u8))
            {
                ReadOrThrow(ref reader);
                heartbeatInterval = reader.GetInt32();
            }
            else
            {
                reader.Skip();
            }
        }
        if (heartbeatInterval is null)
            throw new InvalidDataException("Missing required fields for opcode 9 (Hello), cannot initialize heartbeat");
        _msgSend ??= MessageSender(identify, heartbeatInterval.Value);
        identify = default;
    }
    private async Task MessageSender(JsonElement identify, int heartbeatInterval)
    {
        await Task.Yield();
        if (_ws is not ClientWebSocket ws)
            throw new InvalidOperationException("WebSocket is not connected");

        double delay = heartbeatInterval * Random.Shared.NextDouble();
        using PooledMemoryStream ms = new();
        using Utf8JsonWriter writer = new(ms);
        WriteIdentify(writer, identify);
        identify = default;
        await SendDataAsync(ws, ms)
            .ConfigureAwait(false);
        await Task.Delay(TimeSpan.FromMilliseconds(delay), _cts.Token)
            .ConfigureAwait(false);
        while (!_cts.IsCancellationRequested)
        {
            writer.Reset();
            ulong seq = Interlocked.Read(ref _lastSeq);
            WriteHeartbeat(writer, seq);
            Interlocked.Exchange(ref _currentHeartbeat, Stopwatch.GetTimestamp());
            await SendDataAsync(ws, ms)
                .ConfigureAwait(false);
            await Task.Delay(heartbeatInterval, _cts.Token)
                .ConfigureAwait(false);
        }
    }
    private async Task SendDataAsync(ClientWebSocket ws, PooledMemoryStream ms)
    {
        await _wsLock.WaitAsync()
            .ConfigureAwait(false);
        try
        {
            await ws.SendAsync(ms.GetBuffer()[..(int)ms.Length], WebSocketMessageType.Text, true, default)
                .ConfigureAwait(false);
        }
        finally
        {
            _wsLock.Release();
            ms.SetLength(0);
        }
    }

    public void Start(JsonElement identify)
    {
        if (identify.ValueKind is not JsonValueKind.Object)
            throw new ArgumentException("Expected JSON object", nameof(identify));
        if (identify.TryGetProperty("compress"u8, out JsonElement compressProp)
            && compressProp.ValueKind is not JsonValueKind.False)
            throw new ArgumentException("Expected 'compress' property to be false or omitted", nameof(identify));
        _msgRecv = MessageReceiver(identify);
    }
    public async ValueTask CloseAsync()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        await _wsLock.WaitAsync()
            .ConfigureAwait(false);
        try
        {
            if (_ws is not ClientWebSocket ws)
                return;
            _cts.Cancel();
            try
            {
                if (ws.State is WebSocketState.Open)
                {
                    try
                    {
                        Closing?.Invoke(this);
                    }
                    catch
                    {
                    }
                    using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(5));
                    await ws.CloseAsync(
                        WebSocketCloseStatus.NormalClosure,
                        "Client requested close",
                        timeout.Token)
                        .ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException)
            {
                ws.Abort();
            }
            catch (WebSocketException)
            {
                ws.Abort();
            }
            finally
            {
                if (_msgRecv is not null)
                {
                    try
                    {
                        await _msgRecv;
                    }
                    catch
                    {
                    }
                }
                if (_msgSend is not null)
                {
                    try
                    {
                        await _msgSend;
                    }
                    catch
                    {
                    }
                }

                ws.Dispose();
                _ws = null;
                _cts.Dispose();
                _msgRecv = null;
                _msgSend = null;
            }
        }
        finally
        {
            _wsLock.Release();
        }
    }
    public void Dispose()
    {
        if (!_disposed)
        {
            _disposed = true;
            _wsLock.Dispose();
            _cts.Dispose();
        }
    }

    private static bool Decompress(
          DecompressorWrapper decompressor,
          scoped ReadOnlySpan<byte> source,
          scoped Span<byte> destination,
          out int bytesConsumed,
          out int bytesWritten,
          out bool done)
    {
        OperationStatus status = decompressor.Decompress(source, destination, out bytesConsumed, out bytesWritten);
        done = status is OperationStatus.Done or OperationStatus.NeedMoreData;
        return status is not OperationStatus.InvalidData;
    }
    private static void ReadOrThrow(scoped ref Utf8JsonReader reader)
    {
        if (!reader.Read())
            throw new JsonException("Expected JSON value");
    }
    private static void WriteIdentify(Utf8JsonWriter writer, JsonElement identify)
    {
        writer.WriteStartObject();
        writer.WriteNumber("op", 2);
        writer.WritePropertyName("d");
        identify.WriteTo(writer);
        writer.WriteEndObject();
        writer.Flush();
    }
    private static void WriteHeartbeat(Utf8JsonWriter writer, ulong seq)
    {
        writer.WriteStartObject();
        writer.WriteNumber("op", 1);
        if (seq is ulong.MaxValue)
            writer.WriteNull("d");
        else
            writer.WriteNumber("d", seq);
        writer.WriteEndObject();
        writer.Flush();
    }
    public static async ValueTask<Uri> GetGatewayUrl(HttpClient client, CancellationToken cancellation = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        cancellation.ThrowIfCancellationRequested();
        using HttpResponseMessage resp = await client.GetAsync(
            "https://discord.com/api/gateway",
            HttpCompletionOption.ResponseHeadersRead,
            cancellation)
            .ConfigureAwait(false);
        resp.EnsureSuccessStatusCode();
        byte[] payload = await resp.Content.ReadAsByteArrayAsync(cancellation)
            .ConfigureAwait(false);
        Utf8JsonReader reader = new(payload);
        if (!reader.Read()
            || reader.TokenType != JsonTokenType.StartObject)
            throw new JsonException("Expected start of JSON object");
        while (reader.Read())
        {
            switch (reader.TokenType)
            {
                case JsonTokenType.PropertyName
                when reader.ValueTextEquals("url"u8):
                    if (!reader.Read()
                        || reader.TokenType != JsonTokenType.String)
                        throw new JsonException("Expected string value for 'url' property");
                    if (!Uri.TryCreate(reader.GetString(), UriKind.Absolute, out Uri? url)
                        || url.Scheme is not ("ws" or "wss"))
                        throw new JsonException("Expected valid websocket URL for 'url' property");
                    return url;
                case JsonTokenType.PropertyName:
                    reader.Skip();
                    break;
            }
        }
        throw new JsonException("Expected 'url' property in JSON object");
    }
}