using System.Collections.Frozen;
using System.Net;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using static System.Runtime.InteropServices.JavaScript.JSType;

namespace DiscordGatewayListener;

static class Program
{
    static async Task Main(string[] args)
    {
        Console.OutputEncoding = Console.InputEncoding = Encoding.UTF8;
        if (args is not [string token, ..])
        {
            Console.WriteLine("Usage: DiscordGatewayListener <token>");
            return;
        }
        GatewayIntent intent = GatewayIntent.None
            | GetPossibleIntentByEventName("MESSAGE_CREATE")
            | GetPossibleIntentByEventName("MESSAGE_REACTION_ADD")
            | GetPossibleIntentByEventName("TYPING_START");
        JsonDocument i = JsonDocument.Parse($$"""
            {
              "token": "{{token}}",
              "large_threshold": 250,
              "capabilities": {{(int)intent}},
              "intents": {{(int)intent}},
              "properties": {
                "os": "Windows",
                "browser": "Firefox",
                "system_locale": "zh-CN"
              }
            }
            """);
        using HttpClient client = new();
        using ClientWebSocket ws = new();
        ws.Options.Proxy = WebRequest.DefaultWebProxy;
        Uri uri = await GatewayListener.GetGatewayUrl(client);
        using ManualResetEventSlim ev = new(false);
        using GatewayListener listener = await GatewayListener.ConnectAsync(ws, uri, compression: TransportCompression.ZstdStream);
        Console.CancelKeyPress += async (s, e) =>
        {
            e.Cancel = true;
            await listener.CloseAsync();
        };
        listener.DispatchEventReceived += Listener_OnDispatchEvent;
        listener.GatewayCloseEventReceived += Listener_OnGatewayCloseEvent;
        listener.InvalidSessionEventReceived += Listener_OnInvalidSessionEvent;
        listener.ReconnectEventReceived += Listener_OnReconnectEvent;
        listener.HeartbeatReceived += Listener_OnHeartbeat;
        listener.Closing += (sender) =>
        {
            Console.ForegroundColor = ConsoleColor.Yellow;
            Console.WriteLine("Closing...");
            Console.ResetColor();
            ev.Set();
        };
        listener.Start(i.RootElement);
        ev.Wait();
        Console.WriteLine();
    }

    private static void Listener_OnReconnectEvent(GatewayListener listener, ReadOnlySpan<byte> data)
    {
        Console.ForegroundColor = ConsoleColor.Red;
        Console.WriteLine($"[{DateTime.Now:O}] ReconnectEvent Received");
        Console.ResetColor();
        Console.WriteLine(Encoding.UTF8.GetString(data));
    }
    private static void Listener_OnInvalidSessionEvent(GatewayListener listener, bool resume)
    {
        Console.ForegroundColor = ConsoleColor.Red;
        Console.WriteLine($"[{DateTime.Now:O}] InvalidSessionEvent Received");
        Console.ResetColor();
        Console.WriteLine(resume);
    }
    private static void Listener_OnGatewayCloseEvent(GatewayListener listener, int op, ReadOnlySpan<byte> data)
    {
        Console.ForegroundColor = ConsoleColor.Red;
        Console.WriteLine($"[{DateTime.Now:O}] OnGatewayCloseEvent Received");
        Console.WriteLine(op);
        Console.ResetColor();
        Console.WriteLine(Encoding.UTF8.GetString(data));
    }
    private static void Listener_OnDispatchEvent(GatewayListener listener, ReadOnlySpan<byte> data, ulong seq, string name)
    {
        Console.ForegroundColor = ConsoleColor.Green;
        Console.WriteLine($"[{DateTime.Now:O}] DispatchEvent Received");
        Console.ForegroundColor = ConsoleColor.Blue;
        Console.WriteLine(seq);
        Console.ForegroundColor = ConsoleColor.Cyan;
        Console.WriteLine(name);
        Console.ResetColor();
        Console.WriteLine(Encoding.UTF8.GetString(data));
    }
    private static void Listener_OnHeartbeat(GatewayListener listener)
    {
        Console.ForegroundColor = ConsoleColor.Yellow;
        Console.WriteLine($"[{DateTime.Now:O}] Heartbeat ACK");
        Console.ResetColor();
        Console.WriteLine($"Latency: {listener.LatencyMilliseconds}ms");
    }

    public static GatewayIntent GetPossibleIntentByEventName(string eventName)
    {
        if (IntentMapping.TryGetValue(eventName, out GatewayIntent intent))
            return intent;
        return GatewayIntent.None;
    }
    public static FrozenDictionary<string, GatewayIntent> IntentMapping = new Dictionary<string, GatewayIntent>(
        StringComparer.OrdinalIgnoreCase)
    {
        ["GUILD_CREATE"] = GatewayIntent.Guilds,
        ["GUILD_UPDATE"] = GatewayIntent.Guilds,
        ["GUILD_DELETE"] = GatewayIntent.Guilds,
        ["GUILD_ROLE_CREATE"] = GatewayIntent.Guilds,
        ["GUILD_ROLE_UPDATE"] = GatewayIntent.Guilds,
        ["GUILD_ROLE_DELETE"] = GatewayIntent.Guilds,
        ["CHANNEL_CREATE"] = GatewayIntent.Guilds,
        ["CHANNEL_UPDATE"] = GatewayIntent.Guilds,
        ["CHANNEL_DELETE"] = GatewayIntent.Guilds,
        ["CHANNEL_PINS_UPDATE"] = GatewayIntent.Guilds | GatewayIntent.DirectMessages,
        ["THREAD_CREATE"] = GatewayIntent.Guilds,
        ["THREAD_UPDATE"] = GatewayIntent.Guilds,
        ["THREAD_DELETE"] = GatewayIntent.Guilds,
        ["THREAD_LIST_SYNC"] = GatewayIntent.Guilds,
        ["THREAD_MEMBER_UPDATE"] = GatewayIntent.Guilds,
        ["THREAD_MEMBERS_UPDATE"] = GatewayIntent.Guilds | GatewayIntent.GuildMembers,
        ["STAGE_INSTANCE_CREATE"] = GatewayIntent.Guilds,
        ["STAGE_INSTANCE_UPDATE"] = GatewayIntent.Guilds,
        ["STAGE_INSTANCE_DELETE"] = GatewayIntent.Guilds,
        ["VOICE_CHANNEL_STATUS_UPDATE"] = GatewayIntent.Guilds,
        ["VOICE_CHANNEL_START_TIME_UPDATE"] = GatewayIntent.Guilds,
        ["GUILD_MEMBER_ADD"] = GatewayIntent.GuildMembers,
        ["GUILD_MEMBER_UPDATE"] = GatewayIntent.GuildMembers,
        ["GUILD_MEMBER_REMOVE"] = GatewayIntent.GuildMembers,
        ["GUILD_AUDIT_LOG_ENTRY_CREATE"] = GatewayIntent.GuildModeration,
        ["GUILD_BAN_ADD"] = GatewayIntent.GuildModeration,
        ["GUILD_BAN_REMOVE"] = GatewayIntent.GuildModeration,
        ["GUILD_EMOJIS_UPDATE"] = GatewayIntent.GuildExpressions,
        ["GUILD_STICKERS_UPDATE"] = GatewayIntent.GuildExpressions,
        ["GUILD_SOUNDBOARD_SOUND_CREATE"] = GatewayIntent.GuildExpressions,
        ["GUILD_SOUNDBOARD_SOUND_UPDATE"] = GatewayIntent.GuildExpressions,
        ["GUILD_SOUNDBOARD_SOUND_DELETE"] = GatewayIntent.GuildExpressions,
        ["GUILD_SOUNDBOARD_SOUNDS_UPDATE"] = GatewayIntent.GuildExpressions,
        ["GUILD_INTEGRATIONS_UPDATE"] = GatewayIntent.GuildIntegrations,
        ["INTEGRATION_CREATE"] = GatewayIntent.GuildIntegrations,
        ["INTEGRATION_UPDATE"] = GatewayIntent.GuildIntegrations,
        ["INTEGRATION_DELETE"] = GatewayIntent.GuildIntegrations,
        ["WEBHOOKS_UPDATE"] = GatewayIntent.GuildWebhooks,
        ["INVITE_CREATE"] = GatewayIntent.GuildInvites,
        ["INVITE_DELETE"] = GatewayIntent.GuildInvites,
        ["VOICE_CHANNEL_EFFECT_SEND"] = GatewayIntent.GuildVoiceStates,
        ["VOICE_STATE_UPDATE"] = GatewayIntent.GuildVoiceStates,
        ["RESENCE_UPDATE"] = GatewayIntent.GuildPresences,
        ["MESSAGE_CREATE"] = GatewayIntent.GuildMessages | GatewayIntent.DirectMessages,
        ["MESSAGE_UPDATE"] = GatewayIntent.GuildMessages | GatewayIntent.DirectMessages,
        ["MESSAGE_DELETE"] = GatewayIntent.GuildMessages | GatewayIntent.DirectMessages,
        ["MESSAGE_DELETE_BULK"] = GatewayIntent.GuildMessages,
        ["MESSAGE_REACTION_ADD"] = GatewayIntent.GuildMessageReactions | GatewayIntent.DirectMessageReactions,
        ["MESSAGE_REACTION_REMOVE"] = GatewayIntent.GuildMessageReactions | GatewayIntent.DirectMessageReactions,
        ["MESSAGE_REACTION_REMOVE_ALL"] = GatewayIntent.GuildMessageReactions | GatewayIntent.DirectMessageReactions,
        ["MESSAGE_REACTION_REMOVE_EMOJI"] = GatewayIntent.GuildMessageReactions | GatewayIntent.DirectMessageReactions,
        ["TYPING_START"] = GatewayIntent.GuildMessageTyping | GatewayIntent.DirectMessageTyping,
        ["GUILD_SCHEDULED_EVENT_CREATE"] = GatewayIntent.GuildScheduledEvents,
        ["GUILD_SCHEDULED_EVENT_UPDATE"] = GatewayIntent.GuildScheduledEvents,
        ["GUILD_SCHEDULED_EVENT_DELETE"] = GatewayIntent.GuildScheduledEvents,
        ["GUILD_SCHEDULED_EVENT_USER_ADD"] = GatewayIntent.GuildScheduledEvents,
        ["GUILD_SCHEDULED_EVENT_USER_REMOVE"] = GatewayIntent.GuildScheduledEvents,
        ["AUTO_MODERATION_RULE_CREATE"] = GatewayIntent.AutoModerationConfiguration,
        ["AUTO_MODERATION_RULE_UPDATE"] = GatewayIntent.AutoModerationConfiguration,
        ["AUTO_MODERATION_RULE_DELETE"] = GatewayIntent.AutoModerationConfiguration,
        ["AUTO_MODERATION_ACTION_EXECUTION"] = GatewayIntent.AutoModerationExecution,
        ["MESSAGE_POLL_VOTE_ADD"] = GatewayIntent.GuildMessagePolls | GatewayIntent.DirectMessagePolls,
        ["MESSAGE_POLL_VOTE_REMOVE"] = GatewayIntent.GuildMessagePolls | GatewayIntent.DirectMessagePolls,
    }.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);
}