using System.Text;
using Microsoft.Extensions.Logging;
using MQTTnet;           // MqttClientFactory, MqttApplicationMessageBuilder, IMqttClient
using MQTTnet.Protocol;  // MqttQualityOfServiceLevel

namespace MqttDemo;

/// <summary>
/// Wraps MQTTnet v5 IMqttClient with auto-reconnect, re-subscribe, publish helpers.
///
/// MQTTnet v5 key changes vs v4:
///   MqttFactory        → MqttClientFactory (client) / MqttServerFactory (server)
///   CreateMqttClient() → returns IMqttClient  (NOT the concrete MqttClient class)
///   ManagedClient      → removed; reconnect is manual via DisconnectedAsync
///   WithCleanSession() → WithCleanStart()
///   MQTTnet.Client.*   → all types moved to root MQTTnet namespace
/// </summary>
public sealed class MqttClientService : IAsyncDisposable
{
    // IMqttClient — the interface returned by MqttClientFactory.CreateMqttClient()
    private readonly IMqttClient _client;
    private readonly MqttClientFactory _factory;
    private readonly MqttConfig _config;
    private readonly ILogger _logger;
    private volatile bool _intentionalDisconnect;

    // ── Construction ──────────────────────────────────────────────────

    public MqttClientService(MqttConfig config, ILogger<MqttClientService> logger)
    {
        _config = config;
        _logger = logger;
        _factory = new MqttClientFactory();
        _client = _factory.CreateMqttClient();   // returns IMqttClient

        _client.ConnectedAsync += OnConnectedAsync;
        _client.DisconnectedAsync += OnDisconnectedAsync;
        _client.ApplicationMessageReceivedAsync += OnMessageReceivedAsync;
    }

    // ── Public API ────────────────────────────────────────────────────

    public bool IsConnected => _client.IsConnected;

    public async Task StartAsync(CancellationToken ct = default)
    {
        _intentionalDisconnect = false;
        await ConnectWithRetryAsync(ct);
    }

    public async Task StopAsync()
    {
        _intentionalDisconnect = true;
        if (!_client.IsConnected) return;

        var opts = new MqttClientDisconnectOptionsBuilder()
            .WithReason(MqttClientDisconnectOptionsReason.NormalDisconnection)
            .Build();

        await _client.DisconnectAsync(opts);
        _logger.LogInformation("[MQTT] Disconnected gracefully");
    }

    public async Task<bool> PublishAsync(
        string topic,
        string payload,
        MqttQualityOfServiceLevel qos = MqttQualityOfServiceLevel.AtLeastOnce,
        bool retain = false,
        CancellationToken ct = default)
    {
        if (!_client.IsConnected)
        {
            _logger.LogWarning("[PUB] Not connected — dropped: {Topic}", topic);
            return false;
        }

        var message = new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(Encoding.UTF8.GetBytes(payload))
            .WithQualityOfServiceLevel(qos)
            .WithRetainFlag(retain)
            .Build();

        var result = await _client.PublishAsync(message, ct);

        _logger.LogInformation(
            "[PUB] {Ok} Topic={Topic} | QoS={Qos} | Retain={Retain} | Reason={Reason}",
            result.IsSuccess ? "OK" : "FAIL", topic, qos, retain, result.ReasonCode);

        if (result.IsSuccess)
            Console.WriteLine($"      Payload : {payload}");

        return result.IsSuccess;
    }

    // ── Private helpers ───────────────────────────────────────────────

    private async Task ConnectWithRetryAsync(CancellationToken ct = default)
    {
        var options = BuildConnectOptions();
        int attempt = 0;

        while (!ct.IsCancellationRequested)
        {
            try
            {
                attempt++;
                _logger.LogInformation(
                    "[MQTT] Connecting -> {Host}:{Port} (attempt #{N})",
                    _config.BrokerHost, _config.BrokerPort, attempt);

                await _client.ConnectAsync(options, ct);
                return;   // success: OnConnectedAsync fires
            }
            catch (OperationCanceledException) { return; }
            catch (Exception ex)
            {
                _logger.LogError("[MQTT] Connect failed: {Msg}", ex.Message);
                try { await Task.Delay(TimeSpan.FromSeconds(_config.ReconnectDelaySecs), ct); }
                catch (TaskCanceledException) { return; }
            }
        }
    }

    private async Task SubscribeToTopicsAsync()
    {
        var qos = (MqttQualityOfServiceLevel)_config.QoS;

        // v5: build subscribe options via the factory instance
        var subBuilder = _factory.CreateSubscribeOptionsBuilder();

        foreach (var topic in _config.Topics)
        {
            subBuilder.WithTopicFilter(
                _factory.CreateTopicFilterBuilder()
                        .WithTopic(topic)
                        .WithQualityOfServiceLevel(qos)
                        .Build());
        }

        var result = await _client.SubscribeAsync(subBuilder.Build(), CancellationToken.None);

        _logger.LogInformation("[MQTT] Subscribed to {Count} topic(s):", result.Items.Count);
        foreach (var item in result.Items)
            _logger.LogInformation("       -> {Topic}  ({Code})",
                item.TopicFilter.Topic, item.ResultCode);
    }

    // ── Event handlers ────────────────────────────────────────────────

    private async Task OnConnectedAsync(MqttClientConnectedEventArgs args)
    {
        _logger.LogInformation(
            "[MQTT] Connected | Code={Code} | SessionPresent={Session}",
            args.ConnectResult.ResultCode, args.ConnectResult.IsSessionPresent);

        await SubscribeToTopicsAsync();
    }

    private async Task OnDisconnectedAsync(MqttClientDisconnectedEventArgs args)
    {
        _logger.LogWarning(
            "[MQTT] Disconnected | Reason={Reason} | WasConnected={Was}",
            args.Reason, args.ClientWasConnected);

        if (args.Exception is not null)
            _logger.LogError("[MQTT] Exception: {Msg}", args.Exception.Message);

        if (_intentionalDisconnect) return;

        _logger.LogInformation("[MQTT] Auto-reconnecting in {Sec}s", _config.ReconnectDelaySecs);
        await Task.Delay(TimeSpan.FromSeconds(_config.ReconnectDelaySecs));
        await ConnectWithRetryAsync();
    }

    private Task OnMessageReceivedAsync(MqttApplicationMessageReceivedEventArgs args)
    {
        var msg = args.ApplicationMessage;
        var payload = msg.ConvertPayloadToString() ?? "(empty)";

        Console.WriteLine();
        Console.WriteLine("+-[SUB]------------------------------------------+");
        Console.WriteLine($"| Topic  : {msg.Topic}");
        Console.WriteLine($"| Payload: {payload}");
        Console.WriteLine($"| QoS    : {msg.QualityOfServiceLevel} | Retain: {msg.Retain}");
        Console.WriteLine("+------------------------------------------------+");

        return Task.CompletedTask;
    }

    // ── Build connect options ─────────────────────────────────────────

    private MqttClientOptions BuildConnectOptions()
    {
        var builder = new MqttClientOptionsBuilder()
            .WithClientId(_config.ClientId)
            .WithTcpServer(_config.BrokerHost, _config.BrokerPort)
            .WithKeepAlivePeriod(TimeSpan.FromSeconds(_config.KeepAliveSeconds))
            .WithSessionExpiryInterval(_config.SessionExpiryInterval)
            .WithCleanStart(false);    // v5 renamed: WithCleanSession -> WithCleanStart

        if (!string.IsNullOrWhiteSpace(_config.Username))
            builder = builder.WithCredentials(_config.Username, _config.Password);

        if (_config.UseTls)
            builder = builder.WithTlsOptions(o => o.UseTls());

        return builder.Build();
    }

    // ── Dispose ───────────────────────────────────────────────────────

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        _client.Dispose();
    }
}
