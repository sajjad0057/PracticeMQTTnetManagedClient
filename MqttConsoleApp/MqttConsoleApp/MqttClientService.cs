using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Protocol;

namespace MqttDemo;

/// <summary>
/// MQTTnet v5 client with:
///   • Auto-reconnect        — DisconnectedAsync retry loop
///   • Re-subscribe          — OnConnectedAsync re-subscribes all topics
///   • Bounded publish queue — messages survive disconnection, drained on reconnect
///
/// Queue flow:
///   EnqueueAsync() → Channel<QueuedMessage> → DrainQueueAsync() → broker
///                                ↑
///                     safe during disconnection
/// </summary>
public sealed class MqttClientService : IAsyncDisposable
{
    // ── Queue item ────────────────────────────────────────────────────
    private sealed record QueuedMessage(
        string Topic,
        string Payload,
        MqttQualityOfServiceLevel Qos,
        bool Retain);

    // ── Fields ────────────────────────────────────────────────────────
    private readonly IMqttClient _client;
    private readonly MqttClientFactory _factory;
    private readonly MqttConfig _config;
    private readonly ILogger _logger;

    // Bounded channel — max 500 messages; oldest dropped when full
    private readonly Channel<QueuedMessage> _publishQueue;
    private readonly int _queueCapacity;

    private CancellationTokenSource _drainCts = new();
    private Task _drainTask = Task.CompletedTask;
    private volatile bool _intentionalDisconnect;

    // ── Stats (visible in logs) ───────────────────────────────────────
    private int _enqueued;
    private int _delivered;
    private int _dropped;

    // ──────────────────────────────────────────────────────────────────
    //  CONSTRUCTION
    // ──────────────────────────────────────────────────────────────────

    public MqttClientService(MqttConfig config, ILogger<MqttClientService> logger)
    {
        _config = config;
        _logger = logger;
        _queueCapacity = config.QueueCapacity;
        _factory = new MqttClientFactory();
        _client = _factory.CreateMqttClient();

        // Bounded channel — protects memory; drops OLDEST when full
        _publishQueue = Channel.CreateBounded<QueuedMessage>(
            new BoundedChannelOptions(_queueCapacity)
            {
                FullMode = BoundedChannelFullMode.DropOldest,
                SingleReader = true,   // only DrainQueueAsync reads
                SingleWriter = false,  // multiple callers may enqueue
                AllowSynchronousContinuations = false
            });

        _client.ConnectedAsync += OnConnectedAsync;
        _client.DisconnectedAsync += OnDisconnectedAsync;
        _client.ApplicationMessageReceivedAsync += OnMessageReceivedAsync;
    }

    // ──────────────────────────────────────────────────────────────────
    //  PUBLIC API
    // ──────────────────────────────────────────────────────────────────

    public bool IsConnected => _client.IsConnected;
    public int QueuedCount => (int)(_enqueued - _delivered - _dropped);
    public int TotalDelivered => _delivered;
    public int TotalDropped => _dropped;

    /// <summary>
    /// Connect to broker and start the background drain loop.
    /// </summary>
    public async Task StartAsync(CancellationToken ct = default)
    {
        _intentionalDisconnect = false;

        // Start drain loop BEFORE connecting so it is ready immediately
        _drainCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _drainTask = Task.Run(() => DrainQueueAsync(_drainCts.Token), _drainCts.Token);

        await ConnectWithRetryAsync(ct);
    }

    /// <summary>
    /// Gracefully disconnect and stop the drain loop after flushing.
    /// </summary>
    public async Task StopAsync()
    {
        _intentionalDisconnect = true;

        // Complete the channel writer so DrainQueueAsync can finish
        _publishQueue.Writer.TryComplete();

        // Wait for drain loop to finish delivering remaining messages
        _logger.LogInformation("[QUEUE] Waiting for drain loop to finish...");
        await Task.WhenAny(_drainTask, Task.Delay(TimeSpan.FromSeconds(5)));

        await _drainCts.CancelAsync();

        if (_client.IsConnected)
        {
            var opts = new MqttClientDisconnectOptionsBuilder()
                .WithReason(MqttClientDisconnectOptionsReason.NormalDisconnection)
                .Build();

            await _client.DisconnectAsync(opts);
        }

        _logger.LogInformation(
            "[QUEUE] Final stats — Enqueued: {E} | Delivered: {D} | Dropped: {X}",
            _enqueued, _delivered, _dropped);
    }

    /// <summary>
    /// Enqueue a message. Safe to call even when disconnected.
    /// The drain loop will deliver it once connection is restored.
    /// </summary>
    public async Task EnqueueAsync(
        string topic,
        string payload,
        MqttQualityOfServiceLevel qos = MqttQualityOfServiceLevel.AtLeastOnce,
        bool retain = false,
        CancellationToken ct = default)
    {
        var item = new QueuedMessage(topic, payload, qos, retain);

        bool written = await _publishQueue.Writer.WaitToWriteAsync(ct)
                       && _publishQueue.Writer.TryWrite(item);

        if (written)
        {
            Interlocked.Increment(ref _enqueued);
            _logger.LogDebug(
                "[QUEUE] Enqueued ({Count} pending) | Topic={Topic}",
                QueuedCount, topic);
        }
        else
        {
            Interlocked.Increment(ref _dropped);
            _logger.LogWarning(
                "[QUEUE] DROPPED (queue full, capacity={Cap}) | Topic={Topic}",
                _queueCapacity, topic);
        }
    }

    /// <summary>
    /// Subscribe to an additional topic at runtime (beyond appsettings.json).
    /// </summary>
    public async Task SubscribeAsync(
        string topic,
        MqttQualityOfServiceLevel qos = MqttQualityOfServiceLevel.AtLeastOnce)
    {
        if (!_client.IsConnected)
        {
            _logger.LogWarning("[SUB] Not connected — cannot subscribe to {Topic}", topic);
            return;
        }

        var options = _factory.CreateSubscribeOptionsBuilder()
            .WithTopicFilter(
                _factory.CreateTopicFilterBuilder()
                        .WithTopic(topic)
                        .WithQualityOfServiceLevel(qos)
                        .Build())
            .Build();

        var result = await _client.SubscribeAsync(options, CancellationToken.None);

        foreach (var item in result.Items)
            _logger.LogInformation("[SUB] Runtime subscribed: {Topic} -> {Code}",
                item.TopicFilter.Topic, item.ResultCode);
    }

    // ──────────────────────────────────────────────────────────────────
    //  DRAIN LOOP  (background Task — the heart of the queue)
    // ──────────────────────────────────────────────────────────────────

    /// <summary>
    /// Continuously reads from the channel and publishes to the broker.
    /// Pauses (with back-off) while disconnected, resumes on reconnect.
    /// </summary>
    private async Task DrainQueueAsync(CancellationToken ct)
    {
        _logger.LogInformation("[QUEUE] Drain loop started (capacity={Cap})", _queueCapacity);

        await foreach (var item in _publishQueue.Reader.ReadAllAsync(ct))
        {
            // Wait until connected — check every 300 ms
            while (!_client.IsConnected && !ct.IsCancellationRequested)
            {
                _logger.LogDebug("[QUEUE] Waiting for connection ({Count} pending)...",
                    QueuedCount);
                await Task.Delay(300, ct).ConfigureAwait(false);
            }

            if (ct.IsCancellationRequested) break;

            try
            {
                var message = new MqttApplicationMessageBuilder()
                    .WithTopic(item.Topic)
                    .WithPayload(Encoding.UTF8.GetBytes(item.Payload))
                    .WithQualityOfServiceLevel(item.Qos)
                    .WithRetainFlag(item.Retain)
                    .Build();

                var result = await _client.PublishAsync(message, ct);

                if (result.IsSuccess)
                {
                    Interlocked.Increment(ref _delivered);
                    _logger.LogInformation(
                        "[QUEUE] Delivered ({Pending} pending) | Topic={Topic} | QoS={Qos}",
                        QueuedCount, item.Topic, item.Qos);
                    Console.WriteLine($"      Payload : {item.Payload}");
                }
                else
                {
                    Interlocked.Increment(ref _dropped);
                    _logger.LogWarning(
                        "[QUEUE] Publish failed | Topic={Topic} | Reason={Reason}",
                        item.Topic, result.ReasonCode);
                }
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                Interlocked.Increment(ref _dropped);
                _logger.LogError("[QUEUE] Exception publishing: {Msg}", ex.Message);
            }
        }

        _logger.LogInformation("[QUEUE] Drain loop stopped");
    }

    // ──────────────────────────────────────────────────────────────────
    //  RECONNECT LOOP
    // ──────────────────────────────────────────────────────────────────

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
                return;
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
        var subBuilder = _factory.CreateSubscribeOptionsBuilder();

        foreach (var topic in _config.Topics)
            subBuilder.WithTopicFilter(
                _factory.CreateTopicFilterBuilder()
                        .WithTopic(topic)
                        .WithQualityOfServiceLevel(qos)
                        .Build());

        var result = await _client.SubscribeAsync(subBuilder.Build(), CancellationToken.None);

        _logger.LogInformation("[MQTT] Subscribed to {Count} topic(s):", result.Items.Count);
        foreach (var item in result.Items)
            _logger.LogInformation("       -> {Topic} ({Code})",
                item.TopicFilter.Topic, item.ResultCode);
    }

    // ──────────────────────────────────────────────────────────────────
    //  EVENT HANDLERS
    // ──────────────────────────────────────────────────────────────────

    private async Task OnConnectedAsync(MqttClientConnectedEventArgs args)
    {
        _logger.LogInformation(
            "[MQTT] Connected | Code={Code} | SessionPresent={Session} | Queued={Q}",
            args.ConnectResult.ResultCode,
            args.ConnectResult.IsSessionPresent,
            QueuedCount);

        await SubscribeToTopicsAsync();
        // DrainQueueAsync automatically resumes — it polls IsConnected
    }

    private async Task OnDisconnectedAsync(MqttClientDisconnectedEventArgs args)
    {
        _logger.LogWarning(
            "[MQTT] Disconnected | Reason={Reason} | Queued={Q}",
            args.Reason, QueuedCount);

        if (args.Exception is not null)
            _logger.LogError("[MQTT] Exception: {Msg}", args.Exception.Message);

        if (_intentionalDisconnect) return;

        _logger.LogInformation("[MQTT] Auto-reconnecting in {Sec}s...", _config.ReconnectDelaySecs);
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

    // ──────────────────────────────────────────────────────────────────
    //  BUILD OPTIONS
    // ──────────────────────────────────────────────────────────────────

    private MqttClientOptions BuildConnectOptions()
    {
        var builder = new MqttClientOptionsBuilder()
            .WithClientId(_config.ClientId)
            .WithTcpServer(_config.BrokerHost, _config.BrokerPort)
            .WithKeepAlivePeriod(TimeSpan.FromSeconds(_config.KeepAliveSeconds))
            .WithSessionExpiryInterval(_config.SessionExpiryInterval)
            .WithCleanStart(false);

        if (!string.IsNullOrWhiteSpace(_config.Username))
            builder = builder.WithCredentials(_config.Username, _config.Password);

        if (_config.UseTls)
            builder = builder.WithTlsOptions(o => o.UseTls());

        return builder.Build();
    }

    // ──────────────────────────────────────────────────────────────────
    //  DISPOSE
    // ──────────────────────────────────────────────────────────────────

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        _drainCts.Dispose();
        _client.Dispose();
    }
}