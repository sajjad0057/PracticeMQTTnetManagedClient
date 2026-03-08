using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MQTTnet.Protocol;
using MqttDemo;

Console.OutputEncoding = System.Text.Encoding.UTF8;
Console.WriteLine("""
+----------------------------------------------------------+
|  MQTTnet v5  .NET 10  EMQX  Publish Queue Demo          |
|  Broker : broker.emqx.io:1883                            |
|  Press Ctrl+C to exit                                    |
+----------------------------------------------------------+
""");

// ── Config ────────────────────────────────────────────────────────
var configuration = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: false, reloadOnChange: false)
    .Build();

var mqttConfig = configuration.GetSection("Mqtt").Get<MqttConfig>()
    ?? throw new InvalidOperationException("Missing [Mqtt] section in appsettings.json");

// ── DI + Logging ──────────────────────────────────────────────────
var services = new ServiceCollection()
    .AddLogging(b =>
    {
        b.AddConsole();
        b.AddConfiguration(configuration.GetSection("Logging"));
    })
    .AddSingleton(mqttConfig)
    .AddSingleton<MqttClientService>()
    .BuildServiceProvider();

var logger = services.GetRequiredService<ILogger<Program>>();
var mqttService = services.GetRequiredService<MqttClientService>();

// ── Graceful shutdown ─────────────────────────────────────────────
using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    logger.LogInformation("[APP] Ctrl+C — shutting down");
    cts.Cancel();
};

// ── Connect + start drain loop ────────────────────────────────────
await mqttService.StartAsync(cts.Token);

// ── Publish loop (sensor simulation every 3 s) ────────────────────
var rng = new Random();
int cycle = 0;

logger.LogInformation(
    "[APP] Publish loop started | QueueCapacity={Cap}", mqttConfig.QueueCapacity);

while (!cts.Token.IsCancellationRequested)
{
    cycle++;

    TemperatureReading temp = new()
    {
        Id = cycle,
        Value = Math.Round(20 + rng.NextDouble() * 15, 2),
        Unit = "C",
        Ts = DateTime.UtcNow.ToString("o"),
        Sensor = "DHT22"
    };

    HumidityReading hum = new()
    {
        Id = cycle,
        Value = Math.Round(40 + rng.NextDouble() * 40, 2),
        Unit = "%",
        Ts = DateTime.UtcNow.ToString("o"),
        Sensor = "DHT22"
    };

    Console.WriteLine($"\n-- Cycle #{cycle} | Queued={mqttService.QueuedCount} " +
                      $"Delivered={mqttService.TotalDelivered} " +
                      $"Dropped={mqttService.TotalDropped} --");

    // EnqueueAsync — safe even when disconnected
    await mqttService.EnqueueAsync(
        mqttConfig.PublishTopics.Temperature,
        temp.ToJson(),
        MqttQualityOfServiceLevel.AtLeastOnce,
        ct: cts.Token);

    await mqttService.EnqueueAsync(
        mqttConfig.PublishTopics.Humidity,
        hum.ToJson(),
        MqttQualityOfServiceLevel.AtMostOnce,
        ct: cts.Token);

    try { await Task.Delay(3_000, cts.Token); }
    catch (TaskCanceledException) { break; }
}

// ── Shutdown ──────────────────────────────────────────────────────
await mqttService.StopAsync();
await mqttService.DisposeAsync();
logger.LogInformation("[APP] Done");