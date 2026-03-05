using System.Text.Json;
using System.Text.Json.Serialization;

namespace MqttDemo;

public abstract record SensorReading
{
    public int Id { get; init; }
    public double Value { get; init; }
    public string Unit { get; init; } = "";
    public string Ts { get; init; } = DateTime.UtcNow.ToString("o");
    public string Sensor { get; init; } = "";

    public string ToJson() =>
        JsonSerializer.Serialize(this, this.GetType(), SensorJsonContext.Default.Options);
}

public sealed record TemperatureReading : SensorReading;
public sealed record HumidityReading : SensorReading;

[JsonSerializable(typeof(TemperatureReading))]
[JsonSerializable(typeof(HumidityReading))]
[JsonSourceGenerationOptions(
    WriteIndented = false,
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
internal partial class SensorJsonContext : JsonSerializerContext { }
