namespace MqttDemo;

public sealed class MqttConfig
{
    public string BrokerHost { get; init; } = "broker.emqx.io";
    public int BrokerPort { get; init; } = 1883;
    public bool UseTls { get; init; } = false;
    public string ClientId { get; init; } = "csharp-net10-client-001";
    public string Username { get; init; } = "";
    public string Password { get; init; } = "";
    public int KeepAliveSeconds { get; init; } = 60;
    public uint SessionExpiryInterval { get; init; } = 60;
    public int ReconnectDelaySecs { get; init; } = 5;
    public string[] Topics { get; init; } = [];
    public int QoS { get; init; } = 1;

    /// <summary>Max messages held in the publish queue while disconnected.</summary>
    public int QueueCapacity { get; init; } = 500;

    public PublishTopicsConfig PublishTopics { get; init; } = new();
}

public sealed class PublishTopicsConfig
{
    public string Temperature { get; init; } = "home/sensors/temperature";
    public string Humidity { get; init; } = "home/sensors/humidity";
}