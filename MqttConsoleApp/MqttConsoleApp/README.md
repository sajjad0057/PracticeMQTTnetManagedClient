# MqttDemo — MQTTnet v5 · .NET 10 · EMQX

A production-ready C# console app demonstrating **MQTTnet v5** with the
**public EMQX broker** and **MQTTX Client** for interactive testing.

---

## Stack

| Component | Detail |
|---|---|
| Runtime | **.NET 10** (`net10.0`) |
| MQTT Library | **MQTTnet 5.0.1.1416** |
| Broker | **broker.emqx.io:1883** (public EMQX) |
| Test Client | **MQTTX** (desktop / CLI) |

---

## Project Structure

```
MqttDemo/
├── MqttDemo.csproj        — net10.0, MQTTnet v5, M.E.* v10
├── appsettings.json       — broker + topic config
├── MqttConfig.cs          — strongly-typed config model (init-only)
├── SensorReading.cs       — domain records + AOT-safe JSON context
├── MqttClientService.cs   — MQTT client with auto-reconnect
└── Program.cs             — DI, logging, publish loop
```

---

## Quick Start

```bash
# Requires .NET 10 SDK
dotnet restore
dotnet run
```

---

## What It Does

| Direction | Topic | QoS | Payload |
|---|---|---|---|
| **Publish** | `home/sensors/temperature` | 1 | `{"id":1,"value":24.5,"unit":"°C","ts":"...","sensor":"DHT22"}` |
| **Publish** | `home/sensors/humidity` | 0 | `{"id":1,"value":61.3,"unit":"%","ts":"...","sensor":"DHT22"}` |
| **Subscribe** | `home/sensors/temperature` | 1 | receives own + MQTTX messages |
| **Subscribe** | `home/sensors/humidity` | 1 | receives own + MQTTX messages |
| **Subscribe** | `home/commands/#` | 1 | receives any MQTTX command |

---

## Testing with MQTTX

1. Open **MQTTX** → New Connection
2. Host: `broker.emqx.io`  Port: `1883`
3. **Subscribe** to `home/sensors/#` — watch live JSON every 3 s
4. **Publish** to `home/commands/led` with payload `{"state":"on"}`
   → C# app logs the received message instantly

---

## Override via Environment Variables

```bash
MQTT_BrokerHost=my.broker.io \
MQTT_BrokerPort=8883 \
MQTT_UseTls=true \
dotnet run
```

---

## Auto-Reconnect

In MQTTnet **v5** the old `ManagedMqttClient` extension was removed.
Auto-reconnect is handled by:

```
DisconnectedAsync → ConnectWithRetryAsync (exponential back-off ready)
OnConnectedAsync  → re-subscribe to all topics
```

---

## .NET 10 Features Used

- `init`-only properties on config/domain records  
- Collection expressions (`string[] Topics { get; init; } = []`)  
- Source-generated JSON (`[JsonSerializable]` partial context) — AOT-safe  
- `AddEnvironmentVariables(prefix:)` config override  
- Top-level statements in `Program.cs`  
