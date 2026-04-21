# Code samples — guided tour for the tech lead

Hand-picked, sanitized and lightly truncated source files showing the **most important technical aspects** of my work on the Plato Android project.

Each file starts with a `WHY THIS FILE MATTERS` header explaining the pattern and the design decisions behind it. Full package names are preserved so imports make sense; noisy logging and non-essential defensive code has been trimmed.

## Suggested reading order

| # | File | Pattern demonstrated | Lines (full → here) |
|---|------|---------------------|---------------------|
| **01** | [`01_mqtt_client/CoroutineMqttClient.kt`](01_mqtt_client/CoroutineMqttClient.kt) | Paho → Kotlin Flow bridge · `callbackFlow` · app-level ACK · reason-code-aware reconnect loop | 286 → 215 |
| **02** | [`01_mqtt_client/BlockingMqttClient.kt`](01_mqtt_client/BlockingMqttClient.kt) | Single publish call-site (`QoS 0 + retained`), dedup hook, dispatcher hook | 99 → 86 |
| **03** | [`01_mqtt_client/MQTTClientProvider.kt`](01_mqtt_client/MQTTClientProvider.kt) | `MqttConnectOptions` tuning · reactive client factory (`transformLatest`) | 80 → 92 |
| **04** | [`02_envelope/Topics.kt`](02_envelope/Topics.kt) | Type-safe sealed-class topic hierarchy (no magic strings) | 226 → 65 |
| **05** | [`02_envelope/MqttEnvelope.kt`](02_envelope/MqttEnvelope.kt) | JSON envelope `{metadata, type, payload}` | 3 files → 28 |
| **06** | [`02_envelope/RequestAdapter.kt`](02_envelope/RequestAdapter.kt) | `reified T` + Moshi polymorphic adapter lookup | 58 → 67 |
| **07** | [`03_api_service/MqttVersionApiService.kt`](03_api_service/MqttVersionApiService.kt) | Base class: `dataOn<T>`, `publishResponse<T>`, auto-ACK, auto-reject | 261 → 135 |
| **08** | [`03_api_service/MqttJobsApiSource.kt`](03_api_service/MqttJobsApiSource.kt) | Concrete domain source — ~5 lines per operation | 147 → 75 |
| **09** | [`04_security/CertificatProvider.kt`](04_security/CertificatProvider.kt) | mTLS 1.2 · Greengrass discovery · cert-expiration watchdog | 221 → 165 |
| **10** | [`05_resilience/UuidManager.kt`](05_resilience/UuidManager.kt) | Rolling-window dedup (10-UUID `ConcurrentLinkedQueue`) | 62 → 60 |
| **11** | [`05_resilience/MessageDispatcher.kt`](05_resilience/MessageDispatcher.kt) | Reference-counted subscription sharing | 46 → 53 |
| **12** | [`05_resilience/KeepAlive.kt`](05_resilience/KeepAlive.kt) | App-level heartbeat (7s send / 10s dead-timer) | 2 files → 62 |
| **13** | [`06_testing/MockBrokerMqtt.kt`](06_testing/MockBrokerMqtt.kt) | In-memory fake broker via MockK slots · full Koin graph | 139 → 125 |
| **14** | [`06_testing/CoroutineMqttClientTest.kt`](06_testing/CoroutineMqttClientTest.kt) | Reason-code matrix tested with virtual time | ~350 → 120 |

## Map to the signature patterns

- **"Wrapping a callback API into a Flow"** → `01_mqtt_client/CoroutineMqttClient.kt::messagesOn`
- **"Application-level ACK stronger than QoS 1"** → `01_mqtt_client/CoroutineMqttClient.kt::publishWithResponse` + `03_api_service/MqttVersionApiService.kt::publishResponse`
- **"Reference-counted subscriptions"** → `05_resilience/MessageDispatcher.kt`
- **"Sealed `UiState` / sealed topics"** → `02_envelope/Topics.kt`, `02_envelope/MqttEnvelope.kt`
- **"Two-layer reconnect"** → `01_mqtt_client/CoroutineMqttClient.kt::connectSafely` + `01_mqtt_client/MQTTClientProvider.kt` + `04_security/CertificatProvider.kt`
- **"In-memory fake MQTT broker"** → `06_testing/MockBrokerMqtt.kt`

## Reading tip

If the tech lead only has 10 minutes, point them to:
1. `CoroutineMqttClient.kt` (THE signature piece — Flow bridge + reconnect)
2. `MqttVersionApiService.kt` (shows how much scaffolding it saves downstream)
3. `MockBrokerMqtt.kt` (testing philosophy)

That's the shortest path to see *how* the rest of the app feels clean.

## What is NOT in this folder

Deliberately excluded:
- Business logic (job state machine, mission composition rules, teleop motion).
- Client-specific settings (broker hostnames, cert details, device IDs).
- Vendor-specific Greengrass glue beyond the TLS ceremony.
- UI screens (see `portfolio/screenshots/` instead).

These omissions protect both IP and signal-to-noise.

## NDA reminder

Plato is proprietary to SoftBank Robotics. Every file here has been reviewed to contain only standard Kotlin/Paho/Moshi idioms — no business algorithm, no client data. Please check your own contract before sharing externally.
