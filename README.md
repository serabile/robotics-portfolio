# Plato — Android Case Study

**Senior Android Engineer · Service Robotics**
Nabil Serbout · serabile@gmail.com

> Confidentiality notice — this document describes architectural patterns and generic code idioms used on the project. No proprietary business logic, client data, endpoints, certificates, or robot behavior is disclosed.

---

## 1. Project at a glance

**Plato** is a service-robotics product from SoftBank Robotics: an autonomous mobile robot guided by two Android tablets.

| | |
|---|---|
| **Onboard tablet** (embedded) | Mounted on the robot. Handles navigation UI, job execution, safety state. |
| **Operator tablet** (remote) | Held by a human supervisor. Dispatches jobs, monitors state, triggers manual control. |
| **Link** | Local Wi-Fi LAN — no cloud round-trip for control commands. |
| **Broker** | AWS IoT Greengrass Core on the LAN, mutual TLS. |
| **Shared codebase** | ~90 % of code shared between the two apps via Gradle `productFlavors` (`embedded` / `remote`). |

### What the app actually does (high-level, sanitized)

- Enroll on the robot's LAN via certificate discovery.
- Display live robot state: position, battery, current mission, connection health.
- Let the operator create / skip / re-route missions with strong delivery guarantees.
- Gracefully degrade UI when the link or robot is unhealthy.

---

## 2. My contributions

- **MQTT transport layer**: coroutine wrapper around Eclipse Paho, application-level ACK on top of QoS 0, ref-counted subscription sharing.
- **Clean-Architecture modularization**: split the monolith into `app` / `domain` / `data` / `network` / `features/*` modules with explicit dependency rules.
- **Compose migration** of several screens from Fragment-XML, with `StateFlow` + `collectAsStateWithLifecycle`.
- **Reconnection resilience**: reason-code-specific back-off, certificate-driven client teardown, 10 s application heartbeat watchdog.
- **Testing**: in-memory fake broker using MockK slots to capture publishes and replay `/accepted` responses; ~19 scenarios on the coroutine MQTT client alone.
- **DI refactor**: introduced Koin qualifiers (`LocalService.MQTT` vs `LocalService.FAKE`) to swap the transport for UI previews and integration tests.

---

## 3. Architecture

### 3.1 Module graph

```mermaid
graph TD
    app["app/ (Compose, Navigation, ViewModels)"]
    features["features/* (screen modules)"]
    domain["domain/ (pure Kotlin, use cases, repo interfaces)"]
    data["data/ (repo impl, data sources)"]
    network["network/ (Paho + coroutines + certificates)"]
    core["core/ (dispatchers, base classes)"]

    app --> features
    app --> domain
    app --> data
    features --> domain
    features --> data
    data --> domain
    data --> network
    network --> core
    domain --> core
```

### 3.2 End-to-end message flow

```mermaid
sequenceDiagram
    participant UI as Compose Screen
    participant VM as ViewModel
    participant Repo as Repository
    participant Src as MqttJobsApiSource
    participant Client as CoroutineMqttClient
    participant Paho as Paho MqttClient
    participant Broker as Greengrass Broker

    UI->>VM: onSkipClicked()
    VM->>Repo: skipCurrentJob()
    Repo->>Src: sendJobsRequest(Skip)
    Src->>Client: publishWithResponse(envelope, "<topic>/accepted")
    Client->>Paho: publish(topic, bytes, QoS=0, retained=true)
    Paho->>Broker: PUBLISH
    Broker-->>Paho: PUBLISH on <topic>/accepted
    Paho-->>Client: messageArrived()
    Client-->>Src: Response(topic, body)
    Src-->>Repo: Flow<JobState>
    Repo-->>VM: StateFlow<UiState>
    VM-->>UI: collectAsStateWithLifecycle()
```

---

## 4. Technology stack

| Layer | Tech |
|---|---|
| **Language** | Kotlin 1.9, JDK 17 |
| **UI** | Jetpack Compose, Material 3, Navigation-Compose |
| **Async** | Coroutines + Flow (`callbackFlow`, `StateFlow`, `SharedFlow`, `shareIn`) |
| **DI** | Koin (qualifiers + `parametersOf` for nav args) |
| **Network / transport** | Eclipse Paho MQTT v3 (1.2.5), AWS IoT Greengrass Discovery |
| **Security** | Mutual TLS 1.2, Android Keystore, X.509 + CSR enrollment |
| **Serialization** | Moshi + `PolymorphicJsonAdapterFactory` |
| **Local storage** | Room, DataStore |
| **Logging** | Timber |
| **Build** | Gradle (Kotlin DSL sections), product flavors (`embedded` / `remote`) |
| **Quality** | Detekt (0-issue gate), Spotless, JaCoCo coverage |
| **CI** | Jenkins (pipelines for both flavors) |
| **Testing** | JUnit 4, MockK (slot-based fake broker), Turbine, Compose UI test |

---

## 5. Signature technical highlights

Below are the patterns I'm most proud of. Code is shown as **generic idioms** (renamed, simplified) — safe for external sharing.

### 5.1 Wrapping a callback API into a Kotlin Flow

The Paho client exposes a listener-based API. I wrapped it into a cold `Flow` so every subscriber gets lifecycle-bound subscription management for free.

```kotlin
fun messagesOn(topicFilter: String): Flow<Response> = callbackFlow {
    val subscription = subscribeSafely(topicFilter) { topic, payload ->
        trySendBlocking(Response(topic, payload))
    }
    awaitClose { subscription.unsubscribe() }
}.buffer(UNLIMITED)
```

**Why it matters:**
- No memory leaks: `awaitClose` guarantees unsubscribe even on cancellation.
- Structured concurrency: the subscription dies with its parent scope.
- `buffer(UNLIMITED)` prevents the Paho callback thread from blocking on a slow collector — critical for low latency.

### 5.2 Application-level ACK on top of QoS 0

QoS 1 was too slow and too "sticky" for our LAN use case. Instead, every important publish waits for a matching response on `<topic>/accepted`:

```kotlin
suspend fun <T> publishWithResponse(
    request: Request,
    response: ResponseDescription,
    options: RequestOptions,
): Response = withTimeout(options.timeoutMillis) {
    // Subscribe first so we don't miss the response
    val deferred = async { messagesOn(response.topic).first() }
    publishSafely(request)
    deferred.await()
}
```

This is **stronger than QoS 1** because it confirms the application processed the request, not just that the broker received it.

### 5.3 Reference-counted subscription dispatcher

Multiple ViewModels often listen to the same topic. Instead of opening N Paho subscriptions, I route everything through a dispatcher that subscribes once and fans out:

```kotlin
class MessageDispatcher(private val paho: MqttClient) {
    private val refCount = ConcurrentHashMap<String, Int>()
    private val sinks = ConcurrentHashMap<String, MutableSharedFlow<Message>>()

    fun listen(topic: String): Flow<Message> = flow {
        val sink = sinks.computeIfAbsent(topic) { MutableSharedFlow(replay = 1) }
        if (refCount.merge(topic, 1, Int::plus) == 1) {
            paho.subscribe(topic) { t, m -> sink.tryEmit(Message(t, m)) }
        }
        try { emitAll(sink) }
        finally {
            if (refCount.merge(topic, -1, Int::plus) == 0) paho.unsubscribe(topic)
        }
    }
}
```

### 5.4 Sealed `UiState` + `collectAsStateWithLifecycle`

Every screen exposes a sealed interface — no boolean flags, exhaustive `when`:

```kotlin
sealed interface JobsUiState {
    data object Loading : JobsUiState
    data class Ready(val jobs: List<Job>, val current: Job?) : JobsUiState
    data class Error(val message: String) : JobsUiState
}

@Composable
fun JobsRoute(vm: JobsViewModel = koinViewModel()) {
    val state by vm.state.collectAsStateWithLifecycle()
    JobsScreen(state, onSkip = vm::skip)
}
```

### 5.5 Two-layer reconnect strategy

Paho reconnects automatically (layer 1). On top of that, my coroutine loop catches Paho reason codes and reschedules with a reason-specific back-off (layer 2):

```kotlin
suspend fun ensureConnection() {
    while (coroutineContext.isActive) {
        try { connectSafely(); return }
        catch (e: MqttException) {
            val delayMs = when (e.reasonCode) {
                REASON_CODE_SERVER_CONNECT_ERROR -> 5_000L
                REASON_CODE_CLIENT_EXCEPTION    -> 10_000L
                REASON_CODE_CONNECT_IN_PROGRESS -> 20_000L
                else -> 5_000L
            }
            delay(delayMs)
        }
    }
}
```

A third layer tears down the entire client when the X.509 cert expires — the certificate provider emits `Failure` and a fresh client is rebuilt after renewal.

### 5.6 In-memory fake MQTT broker for unit tests

No real network in tests. MockK `slot` captures every `subscribe` / `publish` and replays canned responses — lets us test the coroutine client end-to-end:

```kotlin
class MockBrokerMqtt {
    private val listeners = mutableMapOf<String, IMqttMessageListener>()
    private val responses = mutableMapOf<String, String>()

    init {
        coEvery { client.subscribe(capture(slotTopic), capture(slotListener)) } answers {
            listeners[slotTopic.captured] = slotListener.captured
        }
        coEvery { client.publish(capture(slotTopic), capture(slotPayload), any(), any()) } answers {
            val ack = slotTopic.captured + "/accepted"
            responses[ack]?.let { listeners[ack]?.messageArrived(ack, MqttMessage(it.toByteArray())) }
        }
    }
}
```

---

## 6. Metrics & impact

| | |
|---|---|
| **MQTT round-trip (LAN)** | ~20–50 ms under normal load |
| **Reconnect after Wi-Fi drop** | < 2 s (Paho) + 5–20 s worst case (coroutine back-off) |
| **Test coverage on `network` module** | 19+ scenarios, includes every Paho reason code |
| **Code shared between tablets** | ~90 % (single codebase, two flavors) |
| **Detekt issues** | 0 (enforced in CI) |
| **Min SDK / target** | 28 / 34 |

---

## 7. Screenshots

### 7.1 First-boot onboarding — "Get Started with Plato"

[Onboarding — pairing step](screenshots/onboard.png)

Seven-step onboarding wizard shown on a fresh tablet: `Hello → Time Zone → Router setup → User agreement → Update → Pairing → Finish up`. The capture shows step 6/7 — the moment the tablet successfully pairs with the robot through the LAN router.

**Under the hood:**
- Each step is a distinct Compose destination, progress persisted in DataStore so the user can kill and resume the flow.
- "Pairing" triggers the **AWS IoT Greengrass Discovery** call, the **X.509 CSR enrollment** (private key generated in Android Keystore), then the **first mTLS handshake** against the broker on port 8883.
- The left-hand stepper reflects a sealed-class state machine (`OnboardingStep.Pairing`, `OnboardingStep.FinishUp`, …) collected via `collectAsStateWithLifecycle`.

### 7.2 Mission builder — remote tablet

[Mission builder](screenshots/robotMission.png)

Planning screen where the operator composes a mission from a grid of points of interest (POI). The tabs `Deliver / Collect / Bin` switch the POI kind. On the right, the currently-built mission (here a two-POI delivery ending at *Kitchen*) can be saved or launched with **START**.

**Under the hood:**
- POI grid and saved missions come from Room, kept in sync with the robot via MQTT-backed `MissionDataApi`.
- Hitting **START** publishes a `Request` envelope on `robot/<thing>/1.0.0/mission/request` and `suspend`-waits for the `/accepted` response (application-level ACK, `DEFAULT_PUBLISH_RESPONSE_TIMEOUT = 2_500 ms`).
- The debug banner at the top (*Mission page IDLE/Saved Mission closed + Follow me*) is a dev-only overlay gated by a build flag — never shipped in release.

### 7.3 Live job execution — robot waiting at POI

[Mission in progress](screenshots/robotJob.png)

Main operator view while a mission is running. The robot is currently **waiting at POI 1** for 30 seconds (human interaction window). Top bar shows link health, GPS lock, 100 % battery and the real-time payload weight (0.2 kg, from the tare scale). The green notification is an OTA-ready signal from the robot shadow.

**Under the hood:**
- `JobState` is streamed over MQTT from the robot (`robot/<thing>/1.0.0/jobs/state`), deserialized by Moshi's `PolymorphicJsonAdapterFactory` into a sealed `JobState.Navigating | Waiting | Delivering | Failed | …`.
- Battery, Wi-Fi, weight and notification bar come from **separate device-shadow topics** merged in the ViewModel with `combine`.
- The right-hand timeline is driven by `shareIn(Eagerly, replay = 1)` so opening the screen after the fact still shows the current POI immediately.

### 7.4 Reusable "Waiting at POI" component

[Waiting component](screenshots/robotWait.png)

Compact card isolated in a Compose preview — same component embedded inside screen 7.3. Illustrates the **"Props Down, Events Up"** convention: the card receives `WaitingUiModel(poi, secondsLeft)` and emits `onEditClick` / `onResumeClick` callbacks. No ViewModel, no DI, pure data → UI.

**Under the hood:**
- Lives in `common-ui` module, reused by both `embedded` and `remote` flavors.
- Countdown animated with a Compose `LaunchedEffect` that consumes a `Flow<Duration>` from the parent ViewModel — the countdown itself is not a local timer, so lifecycle events can't desync it from the robot's actual timer.

### 7.5 Profile settings — navigation parameters

[Settings](screenshots/settings.png)

Per-profile configuration screen (profile *Petit-déjeuner* active). Left rail navigates through categories: active map, rectangular support, face, speed, volume, brightness, *à destination* behavior, delivery phrases. Main pane here lets the operator tell Plato whether the current profile uses a rectangular payload support.

**Under the hood:**
- Profiles live in Room; changes publish to `robot/<thing>/1.0.0/settings/update` and wait for the `/accepted` response before the switch is rendered as applied.
- The left rail is a `NavigationRail` with Material 3; active item highlighted by sealed `SettingsCategory` state.
- Screen built with Route/Screen separation: `SettingsRoute` injects `SettingsViewModel` via Koin, `SettingsScreen` takes plain params + callbacks and is fully previewable.

> **Sanitization note:** captures shown are from internal demo data — no real client, real map, or production endpoint is visible. Strip equivalent fields before sharing any new capture.

---

## 8. Challenges solved

| Challenge | Solution |
|---|---|
| Paho's callback API doesn't compose with coroutines. | `callbackFlow` wrapper with `awaitClose` unsubscription. |
| QoS 1 too slow for real-time state; QoS 0 gives no guarantee. | QoS 0 + `retained=true` + application-level ACK on `/accepted` topics. |
| Multiple ViewModels listening to the same topic cause duplicate Paho subscriptions. | Ref-counted `MessageDispatcher`. |
| Half-open TCP (wifi dies silently) isn't caught by MQTT keep-alive fast enough. | 7 s application heartbeat + 10 s dead-timer watchdog. |
| Cert expiry bricks the link. | Certificate provider emits `Failure` → entire client torn down and rebuilt after renewal. |
| Two apps, one codebase. | Gradle product flavors + feature modules; ~90 % code shared. |
| End-to-end tests need a broker. | In-memory fake broker with MockK slots. |

---

## 9. What I'd do differently / next

- Migrate to **MQTT 5** (proper typed errors, per-topic expiry, request-response built in).
- Swap Paho for **HiveMQ MQTT Client** (better coroutines story, MQTT 5 native).
- Replace JSON envelope with **CBOR** or **Protobuf** (~40 % smaller payloads).
- Re-enable **TLS hostname verification** by issuing certs with `IP SAN`.
- Add **certificate pinning** on the leaf cert, not just the CA.
- Add a **dedicated priority channel** for emergency commands (separate dispatcher thread).

---

## 10. Repository layout

```
plato-android/
├── app/              # Compose, Navigation, DI root
├── core/             # Dispatchers, base coroutine scopes
├── data/             # Repository implementations
├── domain/           # Pure Kotlin: models, use cases, repo interfaces
├── features/         # Per-screen feature modules
├── network/          # MQTT client, certificates, envelope schema
├── common-ui/        # Reusable Compose components
└── testing/          # Test fixtures, fake broker
```

---

## 11. Contact

**Nabil Serbout**
Senior Android Engineer
serabile@gmail.com

---

*This document summarizes my personal contributions and architectural decisions on the Plato Android codebase. All code snippets are generic idioms; no proprietary algorithms, client data, or business rules are disclosed.*
