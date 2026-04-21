/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  Coroutine wrapper around the Eclipse Paho MQTT v3 client.
 *
 *  Highlights:
 *  - `messagesOn(topic)`        → `callbackFlow` bridge from Paho listener to Flow.
 *  - `publishWithResponse(...)` → application-level ACK with timeout + retries,
 *                                 stronger than MQTT QoS 1.
 *  - `ensureConnection()`       → mutex-guarded recursive reconnect with
 *                                 reason-code-specific back-off.
 *  - `connectionStatusFlow`     → hot StateFlow consumed by the UI banner.
 *  - `ackStatusFlow`            → separate SharedFlow for ACK telemetry.
 *
 *  Excerpt sanitized for portfolio — imports kept, noisy logs trimmed.
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.api

import com.softbankrobotics.plato.core.AppDispatchers
import com.softbankrobotics.plato.network.api.BlockingMqttClient.Subscription
import com.softbankrobotics.plato.network.model.Request
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.Channel.Factory.UNLIMITED
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.channels.trySendBlocking
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttException
import org.eclipse.paho.client.mqttv3.MqttException.REASON_CODE_NOT_AUTHORIZED
import timber.log.Timber
import java.util.concurrent.TimeoutException

internal class CoroutineMqttClient(
    private val blockingMqttClient: BlockingMqttClient,
    private val connectOptions: MqttConnectOptions,
    private val appDispatchers: AppDispatchers,
) {

    // ─── Observable status ─────────────────────────────────────────────────────
    private val _connectionStatusFlow = MutableStateFlow(MqttConnectionStatus.NOT_INITIALIZED)
    val connectionStatusFlow: StateFlow<MqttConnectionStatus> = _connectionStatusFlow

    private val _ackStatusFlow = MutableSharedFlow<Boolean>(replay = 1, extraBufferCapacity = UNLIMITED)
    val ackStatusFlow: SharedFlow<Boolean> = _ackStatusFlow

    init {
        blockingMqttClient.setConnectionListener(object : BlockingMqttClient.ConnectionListener {
            override fun onConnected()    = updateConnectionStatus(MqttConnectionStatus.CONNECTED)
            override fun onDisconnected() = updateConnectionStatus(MqttConnectionStatus.NOT_CONNECTED)
        })
    }

    private fun updateConnectionStatus(status: MqttConnectionStatus) {
        _connectionStatusFlow.value = status
    }

    // ─── Single-entry connection guarantee ─────────────────────────────────────
    // Mutex so that N simultaneous publishes only trigger ONE connect attempt.
    private val connectionMutex = Mutex()

    suspend fun ensureConnection() = withContext(appDispatchers.io) {
        connectionMutex.withLock {
            if (connectionStatusFlow.value == MqttConnectionStatus.CONNECTED) return@withLock
            connectSafely()
        }
    }

    suspend fun disconnect() = withContext(appDispatchers.io) {
        blockingMqttClient.disconnect()
    }

    // ─── Fire-and-forget publish ───────────────────────────────────────────────
    suspend fun publish(request: Request, timeout: Long = DEFAULT_PUBLISH_TIMEOUT) {
        publishSafely(request, timeout)
    }

    // ─── Request / response with application-level ACK ─────────────────────────
    // Subscribes to the expected response topic(s) BEFORE publishing, so we
    // never miss a response due to race. Retries the publish `requestOptions.retries`
    // times if no matching response arrives within `timeoutMillis`.
    internal suspend fun publishWithResponse(
        request: Request,
        responseDescription: ResponseDescription,
        requestOptions: RequestOptions? = null
    ): Response {
        val filters = responseDescription.possibleTopicFilters
        require(filters.isNotEmpty()) { "responseDescription must have at least one topic filter." }

        val channel = Channel<Response>(UNLIMITED)
        val channelFlow = channel.receiveAsFlow()
            .filter { responseDescription.validationPredicate.invoke(it) }

        val subscriptions = mutableListOf<Subscription>()

        return withContext(appDispatchers.io) {
            try {
                // 1. Open all subscriptions first (one per possible response topic)
                filters.forEach { topic ->
                    val sub = subscribeSafely(topic) { t, payload ->
                        if (!channel.isClosedForSend) channel.trySendBlocking(Response(t, payload))
                    }
                    subscriptions.add(sub)
                }

                // 2. Publish + wait, with retry loop
                if (requestOptions != null) {
                    val attempts = requestOptions.retries + 1
                    repeat(attempts) {
                        publishSafely(request)
                        val response = withTimeoutOrNull(requestOptions.timeoutMillis) {
                            channelFlow.first()
                        }
                        response?.let { return@withContext it }
                    }
                    throw TimeoutException(
                        "No response on ${request.topic} after $attempts attempts " +
                            "(${requestOptions.timeoutMillis * attempts}ms)."
                    )
                } else {
                    publishSafely(request)
                    return@withContext channelFlow.first()
                }
            } finally {
                subscriptions.forEach { it.unsubscribe() }  // always clean up
            }
        }
    }

    // ─── Cold Flow bridge: Paho listener → Kotlin Flow ─────────────────────────
    // `buffer(UNLIMITED)` keeps the Paho callback thread from blocking on slow
    // collectors — essential for low latency.
    fun messagesOn(topicFilter: String): Flow<Response> = callbackFlow {
        val subscription = subscribeSafely(topicFilter) { topic, payload ->
            if (!this@callbackFlow.isClosedForSend) {
                trySendBlocking(Response(topic, payload))
            }
        }
        awaitClose { subscription.unsubscribe() }   // unsubscribe on cancellation
    }.buffer(UNLIMITED)

    data class Response(val topic: String, val body: String)

    // ─── Reason-code-aware reconnect loop ──────────────────────────────────────
    // Paho already retries on its own (isAutomaticReconnect = true). This adds
    // a second layer: if Paho surfaces an unrecoverable exception, we classify
    // the reason code and reschedule with a proportional back-off.
    private val forgettableConnectionExceptionCodes = listOf(
        MqttException.REASON_CODE_CLIENT_CONNECTED,
        MqttException.REASON_CODE_CONNECT_IN_PROGRESS,
        MqttException.REASON_CODE_CLIENT_DISCONNECTING,
        MqttException.REASON_CODE_CLIENT_CLOSED
    )

    private suspend fun connectSafely(): Unit = withContext(appDispatchers.io) {
        try {
            blockingMqttClient.connect(connectOptions)
        } catch (e: MqttException) {
            if (forgettableConnectionExceptionCodes.none { e.reasonCode == it.toInt() }) {
                val delayMs = when (e.reasonCode) {
                    REASON_CODE_NOT_AUTHORIZED.toInt() -> {
                        updateConnectionStatus(MqttConnectionStatus.CONNECTING)
                        GLOBAL_RETRY_SECURITY_DELAY    // 10s — cert-renewal window
                    }
                    MqttException.REASON_CODE_SERVER_CONNECT_ERROR.toInt() -> {
                        updateConnectionStatus(MqttConnectionStatus.CONNECTING)
                        GLOBAL_RETRY_DELAY             // 5s — broker down
                    }
                    else -> {
                        updateConnectionStatus(MqttConnectionStatus.NOT_CONNECTED)
                        GLOBAL_RETRY_DELAY
                    }
                }
                delay(delayMs)
                connectSafely()   // tail-recursion style retry
                return@withContext
            }

            if (e.reasonCode == MqttException.REASON_CODE_CONNECT_IN_PROGRESS.toInt()) {
                updateConnectionStatus(MqttConnectionStatus.CONNECTING)
                delay(GLOBAL_RETRY_IN_PROGRESS_DELAY)  // 20s
                connectSafely()
                return@withContext
            }
        }
        waitToBeConnected()
    }

    private suspend fun publishSafely(
        request: Request,
        timeout: Long = DEFAULT_PUBLISH_TIMEOUT
    ): Unit = withContext(appDispatchers.io) {
        ensureConnection()
        try {
            blockingMqttClient.publish(request.topic, request.payload.toByteArray(), timeout)
        } catch (e: MqttException) {
            Timber.e(e, "publish failed on ${request.topic}, retrying in ${GLOBAL_RETRY_DELAY}ms")
            delay(GLOBAL_RETRY_DELAY)
            publishSafely(request, timeout)
        }
    }

    private suspend fun subscribeSafely(
        topicFilter: String,
        callback: (String, String) -> Unit
    ): Subscription = withContext(appDispatchers.io) {
        ensureConnection()
        try {
            blockingMqttClient.subscribe(topicFilter, callback)
        } catch (e: MqttException) {
            delay(GLOBAL_RETRY_DELAY)
            subscribeSafely(topicFilter, callback)
        }
    }

    private suspend fun waitToBeConnected() {
        _connectionStatusFlow.first { it == MqttConnectionStatus.CONNECTED }
    }

    suspend fun notifyAck(received: Boolean) = _ackStatusFlow.emit(received)

    // ─── Supporting types ──────────────────────────────────────────────────────
    data class RequestOptions(val timeoutMillis: Long, val retries: Int)

    data class ResponseDescription(
        val possibleTopicFilters: List<String>,
        val validationPredicate: suspend (Response) -> Boolean = { true }
    ) {
        constructor(
            vararg possibleTopicFilters: String,
            validationPredicate: suspend (Response) -> Boolean = { true }
        ) : this(possibleTopicFilters.toList(), validationPredicate)
    }

    private companion object {
        const val GLOBAL_RETRY_DELAY               = 5_000L
        const val GLOBAL_RETRY_SECURITY_DELAY      = 10_000L   // NOT_AUTHORIZED → cert renewal
        const val GLOBAL_RETRY_IN_PROGRESS_DELAY   = 20_000L
        const val DEFAULT_PUBLISH_TIMEOUT          = 10_000L
    }
}
