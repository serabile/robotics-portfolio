/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  Abstract base class that every domain-specific MQTT source extends
 *  (Jobs, Missions, Mapping, Notifications, OTA, …).
 *
 *  Four building blocks exposed to subclasses:
 *
 *  1. `resultFromClient { client -> ... }`
 *     Safely runs an operation against the active MQTT client, wrapping
 *     the result in `Success | Failure`. No client yet → Failure.
 *
 *  2. `flowFromClient { client -> ... }`
 *     Same, but for streaming data. `flatMapLatest` on the client flow
 *     so a reconnect automatically re-subscribes.
 *
 *  3. `dataOn<T>(topic)`
 *     Typed Flow of `T` on a given topic. Handles ACK/reject for free:
 *       - if JSON parses → emit + optional ACK on /accepted
 *       - if JSON fails → publish a /rejected response with the metadata
 *
 *  4. `publishResponse<T>(client, request, timeout, retries)`
 *     Publish with application-level ACK on `<topic>/accepted`.
 *     Returns the typed payload; notifies ackStatusFlow either way.
 *
 *  This base class is where "every API source looks the same" comes from.
 *  A new domain source typically needs ~5 lines per operation.
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.mqtt.impl

import com.softbankrobotics.plato.core.AppDispatchers
import com.softbankrobotics.plato.core.SafeCoroutineScope
import com.softbankrobotics.plato.network.api.CoroutineMqttClient
import com.softbankrobotics.plato.network.api.CoroutineMqttClient.*
import com.softbankrobotics.plato.network.api.IMQTTClientProvider
import com.softbankrobotics.plato.network.model.*
import com.softbankrobotics.plato.network.model.Result.Failure
import com.softbankrobotics.plato.network.model.Result.Success
import com.softbankrobotics.plato.network.model.Topics.ACCEPTED_SUFFIX
import com.softbankrobotics.plato.network.model.Topics.REJECTED_SUFFIX
import com.softbankrobotics.plato.network.robot.RobotEnvironment
import com.softbankrobotics.plato.network.staff.RequestAdapter
import com.squareup.moshi.Moshi
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.flow.SharingStarted.Companion.Lazily
import kotlinx.coroutines.withContext
import org.json.JSONObject
import timber.log.Timber
import java.util.concurrent.TimeoutException

internal abstract class MqttVersionApiService(
    private val requestAdapter: RequestAdapter,
    private val moshi: Moshi,
    protected val robotEnvironment: RobotEnvironment,
    private val appDispatchers: AppDispatchers,
    clientProvider: IMQTTClientProvider
) : SafeCoroutineScope(appDispatchers.io) {

    protected suspend fun String.withRobotName() =
        format(robotEnvironment.robotThingNameFlow.first())

    // Hot flow of the active MQTT client — shared so all subclasses observe
    // the same instance after reconnect.
    private val clientFlow = clientProvider.clientFlow
        .shareIn(this, Lazily, replay = 1)

    // ─── One-shot operation against the client ─────────────────────────────
    protected suspend fun <T> resultFromClient(
        callback: suspend (CoroutineMqttClient) -> T?
    ) = try {
        clientFlow.first().mapCatching { callback(it) ?: error("Could not get value") }
    } catch (e: Exception) {
        Timber.e(e); Failure(e)
    }

    // ─── Streaming operation: flatMapLatest on client → auto-resubscribe ────
    protected fun <T> flowFromClient(
        callback: suspend (CoroutineMqttClient) -> Flow<T>
    ) = clientFlow.flatMapLatest { result ->
        when (result) {
            is Failure -> emptyFlow()
            is Success -> callback(result.value)
                .catch { Timber.e(it, "MQTT flow error") }
        }
    }

    // ─── Typed Flow with optional auto-ACK and auto-reject on parse failure ─
    protected inline fun <reified T : Any> dataOn(
        crossinline topicCallback: suspend () -> Topic
    ) = dataOn<T>({}, topicCallback, withAck = false)

    protected inline fun <reified T : Any> dataOnWithAck(
        crossinline topicCallback: suspend () -> Topic
    ) = dataOn<T>({}, topicCallback, withAck = true)

    private inline fun <reified T : Any> dataOn(
        crossinline onStart: suspend (CoroutineMqttClient) -> Unit,
        crossinline topicCallback: suspend () -> Topic,
        withAck: Boolean
    ) = flowFromClient { client ->
        val topic = topicCallback()
        client.messagesOn(topic.path.withRobotName())
            .onStart { onStart(client) }
            .map { response ->
                val parsed = requestAdapter.fromRequest<T>(response.body)
                    .onFailure { Timber.e(it, "parse failed: ${response.body}") }
                    .getOrNull()

                when {
                    parsed == null -> {
                        // Try to recover metadata without payload → send /rejected
                        val metadata: MqttMetadata? = runCatching {
                            parse<MqttMetadata>(
                                JSONObject(response.body).getJSONObject("metadata").toString()
                            )
                        }.getOrNull()
                        onReject(response.topic, metadata, client)
                    }
                    else -> if (withAck) ack(response.topic, parsed.metadata, client)
                }
                parsed
            }
    }.filterNotNull()

    // ─── Application-level ACK: publish + wait for /accepted ────────────────
    protected suspend inline fun <reified T> publishResponse(
        client: CoroutineMqttClient,
        request: Request,
        timeoutMillis: Long = DEFAULT_PUBLISH_RESPONSE_TIMEOUT,
        retries: Int = DEFAULT_PUBLISH_RESPONSE_RETRIES,
        responseDescription: ResponseDescription =
            ResponseDescription("${request.topic}/$ACCEPTED_SUFFIX")
    ): Result<MqttPayload<T>?> = try {
        val response = client.publishWithResponse(
            request,
            responseDescription,
            RequestOptions(timeoutMillis = timeoutMillis, retries = retries)
        )
        client.notifyAck(true)
        requestAdapter.fromRequest(response.body)
    } catch (e: TimeoutException) {
        client.notifyAck(false)
        throw e
    }

    // ─── Helpers ────────────────────────────────────────────────────────────
    protected suspend fun ack(topic: String, metadata: MqttMetadata?, client: CoroutineMqttClient) {
        client.publish(makeRequest<Any?>("$topic/$ACCEPTED_SUFFIX", metadata = metadata, type = MqttType.ACK))
    }

    private suspend fun onReject(topic: String, metadata: MqttMetadata?, client: CoroutineMqttClient) {
        client.publish(makeRequest<Any?>("$topic/$REJECTED_SUFFIX", metadata = metadata, type = MqttType.FAILED))
    }

    suspend inline fun <reified T> makeRequest(
        topic: String,
        payload: T? = null,
        metadata: MqttMetadata? = null,
        type: MqttType? = null
    ) = requestAdapter.toRequest(topic, payload, metadata, type)

    // ... (elided: convenience overloads for `Topic` param + version suffix)

    @Suppress("BlockingMethodInNonBlockingContext")
    protected suspend inline fun <reified T> parse(content: String) =
        withContext(appDispatchers.io) { moshi.parseOrNull<T>(content) }

    companion object {
        const val ACK_TIME_OUT                     = 2_500L
        const val ACK_RETRIES                      = 1
        const val DEFAULT_PUBLISH_RESPONSE_TIMEOUT = 2_500L
        const val DEFAULT_PUBLISH_RESPONSE_RETRIES = 1
    }
}
