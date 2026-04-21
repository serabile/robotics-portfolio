/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  Envelope builder / parser.
 *
 *  - `toRequest(...)`    wraps any `T` into a `MqttPayload<T>`, serializes it
 *                        with Moshi, and formats the topic with the current
 *                        robot thingName (`format(%s)`).
 *  - `fromRequest<T>(s)` inverse: JSON → typed MqttPayload<T>, inside a
 *                        `runCatching` so malformed messages become a
 *                        `Result.failure` instead of crashing the listener.
 *
 *  Note the `reified T` + `getType<T>()` trick: the Moshi adapter is picked
 *  based on the concrete generic type passed by the caller — no type erasure
 *  surprises, no manual JsonAdapter wiring at each call-site.
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.staff

import com.softbankrobotics.plato.core.AppDispatchers
import com.softbankrobotics.plato.network.model.*
import com.softbankrobotics.plato.network.robot.RobotEnvironment
import com.softbankrobotics.plato.network.utils.getType
import com.softbankrobotics.plato.network.utils.toJson
import com.squareup.moshi.JsonAdapter
import com.squareup.moshi.Moshi
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withContext
import kotlin.Result

class RequestAdapter(
    val moshi: Moshi,
    val dispatchers: AppDispatchers,
    private val robotEnvironment: RobotEnvironment?
) {

    suspend inline fun <reified T> toRequest(
        topic: String,
        payload: T? = null,
        metadata: MqttMetadata? = null,
        type: MqttType? = null
    ) = when {
        // Robot-facing topic → wrap in MqttPayload envelope
        topic.contains(Topics.APP_PREFIX) -> Request(
            topic = topic.withRobotName(),
            payload = MqttPayload(
                metadata = metadata ?: MqttMetadata(),
                payload = payload,
                type = type
            ).toJson().getOrThrow()
        )
        // Cloud / KPI topic → no envelope, raw payload
        else -> Request(topic.withRobotName(), moshi.toJson(payload))
    }

    suspend inline fun <reified T> fromRequest(content: String): Result<MqttPayload<T>?> =
        withContext(dispatchers.io) {
            kotlin.runCatching {
                val type = getType<T>()
                val adapter: JsonAdapter<MqttPayload<T>> = moshi.adapter(type)
                adapter.fromJson(content)
            }
        }

    suspend inline fun <reified T> MqttPayload<T>.toJson(): Result<String> =
        withContext(dispatchers.io) {
            kotlin.runCatching {
                val type = getType<T>()
                val adapter: JsonAdapter<MqttPayload<T>> = moshi.adapter(type)
                adapter.toJson(this@toJson) ?: ""
            }
        }

    /** Fills the `%s` placeholder in the topic template with the robot's thingName. */
    suspend fun String.withRobotName() =
        format(robotEnvironment?.robotThingNameFlow?.first())
}
