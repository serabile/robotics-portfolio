/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  Every MQTT message in the app is a JSON envelope with this exact shape:
 *
 *    {
 *      "metadata": {
 *        "request_id": "<UUID>",
 *        "client_type": "REMOTE_TABLET",
 *        "client_id":   "<deviceId>"
 *      },
 *      "type": "SUCCESS" | "FAILED" | "ACK",
 *      "payload": { ... domain object ... }
 *    }
 *
 *  - `metadata.request_id` → correlates a request with its /accepted response
 *    AND is used by UuidManager to deduplicate echoed messages.
 *  - `type` at the envelope level → lets us distinguish ACK from real business
 *    response without parsing the payload.
 *  - `payload` is decoded by Moshi via a PolymorphicJsonAdapterFactory, so a
 *    sealed class like `JobStateApi.Navigating | Waiting | Failed` serializes
 *    to `{ "type": "navigating", ... }` automatically.
 *
 *  Three files combined here for readability: MqttPayload, MqttMetadata, MqttType.
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.model

import com.squareup.moshi.Json
import java.util.UUID

data class MqttPayload<T>(
    val metadata: MqttMetadata? = MqttMetadata(),
    val type: MqttType? = null,
    val payload: T?,
)

data class MqttMetadata(
    @Json(name = "request_id")
    val uuid: String = UUID.randomUUID().toString(),

    @Json(name = "client_type")
    val clientType: String? = null,

    @Json(name = "client_id")
    val clientId: String? = null
)

enum class MqttType {
    SUCCESS,
    FAILED,
    ACK
}
