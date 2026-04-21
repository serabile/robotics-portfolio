/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  Deduplication filter.
 *
 *  Problem: after a transient network glitch, the robot sometimes republishes
 *  the SAME MQTT message two or three times in quick succession. We don't
 *  want the UI to process it twice (e.g. trigger "mission started" twice).
 *
 *  Solution: every message carries `metadata.request_id` (a UUID). We keep
 *  a rolling window of the last 10 UUIDs we've seen. If we see the same
 *  UUID again, we drop the message.
 *
 *  - `ConcurrentLinkedQueue` → thread-safe, FIFO eviction, no lock needed.
 *  - `UUID_SIZE_MAX = 10`    → small enough to keep O(n) check negligible,
 *                              big enough to survive brief bursts.
 *  - Only applied on robot-topic messages (`APP_PREFIX = "robot"`), cloud
 *    topics bypass this filter.
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.api

import androidx.annotation.VisibleForTesting
import com.softbankrobotics.plato.network.model.MqttPayload
import com.softbankrobotics.plato.network.utils.getType
import com.squareup.moshi.JsonAdapter
import com.squareup.moshi.Moshi
import timber.log.Timber
import java.util.concurrent.ConcurrentLinkedQueue

class UuidManager(private val moshi: Moshi) {

    private val uuidList = ConcurrentLinkedQueue<String>()

    @VisibleForTesting(otherwise = VisibleForTesting.PRIVATE)
    fun getUuidsList() = uuidList

    /** Returns `true` if the message should be delivered (not a duplicate). */
    fun uuidUncap(topic: String, content: String): Boolean = when {
        topic.contains(APP_PREFIX) -> checkRobotPath(content)
        else -> true   // cloud / KPI topics are not deduplicated
    }

    private fun checkRobotPath(content: String): Boolean {
        val payload: MqttPayload<Any>? = parsePayload(content)
        return payload?.let { verifyUniqueMessage(it.metadata?.uuid ?: "") } ?: true
    }

    private inline fun <reified T : Any> parsePayload(content: String) = try {
        val type = getType<T>()
        val adapter: JsonAdapter<MqttPayload<T>> = moshi.adapter(type)
        adapter.fromJson(content)
    } catch (e: Exception) {
        Timber.e(e, "parsePayload failed"); null
    }

    private fun verifyUniqueMessage(uuid: String): Boolean =
        if (uuidList.contains(uuid)) {
            false                   // already seen → drop
        } else {
            saveUuid(uuid); true    // new → keep
        }

    private fun saveUuid(uuid: String) {
        if (uuidList.size == UUID_SIZE_MAX) uuidList.remove()  // FIFO eviction
        uuidList.add(uuid)
    }

    companion object {
        const val UUID_SIZE_MAX = 10
        const val APP_PREFIX    = "robot"
    }
}
