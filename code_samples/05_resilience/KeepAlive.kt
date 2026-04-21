/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  Application-level heartbeat, layered ON TOP of Paho's MQTT keep-alive.
 *
 *  Why two heartbeats?
 *  - Paho's MQTT keep-alive detects TCP-level failure — but half-open sockets
 *    (Wi-Fi dies silently, NAT dropped the mapping) can take 1.5× the keep-
 *    alive interval to surface. Too slow for teleop UX.
 *  - Our app-level heartbeat publishes a tiny message on a dedicated topic
 *    every 7s. The receiver times out after 10s of silence and flips the
 *    "link dead" banner.
 *
 *  Embedded tablet runs KeepAliveSender.
 *  Remote tablet runs KeepAliveReceiver.
 *  (Koin module picks the right one per flavor — see NetworkModule.)
 *
 *  Two small files combined here.
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.staff

import com.softbankrobotics.plato.core.AppComponent
import com.softbankrobotics.plato.core.AppDispatchers
import com.softbankrobotics.plato.core.SafeCoroutineScope
import com.softbankrobotics.plato.core.utils.cancelAndJoinChildren
import com.softbankrobotics.plato.network.mqtt.KeepAliveApiSource
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch

// ═══════════════════════════════════════════════════════════════════════════════
//  Embedded (onboard) tablet — sends a heartbeat every 7 seconds
// ═══════════════════════════════════════════════════════════════════════════════
class KeepAliveSender(
    private val keepAliveApiSource: KeepAliveApiSource,
    dispatchers: AppDispatchers
) : AppComponent, SafeCoroutineScope(dispatchers.io) {

    override suspend fun startComponent() {
        launch {
            while (isActive) {
                keepAliveApiSource.sendKeepAlive()
                delay(DELAY_BETWEEN_KEEP_ALIVE)
            }
        }
    }

    override suspend fun stopComponent() {
        coroutineContext.cancelAndJoinChildren()
    }

    companion object {
        private const val DELAY_BETWEEN_KEEP_ALIVE = 7_000L
    }
}


// ═══════════════════════════════════════════════════════════════════════════════
//  Remote (operator) tablet — fires `false` if no heartbeat for 10 seconds
// ═══════════════════════════════════════════════════════════════════════════════
class KeepAliveReceiver(
    private val keepAliveApiSource: KeepAliveApiSource
) {
    fun isKeepAliveReceived(): Flow<Boolean> = keepAliveApiSource.keepAliveFlow
        // `transformLatest` → every heartbeat cancels the previous `delay`.
        // If no new heartbeat arrives within KEEP_ALIVE_DEAD, we emit `false`.
        .transformLatest {
            emit(true)
            keepAliveApiSource.notifyAckOk()
            delay(KEEP_ALIVE_DEAD)
            emit(false)
        }
        .onStart { emit(true) }           // optimistic: assume alive at startup
        .distinctUntilChanged()

    companion object {
        private const val KEEP_ALIVE_DEAD = 10_000L
    }
}
