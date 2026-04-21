/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  Representative excerpt from the CoroutineMqttClient test suite (~19 scenarios
 *  in production). Shows how we exercise the reconnect state machine without
 *  ever touching a real broker.
 *
 *  Techniques on display:
 *
 *  - `TestCoroutineRule` → virtual-time dispatcher so `delay(5_000L)` executes
 *    instantly under `runTest { }`.
 *  - `slot<ConnectionListener>()` → lets us drive `onConnected()` manually to
 *    simulate "the broker accepted the connection".
 *  - `andThenAnswer` chain → first call throws, second call succeeds: exercises
 *    the retry path.
 *  - Parameterised helper `connectionErrorHandling(errorCode, tryAgain)` →
 *    one method covers every Paho reason code.
 *
 *  Excerpt truncated — production file has the full reason-code matrix,
 *  multi-topic response-filter tests, persistence-exception tests.
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.api

import com.softbankrobotics.plato.network.api.CoroutineMqttClient.RequestOptions
import com.softbankrobotics.plato.network.api.CoroutineMqttClient.ResponseDescription
import com.softbankrobotics.plato.network.model.Request
import com.softbankrobotics.plato.testing.rules.TestCoroutineRule
import io.mockk.*
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttException
import org.eclipse.paho.client.mqttv3.MqttException.*
import org.junit.Rule
import org.junit.Test
import kotlin.time.Duration.Companion.seconds

class CoroutineMqttClientTest {

    @get:Rule
    val dispatchersRule = TestCoroutineRule()

    private val options = spyk(MqttConnectOptions())
    private val connectionListenerSlot = slot<BlockingMqttClient.ConnectionListener>()
    private val blockingClient = mockk<BlockingMqttClient>(relaxed = true) {
        every { setConnectionListener(capture(connectionListenerSlot)) } just runs
    }
    private val coroutineClient = CoroutineMqttClient(
        blockingClient, options, dispatchersRule.dispatchers
    )

    // ─── 1. The happy path: publish triggers connect ────────────────────────
    @Test
    fun `connects client on publish`() = dispatchersRule.runTest {
        val request = Request("topic", "payload")
        every { blockingClient.connect(options) } answers {
            connectionListenerSlot.captured.onConnected()
        }

        coroutineClient.publish(request)

        verify(exactly = 1) { blockingClient.connect(options) }
    }

    // ─── 2. Concurrent publishes share one connect attempt ──────────────────
    // Critical property: N parallel publish() calls must NOT each trigger
    // their own connect(). The `connectionMutex` guarantees this.
    @Test
    fun `multiple calls to publish only tries to connect once`() = dispatchersRule.runTest {
        every { blockingClient.connect(options) } answers {
            connectionListenerSlot.captured.onConnected()
        }

        val r1 = async { coroutineClient.publish(Request("t1", "p")) }
        val r2 = async { coroutineClient.publish(Request("t2", "p")) }
        listOf(r1, r2).awaitAll()

        verify(exactly = 1) { blockingClient.connect(options) }
        verify(exactly = 1) { blockingClient.publish("t1", any(), any()) }
        verify(exactly = 1) { blockingClient.publish("t2", any(), any()) }
    }

    // ─── 3. Retry on server-side failure ────────────────────────────────────
    @Test
    fun `retries to connect when connection fails with MqttException`() = dispatchersRule.runTest {
        every { blockingClient.connect(options) } throws
            MqttException(REASON_CODE_SERVER_CONNECT_ERROR.toInt()) andThenAnswer {
            connectionListenerSlot.captured.onConnected()
        }

        coroutineClient.publish(Request("topic", "payload"))

        verify(exactly = 2) { blockingClient.connect(options) }
        verify(exactly = 1) { blockingClient.publish("topic", any(), any()) }
    }

    // ─── 4. Reason-code matrix ──────────────────────────────────────────────
    // One parameterised helper covers the whole Paho reason-code surface.
    private fun connectionErrorHandling(errorCode: Short, tryAgain: Boolean) =
        dispatchersRule.runTest {
            every { blockingClient.connect(options) } answers {
                launch {
                    delay(2.seconds)
                    connectionListenerSlot.captured.onConnected()
                }
                throw MqttException(errorCode.toInt())
            } andThen Unit

            coroutineClient.publish(Request("topic", "payload"))

            verify(exactly = if (tryAgain) 2 else 1) { blockingClient.connect(any()) }
        }

    @Test fun `REASON_CODE_CONNECT_IN_PROGRESS → retry`() =
        connectionErrorHandling(REASON_CODE_CONNECT_IN_PROGRESS, tryAgain = true)

    @Test fun `REASON_CODE_CLIENT_CONNECTED → no retry`() =
        connectionErrorHandling(REASON_CODE_CLIENT_CONNECTED, tryAgain = false)

    @Test fun `REASON_CODE_CLIENT_DISCONNECTING → no retry`() =
        connectionErrorHandling(REASON_CODE_CLIENT_DISCONNECTING, tryAgain = false)

    @Test fun `REASON_CODE_CLIENT_CLOSED → no retry`() =
        connectionErrorHandling(REASON_CODE_CLIENT_CLOSED, tryAgain = false)

    @Test fun `REASON_CODE_SERVER_CONNECT_ERROR → retry`() =
        connectionErrorHandling(REASON_CODE_SERVER_CONNECT_ERROR, tryAgain = true)

    // ... (elided: publishWithResponse success / timeout / multi-retry tests,
    //      multi-topic response-filter tests, persistence-exception tests)
}
