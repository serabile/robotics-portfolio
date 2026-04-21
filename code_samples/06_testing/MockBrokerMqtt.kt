/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  In-memory fake MQTT broker used in unit tests.
 *
 *  Problem: running tests against a real Paho broker (or even a mocked Paho
 *  with EasyMock-style mocks) is painful and flaky. We want fast, deterministic
 *  tests of the whole MQTT stack.
 *
 *  Solution: MockK `slot` captures the arguments Paho would pass to
 *  `subscribe(topic, listener)` and `publish(topic, payload, qos, retained)`.
 *  We then simulate the broker by:
 *
 *   - remembering published payloads in a Map → tests can assert on them.
 *   - remembering listener instances in a Map → tests can push canned
 *     responses back through them via `listener.messageArrived(...)`.
 *
 *  Bonus: initKoin() starts the real Koin graph with the fake client injected,
 *  so tests can use the actual API sources without any additional wiring.
 *
 *  Typical test shape:
 *    broker.setAcceptedResponse(Topic.Jobs.RequestJob, jobResponseJson)
 *    api.sendJobsRequests(Skip) shouldBe Success(...)
 *    broker.getPublishedPayload(Topic.Jobs.RequestJob) shouldContain "skip"
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.broker

import android.content.Context
import android.content.pm.PackageManager
import com.softbankrobotics.plato.core.AppDispatchers
import com.softbankrobotics.plato.network.api.FakeClientFactoryImpl
import com.softbankrobotics.plato.network.api.MQTTClientProvider
import com.softbankrobotics.plato.network.api.MqttClientFactory
import com.softbankrobotics.plato.network.certificat.provider.CertificateProvider
import com.softbankrobotics.plato.network.initNetworkModule
import com.softbankrobotics.plato.network.model.Result
import com.softbankrobotics.plato.network.model.Topic
import com.softbankrobotics.plato.network.robot.RobotEnvironment
import com.softbankrobotics.plato.network.utils.toSanitize
import com.softbankrobotics.plato.network.wifi.WifiStateProvider
import io.mockk.*
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flowOf
import org.eclipse.paho.client.mqttv3.*
import org.koin.core.KoinApplication
import org.koin.core.context.startKoin
import org.koin.core.context.stopKoin
import org.koin.dsl.module
import java.io.File
import java.util.UUID

class MockBrokerMqtt {

    // MockK relaxed client — all methods no-op unless we override them
    internal val client: MqttClient = mockk(relaxed = true)

    // In-memory state of the "broker"
    private val responses = mutableMapOf<String, String>()
    private val published = mutableMapOf<String, String>()
    private val listeners = mutableMapOf<String, IMqttMessageListener>()

    // Argument slots — MockK captures invocation arguments into these
    private val slotConnection = slot<MqttCallbackExtended>()
    private val slotTopic      = slot<String>()
    private val slotListener   = slot<IMqttMessageListener>()
    private val slotPublished  = slot<ByteArray>()

    private val certificateProvider: CertificateProvider = mockk {
        coEvery { discoveryRequestsFlow } returns flowOf(Result.of { mockk(relaxed = true) })
        coEvery { connectionInfoFlow }    returns flowOf(Result.of { mockk(relaxed = true) })
    }
    private val robotEnvironment: RobotEnvironment = mockk {
        coEvery { robotThingNameFlow } returns flowOf(DEFAULT_THINGNAME)
    }
    private val mqttClientFactory: MqttClientFactory = FakeClientFactoryImpl(client)

    init {
        // Capture the connection callback → instantly signal "connected"
        every { client.setCallback(capture(slotConnection)) } answers {
            slotConnection.captured.connectComplete(true, "")
        }

        // Capture every subscription in `listeners` so we can replay responses
        coEvery { client.subscribe(capture(slotTopic), capture(slotListener)) } answers {
            listeners[slotTopic.captured.replace("+", "1.0.0")] = slotListener.captured
        }

        // Capture every publish → store payload + auto-reply if a canned
        // /accepted response is registered for this topic.
        coEvery { client.publish(capture(slotTopic), capture(slotPublished), any(), any()) } answers {
            published[slotTopic.captured] = String(slotPublished.captured)
            val responseTopic = slotTopic.captured + "/accepted"
            responses[responseTopic]?.let {
                listeners[responseTopic]?.messageArrived(responseTopic, MqttMessage(it.toByteArray()))
            }
        }
    }

    // ─── Test helpers ────────────────────────────────────────────────────────
    fun initKoin(appDispatchers: AppDispatchers): KoinApplication = startKoin {
        modules(
            module {
                single { mockk<WifiStateProvider>() }
                single { mockk<Context>(relaxed = true) }
                single { mockk<PackageManager>(relaxed = true) }
                single { appDispatchers }
            },
            initNetworkModule(
                remote = false,
                externalFilesDir = File("./"),
                internalFilesDir = File("./"),
                contentResolver = mockk()
            ),
            // Override the real injected classes with our fakes
            module {
                single { certificateProvider }
                single { mqttClientFactory }
                single { robotEnvironment }
            }
        )
    }.also {
        it.koin.get<MQTTClientProvider>().start()
        // Force deterministic UUIDs so test assertions on envelope.metadata stay stable
        mockkStatic(UUID::randomUUID)
        every { UUID.randomUUID() } returns UUID.fromString(DEFAULT_UUID)
    }

    fun clean() {
        unmockkStatic(UUID::randomUUID)
        stopKoin()
    }

    // Assert what the app published
    suspend fun getPublishedPayload(topic: Topic): String =
        published[topic.withRobotName(robotEnvironment)]?.toSanitize().orEmpty()

    // Register a canned /accepted response — auto-sent on matching publish
    suspend fun setAcceptedResponse(topic: Topic, payload: String) {
        responses[topic.accepted().withRobotName(robotEnvironment)] = payload
    }

    // Inject an arbitrary broker → client message
    suspend fun send(topic: Topic, payload: String) {
        val path = topic.withRobotName(robotEnvironment)
        listeners[path]?.messageArrived(path, MqttMessage(payload.toByteArray()))
    }

    companion object {
        const val DEFAULT_THINGNAME = "FAKE_ROBOT_THINGNAME"
        const val DEFAULT_UUID      = "ed2440ba-b883-49a1-b715-6f61cf3ce41e"
    }
}

private suspend fun Topic.withRobotName(robotEnvironment: RobotEnvironment): String =
    withVersion().format(robotEnvironment.robotThingNameFlow.first())
