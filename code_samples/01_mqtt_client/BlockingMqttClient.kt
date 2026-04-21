/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  Thin wrapper around `org.eclipse.paho.client.mqttv3.MqttClient` that:
 *
 *  1. Applies the UuidManager deduplication filter before delivering payloads
 *     (robot sometimes emits the same MQTT message multiple times after network
 *     hiccups — we skip duplicates based on `metadata.request_id`).
 *
 *  2. Routes all subscriptions through `MessageDispatcher`, which reference-counts
 *     Paho-level subscriptions per topic. Many Kotlin listeners on the same topic
 *     cost exactly ONE Paho subscription → less broker load, less decoding.
 *
 *  3. Centralises publish flags: ALL publishes are QoS 0 + retained = true.
 *     See `publish()` body — that single line is the entire transport policy.
 *
 *  Excerpt sanitized — imports preserved, no business logic inside.
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.api

import org.eclipse.paho.client.mqttv3.*
import timber.log.Timber

internal class BlockingMqttClient(
    private val mqttClient: MqttClient,
    private val uuidManager: UuidManager
) {

    // One dispatcher per topic filter → ref-counted Paho subscription.
    private val dispatchers = mutableMapOf<String, MessageDispatcher>()

    fun connect(options: MqttConnectOptions) {
        mqttClient.connect(options)
    }

    fun subscribe(topicFilter: String, callback: (String, String) -> Unit): Subscription {
        synchronized(dispatchers) {
            val listener = IMqttMessageListener { topic, message ->
                val payload = String(message.payload)
                // Skip if UUID has already been seen in the last 10 messages
                if (uuidManager.uuidUncap(topic, payload)) {
                    callback(topic, payload)
                }
            }

            val dispatcher = dispatchers[topicFilter]
                ?: MessageDispatcher(mqttClient, topicFilter).also { dispatchers[topicFilter] = it }

            dispatcher.addListener(listener)
            return Subscription(dispatcher, listener)
        }
    }

    /**
     * The ONLY publish call-site in the app.
     *
     * QoS = 0     → no PUBACK round-trip. Latency wins on a LAN broker.
     * retained    → broker keeps the last value; new subscribers get it on
     *               connect without the publisher having to republish. This is
     *               our "free catch-up on reconnect" mechanism.
     *
     * Delivery guarantee is enforced ABOVE this layer via
     * `CoroutineMqttClient.publishWithResponse()` (application-level ACK).
     */
    fun publish(topic: String, payload: ByteArray, timeout: Long) {
        mqttClient.timeToWait = timeout
        mqttClient.publish(topic, payload, 0 /* QoS */, true /* retained */)
    }

    fun setConnectionListener(listener: ConnectionListener?) {
        if (listener == null) {
            mqttClient.setCallback(null); return
        }
        mqttClient.setCallback(object : MqttCallbackExtended {
            override fun connectComplete(reconnect: Boolean, serverURI: String?) = listener.onConnected()
            override fun connectionLost(cause: Throwable?)                       = listener.onDisconnected()
            override fun messageArrived(topic: String?, message: MqttMessage?)   = Unit
            override fun deliveryComplete(token: IMqttDeliveryToken?)            = Unit
        })
    }

    fun disconnect() {
        try {
            mqttClient.disconnect()
        } catch (e: MqttException) {
            Timber.e(e, "disconnect failed; forcing")
            runCatching { mqttClient.disconnectForcibly() }
        }
    }

    class Subscription(
        private val dispatcher: MessageDispatcher,
        private val listener: IMqttMessageListener
    ) {
        fun unsubscribe() = dispatcher.removeListener(listener)
    }

    interface ConnectionListener {
        fun onConnected()
        fun onDisconnected()
    }
}
