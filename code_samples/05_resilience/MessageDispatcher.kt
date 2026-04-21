/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  Reference-counted Paho subscription sharing.
 *
 *  When two ViewModels listen to the same topic, we don't want two Paho
 *  subscriptions — that's two network subscribes, two decoding paths, and
 *  the broker would deliver each message twice to our client.
 *
 *  So:
 *  - The first Kotlin listener on a topic triggers ONE `paho.subscribe(topic)`.
 *  - Subsequent listeners are just added to the in-memory list.
 *  - When the last listener unregisters, we `paho.unsubscribe(topic)`.
 *
 *  `synchronized(listeners)` is enough here because the critical section is
 *  tiny (list add/remove + 1 conditional). A `ReentrantReadWriteLock` would
 *  be premature.
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.api

import org.eclipse.paho.client.mqttv3.IMqttMessageListener
import org.eclipse.paho.client.mqttv3.MqttClient
import org.eclipse.paho.client.mqttv3.MqttException
import timber.log.Timber

internal class MessageDispatcher(
    private val mqttClient: MqttClient,
    private val topicFilter: String
) {
    private val listeners = mutableListOf<IMqttMessageListener>()

    fun addListener(listener: IMqttMessageListener) {
        synchronized(listeners) {
            listeners.add(listener)
            if (listeners.size == 1) subscribe()     // first listener → actual subscribe
        }
    }

    fun removeListener(listener: IMqttMessageListener) {
        synchronized(listeners) {
            listeners.remove(listener)
            if (listeners.isEmpty()) unsubscribe()   // last listener left → unsubscribe
        }
    }

    private fun subscribe() {
        mqttClient.subscribe(topicFilter) { topic, message ->
            synchronized(listeners) {
                // Fan out to all currently-registered listeners
                listeners.forEach { it.messageArrived(topic, message) }
            }
        }
    }

    private fun unsubscribe() {
        try {
            mqttClient.unsubscribe(topicFilter)
        } catch (e: MqttException) {
            Timber.e(e, "unsubscribe failed for $topicFilter")
        }
    }
}
