/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  Builds the Paho `MqttConnectOptions` that the rest of the app runs on.
 *  Every line of `MqttConnectOptions { … }` is a deliberate tuning decision.
 *
 *  Also: the `clientFlow` is the "reactive client factory" — whenever the
 *  certificate / connection info changes, the old client is disconnected and
 *  a new one is emitted. Downstream collectors use `flatMapLatest` to switch
 *  to the new client transparently.
 *
 *  Excerpt sanitized — discovery-specific classes elided.
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.api

import com.softbankrobotics.plato.core.AppDispatchers
import com.softbankrobotics.plato.core.SafeCoroutineScope
import com.softbankrobotics.plato.network.certificat.provider.CertificateProvider
import com.softbankrobotics.plato.network.model.BasicResult
import com.softbankrobotics.plato.network.model.Result
import kotlinx.coroutines.flow.*
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import timber.log.Timber

internal interface IMQTTClientProvider {
    val clientFlow: Flow<Result<CoroutineMqttClient, Exception>>
}

internal class MQTTClientProvider(
    private val mqttClientFactory: MqttClientFactory,
    certificateProvider: CertificateProvider,
    private val uuidManager: UuidManager,
    private val appDispatchers: AppDispatchers
) : IMQTTClientProvider, SafeCoroutineScope(appDispatchers.io) {

    private var lastClient: CoroutineMqttClient? = null
    private val startedFlow = MutableStateFlow(false)

    override val clientFlow: Flow<BasicResult<CoroutineMqttClient>> =
        combineTransform(startedFlow, certificateProvider.connectionInfoFlow) { started, conn ->
            if (started) emit(conn)
        }
        // `transformLatest` → when cert changes, cancel the old client pipeline
        .transformLatest { connectionInfoResult ->
            lastClient?.disconnect()                 // graceful teardown
            lastClient = null

            when (connectionInfoResult) {
                is Result.Failure -> emit(connectionInfoResult)
                is Result.Success -> emitAll(createClient(connectionInfoResult.value))
            }
        }
        // shareIn so N subscribers share the ONE active client
        .shareIn(this, SharingStarted.Lazily, replay = 1)

    fun start() { startedFlow.tryEmit(true) }

    private fun createClient(
        connectionInfo: CertificateProvider.ConnectionInfo
    ) = flow<BasicResult<CoroutineMqttClient>> {

        // ═══════════════════════════════════════════════════════════════════════
        //  TUNING KNOBS — every line justified
        // ═══════════════════════════════════════════════════════════════════════
        val options = MqttConnectOptions().apply {

            // Pre-built SSLSocketFactory that pins the Greengrass group CA
            // and the per-tablet client cert (see CertificatProvider).
            socketFactory = connectionInfo.socketFactory

            // 3s connect attempt → fail fast so our back-off can kick in.
            connectionTimeout = CONNECTION_TIMEOUT_IN_S

            // Greengrass broker is on a LAN IP, not a DNS name — strict
            // hostname verification would always fail. Security is carried
            // by the X.509 CA chain, not the hostname.
            isHttpsHostnameVerificationEnabled = false
            setSSLHostnameVerifier { _, _ -> true }

            // Paho's own reconnect loop (layer 1). Our coroutine loop
            // (layer 2, in CoroutineMqttClient) handles the cases Paho gives up on.
            isAutomaticReconnect = true
            maxReconnectDelay = MAX_RECONNECT_DELAY_IN_MS   // 1s

            // Persistent session on the broker → subscriptions survive
            // disconnects, retained messages replay on reconnect.
            isCleanSession = false
        }

        val client = mqttClientFactory.createMqttClient(
            connectionInfo.endpoint,
            connectionInfo.clientId,
            uuidManager,
            options,
            appDispatchers
        )
        lastClient = client
        emit(Result.Success(client))
        client.ensureConnection()    // kick off the actual TCP+TLS handshake
    }.catch { e ->
        Timber.e(e, "client creation failed")
        if (e is Exception) emit(Result.Failure(e))
    }

    private companion object {
        const val CONNECTION_TIMEOUT_IN_S   = 3
        const val MAX_RECONNECT_DELAY_IN_MS = 1_000
    }
}
