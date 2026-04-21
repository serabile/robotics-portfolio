/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  Full mutual-TLS 1.2 setup + AWS IoT Greengrass Discovery + certificate
 *  expiration detection.
 *
 *  The flow on every fresh connection:
 *
 *   1. DiscoveryRequest is emitted by the upstream enrollment flow
 *      (private key in Android Keystore + signed X.509 cert from the cloud).
 *
 *   2. We build an SSLContext for TLSv1.2, plug in the cert as the client
 *      identity, then call the Greengrass Discovery HTTPS API to learn
 *      where the local broker lives + which group-CAs to trust.
 *
 *   3. We build a second SSLContext for the MQTT client: same client key +
 *      a TrustManager loaded from the group CAs.
 *
 *   4. We emit `ConnectionInfo(...)` downstream so MQTTClientProvider can
 *      build the MQTT client. We ALSO start a `delay(expiration - now)` →
 *      when the cert expires, we emit `Result.Failure(CertificateExpired)`
 *      which tears the whole client down and triggers renewal upstream.
 *
 *  Port 8883 = standard MQTT-over-TLS.
 *
 *  Honest weak spot visible below: hostname verification is disabled because
 *  the Greengrass broker is a LAN IP, not a DNS name. Mitigation: the CA
 *  chain still validates. Fix would be to issue certs with `IP SAN`.
 *
 *  Provisioning / renewal HTTPS calls (CSR) are in a sister class
 *  (TabletCertificateProvider) — elided here.
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.certificat.provider

import com.softbankrobotics.plato.core.AppDispatchers
import com.softbankrobotics.plato.core.SafeCoroutineScope
import com.softbankrobotics.plato.network.api.CoroutineMqttClient
import com.softbankrobotics.plato.network.api.RetrofitBuilder
import com.softbankrobotics.plato.network.api.RetrofitTimeout
import com.softbankrobotics.plato.network.certificat.security.asCertificate
import com.softbankrobotics.plato.network.data.ConnectivityInfoPreferences
import com.softbankrobotics.plato.network.discovery.*
import com.softbankrobotics.plato.network.model.*
import com.softbankrobotics.plato.network.robot.RobotEnvironment
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.*
import okhttp3.ConnectionSpec
import timber.log.Timber
import java.io.EOFException
import java.security.KeyStore
import java.security.PrivateKey
import java.security.cert.X509Certificate
import java.time.*
import java.util.*
import javax.net.ssl.*
import kotlin.time.Duration.Companion.seconds

abstract class CertificateProvider(
    protected val retrofitBuilder: RetrofitBuilder,
    protected val robotEnvironment: RobotEnvironment,
    private val connectivityInfoPreferences: ConnectivityInfoPreferences,
    dispatchers: AppDispatchers
) : SafeCoroutineScope(dispatchers.io) {

    internal abstract suspend fun requestCertificateCreation(data: DataForDeviceCertificatesCreation): BasicResult<Unit>
    internal abstract suspend fun requestCertificateRenewal(client: BasicResult<CoroutineMqttClient>): BasicResult<Unit>

    internal abstract val discoveryRequestsFlow: Flow<BasicResult<DiscoveryRequest>>

    // ─── Public output: reactive connection info ───────────────────────────
    // Downstream (MQTTClientProvider) collects this and rebuilds the client
    // on every new value.
    val connectionInfoFlow: Flow<BasicResult<ConnectionInfo>> by lazy {
        discoveryRequestsFlow
            .transformLatest { result -> emitAll(discovery(result)) }
            .shareIn(this, SharingStarted.Lazily, replay = 1)
    }

    private fun discovery(
        requestResult: BasicResult<DiscoveryRequest>
    ): Flow<BasicResult<ConnectionInfo>> = when (requestResult) {
        is Result.Failure -> flowOf(requestResult)
        is Result.Success -> flow { getConnectionInfo(requestResult.value) }
            .retryWhen { cause, attempt -> shouldRetry(cause, attempt) }
            .catch { e -> catchDiscoveryThrowable(e) }
    }

    private suspend fun FlowCollector<BasicResult<ConnectionInfo>>.getConnectionInfo(
        discoveryRequest: DiscoveryRequest
    ) {
        val connectionInfo = discovery(discoveryRequest)
        emit(Result.Success(connectionInfo))

        // ─── Cert-expiration watchdog ──────────────────────────────────────
        // When the cert expires, emit Failure → tears down the MQTT client
        // and triggers the renewal flow upstream.
        val now = LocalDateTime.now()
        val expiration = connectionInfo.expirationDate
            .toInstant().atZone(ZoneId.systemDefault()).toLocalDateTime()
        val duration = Duration.between(now, expiration)
        if (!duration.isNegative) {
            delay(duration.toMillis())
            emit(Result.Failure(CertificateExpiredException(connectionInfo.expirationDate)))
        }
    }

    private suspend fun FlowCollector<BasicResult<ConnectionInfo>>.shouldRetry(
        cause: Throwable, attempt: Long
    ): Boolean {
        if (cause is Exception && !cause.meansTheCertificateIsInvalid()) {
            emit(Result.Failure(cause))
            delay(DELAY_BETWEEN_RETRIES_IN_S.seconds)
            return true
        }
        return false
    }

    private suspend fun FlowCollector<BasicResult<ConnectionInfo>>.catchDiscoveryThrowable(e: Throwable) {
        val failure = when {
            e.meansTheCertificateIsInvalid() -> CertificateInvalidException()
            e is Exception                    -> e
            else                              -> null
        }
        failure?.let { emit(Result.Failure(it)) }
    }

    // AWS IoT signals "cert invalid" via EOF during TLS → we pattern-match on it.
    private fun Throwable.meansTheCertificateIsInvalid(): Boolean =
        this is EOFException || this.cause is EOFException

    // ─── Core: build SSLContext + resolve broker endpoint ──────────────────
    @Throws
    private suspend fun discovery(request: DiscoveryRequest): ConnectionInfo {
        val keyPassword = "password"

        // 1. KeyStore with our client identity (private key + signed cert)
        val keystore = KeyStore.getInstance(KeyStore.getDefaultType()).apply {
            load(null)
            setKeyEntry("greengrass", request.key, keyPassword.toCharArray(), arrayOf(request.certificate))
        }
        val kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm())
            .apply { init(keystore, keyPassword.toCharArray()) }

        // 2. SSLContext for the Greengrass Discovery HTTPS call
        val context: SSLContext = SSLContext.getInstance("TLSv1.2").apply {
            init(kmf.keyManagers, null, null)
        }

        // 3. Call Discovery — returns broker endpoint + group CAs
        val discoveryApiService = retrofitBuilder.build<DiscoveryApiService>(
            baseUrl = request.endpoint,
            sslSocketFactory = context.socketFactory,
            connectionSpecs = listOf(ConnectionSpec.MODERN_TLS),
            timeout = RetrofitTimeout.inSeconds(call = 30, connect = 30)
        )

        val (connectivity, cas) = try {
            val greengrass = discoveryApiService.greenGrassDiscover(request.thingName)
            robotEnvironment.setSiteThingName(
                greengrass.ggGroups.first().cores.first().thingArn.extractSiteThingName()
            )
            val (_, cores, cas) = greengrass.ggGroups.first()
            val connectivity = cores.first().connectivity.findConnectivity()
            connectivity?.let { connectivityInfoPreferences.setConnectivityInfo(it) }
            connectivityInfoPreferences.setCas(cas.toSet())
            Pair(connectivity, cas)
        } catch (e: Exception) {
            // Fallback to cached broker info — enables offline restarts
            val cachedConn = connectivityInfoPreferences.getConnectivityInfo()
            val cachedCas  = connectivityInfoPreferences.getCas()
            if (cachedConn == null || cachedCas == null) throw e
            Pair(cachedConn, cachedCas)
        }

        // 4. TrustStore = group CAs → builds the MQTT-level SSLContext
        val trustStore = KeyStore.getInstance(KeyStore.getDefaultType()).apply { load(null) }
        cas.forEachIndexed { i, ca ->
            trustStore.setCertificateEntry("greengrass-core-$i", ClientCertificate(ca).asCertificate())
        }
        val tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
            .apply { init(trustStore) }
        context.init(kmf.keyManagers, tmf.trustManagers, null)

        val coreIP = request.staticCoreIp ?: connectivity?.hostname ?: error("no core IP")
        val endpoint = "$coreIP:$TMP_DEFAULT_PORT"

        return ConnectionInfo(
            endpoint = "ssl://$endpoint",
            clientId = request.thingName,
            socketFactory = context.socketFactory,
            expirationDate = request.certificate.notAfter
        )
    }

    private fun String.extractSiteThingName() = split('/').last()

    // ─── Data classes ──────────────────────────────────────────────────────
    data class DiscoveryRequest(
        val endpoint: String,
        val key: PrivateKey,              // from Android Keystore
        val certificate: X509Certificate, // signed by cloud
        val clientId: String,
        val thingName: String,
        val staticCoreIp: String? = null
    )

    data class ConnectionInfo(
        val endpoint: String,
        val clientId: String,
        val socketFactory: SSLSocketFactory,
        val expirationDate: Date
    ) {
        fun isValid(): Boolean {
            val c = Calendar.getInstance(TimeZone.getTimeZone("GMT"))
            return expirationDate.after(c.time)
        }
    }

    companion object {
        private const val DELAY_BETWEEN_RETRIES_IN_S = 10
        const val TMP_DEFAULT_PORT = 8883           // MQTT-over-TLS
    }
}
