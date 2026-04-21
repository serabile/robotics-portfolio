/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  Concrete domain source built on top of MqttVersionApiService.
 *
 *  Shows the payoff of the base class: every operation is ~5 lines.
 *
 *  Notice two patterns:
 *
 *  A. "Send a command, suspend for the typed response" (strong guarantee)
 *     → `sendJobsRequests` uses `publishResponse<JobResponseApi>` which
 *       publishes on `robot/<thing>/1.0.0/jobs/request` and suspends until a
 *       JSON payload arrives on `…/accepted`. Timeout = 5s, no automatic retry.
 *
 *  B. "Listen to a broadcast state" (eventual consistency)
 *     → `receiveJobsStates()` returns a Flow<JobStateApi> that the repository
 *       can `shareIn` to N ViewModels without paying N Paho subscriptions.
 *
 *  Every topic is referenced by its sealed-class object — no magic strings.
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.mqtt.impl

import com.softbankrobotics.plato.core.AppDispatchers
import com.softbankrobotics.plato.network.api.IMQTTClientProvider
import com.softbankrobotics.plato.network.model.*
import com.softbankrobotics.plato.network.mqtt.JobsApiSource
import com.softbankrobotics.plato.network.robot.RobotEnvironment
import com.softbankrobotics.plato.network.staff.RequestAdapter
import com.squareup.moshi.Moshi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map

internal class MqttJobsApiSource(
    requestAdapter: RequestAdapter,
    moshi: Moshi,
    robotEnvironment: RobotEnvironment,
    appDispatchers: AppDispatchers,
    clientProvider: IMQTTClientProvider
) : MqttVersionApiService(requestAdapter, moshi, robotEnvironment, appDispatchers, clientProvider),
    JobsApiSource {

    // ─── Outbound: fire-and-wait command ──────────────────────────────────
    // Publishes on robot/<thing>/1.0.0/jobs/request_job_update and suspends
    // until a typed JobResponseApi arrives on …/accepted (or timeout).
    override suspend fun sendJobsRequests(jobRequest: JobRequestApi)
        : Result<JobResponseApi, Exception> = resultFromClient { client ->
        val topic = Topic.Robot.Jobs.RequestJob
        val request = makeRequest(
            topic.withVersion(),
            jobRequest,
            MqttMetadata(clientType = "REMOTE")
        )
        publishResponse<JobResponseApi>(
            client = client,
            request = request,
            timeoutMillis = DEFAULT_JOBS_TIMEOUT,
            retries = 0                         // one shot — UI will re-issue
        ).getOrThrow()?.payload ?: JobResponseApi()
    }

    // ─── Inbound: subscribe for the lifetime of the app ───────────────────
    // Emits every JobStateApi the robot publishes. Typed decoding is handled
    // by MqttVersionApiService.dataOn<T>.
    override fun receiveJobsStates(): Flow<JobStateApi?> =
        dataOn<JobStateApi> { Topic.Robot.Jobs.JobUpdated }
            .map { it.payload }

    // ─── Other ops follow the same recipe ─────────────────────────────────
    override fun missionRequests(): Flow<MissionRequestApi?> =
        dataOn<MissionRequestApi> { Topic.Robot.Jobs.RequestMission }
            .map { it.payload }

    override suspend fun requestMissionUpdate(missionRequest: MissionRequestApi) =
        resultFromClient { client ->
            publishResponse<MissionResponseApi>(
                client = client,
                request = makeRequest(Topic.Robot.Jobs.RequestMission, missionRequest),
                timeoutMillis = DEFAULT_JOBS_TIMEOUT,
                retries = 0
            ).getOrThrow()?.payload
        }

    override suspend fun sendJobsStates(jobState: JobStateApi) =
        resultFromClient { client ->
            client.publish(makeRequest(Topic.Robot.Jobs.JobUpdated, jobState))
        }

    // ... (elided: sendMissionResponse, sendJobsRequestResponse,
    //      requestEndDestinationPreferenceUpdate, etc. — same recipe)

    companion object {
        const val DEFAULT_JOBS_TIMEOUT = 5_000L
    }
}
