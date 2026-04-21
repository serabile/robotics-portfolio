/*
 * ═══════════════════════════════════════════════════════════════════════════════
 *  WHY THIS FILE MATTERS
 * ═══════════════════════════════════════════════════════════════════════════════
 *  Type-safe MQTT topic hierarchy using sealed classes.
 *
 *  Instead of scattering magic strings like `"robot/%s/1.0.0/jobs/request"`
 *  across the codebase, every topic is a singleton object. This gives us:
 *
 *  - Compile-time checks: typo-proof, grep-proof refactor.
 *  - A single place to version the protocol (`API_VERSION`).
 *  - Uniform `/accepted` and `/rejected` response derivation.
 *  - IDE navigation: "who uses this topic?" → real find-usages.
 *
 *  The `%s` placeholder is filled with the robot thingName at runtime
 *  (see RequestAdapter → `format(robotEnvironment.robotThingNameFlow.first())`).
 *
 *  Full topic list trimmed — only the representative `Jobs` branch kept
 *  to show the pattern. Production code has ~15 sibling branches.
 * ═══════════════════════════════════════════════════════════════════════════════
 */
package com.softbankrobotics.plato.network.model

const val API_VERSION = "1.0.0"

sealed class Topic(val path: String) {

    /**
     * Base namespace for every robot-facing topic.
     *    robot/<thingName>/<version>/<segment>
     *          ^^^^^^^^^^^  ^^^^^^^^^
     *          %s filled     + replaced by API_VERSION at publish time
     */
    sealed class Robot(segment: String) : Topic("robot/%s/+/$segment") {

        sealed class Jobs(segment: String) : Robot("jobs/$segment") {
            object RequestMission   : Jobs("request_mission_update")
            object RequestJob       : Jobs("request_job_update")
            object UpdateDestination: Jobs("final_destination_preference_update_request")
            object MissionUpdated   : Jobs("mission_update")
            object JobUpdated       : Jobs("job_updated")
        }

        sealed class System(segment: String) : Robot("system/$segment") {
            object RequestReset  : System("system_reset")
            object RequestShadow : System("shadow_reset")
            object RequestPing   : System("ping_linux")
        }

        sealed class Power(segment: String) : Robot("power/$segment") {
            object Reboot   : Power("reboot")
            object Shutdown : Power("shutdown")
        }

        sealed class Connexion(segment: String) : Robot(segment) {
            object KeepAlive : Connexion("keep_alive")
        }

        // ... (elided: Mapping, Notifications, Pairing, OTA, Weight,
        //      Bluetooth, Timers, Sound, Localization — 10+ more branches)
    }

    /** Response topics derived from any request topic. */
    sealed class Response {
        data class Accepted(val segment: String) : Topic("$segment/accepted")
        data class Rejected(val segment: String) : Topic("$segment/rejected")
    }

    fun accepted() = Response.Accepted(path)
    fun rejected() = Response.Rejected(path)

    /** Replace the `+` wildcard by the concrete API version. */
    fun withVersion(version: String = API_VERSION): String = path.replace("+", version)
}
