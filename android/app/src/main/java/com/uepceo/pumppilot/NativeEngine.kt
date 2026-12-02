package com.uepceo.pumppilot

data class NativeTokenSnapshot(
    val ageSeconds: Long,
    val liquiditySol: Double?,
    val marketCapSol: Double?,
    val mintAuthorityActive: Boolean?,
    val freezeAuthorityActive: Boolean?,
    val top10HolderPct: Double?,
    val creatorRugRate: Double?,
    val buySellRatio: Double?,
    val volume5mSol: Double?,
    val volume1hSol: Double?,
    val sourceLagMs: Long,
)

data class NativeAssessment(
    val accepted: Boolean,
    val score: Int,
    val rejectedReasonCount: Int,
)

object NativeEngine {
    @Volatile private var loadAttempted = false
    @Volatile private var loadFailure: String? = null
    @Volatile private var version: Int? = null

    @Synchronized
    fun status(): String {
        if (!loadAttempted) {
            loadAttempted = true
            try {
                System.loadLibrary("pumppilot_engine")
                version = nativeEngineVersion()
                if (version != 1) loadFailure = "Versión JNI no compatible"
            } catch (error: Throwable) {
                loadFailure = error.javaClass.simpleName + ": " + (error.message ?: "native library unavailable")
            }
        }
        return if (version == 1 && loadFailure == null) "Motor Rust JNI cargado · ABI v1"
        else "Motor Rust JNI no disponible · ${loadFailure ?: "versión no compatible"}"
    }

    fun assess(snapshot: NativeTokenSnapshot): NativeAssessment {
        check(status().startsWith("Motor Rust JNI cargado")) { "Rust engine unavailable" }
        require(snapshot.ageSeconds >= 0L && snapshot.sourceLagMs >= 0L)
        val packed = nativeAssess(
            snapshot.ageSeconds,
            snapshot.liquiditySol ?: Double.NaN,
            snapshot.marketCapSol ?: Double.NaN,
            snapshot.mintAuthorityActive?.let { if (it) 1 else 0 } ?: -1,
            snapshot.freezeAuthorityActive?.let { if (it) 1 else 0 } ?: -1,
            snapshot.top10HolderPct ?: Double.NaN,
            snapshot.creatorRugRate ?: Double.NaN,
            snapshot.buySellRatio ?: Double.NaN,
            snapshot.volume5mSol ?: Double.NaN,
            snapshot.volume1hSol ?: Double.NaN,
            snapshot.sourceLagMs,
        )
        return NativeAssessment(
            accepted = (packed ushr 24) and 1 == 1,
            score = (packed ushr 16) and 0xFF,
            rejectedReasonCount = packed and 0xFFFF,
        )
    }

    private external fun nativeEngineVersion(): Int

    private external fun nativeAssess(
        ageSeconds: Long,
        liquiditySol: Double,
        marketCapSol: Double,
        mintAuthorityActive: Int,
        freezeAuthorityActive: Int,
        top10HolderPct: Double,
        creatorRugRate: Double,
        buySellRatio: Double,
        volume5mSol: Double,
        volume1hSol: Double,
        sourceLagMs: Long,
    ): Int
}
