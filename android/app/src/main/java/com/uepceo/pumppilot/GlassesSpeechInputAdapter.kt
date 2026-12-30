package com.uepceo.pumppilot

import android.os.SystemClock
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadFactory
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * Adapter boundary for a glasses speech provider (Meta DAT Speech or another approved source).
 * Only final transcriptions enter the command path; partials never trigger network requests.
 */
class GlassesSpeechInputAdapter(
    private val controller: VoiceController,
    private val accessTokenProvider: () -> String?,
    private val onResult: (VoiceExecutionResult) -> Unit,
) : AutoCloseable {
    private val threadIds = AtomicInteger()
    private val worker = ThreadPoolExecutor(
        1, 1, 0L, TimeUnit.MILLISECONDS, ArrayBlockingQueue(8),
        ThreadFactory { runnable ->
            Thread(runnable, "pumppilot-glasses-voice-${threadIds.incrementAndGet()}").apply { isDaemon = true }
        },
        ThreadPoolExecutor.AbortPolicy(),
    )
    private val lock = Any()
    private var lastText = ""
    private var lastAcceptedAt = 0L
    @Volatile private var closed = false

    /** Safe to call from a DAT Flow collector. UI callbacks must switch to the main thread. */
    fun onTranscription(text: String, isFinal: Boolean, confidence: Float?): Boolean {
        if (closed || !isFinal) return false
        val normalized = text.trim()
        if (normalized.isEmpty() || normalized.length > 600) return false
        val score = confidence ?: return false
        val now = SystemClock.elapsedRealtime()
        synchronized(lock) {
            if (normalized == lastText && now - lastAcceptedAt < DEDUPE_WINDOW_MS) return false
            lastText = normalized
            lastAcceptedAt = now
        }
        return try {
            worker.execute {
                if (closed) return@execute
                val token = accessTokenProvider()
                val result = if (token.isNullOrBlank()) {
                    VoiceExecutionResult.Rejected("authenticated_session_required")
                } else {
                    controller.execute(normalized, score, token)
                }
                onResult(result)
            }
            true
        } catch (_: RejectedExecutionException) {
            false
        }
    }

    override fun close() {
        closed = true
        worker.shutdownNow()
    }

    private companion object {
        const val DEDUPE_WINDOW_MS = 2500L
    }
}
