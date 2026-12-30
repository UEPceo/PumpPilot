package com.uepceo.pumppilot

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class GlassesSpeechInputAdapterTest {
    @Test fun onlyFinalConfidentUtterancesAreDispatchedOnce() {
        val calls = AtomicInteger()
        val completed = CountDownLatch(1)
        val observed = AtomicReference<Triple<String, Float, String>?>(null)
        val delivered = AtomicReference<VoiceExecutionResult?>(null)
        val executor = VoiceCommandExecutor { transcript, confidence, token ->
            calls.incrementAndGet()
            observed.set(Triple(transcript, confidence, token))
            VoiceExecutionResult.Completed("ok")
        }
        val adapter = GlassesSpeechInputAdapter(executor, { "test-token" }) {
            delivered.set(it)
            completed.countDown()
        }
        try {
            assertFalse(adapter.onTranscription("saldo", false, 0.99f))
            assertFalse(adapter.onTranscription("saldo", true, null))
            assertTrue(adapter.onTranscription("saldo", true, 0.95f))
            assertFalse(adapter.onTranscription("saldo", true, 0.95f))
            assertTrue(completed.await(2, TimeUnit.SECONDS))
            assertEquals(1, calls.get())
            assertEquals(Triple("saldo", 0.95f, "test-token"), observed.get())
            assertEquals(VoiceExecutionResult.Completed("ok"), delivered.get())
        } finally {
            adapter.close()
        }
    }

    @Test fun rejectsEmptyAndOversizedTranscripts() {
        val adapter = GlassesSpeechInputAdapter(
            VoiceCommandExecutor { _, _, _ -> VoiceExecutionResult.Unavailable },
            { "test-token" },
        ) {}
        try {
            assertFalse(adapter.onTranscription(" ", true, 0.99f))
            assertFalse(adapter.onTranscription("x".repeat(601), true, 0.99f))
        } finally {
            adapter.close()
        }
    }
}
