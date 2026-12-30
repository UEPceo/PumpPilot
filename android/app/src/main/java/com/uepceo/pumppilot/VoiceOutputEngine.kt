package com.uepceo.pumppilot

import android.content.Context
import android.media.AudioAttributes
import android.speech.tts.TextToSpeech
import java.util.Locale
import java.util.UUID

/**
 * Uses Android's normal audio route. It does not claim that Meta DAT is
 * connected; Bluetooth routing is owned by Android and the paired accessory.
 */
class VoiceOutputEngine(context: Context) : TextToSpeech.OnInitListener, AutoCloseable {
    @Volatile private var ready = false
    @Volatile private var closed = false
    private val tts = TextToSpeech(context.applicationContext, this)

    override fun onInit(status: Int) {
        if (closed) return
        ready = status == TextToSpeech.SUCCESS
        if (ready) {
            val languageStatus = tts.setLanguage(Locale.forLanguageTag("es-ES"))
            ready = languageStatus != TextToSpeech.LANG_MISSING_DATA &&
                languageStatus != TextToSpeech.LANG_NOT_SUPPORTED
            tts.setAudioAttributes(
                AudioAttributes.Builder()
                    .setUsage(AudioAttributes.USAGE_ASSISTANCE_NAVIGATION_GUIDANCE)
                    .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH)
                    .build()
            )
        }
    }

    @Synchronized
    fun speak(text: String, interrupt: Boolean = false): Boolean {
        if (!ready || text.isBlank() || text.length > 1200) return false
        val mode = if (interrupt) TextToSpeech.QUEUE_FLUSH else TextToSpeech.QUEUE_ADD
        return tts.speak(text, mode, null, "pumppilot-" + UUID.randomUUID()) == TextToSpeech.SUCCESS
    }

    @Synchronized
    fun stop() {
        if (ready) tts.stop()
    }

    override fun close() {
        closed = true
        ready = false
        tts.stop()
        tts.shutdown()
    }
}
