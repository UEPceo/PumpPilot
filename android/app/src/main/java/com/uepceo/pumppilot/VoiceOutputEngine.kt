package com.uepceo.pumppilot

import android.content.Context
import android.media.AudioAttributes
import android.media.AudioFocusRequest
import android.media.AudioManager
import android.os.Handler
import android.os.Looper
import android.speech.tts.TextToSpeech
import android.speech.tts.UtteranceProgressListener
import java.util.Locale
import java.util.UUID

/**
 * Android TTS routed through the OS-selected output (including a connected
 * Ray-Ban audio route). Requests transient focus and never claims DAT owns
 * the output route.
 */
class VoiceOutputEngine(context: Context) : TextToSpeech.OnInitListener, AutoCloseable {
    private val audioManager = context.applicationContext.getSystemService(AudioManager::class.java)
    private val audioAttributes = AudioAttributes.Builder()
        .setUsage(AudioAttributes.USAGE_ASSISTANCE_NAVIGATION_GUIDANCE)
        .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH)
        .build()
    private val focusRequest = AudioFocusRequest.Builder(AudioManager.AUDIOFOCUS_GAIN_TRANSIENT_MAY_DUCK)
        .setAudioAttributes(audioAttributes)
        .setOnAudioFocusChangeListener { change ->
            if (change == AudioManager.AUDIOFOCUS_LOSS ||
                change == AudioManager.AUDIOFOCUS_LOSS_TRANSIENT) {
                tts.stop()
                abandonFocus()
            }
        }
        .setAcceptsDelayedFocusGain(false)
        .setWillPauseWhenDucked(false)
        .build()

    @Volatile private var ready = false
    @Volatile private var closed = false
    @Volatile private var hasFocus = false
    private val tts = TextToSpeech(context.applicationContext, this)

    override fun onInit(status: Int) {
        if (closed) return
        ready = status == TextToSpeech.SUCCESS
        if (ready) {
            val languageStatus = tts.setLanguage(Locale.forLanguageTag("es-ES"))
            ready = languageStatus != TextToSpeech.LANG_MISSING_DATA &&
                languageStatus != TextToSpeech.LANG_NOT_SUPPORTED
            tts.setAudioAttributes(audioAttributes)
            tts.setOnUtteranceProgressListener(object : UtteranceProgressListener() {
                override fun onStart(utteranceId: String?) = Unit
                override fun onDone(utteranceId: String?) {
                    if (!tts.isSpeaking) abandonFocus()
                }
                @Deprecated("Deprecated in Java")
                override fun onError(utteranceId: String?) = abandonFocus()
                override fun onError(utteranceId: String?, errorCode: Int) = abandonFocus()
            })
        }
    }

    @Synchronized
    fun speak(text: String, interrupt: Boolean = false): Boolean {
        if (!ready || closed || text.isBlank() || text.length > 1200) return false
        if (audioManager.requestAudioFocus(focusRequest) != AudioManager.AUDIOFOCUS_REQUEST_GRANTED) {
            return false
        }
        hasFocus = true
        val mode = if (interrupt) TextToSpeech.QUEUE_FLUSH else TextToSpeech.QUEUE_ADD
        val result = tts.speak(text, mode, null, "pumppilot-" + UUID.randomUUID())
        if (result != TextToSpeech.SUCCESS) abandonFocus()
        return result == TextToSpeech.SUCCESS
    }

    @Synchronized
    fun stop() {
        if (ready) tts.stop()
        abandonFocus()
    }

    @Synchronized
    private fun abandonFocus() {
        if (!hasFocus) return
        hasFocus = false
        audioManager.abandonAudioFocusRequest(focusRequest)
    }

    override fun close() {
        closed = true
        ready = false
        tts.stop()
        abandonFocus()
        tts.shutdown()
    }
}
