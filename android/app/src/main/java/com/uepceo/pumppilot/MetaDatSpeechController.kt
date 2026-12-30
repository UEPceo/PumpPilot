package com.uepceo.pumppilot

import android.content.Context
import androidx.activity.ComponentActivity
import com.meta.wearable.dat.core.Wearables
import com.meta.wearable.dat.core.selectors.AutoDeviceSelector
import com.meta.wearable.dat.core.session.DeviceSession
import com.meta.wearable.dat.core.session.DeviceSessionState
import com.meta.wearable.dat.core.types.Permission
import com.meta.wearable.dat.core.types.PermissionStatus
import com.meta.wearable.dat.core.types.RegistrationState
import com.meta.wearable.dat.speech.Speech
import com.meta.wearable.dat.speech.addSpeech
import com.meta.wearable.dat.speech.removeSpeech
import com.meta.wearable.dat.speech.types.SpeechError
import com.meta.wearable.dat.speech.types.SpeechState
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Meta DAT speech session. The caller must obtain Bluetooth permissions and the
 * DAT MICROPHONE grant through Wearables.RequestPermissionContract before startSpeech().
 * No Android RECORD_AUDIO permission is requested: recognition runs on the glasses.
 */
class MetaDatSpeechController(
    context: Context,
    private val onTranscription: (text: String, isFinal: Boolean, confidence: Float?) -> Unit,
) : AutoCloseable {
    private val appContext = context.applicationContext
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)
    private val initialized = AtomicBoolean(false)
    private val closed = AtomicBoolean(false)
    private val _state = MutableStateFlow("DAT sin inicializar")
    val state = _state.asStateFlow()

    private var registrationJob: Job? = null
    private var sessionJob: Job? = null
    private var activeSession: DeviceSession? = null
    private var activeSpeech: Speech? = null

    fun initialize() {
        if (closed.get() || !initialized.compareAndSet(false, true)) return
        if (sdkInitialized.compareAndSet(false, true)) {
            var initializationError: String? = null
            Wearables.initialize(appContext).onFailure { error, _ ->
                initializationError = error.description
                sdkInitialized.set(false)
                initialized.set(false)
            }
            if (initializationError != null) {
                _state.value = "No se pudo inicializar Meta DAT: $initializationError"
                return
            }
        }
        registrationJob?.cancel()
        registrationJob = scope.launch {
            Wearables.registrationState.collect { registration ->
                _state.value = when (registration) {
                    else -> "Meta DAT · registro: $registration"
                }
            }
        }
    }

    fun bluetoothPermissionDenied() {
        _state.value = "Permisos Bluetooth denegados; Meta DAT no puede detectar las gafas."
    }

    fun microphonePermissionDenied() {
        _state.value = "Permiso de micrófono Meta DAT denegado."
    }

    fun register(activity: ComponentActivity) {
        if (closed.get()) return
        if (!initialized.get()) {
            _state.value = "Primero concede Bluetooth e inicializa DAT."
            return
        }
        scope.launch {
            val registration = withTimeoutOrNull(10_000L) {
                Wearables.registrationState.first { it != RegistrationState.UNAVAILABLE }
            }
            if (registration == RegistrationState.REGISTERED) {
                _state.value = "Aplicación PumpPilot ya registrada en Meta AI."
            } else if (registration == null) {
                _state.value = "Meta DAT no respondió al estado de registro. Vuelve a preparar la conexión."
            } else {
                Wearables.startRegistration(activity)
                _state.value = "Completa el registro de PumpPilot en Meta AI."
            }
        }
    }

    fun startSpeech() {
        if (closed.get()) return
        if (!initialized.get()) {
            _state.value = "Meta DAT no está inicializado."
            return
        }
        sessionJob?.cancel()
        stopActiveSession()
        sessionJob = scope.launch {
            val registration = withTimeoutOrNull(10_000L) {
                Wearables.registrationState.first { it != RegistrationState.UNAVAILABLE }
            }
            if (registration != RegistrationState.REGISTERED) {
                _state.value = "Registra PumpPilot en Meta AI antes de activar la voz."
                return@launch
            }
            val permission = Wearables.checkPermissionStatus(Permission.MICROPHONE).getOrNull()
            if (permission != PermissionStatus.Granted) {
                _state.value = "Falta conceder el permiso de micrófono de Meta DAT."
                return@launch
            }
            _state.value = "Conectando sesión de voz con las gafas…"
            val session = Wearables.createSession(AutoDeviceSelector()).getOrNull()
            if (session == null) {
                _state.value = "Meta DAT no encuentra unas gafas compatibles y conectadas."
                return@launch
            }
            activeSession = session
            launch {
                session.errors.collect { error ->
                    _state.value = "Error de sesión Meta DAT: ${error.description}"
                }
            }
            session.start()
            val started = withTimeoutOrNull(25_000L) {
                session.state.first {
                    it == DeviceSessionState.STARTED || it == DeviceSessionState.STOPPED
                }
            }
            if (started != DeviceSessionState.STARTED) {
                _state.value = "La sesión Meta DAT no llegó a STARTED."
                session.stop()
                activeSession = null
                return@launch
            }
            val speech = session.addSpeech().getOrNull()
            if (speech == null) {
                _state.value = "El servicio Speech no está disponible en estas gafas."
                session.stop()
                activeSession = null
                return@launch
            }
            activeSpeech = speech
            launch {
                speech.transcriptions.collect { result ->
                    if (result != null) {
                        onTranscription(
                            result.text,
                            result.isFinal,
                            result.confidence.takeIf { it >= 0f },
                        )
                    }
                }
            }
            launch {
                speech.state.collect { speechState ->
                    _state.value = when (speechState) {
                        SpeechState.STARTED -> "Gafas conectadas · reconocimiento de voz activo"
                        SpeechState.STOPPED -> "Reconocimiento de voz detenido"
                        else -> "Meta DAT Speech · $speechState"
                    }
                }
            }
            launch {
                speech.errors.collect { error ->
                    if (error == null) return@collect
                    _state.value = if (error == SpeechError.UNAVAILABLE) {
                        "Speech no está disponible para esta cuenta o dispositivo."
                    } else {
                        "Error de reconocimiento Meta DAT: ${error.description}"
                    }
                }
            }
            speech.start().onFailure { error, _ ->
                _state.value = "No se pudo iniciar Speech: ${error.description}"
                stopActiveSession()
            }
        }
    }

    fun stopSpeech() {
        if (closed.get()) return
        stopActiveSession()
        _state.value = "Reconocimiento de voz detenido."
    }

    private fun stopActiveSession() {
        sessionJob?.cancel()
        sessionJob = null
        val speech = activeSpeech
        val session = activeSession
        activeSpeech = null
        activeSession = null
        speech?.stop()
        if (session != null) {
            session.removeSpeech()
            session.stop()
        }
    }

    override fun close() {
        if (!closed.compareAndSet(false, true)) return
        registrationJob?.cancel()
        stopActiveSession()
        scope.cancel()
    }

    private companion object {
        val sdkInitialized = AtomicBoolean(false)
    }
}
