package com.uepceo.pumppilot

import android.Manifest
import android.content.pm.PackageManager
import android.os.Build
import androidx.activity.ComponentActivity
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.unit.dp
import androidx.core.content.ContextCompat
import com.meta.wearable.dat.core.Wearables
import com.meta.wearable.dat.core.types.Permission
import com.meta.wearable.dat.core.types.PermissionStatus

@Composable
fun MetaGlassesVoicePanel(
    controller: MetaDatSpeechController,
    state: String,
    eventsState: String,
    onStartService: () -> Unit,
    onStopService: () -> Unit,
) {
    val context = LocalContext.current
    val activity = context as? ComponentActivity
    val bluetoothGranted = ContextCompat.checkSelfPermission(
        context, Manifest.permission.BLUETOOTH_CONNECT,
    ) == PackageManager.PERMISSION_GRANTED
    val bluetoothLauncher = rememberLauncherForActivityResult(
        ActivityResultContracts.RequestMultiplePermissions()
    ) { grants ->
        if (grants.values.all { it }) controller.initialize()
        else controller.bluetoothPermissionDenied()
    }
    val notificationLauncher = rememberLauncherForActivityResult(
        ActivityResultContracts.RequestPermission()
    ) { onStartService() }
    val startServiceWhenAllowed = {
        if (!bluetoothGranted) {
            bluetoothLauncher.launch(arrayOf(Manifest.permission.BLUETOOTH_CONNECT))
        } else if (Build.VERSION.SDK_INT >= 33 &&
            ContextCompat.checkSelfPermission(context, Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED) {
            notificationLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
        } else {
            onStartService()
        }
    }
    val microphoneLauncher = rememberLauncherForActivityResult(
        Wearables.RequestPermissionContract()
    ) { result ->
        if (result.getOrDefault(PermissionStatus.Denied) == PermissionStatus.Granted) {
            startServiceWhenAllowed()
        } else {
            controller.microphonePermissionDenied()
        }
    }

    Card(
        modifier = Modifier.fillMaxWidth(),
        colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
    ) {
        Column(
            modifier = Modifier.padding(16.dp),
            verticalArrangement = Arrangement.spacedBy(10.dp),
        ) {
            Text("META RAY-BAN · CONTROL POR VOZ", style = MaterialTheme.typography.titleMedium)
            Text(state, style = MaterialTheme.typography.bodyMedium)
            Text(eventsState, style = MaterialTheme.typography.bodySmall)
            Button(
                modifier = Modifier.fillMaxWidth(),
                onClick = {
                    val required = listOf(
                        Manifest.permission.BLUETOOTH_CONNECT,
                    )
                    val missing = required.filter {
                        ContextCompat.checkSelfPermission(context, it) != PackageManager.PERMISSION_GRANTED
                    }
                    if (missing.isEmpty()) controller.initialize()
                    else bluetoothLauncher.launch(missing.toTypedArray())
                },
            ) {
                Text("Preparar conexión Meta")
            }
            OutlinedButton(
                modifier = Modifier.fillMaxWidth(),
                enabled = activity != null && ContextCompat.checkSelfPermission(
                    context, Manifest.permission.BLUETOOTH_CONNECT,
                ) == PackageManager.PERMISSION_GRANTED,
                onClick = {
                    activity?.let {
                        controller.initialize()
                        controller.register(it)
                    }
                },
            ) {
                Text("Registrar PumpPilot en Meta AI")
            }
            Button(
                modifier = Modifier.fillMaxWidth(),
                onClick = {
                    val bluetoothGranted = ContextCompat.checkSelfPermission(
                        context, Manifest.permission.BLUETOOTH_CONNECT,
                    ) == PackageManager.PERMISSION_GRANTED
                    if (bluetoothGranted) {
                        controller.initialize()
                        microphoneLauncher.launch(Permission.MICROPHONE)
                    } else {
                        bluetoothLauncher.launch(arrayOf(Manifest.permission.BLUETOOTH_CONNECT))
                    }
                },
            ) {
                Text("Activar reconocimiento en las gafas")
            }
            OutlinedButton(
                modifier = Modifier.fillMaxWidth(),
                onClick = startServiceWhenAllowed,
            ) {
                Text("Activar alertas en tiempo real")
            }
            OutlinedButton(
                modifier = Modifier.fillMaxWidth(),
                onClick = onStopService,
            ) {
                Text("Detener voz y alertas")
            }
            Text(
                "El reconocimiento se ejecuta en las gafas. No se solicita RECORD_AUDIO al teléfono. " +
                    "Meta DAT Speech es experimental y requiere habilitación de la app en Wearables Developer Center.",
                style = MaterialTheme.typography.bodySmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant,
            )
        }
    }
}
