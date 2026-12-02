package com.uepceo.pumppilot

import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.input.PasswordVisualTransformation
import androidx.compose.ui.unit.dp
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.io.ByteArrayOutputStream

private val MemoryCyan = Color(0xFF53D8E8)
private val MemoryMuted = Color(0xFF94A3B8)
private val MemoryPanel = Color(0xFF111827)

@Composable
fun PortableLearningMemoryPanel() {
    val context = LocalContext.current
    val scope = rememberCoroutineScope()
    var passphrase by remember { mutableStateOf("") }
    var status by remember { mutableStateOf("La memoria se conserva en este móvil. Exporta una copia para recuperarla tras desinstalar.") }
    var busy by remember { mutableStateOf(false) }

    val exportLauncher = rememberLauncherForActivityResult(
        ActivityResultContracts.CreateDocument("application/octet-stream"),
    ) { uri ->
        if (uri != null) {
            val secret = passphrase.toCharArray()
            scope.launch {
                busy = true
                status = "Preparando copia cifrada…"
                try {
                    val bytes = withContext(Dispatchers.IO) {
                        val json = LocalRuntimeStore(context).use { it.exportPortableMemoryJson() }
                        PortableMemoryCrypto.encrypt(json.toByteArray(Charsets.UTF_8), secret)
                    }
                    withContext(Dispatchers.IO) {
                        context.contentResolver.openOutputStream(uri, "wt")?.use { it.write(bytes) }
                            ?: error("No se pudo crear el archivo de copia")
                    }
                    status = "Copia cifrada creada. Guárdala fuera del teléfono."
                } catch (error: Exception) {
                    status = error.message ?: "No se pudo exportar la memoria"
                } finally {
                    secret.fill('\\u0000')
                    passphrase = ""
                    busy = false
                }
            }
        }
    }

    val importLauncher = rememberLauncherForActivityResult(
        ActivityResultContracts.OpenDocument(),
    ) { uri ->
        if (uri != null) {
            val secret = passphrase.toCharArray()
            scope.launch {
                busy = true
                status = "Verificando y fusionando memoria…"
                try {
                    val result = withContext(Dispatchers.IO) {
                        val encrypted = context.contentResolver.openInputStream(uri)?.use { input ->
                            val output = ByteArrayOutputStream()
                            val buffer = ByteArray(8192)
                            var total = 0
                            while (true) {
                                val read = input.read(buffer)
                                if (read < 0) break
                                total += read
                                require(total <= 26 * 1024 * 1024) { "La copia supera el límite permitido" }
                                output.write(buffer, 0, read)
                            }
                            output.toByteArray()
                        } ?: error("No se pudo leer el archivo")
                        val json = PortableMemoryCrypto.decrypt(encrypted, secret).toString(Charsets.UTF_8)
                        LocalRuntimeStore(context).use { it.importPortableMemoryJson(json) }
                    }
                    status = "Memoria recuperada: ${result.inserted} registros añadidos; ${result.skipped} ya existían."
                } catch (error: Exception) {
                    status = error.message ?: "No se pudo importar la memoria"
                } finally {
                    secret.fill('\\u0000')
                    passphrase = ""
                    busy = false
                }
            }
        }
    }

    Card(modifier = Modifier.fillMaxWidth(), colors = CardDefaults.cardColors(containerColor = MemoryPanel)) {
        Column(
            modifier = Modifier.padding(14.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp),
        ) {
            Text("MEMORIA PERSISTENTE · COPIA PORTÁTIL", color = MemoryCyan)
            Text(
                "Conserva decisiones, evidencias, resultados paper, historial de proveedores y aprendizajes estructurados. La copia se cifra con una contraseña propia; Android Keystore no sirve para recuperarla después de reinstalar.",
                color = Color.White,
            )
            OutlinedTextField(
                value = passphrase,
                onValueChange = { passphrase = it.take(128) },
                label = { Text("Contraseña de la copia (12–128 caracteres)") },
                visualTransformation = PasswordVisualTransformation(),
                singleLine = true,
                modifier = Modifier.fillMaxWidth(),
                enabled = !busy,
            )
            Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                Button(
                    onClick = { exportLauncher.launch("pumppilot-memory.ppmem") },
                    enabled = !busy && passphrase.length >= 12,
                    modifier = Modifier.weight(1f),
                ) { Text("EXPORTAR") }
                OutlinedButton(
                    onClick = { importLauncher.launch(arrayOf("application/octet-stream", "application/*", "*/*")) },
                    enabled = !busy && passphrase.length >= 12,
                    modifier = Modifier.weight(1f),
                ) { Text("RESTAURAR") }
            }
            Text(status, color = MemoryMuted)
            Text(
                "La restauración fusiona registros sin sobrescribir los datos locales existentes. No incluye credenciales RPC, claves privadas, frases semilla ni estado ACTIVE. Conserva la contraseña: no hay recuperación si se pierde.",
                color = MemoryMuted,
            )
        }
    }
}
