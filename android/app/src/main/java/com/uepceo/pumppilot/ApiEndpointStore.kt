package com.uepceo.pumppilot

import android.content.Context
import java.net.URI

/** Validates the public, non-secret API origin entered on the device. */
object ApiEndpointValidator {
    fun normalize(raw: String): String {
        val candidate = raw.trim()
        require(candidate.length in 10..512) { "Introduce una URL HTTPS válida." }
        val uri = try {
            URI(candidate)
        } catch (_: Exception) {
            throw IllegalArgumentException("La URL del backend no tiene un formato válido.")
        }
        require(uri.isAbsolute && uri.scheme?.equals("https", ignoreCase = true) == true) {
            "El backend debe utilizar HTTPS; HTTP está bloqueado."
        }
        val host = uri.host ?: throw IllegalArgumentException("La URL debe incluir un nombre de host válido.")
        require(host.isNotBlank()) { "La URL debe incluir un nombre de host válido." }
        require(uri.rawUserInfo == null && uri.rawQuery == null && uri.rawFragment == null) {
            "No se permiten credenciales, parámetros ni fragmentos en la URL."
        }
        require(uri.port == -1 || uri.port in 1..65535) { "El puerto HTTPS no es válido." }
        require(!host.endsWith(".invalid", ignoreCase = true)) {
            "Sustituye el endpoint de ejemplo por el dominio real del VPS."
        }
        val normalized = uri.normalize().toASCIIString()
            .replaceFirst(Regex("^https://", RegexOption.IGNORE_CASE), "https://")
            .trimEnd('/')
        require(normalized.startsWith("https://", ignoreCase = true)) {
            "No se pudo normalizar el endpoint HTTPS."
        }
        return normalized
    }

    fun isConfigured(raw: String): Boolean = runCatching { normalize(raw) }.isSuccess
}

/** Stores only the public API URL. Authentication tokens are stored separately and per endpoint. */
class ApiEndpointStore(context: Context) {
    private val preferences = context.applicationContext
        .getSharedPreferences("pumppilot_api_endpoint", Context.MODE_PRIVATE)

    fun load(fallback: String): String {
        val saved = preferences.getString(KEY_API_BASE_URL, null)
        return saved?.let { runCatching { ApiEndpointValidator.normalize(it) }.getOrNull() }
            ?: runCatching { ApiEndpointValidator.normalize(fallback) }.getOrDefault(fallback)
    }

    fun save(value: String) {
        val normalized = ApiEndpointValidator.normalize(value)
        check(preferences.edit().putString(KEY_API_BASE_URL, normalized).commit()) {
            "No se pudo guardar el endpoint del backend."
        }
    }

    companion object {
        private const val KEY_API_BASE_URL = "api_base_url"
    }
}
