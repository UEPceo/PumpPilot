package com.uepceo.pumppilot

import android.content.Context
import java.net.URI
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.RequestBody.Companion.toRequestBody

/** Public operational wallet address only. No seed phrase or private key is stored here. */
class WalletAddressStore(context: Context) {
    private val preferences = context.applicationContext.getSharedPreferences("pumppilot_wallet_public", Context.MODE_PRIVATE)

    fun load(): String? = preferences.getString("public_key", null)?.takeIf(::isValidSolanaPublicKey)

    fun save(publicKey: String) {
        require(isValidSolanaPublicKey(publicKey)) { "Introduce una dirección pública Solana válida." }
        check(preferences.edit().putString("public_key", publicKey).commit()) {
            "No se pudo guardar la dirección pública."
        }
    }

    fun clear() {
        check(preferences.edit().remove("public_key").commit()) { "No se pudo borrar la dirección pública." }
    }

    companion object {
        fun isValidSolanaPublicKey(value: String): Boolean {
            val alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz".toSet()
            return value.length in 32..44 && value.all { it in alphabet }
        }
    }
}

data class SolanaBalanceObservation(val slot: Long, val lamports: Long)

/** Read-only balance lookup. A balance is shown only when two independent RPCs agree. */
class SolanaBalanceClient {
    private val client = okhttp3.OkHttpClient.Builder()
        .connectTimeout(5, java.util.concurrent.TimeUnit.SECONDS)
        .readTimeout(8, java.util.concurrent.TimeUnit.SECONDS)
        .build()

    fun getBalance(rpcUrl: String, publicKey: String): SolanaBalanceObservation {
        val uri = URI(rpcUrl)
        require(uri.scheme == "https" && !uri.host.isNullOrBlank() && uri.userInfo == null) {
            "El RPC debe ser HTTPS y no incluir credenciales en la URL."
        }
        require(WalletAddressStore.isValidSolanaPublicKey(publicKey)) { "Dirección pública Solana no válida." }
        val payload = org.json.JSONObject()
            .put("jsonrpc", "2.0")
            .put("id", 1)
            .put("method", "getBalance")
            .put("params", org.json.JSONArray().put(publicKey).put(org.json.JSONObject().put("commitment", "confirmed")))
        val request = okhttp3.Request.Builder()
            .url(rpcUrl)
            .post(payload.toString().toRequestBody("application/json; charset=utf-8".toMediaType()))
            .build()
        client.newCall(request).execute().use { response ->
            if (!response.isSuccessful) throw IllegalStateException("RPC no disponible (${response.code}).")
            val body = org.json.JSONObject(response.body?.string().orEmpty())
            if (body.has("error")) throw IllegalStateException("El proveedor RPC rechazó la consulta.")
            val result = body.getJSONObject("result")
            val slot = result.getJSONObject("context").getLong("slot")
            val lamports = result.getLong("value")
            require(slot > 0L && lamports >= 0L) { "Respuesta de saldo no válida." }
            return SolanaBalanceObservation(slot, lamports)
        }
    }

    fun getQuorumBalance(publicKey: String, config: SolanaProviderConfig): SolanaBalanceObservation {
        config.validate()
        val a = getBalance(config.primaryRpcUrl, publicKey)
        val b = getBalance(config.secondaryRpcUrl, publicKey)
        if (kotlin.math.abs(a.slot - b.slot) > 2L || a.lamports != b.lamports) {
            throw IllegalStateException("Los dos proveedores no coinciden en el saldo; consulta bloqueada.")
        }
        return if (a.slot <= b.slot) a else b
    }
}
