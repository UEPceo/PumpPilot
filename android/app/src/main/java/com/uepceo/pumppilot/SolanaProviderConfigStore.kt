package com.uepceo.pumppilot

import android.content.Context
import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import android.util.Base64
import org.json.JSONObject
import java.net.URI
import java.nio.charset.StandardCharsets
import java.security.KeyStore
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec

data class SolanaProviderConfig(
    val primaryRpcUrl: String,
    val primaryWsUrl: String,
    val secondaryRpcUrl: String,
    val secondaryWsUrl: String,
) {
    fun validate() {
        val rpcUris = listOf(primaryRpcUrl, secondaryRpcUrl).map {
            require(it.length <= 2048) { "RPC endpoint is too long" }
            URI(it).also { uri ->
                require(uri.scheme == "https" && !uri.host.isNullOrBlank() && uri.userInfo == null) {
                    "RPC endpoints must be valid HTTPS URLs without embedded credentials"
                }
            }
        }
        val wsUris = listOf(primaryWsUrl, secondaryWsUrl).map {
            require(it.length <= 2048) { "WebSocket endpoint is too long" }
            URI(it).also { uri ->
                require(uri.scheme == "wss" && !uri.host.isNullOrBlank() && uri.userInfo == null) {
                    "WebSocket endpoints must be valid WSS URLs without embedded credentials"
                }
            }
        }
        require(rpcUris[0].host != rpcUris[1].host && wsUris[0].host != wsUris[1].host) {
            "Configure two independent provider hosts"
        }
    }
}

/** Encrypts provider URLs (including embedded provider API keys) with a non-exportable Keystore key. */
class SolanaProviderConfigStore(context: Context) {
    private val preferences = context.applicationContext.getSharedPreferences("pumppilot_solana_providers", Context.MODE_PRIVATE)
    private val alias = "pumppilot.solana.providers.aes.v1"

    @Synchronized
    fun save(config: SolanaProviderConfig) {
        config.validate()
        val payload = JSONObject()
            .put("primary_rpc", config.primaryRpcUrl)
            .put("primary_ws", config.primaryWsUrl)
            .put("secondary_rpc", config.secondaryRpcUrl)
            .put("secondary_ws", config.secondaryWsUrl)
            .toString()
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.ENCRYPT_MODE, key())
        val saved = preferences.edit()
            .putString("iv", Base64.encodeToString(cipher.iv, Base64.NO_WRAP))
            .putString("ciphertext", Base64.encodeToString(cipher.doFinal(payload.toByteArray(StandardCharsets.UTF_8)), Base64.NO_WRAP))
            .commit()
        check(saved) { "Could not persist encrypted provider configuration" }
    }

    @Synchronized
    fun load(): SolanaProviderConfig? {
        val ivText = preferences.getString("iv", null) ?: return null
        val ciphertextText = preferences.getString("ciphertext", null) ?: return null
        return try {
            val cipher = Cipher.getInstance("AES/GCM/NoPadding")
            cipher.init(Cipher.DECRYPT_MODE, key(), GCMParameterSpec(128, Base64.decode(ivText, Base64.NO_WRAP)))
            val json = JSONObject(String(cipher.doFinal(Base64.decode(ciphertextText, Base64.NO_WRAP)), StandardCharsets.UTF_8))
            SolanaProviderConfig(
                json.getString("primary_rpc"), json.getString("primary_ws"),
                json.getString("secondary_rpc"), json.getString("secondary_ws"),
            ).also { it.validate() }
        } catch (_: Exception) {
            clear()
            null
        }
    }

    @Synchronized
    fun clear() {
        preferences.edit().clear().commit()
        val store = KeyStore.getInstance("AndroidKeyStore")
        store.load(null)
        if (store.containsAlias(alias)) store.deleteEntry(alias)
    }

    private fun key(): SecretKey {
        val store = KeyStore.getInstance("AndroidKeyStore")
        store.load(null)
        if (store.containsAlias(alias)) return store.getKey(alias, null) as SecretKey
        val generator = KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, "AndroidKeyStore")
        generator.init(
            KeyGenParameterSpec.Builder(alias, KeyProperties.PURPOSE_ENCRYPT or KeyProperties.PURPOSE_DECRYPT)
                .setBlockModes(KeyProperties.BLOCK_MODE_GCM)
                .setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE)
                .setRandomizedEncryptionRequired(true)
                .build(),
        )
        return generator.generateKey()
    }
}
