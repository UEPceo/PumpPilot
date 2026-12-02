package com.uepceo.pumppilot

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.security.SecureRandom
import javax.crypto.AEADBadTagException
import javax.crypto.Cipher
import javax.crypto.SecretKeyFactory
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.PBEKeySpec
import javax.crypto.spec.SecretKeySpec

/**
 * Portable, passphrase-protected backup. The passphrase is never stored.
 * Android Keystore keys are deliberately not used because they do not survive uninstall.
 */
object PortableMemoryCrypto {
    private val MAGIC = "PPMEM001".toByteArray(StandardCharsets.US_ASCII)
    private const val SALT_BYTES = 16
    private const val IV_BYTES = 12
    private const val ITERATIONS = 210_000
    private const val MAX_PLAINTEXT_BYTES = 25 * 1024 * 1024

    fun encrypt(plain: ByteArray, passphrase: CharArray): ByteArray {
        require(passphrase.size in 12..128) { "Use a passphrase between 12 and 128 characters" }
        require(plain.size in 1..MAX_PLAINTEXT_BYTES) { "Memory snapshot size is invalid" }
        val random = SecureRandom()
        val salt = ByteArray(SALT_BYTES).also(random::nextBytes)
        val iv = ByteArray(IV_BYTES).also(random::nextBytes)
        val key = deriveKey(passphrase, salt)
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.ENCRYPT_MODE, key, GCMParameterSpec(128, iv))
        cipher.updateAAD(MAGIC)
        val encrypted = cipher.doFinal(plain)
        return ByteArrayOutputStream(MAGIC.size + salt.size + iv.size + encrypted.size).apply {
            write(MAGIC)
            write(salt)
            write(iv)
            write(encrypted)
        }.toByteArray()
    }

    fun decrypt(file: ByteArray, passphrase: CharArray): ByteArray {
        require(passphrase.size in 12..128) { "Use a passphrase between 12 and 128 characters" }
        require(file.size in (MAGIC.size + SALT_BYTES + IV_BYTES + 16)..(MAX_PLAINTEXT_BYTES + 128)) {
            "Memory backup size is invalid"
        }
        require(MAGIC.indices.all { file[it] == MAGIC[it] }) { "Not a PumpPilot memory backup" }
        val saltStart = MAGIC.size
        val ivStart = saltStart + SALT_BYTES
        val cipherStart = ivStart + IV_BYTES
        val salt = file.copyOfRange(saltStart, ivStart)
        val iv = file.copyOfRange(ivStart, cipherStart)
        val encrypted = file.copyOfRange(cipherStart, file.size)
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.DECRYPT_MODE, deriveKey(passphrase, salt), GCMParameterSpec(128, iv))
        cipher.updateAAD(MAGIC)
        return try {
            cipher.doFinal(encrypted).also { require(it.size <= MAX_PLAINTEXT_BYTES) }
        } catch (_: AEADBadTagException) {
            throw IllegalArgumentException("Incorrect passphrase or damaged backup")
        }
    }

    private fun deriveKey(passphrase: CharArray, salt: ByteArray): SecretKeySpec {
        val spec = PBEKeySpec(passphrase, salt, ITERATIONS, 256)
        var encoded: ByteArray? = null
        return try {
            val keyBytes = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(spec).encoded
            encoded = keyBytes
            SecretKeySpec(keyBytes, "AES")
        } finally {
            spec.clearPassword()
            encoded?.fill(0)
        }
    }
}
