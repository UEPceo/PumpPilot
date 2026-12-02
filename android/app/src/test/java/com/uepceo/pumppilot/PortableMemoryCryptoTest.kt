package com.uepceo.pumppilot

import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertThrows
import org.junit.Test

class PortableMemoryCryptoTest {
    @Test
    fun encryptedBackupRoundTrips() {
        val plain = """{"format":"pumppilot-learning-memory","version":1,"tables":{}}""".toByteArray()
        val passphrase = "correct horse battery staple".toCharArray()
        val encrypted = PortableMemoryCrypto.encrypt(plain, passphrase)
        assertArrayEquals(plain, PortableMemoryCrypto.decrypt(encrypted, passphrase))
    }

    @Test
    fun wrongPassphraseIsRejected() {
        val encrypted = PortableMemoryCrypto.encrypt("private learning data".toByteArray(), "first secure phrase".toCharArray())
        assertThrows(IllegalArgumentException::class.java) {
            PortableMemoryCrypto.decrypt(encrypted, "second secure phrase".toCharArray())
        }
    }

    @Test
    fun modifiedBackupIsRejected() {
        val encrypted = PortableMemoryCrypto.encrypt("private learning data".toByteArray(), "secure passphrase 123".toCharArray())
        encrypted[encrypted.lastIndex] = (encrypted.last().toInt() xor 0x01).toByte()
        assertThrows(IllegalArgumentException::class.java) {
            PortableMemoryCrypto.decrypt(encrypted, "secure passphrase 123".toCharArray())
        }
    }

    @Test
    fun rejectsWeakPassphrase() {
        assertThrows(IllegalArgumentException::class.java) {
            PortableMemoryCrypto.encrypt(byteArrayOf(1), "short".toCharArray())
        }
    }
}
