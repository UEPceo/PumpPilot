package com.uepceo.pumppilot

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class WalletAddressValidationTest {
    @Test
    fun acceptsSolanaBase58PublicKey() {
        assertTrue(WalletAddressStore.isValidSolanaPublicKey("6tdpXFYyeNCjNhrpkPZkYhGupU6uSiDAJigZRhiSG4tk"))
    }

    @Test
    fun rejectsInvalidLengthAndNonBase58Characters() {
        assertFalse(WalletAddressStore.isValidSolanaPublicKey("short"))
        assertFalse(WalletAddressStore.isValidSolanaPublicKey("0OIl111111111111111111111111111111"))
        assertFalse(WalletAddressStore.isValidSolanaPublicKey("1".repeat(45)))
    }
}
