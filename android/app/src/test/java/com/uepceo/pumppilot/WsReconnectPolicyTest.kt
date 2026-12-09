package com.uepceo.pumppilot

import org.junit.Assert.assertEquals
import org.junit.Test

class WsReconnectPolicyTest {
    @Test
    fun doublesDelayUntilCap() {
        val policy = WsReconnectPolicy(baseDelayMs = 1_000L, maxDelayMs = 30_000L, factor = 2.0)
        assertEquals(1_000L, policy.delayForAttempt(0))
        assertEquals(2_000L, policy.delayForAttempt(1))
        assertEquals(4_000L, policy.delayForAttempt(2))
        assertEquals(8_000L, policy.delayForAttempt(3))
        assertEquals(16_000L, policy.delayForAttempt(4))
        assertEquals(30_000L, policy.delayForAttempt(5))
        assertEquals(30_000L, policy.delayForAttempt(30))
    }

    @Test
    fun respectsCustomBaseAndCap() {
        val policy = WsReconnectPolicy(baseDelayMs = 500L, maxDelayMs = 1_000L, factor = 3.0)
        assertEquals(500L, policy.delayForAttempt(0))
        assertEquals(1_000L, policy.delayForAttempt(1))
        assertEquals(1_000L, policy.delayForAttempt(2))
    }

    @Test(expected = IllegalArgumentException::class)
    fun rejectsNegativeAttempt() {
        WsReconnectPolicy().delayForAttempt(-1)
    }

    @Test(expected = IllegalArgumentException::class)
    fun rejectsNonPositiveBase() {
        WsReconnectPolicy(baseDelayMs = 0L)
    }

    @Test(expected = IllegalArgumentException::class)
    fun rejectsCapBelowBase() {
        WsReconnectPolicy(baseDelayMs = 5_000L, maxDelayMs = 1_000L)
    }

    @Test(expected = IllegalArgumentException::class)
    fun rejectsFactorBelowOne() {
        WsReconnectPolicy(factor = 0.5)
    }
}
