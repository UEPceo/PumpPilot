package com.uepceo.pumppilot

import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertNotNull
import org.junit.Test

class SolanaReadOnlyFeedTest {
    private fun notification(
        signature: String = "1".repeat(88),
        slot: Long = 123456L,
        log: String = "Program ${SolanaReadOnlyFeed.PUMP_FUN_PROGRAM_ID} invoke [1]",
        error: Any? = JSONObject.NULL,
    ): String {
        val value = JSONObject()
            .put("signature", signature)
            .put("err", error)
            .put("logs", org.json.JSONArray().put(log))
        return JSONObject()
            .put("jsonrpc", "2.0")
            .put("method", "logsNotification")
            .put("params", JSONObject().put("result",
                JSONObject().put("context", JSONObject().put("slot", slot)).put("value", value),
            ))
            .toString()
    }

    @Test fun parsesPumpFunProgramLogNotification() {
        val parsed = SolanaReadOnlyFeed.parseLogNotification(notification())
        assertNotNull(parsed)
        assertEquals(123456L, parsed!!.slot)
        assertEquals(88, parsed.signature.length)
    }

    @Test fun acceptsPumpSwapProgramLogNotification() {
        val parsed = SolanaReadOnlyFeed.parseLogNotification(
            notification(log = "Program ${PumpTransactionDecoder.PUMP_AMM_PROGRAM} invoke [1]"),
        )
        assertNotNull(parsed)
    }

    @Test fun ignoresSubscriptionAcknowledgements() {
        assertNull(SolanaReadOnlyFeed.parseLogNotification(
            JSONObject().put("jsonrpc", "2.0").put("id", 4102).put("result", 55).toString(),
        ))
    }

    @Test fun rejectsFailedTransactions() {
        assertNull(SolanaReadOnlyFeed.parseLogNotification(notification(error = JSONObject().put("InstructionError", 1))))
    }

    @Test fun rejectsLogsWithoutPumpFunProgram() {
        assertNull(SolanaReadOnlyFeed.parseLogNotification(notification(log = "Program 11111111111111111111111111111111 invoke [1]")))
    }

    @Test fun rejectsMalformedSignatureAndSlot() {
        assertNull(SolanaReadOnlyFeed.parseLogNotification(notification(signature = "not-a-signature")))
        assertNull(SolanaReadOnlyFeed.parseLogNotification(notification(slot = 0)))
    }

    @Test fun eventQuorumRequiresBothProvidersAtSameSlot() {
        val quorum = ProviderEventQuorum()
        val signature = "2".repeat(88)
        assertEquals(ProviderEventQuorum.State.PENDING, quorum.observe("primary", signature, 100L).state)
        assertEquals(ProviderEventQuorum.State.MATCHED, quorum.observe("secondary", signature, 100L).state)
    }

    @Test fun eventQuorumRejectsProviderSlotDisagreement() {
        val quorum = ProviderEventQuorum()
        val signature = "3".repeat(88)
        quorum.observe("primary", signature, 100L)
        assertEquals(ProviderEventQuorum.State.CONFLICT, quorum.observe("secondary", signature, 101L).state)
    }

    @Test fun eventQuorumDoesNotCountRepeatedProviderAsSecondVote() {
        val quorum = ProviderEventQuorum()
        val signature = "4".repeat(88)
        assertEquals(ProviderEventQuorum.State.PENDING, quorum.observe("primary", signature, 100L).state)
        assertEquals(ProviderEventQuorum.State.PENDING, quorum.observe("primary", signature, 100L).state)
    }

    @Test fun eventQuorumLatchesSameProviderSlotChangeAsConflict() {
        val quorum = ProviderEventQuorum()
        val signature = "5".repeat(88)
        quorum.observe("primary", signature, 100L)
        assertEquals(ProviderEventQuorum.State.CONFLICT, quorum.observe("primary", signature, 101L).state)
    }

    @Test fun parsesBoundedBackfillSignaturesAndSkipsFailedEntries() {
        val good = JSONObject().put("signature", "6".repeat(88)).put("slot", 500L).put("err", JSONObject.NULL)
        val failed = JSONObject().put("signature", "7".repeat(88)).put("slot", 499L).put("err", JSONObject().put("InstructionError", 1))
        val parsed = SolanaReadOnlyFeed.parseSignatureBackfillResponse(
            JSONObject().put("jsonrpc", "2.0").put("result", org.json.JSONArray().put(good).put(failed)).toString(),
        )
        assertEquals(1, parsed.size)
        assertEquals(500L, parsed.single().slot)
    }

    @Test fun rejectsMalformedBackfillResponse() {
        assertEquals(emptyList<SolanaReadOnlyFeed.BackfillSignature>(), SolanaReadOnlyFeed.parseSignatureBackfillResponse("{"))
        assertEquals(emptyList<SolanaReadOnlyFeed.BackfillSignature>(), SolanaReadOnlyFeed.parseSignatureBackfillResponse(JSONObject().put("error", JSONObject().put("code", -1)).toString()))
    }

    @Test fun providerConfigRequiresTwoSecureIndependentEndpoints() {
        SolanaProviderConfig(
            "https://rpc-a.example/key", "wss://rpc-a.example/key",
            "https://rpc-b.example/key", "wss://rpc-b.example/key",
        ).validate()
    }

    @Test(expected = IllegalArgumentException::class)
    fun providerConfigRejectsInsecureRpc() {
        SolanaProviderConfig(
            "http://rpc-a.example", "wss://rpc-a.example",
            "https://rpc-b.example", "wss://rpc-b.example",
        ).validate()
    }

    @Test(expected = IllegalArgumentException::class)
    fun providerConfigRejectsSameProviderTwice() {
        SolanaProviderConfig(
            "https://rpc.example/key", "wss://rpc.example/key",
            "https://rpc.example/key", "wss://rpc.example/key",
        ).validate()
    }
}
