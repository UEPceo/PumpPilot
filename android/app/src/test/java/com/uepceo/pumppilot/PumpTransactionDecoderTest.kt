package com.uepceo.pumppilot

import org.json.JSONArray
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class PumpTransactionDecoderTest {
    private fun pumpBuyResponse(): String {
        val accounts = JSONArray()
        repeat(16) { index -> accounts.put("account_key_$index") }
        val instruction = JSONObject()
            .put("programId", PumpTransactionDecoder.PUMP_PROGRAM)
            .put("accounts", JSONArray((0 until 16).toList()))
            .put("data", PumpTransactionDecoder.encodeBase58(
                byteArrayOf(0x66, 0x06, 0x3d, 0x12, 0x01, 0xda.toByte(), 0xeb.toByte(), 0xea.toByte()),
            ))
        val result = JSONObject()
            .put("meta", JSONObject().put("err", JSONObject.NULL))
            .put("transaction", JSONObject().put("message",
                JSONObject().put("accountKeys", accounts).put("instructions", JSONArray().put(instruction)),
            ))
        return JSONObject().put("jsonrpc", "2.0").put("result", result).toString()
    }

    @Test fun decodesKnownPumpBuyUsingPinnedAccountLayout() {
        val decoded = PumpTransactionDecoder.decodeRpcResponse(pumpBuyResponse())
        assertEquals(1, decoded.size)
        assertEquals("bought", decoded.single().relation)
        assertEquals("account_key_2", decoded.single().mint)
        assertEquals("account_key_6", decoded.single().actorWallet)
        assertEquals("buy", decoded.single().instructionName)
    }

    @Test fun rejectsFailedTransaction() {
        val root = JSONObject(pumpBuyResponse())
        root.getJSONObject("result").getJSONObject("meta")
            .put("err", JSONObject().put("InstructionError", JSONArray().put(0).put("Custom")))
        assertTrue(PumpTransactionDecoder.decodeRpcResponse(root.toString()).isEmpty())
    }

    @Test fun unknownInstructionRemainsUndecoded() {
        val root = JSONObject(pumpBuyResponse())
        val instruction = root.getJSONObject("result").getJSONObject("transaction")
            .getJSONObject("message").getJSONArray("instructions").getJSONObject(0)
        instruction.put("data", PumpTransactionDecoder.encodeBase58(ByteArray(8) { 0x01 }))
        assertTrue(PumpTransactionDecoder.decodeRpcResponse(root.toString()).isEmpty())
    }

    @Test fun base58RoundTripPreservesLeadingZeroBytes() {
        val original = byteArrayOf(0, 0, 1, 2, 3, 127, -1)
        val encoded = PumpTransactionDecoder.encodeBase58(original)
        assertTrue(PumpTransactionDecoder.decodeBase58(encoded).contentEquals(original))
    }
}
