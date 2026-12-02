package com.uepceo.pumppilot

import org.json.JSONArray
import org.json.JSONObject
import java.math.BigInteger

/**
 * Conservative decoder for the pinned Pump and PumpSwap instruction layouts.
 * It only identifies supported instruction/account relationships; it does not
 * calculate fills, prices, balances or strategy signals.
 */
object PumpTransactionDecoder {
    const val VERSION = "pump-public-docs@e244b35ba70864c029411e81ed1bbd4dee4d2926"
    const val PUMP_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
    const val PUMP_AMM_PROGRAM = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"

    data class DecodedInstruction(
        val eventIndex: Int,
        val programId: String,
        val instructionName: String,
        val relation: String,
        val actorWallet: String,
        val mint: String,
        val accounts: Map<String, String>,
    ) {
        fun toJson(): String = JSONObject()
            .put("decoder_version", VERSION)
            .put("program_id", programId)
            .put("instruction_name", instructionName)
            .put("relation", relation)
            .put("actor_wallet", actorWallet)
            .put("mint", mint)
            .put("accounts", JSONObject(accounts))
            .toString()
    }

    private data class Layout(
        val program: String,
        val name: String,
        val discriminator: String,
        val accounts: List<String>,
        val mintAccount: String,
        val actorAccount: String,
        val relation: String,
        val createCreatorArgument: Boolean = false,
    )

    private val layouts = listOf(
        Layout(PUMP_PROGRAM, "create", "181ec828051c0777",
            listOf("mint","mint_authority","bonding_curve","associated_bonding_curve","global","mpl_token_metadata","metadata","user","system_program","token_program","associated_token_program","rent","event_authority","program"),
            "mint", "user", "created", true),
        Layout(PUMP_PROGRAM, "buy", "66063d1201daebea",
            listOf("global","fee_recipient","mint","bonding_curve","associated_bonding_curve","associated_user","user","system_program","token_program","creator_vault","event_authority","program","global_volume_accumulator","user_volume_accumulator","fee_config","fee_program"),
            "mint", "user", "bought"),
        Layout(PUMP_PROGRAM, "sell", "33e685a4017f83ad",
            listOf("global","fee_recipient","mint","bonding_curve","associated_bonding_curve","associated_user","user","system_program","creator_vault","token_program","event_authority","program","fee_config","fee_program"),
            "mint", "user", "sold"),
        Layout(PUMP_PROGRAM, "buy_v2", "b817ee6167c5d33d",
            listOf("global","base_mint","quote_mint","base_token_program","quote_token_program","associated_token_program","fee_recipient","associated_quote_fee_recipient","buyback_fee_recipient","associated_quote_buyback_fee_recipient","bonding_curve","associated_base_bonding_curve","associated_quote_bonding_curve","user","associated_base_user","associated_quote_user","creator_vault","associated_creator_vault","sharing_config","global_volume_accumulator","user_volume_accumulator","associated_user_volume_accumulator","fee_config","fee_program","system_program","event_authority","program"),
            "base_mint", "user", "bought"),
        Layout(PUMP_PROGRAM, "buy_exact_quote_in_v2", "c2ab1c46684d5b2f",
            listOf("global","base_mint","quote_mint","base_token_program","quote_token_program","associated_token_program","fee_recipient","associated_quote_fee_recipient","buyback_fee_recipient","associated_quote_buyback_fee_recipient","bonding_curve","associated_base_bonding_curve","associated_quote_bonding_curve","user","associated_base_user","associated_quote_user","creator_vault","associated_creator_vault","sharing_config","global_volume_accumulator","user_volume_accumulator","associated_user_volume_accumulator","fee_config","fee_program","system_program","event_authority","program"),
            "base_mint", "user", "bought"),
        Layout(PUMP_PROGRAM, "sell_v2", "5df6823ce7e940b2",
            listOf("global","base_mint","quote_mint","base_token_program","quote_token_program","associated_token_program","fee_recipient","associated_quote_fee_recipient","buyback_fee_recipient","associated_quote_buyback_fee_recipient","bonding_curve","associated_base_bonding_curve","associated_quote_bonding_curve","user","associated_base_user","associated_quote_user","creator_vault","associated_creator_vault","sharing_config","user_volume_accumulator","associated_user_volume_accumulator","fee_config","fee_program","system_program","event_authority","program"),
            "base_mint", "user", "sold"),
        Layout(PUMP_AMM_PROGRAM, "buy", "66063d1201daebea",
            listOf("pool","user","global_config","base_mint","quote_mint","user_base_token_account","user_quote_token_account","pool_base_token_account","pool_quote_token_account","protocol_fee_recipient","protocol_fee_recipient_token_account","base_token_program","quote_token_program","system_program","associated_token_program","event_authority","program","coin_creator_vault_ata","coin_creator_vault_authority","global_volume_accumulator","user_volume_accumulator","fee_config","fee_program"),
            "base_mint", "user", "bought"),
        Layout(PUMP_AMM_PROGRAM, "sell", "33e685a4017f83ad",
            listOf("pool","user","global_config","base_mint","quote_mint","user_base_token_account","user_quote_token_account","pool_base_token_account","pool_quote_token_account","protocol_fee_recipient","protocol_fee_recipient_token_account","base_token_program","quote_token_program","system_program","associated_token_program","event_authority","program","coin_creator_vault_ata","coin_creator_vault_authority","fee_config","fee_program"),
            "base_mint", "user", "sold"),
    )

    /** Accepts a getTransaction JSON-RPC response using encoding=json. */
    fun decodeRpcResponse(raw: String): List<DecodedInstruction> {
        return try {
            val root = JSONObject(raw)
            if (root.has("error") && !root.isNull("error")) return emptyList()
            val result = root.optJSONObject("result") ?: return emptyList()
            decodeTransactionResult(result)
        } catch (_: Exception) {
            emptyList()
        }
    }

    internal fun decodeTransactionResult(result: JSONObject): List<DecodedInstruction> {
        val meta = result.optJSONObject("meta") ?: return emptyList()
        if (!meta.isNull("err")) return emptyList()
        val tx = result.optJSONObject("transaction") ?: return emptyList()
        val message = tx.optJSONObject("message") ?: return emptyList()
        val keys = JSONArray()
        val staticKeys = message.optJSONArray("accountKeys") ?: return emptyList()
        for (i in 0 until staticKeys.length()) {
            val item = staticKeys.opt(i)
            val key = if (item is JSONObject) item.optString("pubkey") else item?.toString().orEmpty()
            keys.put(key)
        }
        val loaded = meta.optJSONObject("loadedAddresses")
        if (loaded != null) {
            val writable = loaded.optJSONArray("writable") ?: JSONArray()
            val readonly = loaded.optJSONArray("readonly") ?: JSONArray()
            for (i in 0 until writable.length()) keys.put(writable.optString(i))
            for (i in 0 until readonly.length()) keys.put(readonly.optString(i))
        }

        val innerByOuter = mutableMapOf<Int, JSONArray>()
        val innerGroups = meta.optJSONArray("innerInstructions") ?: JSONArray()
        for (i in 0 until innerGroups.length()) {
            val group = innerGroups.optJSONObject(i) ?: continue
            innerByOuter[group.optInt("index", -1)] = group.optJSONArray("instructions") ?: JSONArray()
        }
        val outer = message.optJSONArray("instructions") ?: JSONArray()
        val resultEvents = mutableListOf<DecodedInstruction>()
        var ordinal = 0

        fun consume(instruction: JSONObject) {
            val programId = instruction.optString("programId").ifBlank {
                val index = instruction.optInt("programIdIndex", -1)
                if (index in 0 until keys.length()) keys.optString(index) else ""
            }
            val encodedData = instruction.optString("data")
            if (programId.isBlank() || encodedData.isBlank()) return
            val bytes = runCatching { decodeBase58(encodedData) }.getOrNull() ?: return
            if (bytes.size < 8) return
            val discriminator = bytes.take(8).joinToString("") { "%02x".format(it.toInt() and 0xff) }
            val layout = layouts.firstOrNull { it.program == programId && it.discriminator == discriminator } ?: return
            val accountIndexes = instruction.optJSONArray("accounts") ?: return
            if (accountIndexes.length() < layout.accounts.size) return
            val accountMap = linkedMapOf<String, String>()
            for (i in layout.accounts.indices) {
                val rawIndex = accountIndexes.opt(i)
                val value = if (rawIndex is Number) {
                    val index = rawIndex.toInt()
                    if (index in 0 until keys.length()) keys.optString(index) else ""
                } else rawIndex?.toString().orEmpty()
                if (value.isBlank()) return
                accountMap[layout.accounts[i]] = value
            }
            val mint = accountMap[layout.mintAccount].orEmpty()
            var actor = accountMap[layout.actorAccount].orEmpty()
            if (layout.createCreatorArgument) {
                actor = readCreateCreator(bytes) ?: return
                accountMap["creator_argument"] = actor
            }
            if (mint.isBlank() || actor.isBlank()) return
            resultEvents += DecodedInstruction(
                eventIndex = ordinal,
                programId = programId,
                instructionName = layout.name,
                relation = layout.relation,
                actorWallet = actor,
                mint = mint,
                accounts = accountMap,
            )
        }

        for (i in 0 until outer.length()) {
            val instruction = outer.optJSONObject(i)
            if (instruction != null) consume(instruction)
            ordinal++
            val inner = innerByOuter[i] ?: continue
            for (j in 0 until inner.length()) {
                inner.optJSONObject(j)?.let(::consume)
                ordinal++
            }
        }
        return resultEvents
    }

    private fun readCreateCreator(data: ByteArray): String? {
        var offset = 8
        repeat(3) {
            if (offset + 4 > data.size) return null
            val length = (data[offset].toInt() and 0xff) or
                ((data[offset + 1].toInt() and 0xff) shl 8) or
                ((data[offset + 2].toInt() and 0xff) shl 16) or
                ((data[offset + 3].toInt() and 0xff) shl 24)
            if (length < 0 || length > 4096 || offset + 4 + length > data.size) return null
            offset += 4 + length
        }
        if (offset + 32 > data.size) return null
        return encodeBase58(data.copyOfRange(offset, offset + 32))
    }

    internal fun decodeBase58(value: String): ByteArray {
        require(value.isNotEmpty())
        val alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        var number = BigInteger.ZERO
        for (char in value) {
            val digit = alphabet.indexOf(char)
            require(digit >= 0) { "Invalid base58" }
            number = number.multiply(BigInteger.valueOf(58L)).add(BigInteger.valueOf(digit.toLong()))
        }
        val body = if (number == BigInteger.ZERO) ByteArray(0) else number.toByteArray().let {
            if (it.size > 1 && it[0] == 0.toByte()) it.copyOfRange(1, it.size) else it
        }
        val zeros = value.takeWhile { it == '1' }.length
        return ByteArray(zeros) + body
    }

    internal fun encodeBase58(value: ByteArray): String {
        val alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        val zeros = value.takeWhile { it == 0.toByte() }.size
        var number = BigInteger(1, value)
        val base = BigInteger.valueOf(58L)
        var encoded = ""
        while (number > BigInteger.ZERO) {
            val division = number.divideAndRemainder(base)
            encoded = alphabet[division[1].toInt()] + encoded
            number = division[0]
        }
        return "1".repeat(zeros) + encoded
    }
}
