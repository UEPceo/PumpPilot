package com.uepceo.pumppilot

import android.content.ContentValues
import android.content.Context
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper

/**
 * Durable on-device storage. Financial quantities are stored as decimal strings,
 * never binary floating-point values.
 */
class LocalRuntimeStore(context: Context) : SQLiteOpenHelper(
    context.applicationContext,
    "pumppilot_local.db",
    null,
    2,
) {
    companion object {
        const val STOPPED = "STOPPED"
        const val ACTIVE = "ACTIVE"
        const val PAUSED = "PAUSED"
        private const val MAX_EVENTS = 5000
        private const val MAX_SNAPSHOTS = 10000
        private const val MAX_DECISIONS = 5000
    }

    override fun onCreate(db: SQLiteDatabase) {
        createRuntimeState(db)
        createMarketTables(db)
    }

    override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) {
        if (oldVersion < 2) createMarketTables(db)
    }

    private fun createRuntimeState(db: SQLiteDatabase) {
        db.execSQL(
            """CREATE TABLE IF NOT EXISTS runtime_state (
                id INTEGER PRIMARY KEY CHECK(id = 1),
                status TEXT NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                reason TEXT NOT NULL
            )""".trimIndent(),
        )
        db.execSQL(
            "INSERT OR IGNORE INTO runtime_state(id, status, updated_at_ms, reason) VALUES(1, 'STOPPED', 0, 'Initial state')",
        )
    }

    private fun createMarketTables(db: SQLiteDatabase) {
        db.execSQL(
            """CREATE TABLE IF NOT EXISTS observed_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                provider_id TEXT NOT NULL,
                signature TEXT NOT NULL,
                event_index INTEGER NOT NULL,
                slot INTEGER NOT NULL,
                observed_at_ms INTEGER NOT NULL,
                event_type TEXT NOT NULL,
                payload TEXT NOT NULL,
                UNIQUE(provider_id, signature, event_index)
            )""".trimIndent(),
        )
        db.execSQL("CREATE INDEX IF NOT EXISTS idx_events_slot ON observed_events(slot)")
        db.execSQL(
            """CREATE TABLE IF NOT EXISTS market_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                provider_id TEXT NOT NULL,
                token_mint TEXT NOT NULL,
                slot INTEGER NOT NULL,
                observed_at_ms INTEGER NOT NULL,
                price_quote TEXT,
                liquidity_quote TEXT,
                volume_quote TEXT,
                payload TEXT NOT NULL,
                UNIQUE(provider_id, token_mint, slot)
            )""".trimIndent(),
        )
        db.execSQL("CREATE INDEX IF NOT EXISTS idx_snapshots_mint_slot ON market_snapshots(token_mint, slot)")
        db.execSQL(
            """CREATE TABLE IF NOT EXISTS paper_accounts (
                account_id TEXT PRIMARY KEY,
                quote_asset TEXT NOT NULL,
                initial_balance TEXT NOT NULL,
                available_balance TEXT NOT NULL,
                updated_at_ms INTEGER NOT NULL
            )""".trimIndent(),
        )
        db.execSQL(
            """CREATE TABLE IF NOT EXISTS paper_positions (
                position_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL,
                token_mint TEXT NOT NULL,
                quantity TEXT NOT NULL,
                average_entry_price TEXT NOT NULL,
                status TEXT NOT NULL,
                opened_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                FOREIGN KEY(account_id) REFERENCES paper_accounts(account_id)
            )""".trimIndent(),
        )
        db.execSQL("CREATE INDEX IF NOT EXISTS idx_positions_account_status ON paper_positions(account_id, status)")
        db.execSQL(
            """CREATE TABLE IF NOT EXISTS paper_fills (
                fill_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL,
                position_id TEXT,
                token_mint TEXT NOT NULL,
                side TEXT NOT NULL,
                quantity TEXT NOT NULL,
                price TEXT NOT NULL,
                fee_quote TEXT NOT NULL,
                slippage_bps TEXT NOT NULL,
                observed_at_ms INTEGER NOT NULL,
                FOREIGN KEY(account_id) REFERENCES paper_accounts(account_id)
            )""".trimIndent(),
        )
        db.execSQL("CREATE INDEX IF NOT EXISTS idx_fills_account_time ON paper_fills(account_id, observed_at_ms)")
        db.execSQL(
            """CREATE TABLE IF NOT EXISTS strategy_decisions (
                decision_id TEXT PRIMARY KEY,
                token_mint TEXT NOT NULL,
                observed_slot INTEGER NOT NULL,
                created_at_ms INTEGER NOT NULL,
                outcome TEXT NOT NULL,
                reason TEXT NOT NULL,
                evidence_payload TEXT NOT NULL
            )""".trimIndent(),
        )
        db.execSQL("CREATE INDEX IF NOT EXISTS idx_decisions_mint_time ON strategy_decisions(token_mint, created_at_ms)")
    }

    @Synchronized
    fun setState(status: String, reason: String) {
        require(status in setOf(STOPPED, ACTIVE, PAUSED))
        writableDatabase.execSQL(
            "UPDATE runtime_state SET status = ?, updated_at_ms = ?, reason = ? WHERE id = 1",
            arrayOf(status, System.currentTimeMillis(), reason.take(240)),
        )
    }

    @Synchronized
    fun readState(): RuntimeSnapshot {
        readableDatabase.rawQuery(
            "SELECT status, updated_at_ms, reason FROM runtime_state WHERE id = 1",
            null,
        ).use { cursor ->
            if (!cursor.moveToFirst()) return RuntimeSnapshot(STOPPED, 0L, "State not initialized")
            return RuntimeSnapshot(cursor.getString(0), cursor.getLong(1), cursor.getString(2))
        }
    }

    @Synchronized
    fun pauseIfInterrupted(): RuntimeSnapshot {
        val current = readState()
        if (current.status == ACTIVE) {
            setState(PAUSED, "Previous process ended; manual restart required")
            return readState()
        }
        return current
    }

    /** Returns false for a duplicate provider/signature/event-index tuple. */
    @Synchronized
    fun insertObservedEvent(event: ObservedEvent): Boolean {
        val values = ContentValues().apply {
            put("provider_id", event.providerId)
            put("signature", event.signature)
            put("event_index", event.eventIndex)
            put("slot", event.slot)
            put("observed_at_ms", event.observedAtMs)
            put("event_type", event.eventType)
            put("payload", event.payload)
        }
        val inserted = writableDatabase.insertWithOnConflict(
            "observed_events", null, values, SQLiteDatabase.CONFLICT_IGNORE,
        )
        if (inserted == -1L) return false
        writableDatabase.execSQL(
            "DELETE FROM observed_events WHERE id NOT IN (SELECT id FROM observed_events ORDER BY id DESC LIMIT ?)",
            arrayOf(MAX_EVENTS),
        )
        return true
    }

    @Synchronized
    fun insertMarketSnapshot(snapshot: MarketSnapshot): Boolean {
        val values = ContentValues().apply {
            put("provider_id", snapshot.providerId)
            put("token_mint", snapshot.tokenMint)
            put("slot", snapshot.slot)
            put("observed_at_ms", snapshot.observedAtMs)
            put("price_quote", snapshot.priceQuote)
            put("liquidity_quote", snapshot.liquidityQuote)
            put("volume_quote", snapshot.volumeQuote)
            put("payload", snapshot.payload)
        }
        val inserted = writableDatabase.insertWithOnConflict(
            "market_snapshots", null, values, SQLiteDatabase.CONFLICT_IGNORE,
        )
        if (inserted == -1L) return false
        writableDatabase.execSQL(
            "DELETE FROM market_snapshots WHERE id NOT IN (SELECT id FROM market_snapshots ORDER BY id DESC LIMIT ?)",
            arrayOf(MAX_SNAPSHOTS),
        )
        return true
    }

    @Synchronized
    fun upsertPaperAccount(account: PaperAccount) {
        val values = ContentValues().apply {
            put("account_id", account.accountId)
            put("quote_asset", account.quoteAsset)
            put("initial_balance", account.initialBalance)
            put("available_balance", account.availableBalance)
            put("updated_at_ms", account.updatedAtMs)
        }
        writableDatabase.insertWithOnConflict("paper_accounts", null, values, SQLiteDatabase.CONFLICT_REPLACE)
    }

    @Synchronized
    fun upsertPaperPosition(position: PaperPosition) {
        val values = ContentValues().apply {
            put("position_id", position.positionId)
            put("account_id", position.accountId)
            put("token_mint", position.tokenMint)
            put("quantity", position.quantity)
            put("average_entry_price", position.averageEntryPrice)
            put("status", position.status)
            put("opened_at_ms", position.openedAtMs)
            put("updated_at_ms", position.updatedAtMs)
        }
        writableDatabase.insertWithOnConflict("paper_positions", null, values, SQLiteDatabase.CONFLICT_REPLACE)
    }

    /** Fill IDs are idempotency keys; a repeated fill is ignored. */
    @Synchronized
    fun insertPaperFill(fill: PaperFill): Boolean {
        val values = ContentValues().apply {
            put("fill_id", fill.fillId)
            put("account_id", fill.accountId)
            put("position_id", fill.positionId)
            put("token_mint", fill.tokenMint)
            put("side", fill.side)
            put("quantity", fill.quantity)
            put("price", fill.price)
            put("fee_quote", fill.feeQuote)
            put("slippage_bps", fill.slippageBps)
            put("observed_at_ms", fill.observedAtMs)
        }
        return writableDatabase.insertWithOnConflict(
            "paper_fills", null, values, SQLiteDatabase.CONFLICT_IGNORE,
        ) != -1L
    }

    @Synchronized
    fun insertStrategyDecision(decision: StrategyDecision): Boolean {
        val values = ContentValues().apply {
            put("decision_id", decision.decisionId)
            put("token_mint", decision.tokenMint)
            put("observed_slot", decision.observedSlot)
            put("created_at_ms", decision.createdAtMs)
            put("outcome", decision.outcome)
            put("reason", decision.reason)
            put("evidence_payload", decision.evidencePayload)
        }
        val inserted = writableDatabase.insertWithOnConflict(
            "strategy_decisions", null, values, SQLiteDatabase.CONFLICT_IGNORE,
        )
        if (inserted == -1L) return false
        writableDatabase.execSQL(
            "DELETE FROM strategy_decisions WHERE decision_id NOT IN (SELECT decision_id FROM strategy_decisions ORDER BY created_at_ms DESC LIMIT ?)",
            arrayOf(MAX_DECISIONS),
        )
        return true
    }
}

data class RuntimeSnapshot(val status: String, val updatedAtMs: Long, val reason: String)
data class ObservedEvent(
    val providerId: String,
    val signature: String,
    val eventIndex: Int,
    val slot: Long,
    val observedAtMs: Long,
    val eventType: String,
    val payload: String,
)
data class MarketSnapshot(
    val providerId: String,
    val tokenMint: String,
    val slot: Long,
    val observedAtMs: Long,
    val priceQuote: String?,
    val liquidityQuote: String?,
    val volumeQuote: String?,
    val payload: String,
)
data class PaperAccount(
    val accountId: String,
    val quoteAsset: String,
    val initialBalance: String,
    val availableBalance: String,
    val updatedAtMs: Long,
)
data class PaperPosition(
    val positionId: String,
    val accountId: String,
    val tokenMint: String,
    val quantity: String,
    val averageEntryPrice: String,
    val status: String,
    val openedAtMs: Long,
    val updatedAtMs: Long,
)
data class PaperFill(
    val fillId: String,
    val accountId: String,
    val positionId: String?,
    val tokenMint: String,
    val side: String,
    val quantity: String,
    val price: String,
    val feeQuote: String,
    val slippageBps: String,
    val observedAtMs: Long,
)
data class StrategyDecision(
    val decisionId: String,
    val tokenMint: String,
    val observedSlot: Long,
    val createdAtMs: Long,
    val outcome: String,
    val reason: String,
    val evidencePayload: String,
)
