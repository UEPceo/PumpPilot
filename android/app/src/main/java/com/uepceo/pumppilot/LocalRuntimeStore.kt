package com.uepceo.pumppilot

import android.content.ContentValues
import android.content.Context
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper
import java.math.BigDecimal
import java.math.MathContext

/**
 * Durable on-device storage. Financial quantities are stored as decimal strings,
 * never binary floating-point values.
 */
class LocalRuntimeStore(context: Context) : SQLiteOpenHelper(
    context.applicationContext,
    "pumppilot_local.db",
    null,
    4,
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
        createProviderReliabilityTables(db)
        createLearningMemoryTable(db)
    }

    override fun onConfigure(db: SQLiteDatabase) {
        super.onConfigure(db)
        db.setForeignKeyConstraintsEnabled(true)
    }

    override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) {
        if (oldVersion < 2) createMarketTables(db)
        if (oldVersion < 3) createProviderReliabilityTables(db)
        if (oldVersion < 4) createLearningMemoryTable(db)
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


    private fun createProviderReliabilityTables(db: SQLiteDatabase) {
        db.execSQL(
            """CREATE TABLE IF NOT EXISTS provider_event_quorum (
                signature TEXT PRIMARY KEY,
                primary_slot INTEGER,
                secondary_slot INTEGER,
                conflict INTEGER NOT NULL DEFAULT 0,
                updated_at_ms INTEGER NOT NULL
            )""".trimIndent(),
        )
        db.execSQL("CREATE INDEX IF NOT EXISTS idx_provider_quorum_updated ON provider_event_quorum(updated_at_ms)")
        db.execSQL(
            """CREATE TABLE IF NOT EXISTS provider_backfill_progress (
                provider_id TEXT NOT NULL,
                program_id TEXT NOT NULL,
                target_signature TEXT NOT NULL,
                before_signature TEXT,
                newest_signature TEXT,
                newest_slot INTEGER,
                updated_at_ms INTEGER NOT NULL,
                PRIMARY KEY(provider_id, program_id)
            )""".trimIndent(),
        )
        db.execSQL(
            """CREATE TABLE IF NOT EXISTS provider_backfill_cursor (
                provider_id TEXT NOT NULL,
                program_id TEXT NOT NULL,
                signature TEXT NOT NULL,
                slot INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                PRIMARY KEY(provider_id, program_id)
            )""".trimIndent(),
        )
    }

    @Synchronized
    fun recordProviderObservation(providerId: String, signature: String, slot: Long, observedAtMs: Long): ProviderQuorumRecord {
        require(providerId == "primary" || providerId == "secondary")
        require(signature.isNotBlank() && slot > 0L)
        val db = writableDatabase
        db.beginTransaction()
        try {
            db.rawQuery(
                "SELECT primary_slot, secondary_slot, conflict FROM provider_event_quorum WHERE signature = ?",
                arrayOf(signature),
            ).use { cursor ->
                if (!cursor.moveToFirst()) {
                    val values = ContentValues().apply {
                        put("signature", signature)
                        put(if (providerId == "primary") "primary_slot" else "secondary_slot", slot)
                        put("updated_at_ms", observedAtMs)
                    }
                    check(db.insert("provider_event_quorum", null, values) != -1L)
                } else {
                    val column = if (providerId == "primary") 0 else 1
                    val existing = if (cursor.isNull(column)) null else cursor.getLong(column)
                    val conflict = cursor.getInt(2) != 0 || (existing != null && existing != slot)
                    if (existing == null || conflict) {
                        val values = ContentValues().apply {
                            if (existing == null) put(if (providerId == "primary") "primary_slot" else "secondary_slot", slot)
                            put("conflict", if (conflict) 1 else 0)
                            put("updated_at_ms", observedAtMs)
                        }
                        db.update("provider_event_quorum", values, "signature = ?", arrayOf(signature))
                    }
                }
            }
            val result = db.rawQuery(
                "SELECT primary_slot, secondary_slot, conflict FROM provider_event_quorum WHERE signature = ?",
                arrayOf(signature),
            ).use { cursor ->
                check(cursor.moveToFirst())
                ProviderQuorumRecord(
                    signature,
                    if (cursor.isNull(0)) null else cursor.getLong(0),
                    if (cursor.isNull(1)) null else cursor.getLong(1),
                    cursor.getInt(2) != 0,
                )
            }
            db.execSQL(
                "DELETE FROM provider_event_quorum WHERE signature NOT IN (SELECT signature FROM provider_event_quorum ORDER BY updated_at_ms DESC LIMIT 4096)",
            )
            db.setTransactionSuccessful()
            return result
        } finally {
            db.endTransaction()
        }
    }

    @Synchronized
    fun readRecentProviderQuorum(limit: Int = 4096): List<ProviderQuorumRecord> {
        require(limit in 1..4096)
        val rows = mutableListOf<ProviderQuorumRecord>()
        readableDatabase.rawQuery(
            "SELECT signature, primary_slot, secondary_slot, conflict FROM provider_event_quorum ORDER BY updated_at_ms DESC LIMIT ?",
            arrayOf(limit.toString()),
        ).use { cursor ->
            while (cursor.moveToNext()) rows += ProviderQuorumRecord(
                cursor.getString(0),
                if (cursor.isNull(1)) null else cursor.getLong(1),
                if (cursor.isNull(2)) null else cursor.getLong(2),
                cursor.getInt(3) != 0,
            )
        }
        return rows
    }

    /** Timestamp of the latest provider observation used to form this signature quorum. */
    @Synchronized
    fun readProviderQuorumUpdatedAtMs(signature: String): Long =
        readableDatabase.rawQuery(
            "SELECT updated_at_ms FROM provider_event_quorum WHERE signature = ?",
            arrayOf(signature),
        ).use { cursor -> if (cursor.moveToFirst()) cursor.getLong(0) else 0L }

    @Synchronized
    fun readBackfillCursor(providerId: String, programId: String): BackfillCursor? {
        readableDatabase.rawQuery(
            "SELECT signature, slot FROM provider_backfill_cursor WHERE provider_id = ? AND program_id = ?",
            arrayOf(providerId, programId),
        ).use { cursor ->
            if (!cursor.moveToFirst()) return null
            return BackfillCursor(providerId, programId, cursor.getString(0), cursor.getLong(1))
        }
    }

    @Synchronized
    fun saveBackfillCursor(cursor: BackfillCursor, updatedAtMs: Long) {
        require(cursor.providerId == "primary" || cursor.providerId == "secondary")
        require(cursor.programId.isNotBlank() && cursor.signature.isNotBlank() && cursor.slot > 0L)
        val values = ContentValues().apply {
            put("provider_id", cursor.providerId)
            put("program_id", cursor.programId)
            put("signature", cursor.signature)
            put("slot", cursor.slot)
            put("updated_at_ms", updatedAtMs)
        }
        val current = readBackfillCursor(cursor.providerId, cursor.programId)
        if (current == null || cursor.slot >= current.slot) {
            writableDatabase.insertWithOnConflict(
                "provider_backfill_cursor", null, values, SQLiteDatabase.CONFLICT_REPLACE,
            )
        }
    }


    @Synchronized
    fun readBackfillProgress(providerId: String, programId: String): BackfillProgress? {
        readableDatabase.rawQuery(
            "SELECT target_signature, before_signature, newest_signature, newest_slot FROM provider_backfill_progress WHERE provider_id = ? AND program_id = ?",
            arrayOf(providerId, programId),
        ).use { cursor ->
            if (!cursor.moveToFirst()) return null
            return BackfillProgress(
                providerId,
                programId,
                cursor.getString(0),
                if (cursor.isNull(1)) null else cursor.getString(1),
                if (cursor.isNull(2)) null else cursor.getString(2),
                if (cursor.isNull(3)) null else cursor.getLong(3),
            )
        }
    }

    @Synchronized
    fun saveBackfillProgress(progress: BackfillProgress, updatedAtMs: Long) {
        require(progress.providerId == "primary" || progress.providerId == "secondary")
        require(progress.programId.isNotBlank() && progress.targetSignature.isNotBlank())
        val values = ContentValues().apply {
            put("provider_id", progress.providerId)
            put("program_id", progress.programId)
            put("target_signature", progress.targetSignature)
            put("before_signature", progress.beforeSignature)
            put("newest_signature", progress.newestSignature)
            if (progress.newestSlot == null) putNull("newest_slot") else put("newest_slot", progress.newestSlot)
            put("updated_at_ms", updatedAtMs)
        }
        writableDatabase.insertWithOnConflict(
            "provider_backfill_progress", null, values, SQLiteDatabase.CONFLICT_REPLACE,
        )
    }

    @Synchronized
    fun clearBackfillProgress(providerId: String, programId: String) {
        writableDatabase.delete(
            "provider_backfill_progress",
            "provider_id = ? AND program_id = ?",
            arrayOf(providerId, programId),
        )
    }

    @Synchronized
    fun setState(status: String, reason: String) {
        require(status in setOf(STOPPED, ACTIVE, PAUSED))
        writableDatabase.execSQL(
            "UPDATE runtime_state SET status = ?, updated_at_ms = ?, reason = ? WHERE id = 1",
            arrayOf<Any?>(status, System.currentTimeMillis(), reason.take(240)),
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


    private fun existingTimeForQuorum(db: SQLiteDatabase, signature: String): Long =
        db.rawQuery(
            "SELECT updated_at_ms FROM provider_event_quorum WHERE signature = ?",
            arrayOf(signature),
        ).use { cursor -> if (cursor.moveToFirst()) cursor.getLong(0) else 0L }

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
        writableDatabase.insertWithOnConflict("paper_accounts", null, values, SQLiteDatabase.CONFLICT_IGNORE)
    }

    /**
     * Applies a simulated fill and its balance/position effects in one SQLite transaction.
     * Returns false when fillId was already applied. This method never signs or broadcasts.
     */
    @Synchronized
    fun applyPaperFill(fill: PaperFill): Boolean {
        require(fill.fillId.isNotBlank() && fill.accountId.isNotBlank() && fill.tokenMint.isNotBlank())
        val positionId = requireNotNull(fill.positionId) { "A paper position ID is required" }
        val quantity = BigDecimal(fill.quantity)
        val price = BigDecimal(fill.price)
        val fee = BigDecimal(fill.feeQuote)
        val slippage = BigDecimal(fill.slippageBps)
        require(quantity.signum() > 0) { "Quantity must be positive" }
        require(price.signum() > 0) { "Price must be positive" }
        require(fee.signum() >= 0) { "Fee cannot be negative" }
        require(slippage.signum() >= 0) { "Slippage cannot be negative" }
        require(fill.side == "BUY" || fill.side == "SELL") { "Side must be BUY or SELL" }

        val db = writableDatabase
        db.beginTransaction()
        try {
            db.rawQuery(
                "SELECT 1 FROM paper_fills WHERE fill_id = ?",
                arrayOf(fill.fillId),
            ).use { if (it.moveToFirst()) return false }

            val account = db.rawQuery(
                "SELECT available_balance FROM paper_accounts WHERE account_id = ?",
                arrayOf(fill.accountId),
            ).use { cursor ->
                check(cursor.moveToFirst()) { "Paper account does not exist" }
                BigDecimal(cursor.getString(0))
            }
            val notional = quantity.multiply(price)
            val newBalance: BigDecimal

            if (fill.side == "BUY") {
                val totalCost = notional.add(fee)
                check(account >= totalCost) { "Insufficient paper balance" }
                newBalance = account.subtract(totalCost)

                val existing = db.rawQuery(
                    "SELECT token_mint, quantity, average_entry_price, status, opened_at_ms FROM paper_positions WHERE position_id = ? AND account_id = ?",
                    arrayOf(positionId, fill.accountId),
                ).use { cursor ->
                    if (!cursor.moveToFirst()) null else PaperPosition(
                        positionId, fill.accountId, cursor.getString(0), cursor.getString(1),
                        cursor.getString(2), cursor.getString(3), cursor.getLong(4), fill.observedAtMs,
                    )
                }

                if (existing == null) {
                    val values = ContentValues().apply {
                        put("position_id", positionId)
                        put("account_id", fill.accountId)
                        put("token_mint", fill.tokenMint)
                        put("quantity", quantity.toPlainString())
                        // Entry cost basis includes the buy-side quote fee.
                        put("average_entry_price", notional.add(fee).divide(quantity, MathContext.DECIMAL128).stripTrailingZeros().toPlainString())
                        put("status", "OPEN")
                        put("opened_at_ms", fill.observedAtMs)
                        put("updated_at_ms", fill.observedAtMs)
                    }
                    check(db.insert("paper_positions", null, values) != -1L) { "Could not create paper position" }
                } else {
                    check(existing.tokenMint == fill.tokenMint && existing.status == "OPEN") {
                        "Paper position does not match token or is not open"
                    }
                    val oldQuantity = BigDecimal(existing.quantity)
                    val combinedQuantity = oldQuantity.add(quantity)
                    val weightedPrice = oldQuantity.multiply(BigDecimal(existing.averageEntryPrice))
                        .add(notional)
                        .add(fee)
                        .divide(combinedQuantity, MathContext.DECIMAL128)
                    val values = ContentValues().apply {
                        put("quantity", combinedQuantity.toPlainString())
                        put("average_entry_price", weightedPrice.stripTrailingZeros().toPlainString())
                        put("updated_at_ms", fill.observedAtMs)
                    }
                    check(db.update(
                        "paper_positions", values, "position_id = ? AND account_id = ?",
                        arrayOf(positionId, fill.accountId),
                    ) == 1) { "Could not update paper position" }
                }
            } else {
                check(notional >= fee) { "Sell proceeds cannot be lower than the fee" }
                val existing = db.rawQuery(
                    "SELECT token_mint, quantity, average_entry_price, status FROM paper_positions WHERE position_id = ? AND account_id = ?",
                    arrayOf(positionId, fill.accountId),
                ).use { cursor ->
                    check(cursor.moveToFirst()) { "Paper position does not exist" }
                    PaperPosition(
                        positionId, fill.accountId, cursor.getString(0), cursor.getString(1),
                        cursor.getString(2), cursor.getString(3), 0L, fill.observedAtMs,
                    )
                }
                check(existing.tokenMint == fill.tokenMint && existing.status == "OPEN") {
                    "Paper position does not match token or is not open"
                }
                val remaining = BigDecimal(existing.quantity).subtract(quantity)
                check(remaining.signum() >= 0) { "Cannot sell more than the open paper quantity" }
                val values = ContentValues().apply {
                    put("quantity", remaining.toPlainString())
                    put("status", if (remaining.signum() == 0) "CLOSED" else "OPEN")
                    put("updated_at_ms", fill.observedAtMs)
                }
                check(db.update(
                    "paper_positions", values, "position_id = ? AND account_id = ?",
                    arrayOf(positionId, fill.accountId),
                ) == 1) { "Could not update paper position" }
                newBalance = account.add(notional.subtract(fee))
            }

            val accountValues = ContentValues().apply {
                put("available_balance", newBalance.toPlainString())
                put("updated_at_ms", fill.observedAtMs)
            }
            check(db.update(
                "paper_accounts", accountValues, "account_id = ?", arrayOf(fill.accountId),
            ) == 1) { "Could not update paper account" }

            val fillValues = ContentValues().apply {
                put("fill_id", fill.fillId)
                put("account_id", fill.accountId)
                put("position_id", positionId)
                put("token_mint", fill.tokenMint)
                put("side", fill.side)
                put("quantity", quantity.toPlainString())
                put("price", price.toPlainString())
                put("fee_quote", fee.toPlainString())
                put("slippage_bps", slippage.toPlainString())
                put("observed_at_ms", fill.observedAtMs)
            }
            check(db.insertWithOnConflict(
                "paper_fills", null, fillValues, SQLiteDatabase.CONFLICT_IGNORE,
            ) != -1L) { "Paper fill was concurrently duplicated" }

            db.setTransactionSuccessful()
            return true
        } finally {
            db.endTransaction()
        }
    }

    @Synchronized
    fun readRecentEvents(limit: Int = 100): List<ObservedEvent> {
        require(limit in 1..MAX_EVENTS)
        val rows = mutableListOf<ObservedEvent>()
        readableDatabase.rawQuery(
            "SELECT provider_id, signature, event_index, slot, observed_at_ms, event_type, payload FROM observed_events ORDER BY id DESC LIMIT ?",
            arrayOf(limit.toString()),
        ).use { cursor ->
            while (cursor.moveToNext()) {
                rows += ObservedEvent(
                    cursor.getString(0), cursor.getString(1), cursor.getInt(2),
                    cursor.getLong(3), cursor.getLong(4), cursor.getString(5), cursor.getString(6),
                )
            }
        }
        return rows
    }

    @Synchronized
    fun readRecentSnapshots(tokenMint: String, limit: Int = 100): List<MarketSnapshot> {
        require(tokenMint.isNotBlank())
        require(limit in 1..MAX_SNAPSHOTS)
        val rows = mutableListOf<MarketSnapshot>()
        readableDatabase.rawQuery(
            "SELECT provider_id, token_mint, slot, observed_at_ms, price_quote, liquidity_quote, volume_quote, payload FROM market_snapshots WHERE token_mint = ? ORDER BY slot DESC LIMIT ?",
            arrayOf(tokenMint, limit.toString()),
        ).use { cursor ->
            while (cursor.moveToNext()) {
                rows += MarketSnapshot(
                    cursor.getString(0), cursor.getString(1), cursor.getLong(2),
                    cursor.getLong(3), cursor.getString(4), cursor.getString(5),
                    cursor.getString(6), cursor.getString(7),
                )
            }
        }
        return rows
    }

    @Synchronized
    fun readPaperAccount(accountId: String): PaperAccount? {
        readableDatabase.rawQuery(
            "SELECT account_id, quote_asset, initial_balance, available_balance, updated_at_ms FROM paper_accounts WHERE account_id = ?",
            arrayOf(accountId),
        ).use { cursor ->
            if (!cursor.moveToFirst()) return null
            return PaperAccount(
                cursor.getString(0), cursor.getString(1), cursor.getString(2),
                cursor.getString(3), cursor.getLong(4),
            )
        }
    }

    @Synchronized
    fun readPaperPositions(accountId: String): List<PaperPosition> {
        val rows = mutableListOf<PaperPosition>()
        readableDatabase.rawQuery(
            "SELECT position_id, account_id, token_mint, quantity, average_entry_price, status, opened_at_ms, updated_at_ms FROM paper_positions WHERE account_id = ? ORDER BY opened_at_ms DESC",
            arrayOf(accountId),
        ).use { cursor ->
            while (cursor.moveToNext()) {
                rows += PaperPosition(
                    cursor.getString(0), cursor.getString(1), cursor.getString(2),
                    cursor.getString(3), cursor.getString(4), cursor.getString(5),
                    cursor.getLong(6), cursor.getLong(7),
                )
            }
        }
        return rows
    }

    @Synchronized
    fun readRecentFills(accountId: String, limit: Int = 100): List<PaperFill> {
        require(limit in 1..5000)
        val rows = mutableListOf<PaperFill>()
        readableDatabase.rawQuery(
            "SELECT fill_id, account_id, position_id, token_mint, side, quantity, price, fee_quote, slippage_bps, observed_at_ms FROM paper_fills WHERE account_id = ? ORDER BY observed_at_ms DESC LIMIT ?",
            arrayOf(accountId, limit.toString()),
        ).use { cursor ->
            while (cursor.moveToNext()) {
                rows += PaperFill(
                    cursor.getString(0), cursor.getString(1), cursor.getString(2),
                    cursor.getString(3), cursor.getString(4), cursor.getString(5),
                    cursor.getString(6), cursor.getString(7), cursor.getString(8),
                    cursor.getLong(9),
                )
            }
        }
        return rows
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
    private fun createLearningMemoryTable(db: SQLiteDatabase) {
        db.execSQL(
            """CREATE TABLE IF NOT EXISTS learning_memory (
                memory_id TEXT PRIMARY KEY,
                category TEXT NOT NULL,
                memory_key TEXT NOT NULL,
                value_json TEXT NOT NULL,
                confidence REAL NOT NULL,
                sample_count INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL
            )""".trimIndent(),
        )
        db.execSQL("CREATE INDEX IF NOT EXISTS idx_learning_memory_category ON learning_memory(category, updated_at_ms)")
    }

    @Synchronized
    fun recordLearningMemory(
        memoryId: String,
        category: String,
        memoryKey: String,
        valueJson: String,
        confidence: Double,
        sampleCount: Int,
        updatedAtMs: Long = System.currentTimeMillis(),
    ): Boolean {
        require(memoryId.length in 1..160 && category.length in 1..64 && memoryKey.length in 1..200)
        require(valueJson.length <= 64 * 1024 && confidence in 0.0..1.0 && sampleCount >= 0)
        org.json.JSONObject(valueJson)
        val values = ContentValues().apply {
            put("memory_id", memoryId)
            put("category", category)
            put("memory_key", memoryKey)
            put("value_json", valueJson)
            put("confidence", confidence)
            put("sample_count", sampleCount)
            put("updated_at_ms", updatedAtMs)
        }
        writableDatabase.insertWithOnConflict("learning_memory", null, values, SQLiteDatabase.CONFLICT_REPLACE)
        writableDatabase.execSQL(
            "DELETE FROM learning_memory WHERE memory_id NOT IN (SELECT memory_id FROM learning_memory ORDER BY updated_at_ms DESC LIMIT 10000)",
        )
        return true
    }

    @Synchronized
    fun readLearningMemoryCount(): Int {
        readableDatabase.rawQuery("SELECT COUNT(*) FROM learning_memory", null).use { cursor ->
            return if (cursor.moveToFirst()) cursor.getInt(0) else 0
        }
    }

    @Synchronized
    fun readMemorySummary(): RuntimeMemorySummary {
        fun count(table: String): Int = readableDatabase.rawQuery("SELECT COUNT(*) FROM $table", null).use { cursor ->
            if (cursor.moveToFirst()) cursor.getInt(0) else 0
        }
        val openPositions = readableDatabase.rawQuery(
            "SELECT COUNT(*) FROM paper_positions WHERE status = 'OPEN'", null,
        ).use { cursor -> if (cursor.moveToFirst()) cursor.getInt(0) else 0 }
        return RuntimeMemorySummary(
            learnedRecords = count("learning_memory"),
            decisions = count("strategy_decisions"),
            observedEvents = count("observed_events"),
            paperFills = count("paper_fills"),
            openPositions = openPositions,
        )
    }

    /** Portable, secret-free snapshot. Runtime ACTIVE state and device-bound credentials are excluded. */
    @Synchronized
    fun exportPortableMemoryJson(): String {
        val tables = listOf(
            "learning_memory", "paper_accounts", "paper_positions", "paper_fills",
            "strategy_decisions", "observed_events", "market_snapshots",
            "provider_event_quorum", "provider_backfill_cursor", "provider_backfill_progress",
        )
        val root = org.json.JSONObject()
            .put("format", "pumppilot-learning-memory")
            .put("version", 1)
            .put("exported_at_ms", System.currentTimeMillis())
        val payload = org.json.JSONObject()
        var totalRows = 0
        val db = readableDatabase
        db.beginTransactionNonExclusive()
        try {
            for (table in tables) {
                val rows = org.json.JSONArray()
                db.rawQuery("SELECT * FROM $table", null).use { cursor ->
                    while (cursor.moveToNext()) {
                        totalRows++
                        check(totalRows <= 50000) { "Memory snapshot exceeds row limit" }
                        val row = org.json.JSONObject()
                        for (i in 0 until cursor.columnCount) {
                            val value: Any? = when (cursor.getType(i)) {
                                android.database.Cursor.FIELD_TYPE_NULL -> org.json.JSONObject.NULL
                                android.database.Cursor.FIELD_TYPE_INTEGER -> cursor.getLong(i)
                                android.database.Cursor.FIELD_TYPE_FLOAT -> cursor.getDouble(i)
                                android.database.Cursor.FIELD_TYPE_BLOB -> android.util.Base64.encodeToString(cursor.getBlob(i), android.util.Base64.NO_WRAP)
                                else -> cursor.getString(i)
                            }
                            row.put(cursor.getColumnName(i), value)
                        }
                        rows.put(row)
                    }
                }
                payload.put(table, rows)
            }
            root.put("row_count", totalRows).put("tables", payload)
            val snapshot = root.toString()
            check(snapshot.toByteArray(Charsets.UTF_8).size <= 25 * 1024 * 1024) { "Memory snapshot exceeds size limit" }
            db.setTransactionSuccessful()
            return snapshot
        } finally {
            db.endTransaction()
        }
    }

    /** Merges only missing rows. Existing local history is never overwritten by an imported backup. */
    @Synchronized
    fun importPortableMemoryJson(json: String): MemoryImportSummary {
        require(json.toByteArray(Charsets.UTF_8).size <= 25 * 1024 * 1024) { "Backup too large" }
        val root = org.json.JSONObject(json)
        require(root.optString("format") == "pumppilot-learning-memory" && root.optInt("version") == 1) { "Unsupported memory backup" }
        val allowed = linkedSetOf(
            "learning_memory", "paper_accounts", "paper_positions", "paper_fills",
            "strategy_decisions", "observed_events", "market_snapshots",
            "provider_event_quorum", "provider_backfill_cursor", "provider_backfill_progress",
        )
        val tables = root.getJSONObject("tables")
        val tableKeys = tables.keys()
        while (tableKeys.hasNext()) require(tableKeys.next() in allowed) { "Unexpected table in backup" }
        val prepared = linkedMapOf<String, List<org.json.JSONObject>>()
        var totalRows = 0
        for (table in allowed) {
            val array = tables.optJSONArray(table) ?: org.json.JSONArray()
            val rows = ArrayList<org.json.JSONObject>(array.length())
            for (i in 0 until array.length()) {
                val row = array.getJSONObject(i)
                rows += row
                totalRows++
                require(totalRows <= 50000) { "Backup row limit exceeded" }
            }
            prepared[table] = rows
        }
        require(root.optInt("row_count", -1) == totalRows) { "Backup row count mismatch" }
        val db = writableDatabase
        var inserted = 0
        var skipped = 0
        db.beginTransaction()
        try {
            for ((table, rows) in prepared) {
                val columns = db.rawQuery("PRAGMA table_info($table)", null).use { cursor ->
                    buildSet { while (cursor.moveToNext()) add(cursor.getString(1)) }
                }
                for (row in rows) {
                    val values = ContentValues()
                    val keys = row.keys()
                    while (keys.hasNext()) {
                        val key = keys.next()
                        require(key in columns) { "Unexpected column in $table" }
                        // AUTOINCREMENT row IDs are local implementation details. Let SQLite
                        // allocate fresh IDs when merging into a non-empty installation.
                        if ((table == "observed_events" || table == "market_snapshots") && key == "id") continue
                        val value = row.get(key)
                        when (value) {
                            org.json.JSONObject.NULL -> values.putNull(key)
                            is String -> values.put(key, value)
                            is Int -> values.put(key, value)
                            is Long -> values.put(key, value)
                            is Double -> values.put(key, value)
                            is Boolean -> values.put(key, if (value) 1 else 0)
                            else -> throw IllegalArgumentException("Unsupported value in backup")
                        }
                    }
                    if (table == "provider_event_quorum") {
                        val signature = requireNotNull(values.getAsString("signature"))
                        val existing = db.rawQuery(
                            "SELECT primary_slot, secondary_slot, conflict FROM provider_event_quorum WHERE signature = ?",
                            arrayOf(signature),
                        ).use { cursor ->
                            if (!cursor.moveToFirst()) null else Triple(
                                if (cursor.isNull(0)) null else cursor.getLong(0),
                                if (cursor.isNull(1)) null else cursor.getLong(1),
                                cursor.getInt(2) != 0,
                            )
                        }
                        if (existing == null) {
                            if (db.insertWithOnConflict(table, null, values, SQLiteDatabase.CONFLICT_IGNORE) == -1L) skipped++ else inserted++
                        } else {
                            val incomingPrimary = values.getAsLong("primary_slot")
                            val incomingSecondary = values.getAsLong("secondary_slot")
                            val conflict = existing.third ||
                                (existing.first != null && incomingPrimary != null && existing.first != incomingPrimary) ||
                                (existing.second != null && incomingSecondary != null && existing.second != incomingSecondary) ||
                                (existing.first != null && incomingSecondary != null && existing.first != incomingSecondary) ||
                                (existing.second != null && incomingPrimary != null && existing.second != incomingPrimary)
                            val merged = ContentValues().apply {
                                if (existing.first != null || incomingPrimary != null) put("primary_slot", existing.first ?: incomingPrimary)
                                if (existing.second != null || incomingSecondary != null) put("secondary_slot", existing.second ?: incomingSecondary)
                                put("conflict", if (conflict || values.getAsInteger("conflict") == 1) 1 else 0)
                                put("updated_at_ms", maxOf(existingTimeForQuorum(db, signature), values.getAsLong("updated_at_ms") ?: 0L))
                            }
                            db.update(table, merged, "signature = ?", arrayOf(signature))
                            skipped++
                        }
                    } else if (table == "provider_backfill_cursor") {
                        val provider = requireNotNull(values.getAsString("provider_id"))
                        val program = requireNotNull(values.getAsString("program_id"))
                        val importedSlot = values.getAsLong("slot") ?: 0L
                        val currentSlot = db.rawQuery(
                            "SELECT slot FROM provider_backfill_cursor WHERE provider_id = ? AND program_id = ?",
                            arrayOf(provider, program),
                        ).use { cursor -> if (cursor.moveToFirst()) cursor.getLong(0) else null }
                        if (currentSlot == null || importedSlot > currentSlot) {
                            if (db.insertWithOnConflict(table, null, values, SQLiteDatabase.CONFLICT_REPLACE) == -1L) skipped++ else inserted++
                        } else skipped++
                    } else {
                        val result = db.insertWithOnConflict(table, null, values, SQLiteDatabase.CONFLICT_IGNORE)
                        if (result == -1L) skipped++ else inserted++
                    }
                }
            }
            db.setTransactionSuccessful()
        } finally {
            db.endTransaction()
        }
        return MemoryImportSummary(inserted, skipped, totalRows)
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


data class ProviderQuorumRecord(val signature: String, val primarySlot: Long?, val secondarySlot: Long?, val conflict: Boolean)
data class BackfillCursor(val providerId: String, val programId: String, val signature: String, val slot: Long)

data class BackfillProgress(
    val providerId: String,
    val programId: String,
    val targetSignature: String,
    val beforeSignature: String?,
    val newestSignature: String?,
    val newestSlot: Long?,
)

data class MemoryImportSummary(val inserted: Int, val skipped: Int, val totalRows: Int)
data class RuntimeMemorySummary(
    val learnedRecords: Int,
    val decisions: Int,
    val observedEvents: Int,
    val paperFills: Int,
    val openPositions: Int,
)
