package com.uepceo.pumppilot

import android.content.Context
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.withContext

/**
 * Reactive local data boundary shared by Compose screens and runtime features.
 * Polling is deliberately bounded and performed on IO; SQLite remains the source of truth.
 */
class LocalRuntimeRepository(context: Context) : AutoCloseable {
    private val store = LocalRuntimeStore(context.applicationContext)

    fun observeRuntimeState(intervalMs: Long = 750L): Flow<RuntimeSnapshot> {
        require(intervalMs in 250L..10_000L)
        return flow {
            while (true) {
                emit(store.readState())
                delay(intervalMs)
            }
        }.flowOn(Dispatchers.IO)
    }

    fun observeRecentEvents(limit: Int = 100, intervalMs: Long = 2_000L): Flow<List<ObservedEvent>> {
        require(limit in 1..1000 && intervalMs in 500L..30_000L)
        return flow {
            while (true) {
                emit(store.readRecentEvents(limit))
                delay(intervalMs)
            }
        }.flowOn(Dispatchers.IO)
    }

    fun observeMemorySummary(intervalMs: Long = 3_000L): Flow<RuntimeMemorySummary> {
        require(intervalMs in 1_000L..30_000L)
        return flow {
            while (true) {
                emit(store.readMemorySummary())
                delay(intervalMs)
            }
        }.flowOn(Dispatchers.IO)
    }

    fun observeSnapshots(
        tokenMint: String,
        limit: Int = 100,
        intervalMs: Long = 2_000L,
    ): Flow<List<MarketSnapshot>> {
        require(tokenMint.isNotBlank() && limit in 1..1000 && intervalMs in 500L..30_000L)
        return flow {
            while (true) {
                emit(store.readRecentSnapshots(tokenMint, limit))
                delay(intervalMs)
            }
        }.flowOn(Dispatchers.IO)
    }

    fun observePaperAccount(accountId: String, intervalMs: Long = 1_000L): Flow<PaperAccount?> {
        require(accountId.isNotBlank() && intervalMs in 500L..30_000L)
        return flow {
            while (true) {
                emit(store.readPaperAccount(accountId))
                delay(intervalMs)
            }
        }.flowOn(Dispatchers.IO)
    }

    fun observePaperPositions(
        accountId: String,
        intervalMs: Long = 1_000L,
    ): Flow<List<PaperPosition>> {
        require(accountId.isNotBlank() && intervalMs in 500L..30_000L)
        return flow {
            while (true) {
                emit(store.readPaperPositions(accountId))
                delay(intervalMs)
            }
        }.flowOn(Dispatchers.IO)
    }

    suspend fun setRuntimeState(status: String, reason: String) = withContext(Dispatchers.IO) {
        store.setState(status, reason)
    }

    suspend fun initializePaperAccount(account: PaperAccount) = withContext(Dispatchers.IO) {
        store.upsertPaperAccount(account)
    }

    suspend fun applyPaperFill(fill: PaperFill): Boolean = withContext(Dispatchers.IO) {
        store.applyPaperFill(fill)
    }

    suspend fun insertStrategyDecision(decision: StrategyDecision): Boolean = withContext(Dispatchers.IO) {
        store.insertStrategyDecision(decision)
    }

    suspend fun recordLearningMemory(
        memoryId: String,
        category: String,
        memoryKey: String,
        valueJson: String,
        confidence: Double,
        sampleCount: Int,
    ): Boolean = withContext(Dispatchers.IO) {
        store.recordLearningMemory(memoryId, category, memoryKey, valueJson, confidence, sampleCount)
    }

    suspend fun insertObservedEvent(event: ObservedEvent): Boolean = withContext(Dispatchers.IO) {
        store.insertObservedEvent(event)
    }

    suspend fun insertMarketSnapshot(snapshot: MarketSnapshot): Boolean = withContext(Dispatchers.IO) {
        store.insertMarketSnapshot(snapshot)
    }

    override fun close() {
        store.close()
    }
}
