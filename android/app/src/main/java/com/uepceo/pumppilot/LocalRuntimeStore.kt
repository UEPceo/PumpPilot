package com.uepceo.pumppilot

import android.content.Context
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper

/**
 * Minimal durable state for the on-device runtime.
 * This is intentionally SQLite-only for M1; no remote database or credentials are stored here.
 */
class LocalRuntimeStore(context: Context) : SQLiteOpenHelper(
    context.applicationContext,
    "pumppilot_local.db",
    null,
    1,
) {
    companion object {
        const val STOPPED = "STOPPED"
        const val ACTIVE = "ACTIVE"
        const val PAUSED = "PAUSED"
    }

    override fun onCreate(db: SQLiteDatabase) {
        db.execSQL(
            """CREATE TABLE runtime_state (
                id INTEGER PRIMARY KEY CHECK(id = 1),
                status TEXT NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                reason TEXT NOT NULL
            )""".trimIndent(),
        )
        db.execSQL(
            "INSERT INTO runtime_state(id, status, updated_at_ms, reason) VALUES(1, 'STOPPED', 0, 'Initial state')",
        )
    }

    override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) {
        // M1 has a single durable row. Future schema changes must use explicit migrations.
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

    /** A persisted ACTIVE state after a fresh process start is treated as an interruption, never resumed. */
    @Synchronized
    fun pauseIfInterrupted(): RuntimeSnapshot {
        val current = readState()
        if (current.status == ACTIVE) {
            setState(PAUSED, "Previous process ended; manual restart required")
            return readState()
        }
        return current
    }
}

data class RuntimeSnapshot(
    val status: String,
    val updatedAtMs: Long,
    val reason: String,
)
