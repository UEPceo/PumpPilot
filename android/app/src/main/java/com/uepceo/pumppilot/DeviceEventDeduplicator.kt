package com.uepceo.pumppilot

import android.content.Context
import org.json.JSONObject

/**
 * Durable at-least-once receiver bookkeeping. Call markDelivered only after
 * the app has handed the event to its notification/audio delivery layer.
 */
class DeviceEventDeduplicator(context: Context) {
    private val preferences = context.applicationContext
        .getSharedPreferences("pumppilot_device_event_delivery", Context.MODE_PRIVATE)

    @Synchronized
    fun lastCursor(): Long = preferences.getLong("last_cursor", 0L).coerceAtLeast(0L)

    @Synchronized
    fun resetCursor(cursor: Long): Boolean =
        preferences.edit().putLong("last_cursor", cursor.coerceAtLeast(0L)).commit()

    @Synchronized
    fun shouldDeliver(event: JSONObject): Boolean {
        val id = event.optString("event_id", "")
        val cursor = event.optLong("cursor", -1L)
        return id.matches(Regex("[0-9a-fA-F-]{36}")) && cursor > lastCursor() &&
            !deliveredCursors().has(id)
    }

    @Synchronized
    fun advanceCursorIfAlreadyDelivered(event: JSONObject): Boolean {
        val id = event.optString("event_id", "")
        val cursor = event.optLong("cursor", -1L)
        if (!deliveredCursors().has(id) || cursor <= lastCursor()) return false
        return preferences.edit().putLong("last_cursor", cursor).commit()
    }

    @Synchronized
    fun markDelivered(event: JSONObject): Boolean {
        val id = event.optString("event_id", "")
        val cursor = event.optLong("cursor", -1L)
        if (!id.matches(Regex("[0-9a-fA-F-]{36}")) || cursor <= 0L) return false
        val ids = deliveredCursors()
        if (ids.has(id)) return false
        ids.put(id, cursor)
        while (ids.length() > MAX_DEDUPE_IDS) {
            val oldest = ids.keys().asSequence().minByOrNull { ids.optLong(it) } ?: break
            ids.remove(oldest)
        }
        return preferences.edit()
            .putString("delivered_cursors", ids.toString())
            .putLong("last_cursor", maxOf(lastCursor(), cursor))
            .commit()
    }

    private fun deliveredCursors(): JSONObject = try {
        JSONObject(preferences.getString("delivered_cursors", "{}").orEmpty())
    } catch (_: Exception) {
        JSONObject()
    }

    private companion object {
        const val MAX_DEDUPE_IDS = 500
    }
}
