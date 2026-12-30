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
            !preferences.getStringSet("delivered_ids", mutableSetOf()).orEmpty().contains(id)
    }

    @Synchronized
    fun advanceCursorIfAlreadyDelivered(event: JSONObject): Boolean {
        val id = event.optString("event_id", "")
        val cursor = event.optLong("cursor", -1L)
        val ids = preferences.getStringSet("delivered_ids", emptySet()).orEmpty()
        if (id !in ids || cursor <= lastCursor()) return false
        return preferences.edit().putLong("last_cursor", cursor).commit()
    }

    @Synchronized
    fun markDelivered(event: JSONObject): Boolean {
        val id = event.optString("event_id", "")
        val cursor = event.optLong("cursor", -1L)
        if (!id.matches(Regex("[0-9a-fA-F-]{36}")) || cursor <= 0L) return false
        val ids = preferences.getStringSet("delivered_ids", emptySet()).orEmpty().toMutableSet()
        if (id in ids) return false
        ids.add(id)
        // Bounded local dedupe state; server replay remains authoritative.
        val bounded = ids.sorted().takeLast(500).toMutableSet()
        return preferences.edit()
            .putStringSet("delivered_ids", bounded)
            .putLong("last_cursor", maxOf(lastCursor(), cursor))
            .commit()
    }
}
