package com.uepceo.pumppilot

import androidx.test.core.app.ApplicationProvider
import android.content.Context
import org.json.JSONObject
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class DeviceEventDeduplicatorTest {
    @Test fun onlyValidUndeliveredEventsAreAccepted() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        context.getSharedPreferences("pumppilot_device_event_delivery", Context.MODE_PRIVATE).edit().clear().commit()
        val receiver = DeviceEventDeduplicator(context)
        val event = JSONObject().put("event_id", "123e4567-e89b-12d3-a456-426614174000").put("cursor", 1)
        assertTrue(receiver.shouldDeliver(event))
        assertTrue(receiver.markDelivered(event))
        assertFalse(receiver.shouldDeliver(event))
        assertFalse(receiver.markDelivered(event))
    }

    @Test fun rejectsMalformedEvents() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val receiver = DeviceEventDeduplicator(context)
        assertFalse(receiver.shouldDeliver(JSONObject().put("event_id", "bad").put("cursor", -1)))
    }
}
