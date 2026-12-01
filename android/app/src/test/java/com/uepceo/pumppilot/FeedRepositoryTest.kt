package com.uepceo.pumppilot

import okhttp3.WebSocketListener
import org.junit.Assert.assertFalse
import org.junit.Test

class FeedRepositoryTest {
    @Test
    fun refusesPlainWebSocket() {
        assertFalse(FeedRepository("ws://localhost/feed").connect(object : WebSocketListener() {}, "test-token"))
    }

    @Test
    fun refusesUnconfiguredEndpoint() {
        assertFalse(FeedRepository("wss://endpoint-not-configured.invalid/feed").connect(object : WebSocketListener() {}, "test-token"))
    }

    @Test
    fun refusesMissingSessionToken() {
        assertFalse(FeedRepository("wss://example.com/feed").connect(object : WebSocketListener() {}, null))
    }

    @Test
    fun refusesWhitespaceInSessionToken() {
        assertFalse(FeedRepository("wss://example.com/feed").connect(object : WebSocketListener() {}, "bad token"))
    }
}
