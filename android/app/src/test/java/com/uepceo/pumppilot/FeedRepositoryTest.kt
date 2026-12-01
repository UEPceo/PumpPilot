package com.uepceo.pumppilot
import org.junit.Assert.assertFalse
import org.junit.Test
import okhttp3.WebSocketListener

class FeedRepositoryTest {
    @Test fun refusesPlainWebSocket() { assertFalse(FeedRepository("ws://localhost/feed").connect(object : WebSocketListener() {})) }
    @Test fun refusesUnconfiguredEndpoint() { assertFalse(FeedRepository("wss://endpoint-not-configured.invalid/feed").connect(object : WebSocketListener() {})) }
}
