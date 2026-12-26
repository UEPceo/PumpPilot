package com.uepceo.pumppilot

import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.IOException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class FeedRepositoryReconnectTest {
    private class FakeWebSocket : WebSocket {
        var closeCode: Int? = null
        override fun request(): Request = Request.Builder().url("https://api.example.com/").build()
        override fun queueSize(): Long = 0
        override fun send(text: String): Boolean = true
        override fun send(bytes: ByteString): Boolean = true
        override fun close(code: Int, reason: String?): Boolean {
            closeCode = code
            return true
        }
        override fun cancel() {}
    }

    private class CapturingClient : OkHttpClient() {
        val requests = mutableListOf<Request>()
        val listeners = mutableListOf<WebSocketListener>()
        private val sockets = mutableListOf<FakeWebSocket>()
        // Most recently created socket, like OkHttp's per-connection socket.
        val socket: FakeWebSocket get() = synchronized(requests) { sockets.last() }
        override fun newWebSocket(request: Request, listener: WebSocketListener): WebSocket {
            val created = FakeWebSocket()
            synchronized(requests) {
                requests += request
                listeners += listener
                sockets += created
            }
            return created
        }
    }

    private fun repository(client: CapturingClient, baseDelayMs: Long = 5L): FeedRepository =
        FeedRepository(
            "https://api.example.com",
            client,
            Executors.newSingleThreadScheduledExecutor { runnable ->
                Thread(runnable, "test-feed-reconnect").apply { isDaemon = true }
            },
            WsReconnectPolicy(baseDelayMs = baseDelayMs, maxDelayMs = maxOf(10L, baseDelayMs), factor = 2.0),
        )

    private fun awaitRequests(client: CapturingClient, count: Int, timeoutMs: Long = 2_000L): Boolean {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            val size = synchronized(client.requests) { client.requests.size }
            if (size >= count) return true
            Thread.sleep(10)
        }
        return false
    }

    private fun openResponse(): Response = Response.Builder()
        .request(Request.Builder().url("https://api.example.com/").build())
        .protocol(Protocol.HTTP_1_1)
        .code(101)
        .message("Switching Protocols")
        .build()

    @Test
    fun reconnectsAfterFailureWithFreshToken() {
        val client = CapturingClient()
        val repo = repository(client)
        var giveUpCalled = false
        val accepted = repo.connectWithReconnect(
            object : WebSocketListener() {},
            "tok-1",
            { "tok-2" },
            42,
            onGiveUp = { giveUpCalled = true },
        )
        try {
            assertTrue(accepted)
            assertEquals(1, client.requests.size)
            // OkHttp's HttpUrl normalises wss:// to https:// on the captured
            // request (RealWebSocket upgrades https to wss on connect), so
            // assert host/path/query instead of the scheme prefix.
            val url0 = client.requests[0].url
            assertEquals("api.example.com", url0.host)
            assertEquals("/v1/graph/stream", url0.encodedPath)
            assertEquals("42", url0.queryParameter("after_id"))
            assertEquals("Bearer tok-1", client.requests[0].header("Authorization"))
            client.listeners[0].onFailure(client.socket, IOException("boom"), null)
            assertTrue(awaitRequests(client, 2))
            assertEquals(2, client.requests.size)
            assertEquals("Bearer tok-2", client.requests[1].header("Authorization"))
            assertTrue(client.requests[1].url.toString().contains("after_id=42"))
            assertFalse(giveUpCalled)
        } finally {
            repo.disconnect()
        }
    }

    @Test
    fun reconnectsAgainAfterSecondFailure() {
        val client = CapturingClient()
        val repo = repository(client)
        try {
            assertTrue(repo.connectWithReconnect(object : WebSocketListener() {}, "tok-1", { "tok-2" }, 0))
            client.listeners[0].onFailure(client.socket, IOException("first"), null)
            assertTrue(awaitRequests(client, 2))
            client.listeners[1].onOpen(client.socket, openResponse())
            client.listeners[1].onFailure(client.socket, IOException("second"), null)
            assertTrue(awaitRequests(client, 3))
            assertEquals("Bearer tok-2", client.requests[2].header("Authorization"))
        } finally {
            repo.disconnect()
        }
    }

    @Test
    fun givesUpWhenTokenProviderReturnsNull() {
        val client = CapturingClient()
        val repo = repository(client)
        val giveUp = CountDownLatch(1)
        var reason: String? = null
        try {
            assertTrue(repo.connectWithReconnect(
                object : WebSocketListener() {},
                "tok-1",
                { null },
                0,
                onGiveUp = { text ->
                    reason = text
                    giveUp.countDown()
                },
            ))
            client.listeners[0].onFailure(client.socket, IOException("boom"), null)
            assertTrue(giveUp.await(2, TimeUnit.SECONDS))
            assertTrue(reason?.isNotBlank() == true)
            assertEquals(1, client.requests.size)
        } finally {
            repo.disconnect()
        }
    }

    @Test
    fun disconnectCancelsPendingReconnect() {
        val client = CapturingClient()
        val repo = repository(client, baseDelayMs = 100L)
        assertTrue(repo.connectWithReconnect(object : WebSocketListener() {}, "tok-1", { "tok-2" }, 0))
        client.listeners[0].onFailure(client.socket, IOException("boom"), null)
        repo.disconnect()
        Thread.sleep(300)
        assertEquals(1, client.requests.size)
    }

    @Test
    fun refusesInvalidEndpointAndToken() {
        val badEndpointClient = CapturingClient()
        val badEndpoint = FeedRepository(
            "https://api-not-configured.invalid",
            badEndpointClient,
            Executors.newSingleThreadScheduledExecutor { runnable ->
                Thread(runnable, "test-feed-reconnect").apply { isDaemon = true }
            },
            WsReconnectPolicy(baseDelayMs = 5L, maxDelayMs = 10L),
        )
        assertFalse(badEndpoint.connectWithReconnect(object : WebSocketListener() {}, "tok", { "tok" }, 0))
        assertEquals(0, badEndpointClient.requests.size)
        badEndpoint.disconnect()
        val client = CapturingClient()
        val repo = repository(client)
        assertFalse(repo.connectWithReconnect(object : WebSocketListener() {}, null, { "tok" }, 0))
        assertFalse(repo.connectWithReconnect(object : WebSocketListener() {}, "tok", { "tok" }, -1))
        assertEquals(0, client.requests.size)
        repo.disconnect()
    }

    @Test
    fun reconnectResumesFromLatestCursorNotInitialCursor() {
        val client = CapturingClient()
        val repo = repository(client)
        var liveCursor = 42L
        try {
            assertTrue(repo.connectWithReconnect(
                object : WebSocketListener() {},
                "tok-1",
                { "tok-2" },
                42,
                afterIdProvider = { liveCursor },
            ))
            assertEquals("42", client.requests[0].url.queryParameter("after_id"))
            // Events arrive, advancing the shared cursor, then the socket drops.
            liveCursor = 137L
            client.listeners[0].onFailure(client.socket, IOException("boom"), null)
            assertTrue(awaitRequests(client, 2))
            assertEquals("137", client.requests[1].url.queryParameter("after_id"))
        } finally {
            repo.disconnect()
        }
    }
}
