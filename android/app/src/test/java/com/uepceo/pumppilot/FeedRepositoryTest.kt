package com.uepceo.pumppilot

import okhttp3.WebSocketListener
import org.junit.Assert.assertFalse
import org.junit.Test

class FeedRepositoryTest {
    @Test
    fun refusesInsecureApiBaseUrl() {
        assertFalse(FeedRepository("http://localhost:8080").connect(object : WebSocketListener() {}, "test-token", 0))
    }

    @Test
    fun refusesUnconfiguredApiEndpoint() {
        assertFalse(FeedRepository("https://api-not-configured.invalid").connect(object : WebSocketListener() {}, "test-token", 0))
    }

    @Test
    fun refusesMissingSessionToken() {
        assertFalse(FeedRepository("https://api.example.com").connect(object : WebSocketListener() {}, null, 0))
    }

    @Test
    fun refusesWhitespaceInSessionToken() {
        assertFalse(FeedRepository("https://api.example.com").connect(object : WebSocketListener() {}, "bad token", 0))
    }

    @Test
    fun refusesNegativeReplayCursor() {
        assertFalse(FeedRepository("https://api.example.com").connect(object : WebSocketListener() {}, "test-token", -1))
    }
}
