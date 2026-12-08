package com.uepceo.pumppilot

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Test

class ApiEndpointValidatorTest {
    @Test
    fun acceptsAndNormalizesHttpsOrigin() {
        assertEquals("https://api.example.com", ApiEndpointValidator.normalize(" https://api.example.com/ "))
    }

    @Test
    fun preservesReverseProxyBasePath() {
        assertEquals("https://example.com/pumppilot", ApiEndpointValidator.normalize("https://example.com/pumppilot/"))
    }

    @Test
    fun normalizesUppercaseHttpsScheme() {
        assertEquals("https://api.example.com", ApiEndpointValidator.normalize("HTTPS://api.example.com"))
    }

    @Test
    fun rejectsHttp() {
        assertFalse(ApiEndpointValidator.isConfigured("http://api.example.com"))
    }

    @Test
    fun rejectsPlaceholderDomain() {
        assertFalse(ApiEndpointValidator.isConfigured("https://api-not-configured.invalid"))
    }

    @Test
    fun rejectsCredentialsAndQueryParameters() {
        assertFalse(ApiEndpointValidator.isConfigured("https://user:pass@api.example.com"))
        assertFalse(ApiEndpointValidator.isConfigured("https://api.example.com?token=secret"))
    }

    @Test
    fun rejectsMissingHostAndInvalidPort() {
        assertFalse(ApiEndpointValidator.isConfigured("https:///path"))
        assertFalse(ApiEndpointValidator.isConfigured("https://api.example.com:70000"))
    }
}
