package com.uepceo.pumppilot

import org.junit.Assert.assertEquals
import org.junit.Test

class ProviderEventReconcilerTest {
    @Test fun requiresBothProvidersForQuorum() {
        val reconciler = ProviderEventReconciler()
        assertEquals(
            ProviderEventReconciler.Status.WAITING_FOR_SECOND_PROVIDER,
            reconciler.observe("primary", "sig-a", 100, 1_000).status,
        )
        assertEquals(
            ProviderEventReconciler.Status.QUORUM_CONFIRMED,
            reconciler.observe("secondary", "sig-a", 100, 1_100).status,
        )
    }

    @Test fun rejectsSlotDisagreement() {
        val reconciler = ProviderEventReconciler()
        reconciler.observe("primary", "sig-b", 100, 1_000)
        assertEquals(
            ProviderEventReconciler.Status.SLOT_CONFLICT,
            reconciler.observe("secondary", "sig-b", 101, 1_100).status,
        )
    }

    @Test fun doesNotCountSameProviderTwice() {
        val reconciler = ProviderEventReconciler()
        reconciler.observe("primary", "sig-c", 100, 1_000)
        assertEquals(
            ProviderEventReconciler.Status.DUPLICATE,
            reconciler.observe("primary", "sig-c", 100, 1_100).status,
        )
    }

    @Test fun expiresOldUnmatchedObservations() {
        val reconciler = ProviderEventReconciler(maxAgeMs = 100)
        reconciler.observe("primary", "sig-d", 100, 1_000)
        assertEquals(
            ProviderEventReconciler.Status.WAITING_FOR_SECOND_PROVIDER,
            reconciler.observe("secondary", "sig-d", 100, 1_200).status,
        )
    }

    @Test fun rejectsUnknownProvider() {
        val reconciler = ProviderEventReconciler()
        assertEquals(
            ProviderEventReconciler.Status.UNKNOWN_PROVIDER,
            reconciler.observe("third", "sig-e", 100, 1_000).status,
        )
    }
}
