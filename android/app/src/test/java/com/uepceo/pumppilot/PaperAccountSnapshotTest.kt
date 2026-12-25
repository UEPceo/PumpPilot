package com.uepceo.pumppilot

import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class PaperAccountSnapshotTest {
    private fun telemetryWithPaperAccount(): JSONObject = JSONObject(
        """{"account_id":"acc-1","paper_account":{
            "account_id":"acc-1","account_mode":"research","paused":true,"entries_frozen":true,
            "entry_freeze_cause":"integrity","starting_capital_sol":"10.0",
            "realized_net_pnl_total_sol":"0.300000000000000000",
            "open_cost_basis_exposure_sol":"1.0",
            "estimated_available_capital_sol":"6.210000000000000000",
            "daily_realized_pnl_24h_sol":"-0.2",
            "open_position_count":1,"closed_position_count":1,"fill_count":2,
            "mark_to_market_available":false}}"""
    )

    @Test
    fun parsesFullPaperAccount() {
        val snapshot = PaperAccountSnapshot.fromTelemetry(telemetryWithPaperAccount())
        assertEquals("acc-1", snapshot?.accountId)
        assertEquals("research", snapshot?.accountMode)
        assertEquals(true, snapshot?.paused)
        assertEquals(true, snapshot?.entriesFrozen)
        assertEquals("integrity", snapshot?.entryFreezeCause)
        assertEquals("10.0", snapshot?.startingCapitalSol)
        assertEquals("0.300000000000000000", snapshot?.realizedNetPnlTotalSol)
        assertEquals("1.0", snapshot?.openCostBasisExposureSol)
        assertEquals("6.210000000000000000", snapshot?.estimatedAvailableCapitalSol)
        assertEquals("-0.2", snapshot?.dailyRealizedPnl24hSol)
        assertEquals(1, snapshot?.openPositionCount)
        assertEquals(1, snapshot?.closedPositionCount)
        assertEquals(2, snapshot?.fillCount)
        assertEquals("6.21", PaperAccountSnapshot.formatSol(snapshot?.estimatedAvailableCapitalSol))
        // No equity_sol in payload: derived as starting + realized PnL.
        assertEquals("10.3", PaperAccountSnapshot.formatSol(snapshot?.equitySol))
    }

    @Test
    fun parsesExplicitEquityAndReserve() {
        val json = JSONObject(
            """{"paper_account":{"account_id":"acc-1","starting_capital_sol":"10",
                "equity_sol":"10","reserve_sol":"3",
                "estimated_available_capital_sol":"7"}}"""
        )
        val snapshot = PaperAccountSnapshot.fromTelemetry(json)
        assertEquals("10", PaperAccountSnapshot.formatSol(snapshot?.equitySol))
        assertEquals("3", PaperAccountSnapshot.formatSol(snapshot?.reserveSol))
        assertEquals("7", PaperAccountSnapshot.formatSol(snapshot?.estimatedAvailableCapitalSol))
    }

    @Test
    fun returnsNullWithoutPaperAccount() {
        assertNull(PaperAccountSnapshot.fromTelemetry(JSONObject("""{"account_id":"acc-1"}""")))
        assertNull(PaperAccountSnapshot.fromTelemetry(JSONObject("{}")))
    }

    @Test
    fun malformedNumbersBecomeNullInsteadOfCrashing() {
        val json = JSONObject(
            """{"paper_account":{"account_id":"acc-1","starting_capital_sol":"not-a-number",
                "estimated_available_capital_sol":"10.0","open_position_count":-3}}"""
        )
        val snapshot = PaperAccountSnapshot.fromTelemetry(json)
        assertEquals("acc-1", snapshot?.accountId)
        assertNull(snapshot?.startingCapitalSol)
        assertEquals("10", PaperAccountSnapshot.formatSol(snapshot?.estimatedAvailableCapitalSol))
        assertEquals(0, snapshot?.openPositionCount)
        assertEquals(false, snapshot?.paused)
    }

    @Test
    fun formatSolHandlesUnknownValues() {
        assertEquals("—", PaperAccountSnapshot.formatSol(null))
        assertEquals("—", PaperAccountSnapshot.formatSol(""))
        assertEquals("—", PaperAccountSnapshot.formatSol("abc"))
        assertEquals("10", PaperAccountSnapshot.formatSol("10.0"))
        assertEquals("0.0001", PaperAccountSnapshot.formatSol("0.00005"))
        assertEquals("-0.2", PaperAccountSnapshot.formatSol("-0.2"))
    }
}
