"""Venue semantics for execution_readiness (2026-12-17, frente 1).

Production: hot mints on the Pump bonding curve blocked 2/2 on
execution_readiness because the only envelope producer was the Jupiter
route quote, which cannot route pre-graduation mints. These tests pin
the bonding-curve producer wiring and its fail-closed edges: same
thresholds as Jupiter, no invented liquidity, execution_ready stays
False, and PumpSwap's internal quote is not an envelope producer.
"""
from __future__ import annotations

import copy
import unittest
from datetime import datetime, timedelta, timezone

from collector.execution_venue import (
    CURVE_QUOTE_MAX_AGE_MS, SLIPPAGE_RESERVE_FRACTION,
    curve_execution_data, curve_round_trip_cost_fraction, select_valid_curve_quote,
    curve_sell_depth_ratio, pumpswap_execution_data,
    pumpswap_sell_depth_ratio, select_valid_pumpswap_quote,
)
from collector.pumpfun_curve_quotes import (
    CurveState, quote_curve_net_round_trip, quote_curve_round_trip,
)
from collector.pumpfun_net_quote import FeeScheduleEvidence, PumpFeeRates, TokenProgram
from collector.strategy_evidence import (
    EXECUTION_SLIPPAGE_RESERVE_FRACTION, build_evidence_input,
    compute_strategy_evidence, missing_execution_completeness_fields,
)

NOW = datetime(2026, 12, 17, 17, 0, tzinfo=timezone.utc)
QUOTE_LAMPORTS = 30_000_000


def _state(**overrides):
    fields = dict(
        mint="mint", address="curve", slot=100,
        virtual_token_reserves=1_000_000_000_000,
        virtual_quote_reserves=30_000_000_000,
        real_token_reserves=900_000_000_000,
        real_quote_reserves=27_000_000_000,
        token_total_supply=1_000_000_000_000,
        complete=False, creator="creator", quote_mint=None,
    )
    fields.update(overrides)
    return CurveState(**fields)


def _net_quote(state=None, **chain):
    state = state or _state()
    schedule = FeeScheduleEvidence(
        protocol_fee_bps=100, creator_fee_bps=50, lp_fee_bps=20,
        block0_fee_bps=0, token_program=TokenProgram.LEGACY,
        token_transfer_fee_complete=True, fee_epoch=None,
        source_slot=99, observed_slot=100, max_slot_age=32,
    )
    kwargs = dict(
        buy_network_fee_lamports=5_000, sell_network_fee_lamports=5_000,
        buy_priority_fee_lamports=2_000, sell_priority_fee_lamports=2_000,
        buy_jito_tip_lamports=0, sell_jito_tip_lamports=0,
        priority_fee_provenance={"source": "dual_rpc_p90", "common_samples": 10},
    )
    kwargs.update(chain)
    return quote_curve_net_round_trip(
        state, QUOTE_LAMPORTS, (schedule, PumpFeeRates(100, 50, 20), {}), **kwargs)


def _row(**overrides):
    state = _state()
    gross = quote_curve_round_trip(state, QUOTE_LAMPORTS)
    row = {
        "mint": "mint", "curve_address": "curve", "slot": 100,
        "virtual_token_reserves": str(state.virtual_token_reserves),
        "virtual_quote_reserves": str(state.virtual_quote_reserves),
        "real_token_reserves": str(state.real_token_reserves),
        "real_quote_reserves": str(state.real_quote_reserves),
        "token_total_supply": str(state.token_total_supply),
        "curve_complete": False, "creator": "creator", "quote_mint": None,
        "quote_size_lamports": QUOTE_LAMPORTS,
        "buy_impact_pct_gross": gross["buy_impact_pct_gross"],
        "sell_impact_pct_gross": gross["sell_impact_pct_gross"],
        "provider_quorum": True, "fee_schedule_complete": True,
        "execution_ready": False,
        "net_quote_payload": _net_quote(state),
        "observed_at": NOW - timedelta(seconds=30),
    }
    row.update(overrides)
    return row


def _quorum():
    return {
        "provider_count": 2, "matching_provider_count": 2,
        "mismatched_provider_count": 0,
        "provider_agreement_coverage_pct": 100.0,
        "slot_gap_detected": False,
        "round_trip_cost_fraction": None,
        "expected_gross_edge_fraction": None,
        "minimum_net_edge_fraction": 0.01,
        "edge_estimate_status": "uncalibrated_no_closed_cohort",
        "edge_estimate_source": None,
    }


class CurveExecutionDataTests(unittest.TestCase):
    def test_valid_curve_row_produces_typed_partial_component(self):
        data = curve_execution_data(_row(), now=NOW, quorum_fields=_quorum())
        self.assertIsNotNone(data)
        self.assertEqual(data["venue"], "pump_bonding_curve")
        self.assertEqual(data["quote_provider"], "pumpfun_bonding_curve_onchain_rpc")
        self.assertEqual(data["quote_age_ms"], 30_000)
        self.assertFalse(data["execution_ready"])
        self.assertTrue(data["quote_only"])
        self.assertFalse(data["simulated"])
        self.assertTrue(data["network_fees_complete"])
        self.assertTrue(data["transfer_fee_complete"])
        self.assertEqual(data["buy_network_fees"]["jito_policy"], "not_routed_in_paper")
        self.assertGreater(data["round_trip_cost_fraction"], 0)
        self.assertLessEqual(data["round_trip_cost_fraction"], 0.20)
        # Only the uncalibrated edge and the >3 s stored-quote age remain
        # as typed gaps: depth is injected separately, freshness is
        # refreshed at the decision boundary. Quorum/cost/impacts pass.
        data["sell_depth_to_position_ratio"] = curve_sell_depth_ratio(
            _row(), QUOTE_LAMPORTS)
        missing = missing_execution_completeness_fields(data)
        self.assertEqual(missing, [
            "execution_readiness.sell_quote_fresh",
            "execution_readiness.expected_gross_edge_fraction",
        ])

    def test_select_valid_skips_priority_incomplete_newest_row(self):
        incomplete = _row(observed_at=NOW - timedelta(seconds=5))
        incomplete["net_quote_payload"] = _net_quote(priority_fee_provenance=None)
        valid = _row(observed_at=NOW - timedelta(seconds=30))
        row, data = select_valid_curve_quote(
            [incomplete, valid], now=NOW, quorum_fields=_quorum())
        self.assertIs(row, valid)
        self.assertIsNotNone(data)
        row, data = select_valid_curve_quote(
            [incomplete], now=NOW, quorum_fields=_quorum())
        self.assertIsNone(row)
        self.assertIsNone(data)

    def test_cost_matches_jupiter_formula_components(self):
        net = _net_quote()
        cost = curve_round_trip_cost_fraction(net)
        route_loss = max(0.0, 1.0 - net["sell_quote_net_lamports"] / QUOTE_LAMPORTS)
        # route loss + chain fees + failure expectation + slippage reserve
        self.assertGreater(cost, route_loss + 14_000 / QUOTE_LAMPORTS
                           + SLIPPAGE_RESERVE_FRACTION)
        self.assertEqual(SLIPPAGE_RESERVE_FRACTION,
                         EXECUTION_SLIPPAGE_RESERVE_FRACTION)

    def test_fail_closed_variants(self):
        variants = {
            "stale": {"observed_at": NOW - timedelta(
                milliseconds=CURVE_QUOTE_MAX_AGE_MS + 1)},
            "future": {"observed_at": NOW + timedelta(seconds=1)},
            "graduated": {"curve_complete": True},
            "no_quorum": {"provider_quorum": False},
            "fees_incomplete": {"fee_schedule_complete": False},
            "non_sol_quote": {"quote_mint": "SomeMint"},
            "execution_ready_claim": {"execution_ready": True},
            "no_net_quote": {"net_quote_payload": None},
            "size_mismatch": {"quote_size_lamports": QUOTE_LAMPORTS + 1},
        }
        for name, override in variants.items():
            with self.subTest(name=name):
                self.assertIsNone(curve_execution_data(
                    _row(**override), now=NOW, quorum_fields=_quorum()))

    def test_incomplete_chain_costs_fail_closed(self):
        # No priority fee observed: costs are unknown, never zero.
        row = _row(net_quote_payload=_net_quote(
            buy_priority_fee_lamports=None, sell_priority_fee_lamports=None,
            priority_fee_provenance=None,
            priority_fee_error="priority_fee_unavailable"))
        self.assertIsNone(curve_execution_data(row, now=NOW, quorum_fields=_quorum()))

    def test_tampered_net_quote_arithmetic_rejected(self):
        net = copy.deepcopy(_net_quote())
        net["sell_quote_net_lamports"] += 1_000_000
        self.assertIsNone(curve_execution_data(
            _row(net_quote_payload=net), now=NOW, quorum_fields=_quorum()))
        net = copy.deepcopy(_net_quote())
        net["execution_ready"] = True
        self.assertIsNone(curve_execution_data(
            _row(net_quote_payload=net), now=NOW, quorum_fields=_quorum()))


class CurveSellDepthTests(unittest.TestCase):
    def test_depth_from_quorum_reserves_same_cap_as_ladder(self):
        ratio = curve_sell_depth_ratio(_row(), QUOTE_LAMPORTS)
        self.assertIsNotNone(ratio)
        self.assertGreaterEqual(ratio, 2.0)
        self.assertIn(ratio, (1.0, 2.0, 3.0, 5.0))

    def test_thin_curve_reports_low_depth_not_invented(self):
        # Tiny virtual quote reserves: even 1x impact exceeds the cap.
        state = _state(virtual_quote_reserves=40_000_000,
                       real_quote_reserves=36_000_000)
        gross = quote_curve_round_trip(state, QUOTE_LAMPORTS)
        row = _row(
            virtual_quote_reserves=str(state.virtual_quote_reserves),
            real_quote_reserves=str(state.real_quote_reserves),
            buy_impact_pct_gross=gross["buy_impact_pct_gross"],
            sell_impact_pct_gross=gross["sell_impact_pct_gross"],
            net_quote_payload=_net_quote(state),
        )
        self.assertEqual(curve_sell_depth_ratio(row, QUOTE_LAMPORTS), 0.0)

    def test_depth_fail_closed_without_quorum_or_position(self):
        self.assertIsNone(curve_sell_depth_ratio(
            _row(provider_quorum=False), QUOTE_LAMPORTS))
        self.assertIsNone(curve_sell_depth_ratio(_row(), 0))
        self.assertIsNone(curve_sell_depth_ratio(None, QUOTE_LAMPORTS))
        self.assertIsNone(curve_sell_depth_ratio(
            _row(curve_complete=True), QUOTE_LAMPORTS))


class VenueSellQuoteEvidenceTests(unittest.TestCase):
    def _evidence(self, route_quote, curve_quote, sell_depth_ratio=None):
        return build_evidence_input(
            now=NOW, launch=None, feed_healthy=True,
            provider_ids=["prov-a", "prov-b"], authority_rows=[],
            authority_quorum=False, holder_data=None, market=None,
            route_quote=route_quote, launch_flow=None,
            fetched={"slot_rows": [], "prior_supplies": [], "prior_sells": [],
                     "priors": [], "flows": [], "funding_links": [],
                     "funding_query_ok": True, "graph_edges": [],
                     "liquidity_then": None},
            curve_quote=curve_quote, sell_depth_ratio=sell_depth_ratio,
        )

    def test_curve_sell_quote_fills_checkpoint_when_jupiter_missing(self):
        fields = compute_strategy_evidence(self._evidence(
            None, _row(), sell_depth_ratio=3.0))
        self.assertTrue(fields["sell_quote_available"])
        self.assertEqual(fields["sell_quote_age_ms"], 30_000)
        self.assertIsNotNone(fields["sell_price_impact_pct"])
        self.assertEqual(fields["sell_depth_to_position_ratio"], 3.0)
        self.assertEqual(
            fields["sources"]["sell_depth_to_position_ratio"],
            "pump_bonding_curve_quorum_reserves_at_1x_2x_3x_5x_position")

    def test_fresh_jupiter_quote_keeps_precedence(self):
        route = {
            "sell_out_amount_raw": "12345", "sell_price_impact_pct": "0.5",
            "observed_at": NOW - timedelta(seconds=5),
            "network_fees_complete": True, "transfer_fee_complete": True,
        }
        fields = compute_strategy_evidence(self._evidence(route, _row()))
        self.assertEqual(fields["sell_quote_age_ms"], 5_000)
        self.assertEqual(fields["sell_price_impact_pct"], 0.5)

    def test_stale_curve_quote_stays_missing(self):
        stale = _row(observed_at=NOW - timedelta(seconds=121))
        fields = compute_strategy_evidence(self._evidence(None, stale))
        self.assertIsNone(fields["sell_quote_available"])


class PumpSwapBoostExecutionDataTests(unittest.TestCase):
    """Graduated boost pool: 67.41 SOL real + 17.58 SOL boost sigma."""

    def _pumpswap_row(self, **overrides):
        import json as json_module
        from dataclasses import asdict, replace as dc_replace
        from types import SimpleNamespace

        from collector.pumpswap_quotes import (
            PumpSwapSnapshot, quote_pumpswap_round_trip,
        )
        snapshot = PumpSwapSnapshot(
            mint="mint", pool_address="pool", slot=200,
            provider_a_slot=200, provider_b_slot=201,
            pool=SimpleNamespace(
                index=0, virtual_quote_reserves=17_565_000_000,
                protocol_fees=10_000_000, creator_fees=5_000_000,
                is_mayhem_mode=False, is_cashback_coin=False),
            base_vault=SimpleNamespace(amount_raw=206_900_000_000_000),
            quote_vault=SimpleNamespace(amount_raw=67_410_000_000),
            base_mint_owner="Tokenkeg", base_mint_supply_raw=1_000_000_000_000_000,
            base_mint_decimals=6, base_transfer_fee=None,
            fee_rates=PumpFeeRates(95, 30, 20),
            fee_config_digest="a" * 64, global_config_digest="b" * 64,
            pool_digest="c" * 64, base_vault_digest="d" * 64,
            quote_vault_digest="e" * 64, mint_digest="f" * 64,
            fee_epoch=0, source_slots={},
        )
        quote = quote_pumpswap_round_trip(
            snapshot, QUOTE_LAMPORTS,
            buy_network_fee_raw=5_000, sell_network_fee_raw=5_000,
            buy_priority_fee_raw=2_000, sell_priority_fee_raw=2_000,
            buy_jito_tip_raw=0, sell_jito_tip_raw=0,
            buy_rent_raw=2_039_280, sell_rent_raw=0,
        )
        quote = dc_replace(
            quote, priority_fee_cu_price_micro_lamports=100,
            priority_fee_common_samples=10,
            priority_fee_latest_common_slot=201)
        payload = json_module.loads(json_module.dumps(
            asdict(quote), default=str))
        row = {
            "mint": "mint", "pool_address": "pool", "slot": 200,
            "quote_input_raw": QUOTE_LAMPORTS,
            "quote_payload": payload, "fee_provenance": {},
            "observed_at": NOW - timedelta(seconds=30),
        }
        row.update(overrides)
        return row

    def test_boost_row_produces_typed_partial_component(self):
        row = self._pumpswap_row()
        data = pumpswap_execution_data(row, now=NOW, quorum_fields=_quorum())
        self.assertIsNotNone(data)
        self.assertEqual(data["venue"], "pumpswap")
        self.assertEqual(data["quote_provider"], "pumpfun_pumpswap_dual_rpc")
        self.assertEqual(data["boost_sigma_raw"], "17580000000")
        self.assertEqual(data["effective_quote_reserves_raw"], "84975000000")
        self.assertEqual(data["real_quote_reserves_raw"], "67395000000")
        self.assertFalse(data["execution_ready"])
        self.assertTrue(data["network_fees_complete"])
        self.assertTrue(data["transfer_fee_complete"])
        self.assertGreater(data["round_trip_cost_fraction"], 0)
        self.assertLessEqual(data["round_trip_cost_fraction"], 0.20)
        data["sell_depth_to_position_ratio"] = pumpswap_sell_depth_ratio(
            row, QUOTE_LAMPORTS)
        self.assertGreaterEqual(data["sell_depth_to_position_ratio"], 2.0)
        missing = missing_execution_completeness_fields(data)
        self.assertEqual(missing, [
            "execution_readiness.sell_quote_fresh",
            "execution_readiness.expected_gross_edge_fraction",
        ])

    def test_select_valid_and_fail_closed_variants(self):
        valid = self._pumpswap_row()
        row, data = select_valid_pumpswap_quote(
            [valid], now=NOW, quorum_fields=_quorum())
        self.assertIs(row, valid)
        self.assertIsNotNone(data)
        stale = self._pumpswap_row(
            observed_at=NOW - timedelta(
                milliseconds=CURVE_QUOTE_MAX_AGE_MS + 1))
        self.assertIsNone(pumpswap_execution_data(
            stale, now=NOW, quorum_fields=_quorum()))
        wrong_size = self._pumpswap_row(quote_input_raw=QUOTE_LAMPORTS + 1)
        self.assertIsNone(pumpswap_execution_data(
            wrong_size, now=NOW, quorum_fields=_quorum()))
        tampered = self._pumpswap_row()
        tampered["quote_payload"] = dict(tampered["quote_payload"])
        tampered["quote_payload"]["sell_quote_net_raw"] += 1_000_000
        self.assertIsNone(pumpswap_execution_data(
            tampered, now=NOW, quorum_fields=_quorum()))
        no_priority = self._pumpswap_row()
        no_priority["quote_payload"] = dict(no_priority["quote_payload"])
        no_priority["quote_payload"]["priority_fee_error"] = "unavailable"
        self.assertIsNone(pumpswap_execution_data(
            no_priority, now=NOW, quorum_fields=_quorum()))
        legacy = self._pumpswap_row()
        legacy["quote_payload"] = {
            k: v for k, v in legacy["quote_payload"].items()
            if k != "boost_sigma_raw"}
        self.assertIsNone(pumpswap_execution_data(
            legacy, now=NOW, quorum_fields=_quorum()))

    def test_depth_fail_closed_without_position(self):
        self.assertIsNone(pumpswap_sell_depth_ratio(self._pumpswap_row(), 0))
        self.assertIsNone(pumpswap_sell_depth_ratio(None, QUOTE_LAMPORTS))


class PumpSwapMeasuredRentVenueTests(unittest.TestCase):
    """PumpSwap keeps its own rent accounting; the measured reserve
    (recovered #690) must validate through its payload provenance."""

    def _pumpswap_row(self, evidence="valid"):
        import json as json_module
        from dataclasses import asdict, replace as dc_replace
        from types import SimpleNamespace

        from collector.pumpswap_quotes import (
            PumpSwapSnapshot, quote_pumpswap_round_trip,
        )
        snapshot = PumpSwapSnapshot(
            mint="mint", pool_address="pool", slot=200,
            provider_a_slot=200, provider_b_slot=201,
            pool=SimpleNamespace(
                index=0, virtual_quote_reserves=17_565_000_000,
                protocol_fees=10_000_000, creator_fees=5_000_000,
                is_mayhem_mode=False, is_cashback_coin=False),
            base_vault=SimpleNamespace(amount_raw=206_900_000_000_000),
            quote_vault=SimpleNamespace(amount_raw=67_410_000_000),
            base_mint_owner="TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
            base_mint_supply_raw=1_000_000_000_000_000,
            base_mint_decimals=6, base_transfer_fee=None,
            fee_rates=PumpFeeRates(95, 30, 20),
            fee_config_digest="a" * 64, global_config_digest="b" * 64,
            pool_digest="c" * 64, base_vault_digest="d" * 64,
            quote_vault_digest="e" * 64, mint_digest="f" * 64,
            fee_epoch=0, source_slots={},
        )
        provenance = copy.deepcopy(MEASURED_RENT_EVIDENCE)
        quote = quote_pumpswap_round_trip(
            snapshot, QUOTE_LAMPORTS,
            buy_network_fee_raw=5_000, sell_network_fee_raw=5_000,
            buy_priority_fee_raw=2_000, sell_priority_fee_raw=2_000,
            buy_jito_tip_raw=0, sell_jito_tip_raw=0,
            buy_rent_raw=2_039_280, sell_rent_raw=0,
            ata_rent_evidence=provenance,
        )
        quote = dc_replace(
            quote, priority_fee_cu_price_micro_lamports=100,
            priority_fee_common_samples=10,
            priority_fee_latest_common_slot=201)
        payload = json_module.loads(json_module.dumps(
            asdict(quote), default=str))
        if evidence == "tampered":
            payload["rent_reserve_provenance"][
                "rent_reserve_lamports"] += 1
        if evidence == "dropped":
            payload["rent_reserve_provenance"] = None
        return {
            "mint": "mint", "pool_address": "pool", "slot": 200,
            "quote_input_raw": QUOTE_LAMPORTS,
            "quote_payload": payload, "fee_provenance": {},
            "observed_at": NOW - timedelta(seconds=30),
        }

    def test_measured_rent_component_exposes_reserve_not_cost(self):
        data = pumpswap_execution_data(
            self._pumpswap_row(), now=NOW, quorum_fields=_quorum())
        self.assertIsNotNone(data)
        self.assertIsNone(data["rent_and_ata_cost_lamports"])
        self.assertEqual(data["rent_and_ata_reserve_lamports"], 2_100_000)
        self.assertEqual(
            data["cash_required_total_lamports"],
            QUOTE_LAMPORTS + 14_000 + 2_100_000)
        self.assertTrue(data["rent_exact"])

    def test_tampered_or_dropped_provenance_fails_closed(self):
        for evidence in ("tampered", "dropped"):
            with self.subTest(evidence=evidence):
                self.assertIsNone(pumpswap_execution_data(
                    self._pumpswap_row(evidence),
                    now=NOW, quorum_fields=_quorum()))


class DecisionBoundaryCurveQuoteEndpointTests(unittest.TestCase):
    def test_endpoint_persists_via_producer_and_throttles(self):
        import asyncio
        import json as json_module
        from unittest.mock import AsyncMock, patch

        from aiohttp import web

        from collector import api
        from collector import pumpfun_curve_quotes as curve_module

        mint = "So11111111111111111111111111111111111111112"
        row = _row(quote_id=11,
                   observed_at=datetime.now(timezone.utc), age_ms=9999)
        net = row["net_quote_payload"]

        class _Conn:
            async def fetchrow(self, *args):
                return row

        class _Acquire:
            async def __aenter__(self):
                return _Conn()
            async def __aexit__(self, *exc):
                return False

        class _Pool:
            def acquire(self):
                return _Acquire()

        class _Request:
            match_info = {"mint": mint}
            query = {"size_lamports": str(QUOTE_LAMPORTS)}
            app = {api.POOL_KEY: _Pool()}
            async def read(self):
                return b""

        api._curve_decision_quote_last_success.clear()
        with patch.object(api, "authenticate_internal_paper",
                          new=AsyncMock(return_value=None)), \
             patch.object(curve_module,
                          "shared_quote_last_attempt_age_seconds",
                          new=AsyncMock(return_value=None)), \
             patch.object(curve_module, "observe_curve_mint",
                          new=AsyncMock(side_effect=lambda *a, **k: row.__setitem__("age_ms", 250) or "ok")) as observe, \
             patch.object(curve_module, "record_quote_poll_result",
                          new=AsyncMock(return_value=None)) as record:
            response = asyncio.run(
                api.internal_paper_curve_round_trip_quote(_Request()))
            body = json_module.loads(response.body)
            self.assertEqual(body["venue"], "pump_bonding_curve")
            self.assertEqual(body["sell_output_lamports"],
                             net["sell_quote_net_lamports"])
            self.assertFalse(body["execution_ready"])
            observe.assert_awaited_once()
            record.assert_awaited_once()
            self.assertTrue(record.await_args.kwargs["hot"])
            # Second ask inside 90 s serves the fresh persisted
            # quote (age 250 ms) with no extra RPC fetch, so the
            # other runtime can consume it inside the 1.5 s gate.
            response = asyncio.run(
                api.internal_paper_curve_round_trip_quote(_Request()))
            self.assertLessEqual(
                json_module.loads(response.body)["age_ms"], 1500)
            observe.assert_awaited_once()
        api._curve_decision_quote_last_success.clear()

    def test_endpoint_failure_does_not_start_throttle(self):
        # A failed fetch must not start the in-memory success
        # throttle. (Shared last-attempt age is mocked absent here;
        # in production the decision record pushes next +90 s and
        # the endpoint re-asks only after the 75 s shared gate.)
        import asyncio
        from unittest.mock import AsyncMock, patch
        from aiohttp import web
        from collector import api
        from collector import pumpfun_curve_quotes as curve_module
        mint = "So11111111111111111111111111111111111111112"
        row = {
            "quote_id": 11, "curve_address": "curve", "slot": 100,
            "curve_complete": False, "quote_mint": None,
            "quote_size_lamports": QUOTE_LAMPORTS,
            "sell_impact_pct_gross": "0.4",
            "provider_quorum": True, "fee_schedule_complete": True,
            "execution_ready": False, "net_quote_payload": _net_quote(),
            "observed_at": NOW, "age_ms": 99999,
        }
        class _Conn:
            async def fetchrow(self, *args):
                return row
        class _Acquire:
            async def __aenter__(self):
                return _Conn()
            async def __aexit__(self, *exc):
                return False
        class _Pool:
            def acquire(self):
                return _Acquire()
        class _Request:
            match_info = {"mint": mint}
            query = {"size_lamports": str(QUOTE_LAMPORTS)}
            app = {api.POOL_KEY: _Pool()}
            async def read(self):
                return b""
        api._curve_decision_quote_last_success.clear()
        with patch.object(api, "authenticate_internal_paper",
                          new=AsyncMock(return_value=None)), \
             patch.object(curve_module,
                          "shared_quote_last_attempt_age_seconds",
                          new=AsyncMock(return_value=None)), \
             patch.object(curve_module, "observe_curve_mint",
                          new=AsyncMock(
                              return_value="two_https_solana_rpc_providers_required")) as observe, \
             patch.object(curve_module, "record_quote_poll_result",
                          new=AsyncMock(return_value=None)):
            for _ in range(2):
                with self.assertRaises(web.HTTPConflict) as ctx:
                    asyncio.run(
                        api.internal_paper_curve_round_trip_quote(_Request()))
                self.assertIn("curve_quote_stale", ctx.exception.text)
            self.assertEqual(observe.await_count, 2)
        api._curve_decision_quote_last_success.clear()

    def test_envelope_wiring_is_venue_aware(self):
        from pathlib import Path
        api_source = (
            Path(__file__).resolve().parents[1] / "api.py").read_text()
        self.assertIn("select_valid_curve_quote(", api_source)
        self.assertIn(
            "VENUE_PUMP_BONDING_CURVE, VENUE_PUMPSWAP", api_source)
        self.assertIn("paper-curve-round-trip-quote", api_source)
        self.assertIn(
            "no_fresh_size_specific_buy_sell_quote_any_venue", api_source)


MEASURED_RENT_EVIDENCE = {
    "status": "verified_dual_rpc",
    "rent_reserve_lamports": 2_100_000,
    "account_data_len": 182,
    "token_program": "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
    "account_extensions": [2, 7],
    "ata_existence": "unknown_assume_missing",
    "reserve_semantics": "maximum_required_if_ata_missing",
    "actual_deposit_lamports": None,
    "recoverable_rent_lamports": None,
    "provider_values_match": True,
    "provider_a_host": "rpc-a.example",
    "provider_b_host": "rpc-b.example",
    "rent_method": "getMinimumBalanceForRentExemption",
    "commitment": "confirmed",
    "cache_state": "refreshed",
}


class CurveMeasuredRentVenueTests(unittest.TestCase):
    def _measured_net(self):
        return _net_quote(
            ata_rent_evidence=copy.deepcopy(MEASURED_RENT_EVIDENCE))

    def test_measured_rent_component_exposes_reserve_not_cost(self):
        data = curve_execution_data(
            _row(net_quote_payload=self._measured_net()),
            now=NOW, quorum_fields=_quorum())
        self.assertIsNotNone(data)
        # The reserve is capital: the legacy cost field is null and
        # the reserve + total cash requirement are explicit.
        self.assertIsNone(data["rent_and_ata_cost_lamports"])
        self.assertEqual(data["rent_and_ata_reserve_lamports"], 2_100_000)
        self.assertEqual(
            data["cash_required_total_lamports"],
            QUOTE_LAMPORTS + 14_000 + 2_100_000)
        self.assertTrue(data["rent_exact"])
        # The per-leg PAPER contract field stays populated (the
        # reserve value), so fee completeness is unchanged.
        self.assertEqual(
            data["buy_network_fees"]["rent_fee_lamports"], 2_100_000)
        self.assertEqual(
            data["sell_network_fees"]["rent_fee_lamports"], 0)

    def test_unmeasured_component_reserve_falls_back_to_deposit(self):
        data = curve_execution_data(_row(), now=NOW, quorum_fields=_quorum())
        self.assertIsNotNone(data)
        self.assertIsNone(data["rent_and_ata_cost_lamports"])
        self.assertEqual(data["rent_and_ata_reserve_lamports"], 2_039_280)
        self.assertEqual(
            data["cash_required_total_lamports"],
            QUOTE_LAMPORTS + 14_000 + 2_039_280)

    def test_tampered_measured_provenance_fails_closed(self):
        def tamper_hosts(net):
            net["chain_costs"]["rent_reserve_provenance"][
                "provider_b_host"] = "rpc-a.example"

        def tamper_extensions(net):
            net["chain_costs"]["rent_reserve_provenance"][
                "account_extensions"] = [2]

        def tamper_reserve_value(net):
            net["chain_costs"]["rent_reserve_provenance"][
                "rent_reserve_lamports"] = 2_200_000

        def tamper_cash_total(net):
            net["chain_costs"]["cash_required_total_lamports"] += 1

        def drop_provenance(net):
            net["chain_costs"]["rent_reserve_provenance"] = None

        for name, mutate in (
            ("hosts", tamper_hosts), ("extensions", tamper_extensions),
            ("reserve_value", tamper_reserve_value),
            ("cash_total", tamper_cash_total),
            ("dropped", drop_provenance),
        ):
            with self.subTest(name=name):
                net = self._measured_net()
                mutate(net)
                self.assertIsNone(curve_execution_data(
                    _row(net_quote_payload=net),
                    now=NOW, quorum_fields=_quorum()))


if __name__ == "__main__":
    unittest.main()
