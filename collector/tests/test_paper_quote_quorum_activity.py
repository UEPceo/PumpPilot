"""Unit tests for the 2026-12-18 quote/quorum/activity hardening.

Covers: bounded evidence grants, slot-aligned dual re-reads,
known-nonquotable from both poll states, liquid-pair activity,
unique_buyers freshness + migration, PumpSwap mature universe,
shared real-venue poll state, Jupiter delay/tier maturity, ordered
terminal claim + hot activity inside the decode share, separate
RPC/recheck slot-coverage selection with gap_reason backoff and
named exhausted pairs, atomic quota charge with unknown-kind
no-fallback, and market-snapshot fairness. No threshold, quota or
fail-closed bar is lowered by any of these changes.
"""
from __future__ import annotations

import asyncio
import unittest
from collections import deque
from pathlib import Path
from unittest.mock import AsyncMock, patch

from collector import slot_coverage
from collector.candidate_discovery import (
    HOT_ROUTER_SQL, KNOWN_IRRECOVERABLE_SQL, KNOWN_NONQUOTABLE_EXISTS_SQL,
    activity_buys_m5_sql,
)
from collector.holder_samples import (
    HOLDER_CENSUS_COSTS, HolderProvider, _charge_holder_budget,
)
from collector.jupiter_route_quotes import (
    QUOTE_CANDIDATE_SQL, next_quote_cycle_period, quote_cycle_sleep_seconds,
)
from collector.market_observer import CLAIM_TOKENS_SQL
from collector.mint_authorities import observe_mint_with_quorum
from collector.pump_fee_evidence import (
    PumpFeeEvidenceError, RpcAccountEvidence, fetch_dual_rpc_account_batch,
)
from collector.pumpfun_curve_quotes import (
    CURVE_QUOTE_CANDIDATE_SQL, CurveState, fetch_quorum_curve,
)
from collector.pumpswap_quotes import PUMPSWAP_QUOTE_CANDIDATE_SQL
from collector.rpc_rate_limit import (
    EVIDENCE_OTHER_GRANTS_BETWEEN, ProviderRateState, _SlotWaiter,
    _choose_waiter,
)
from collector.worker import COVERAGE_PAIR_CLAIM_SQL, PENDING_RETRY_CLAIM_SQL


class _PendingFuture:
    def done(self):
        return False


def _waiter(priority, caller, at=0.0):
    return _SlotWaiter(priority, caller, at, _PendingFuture())


class EvidenceGrantTests(unittest.TestCase):
    def _state(self, waiters):
        state = ProviderRateState(lock=asyncio.Lock())
        state.waiters = deque(waiters)
        return state

    def test_evidence_jumps_decode_once_then_share_bounded(self):
        evidence = _waiter("evidence", "curve_quotes", at=99.0)
        decode = _waiter("decode", "decode_get_transaction")
        state = self._state([decode, evidence])
        # First hot grant is immediate (saturated counter).
        self.assertIs(_choose_waiter(state, 100.0), evidence)
        # After an evidence grant, other classes must land first.
        state.other_grants_since_evidence = 0
        self.assertIs(_choose_waiter(state, 100.0), decode)
        state.other_grants_since_evidence = EVIDENCE_OTHER_GRANTS_BETWEEN - 1
        self.assertIs(_choose_waiter(state, 100.0), decode)
        state.other_grants_since_evidence = EVIDENCE_OTHER_GRANTS_BETWEEN
        self.assertIs(_choose_waiter(state, 100.0), evidence)

    def test_uncontended_evidence_never_delayed(self):
        evidence = _waiter("evidence", "curve_quotes")
        state = self._state([evidence])
        state.other_grants_since_evidence = 0
        self.assertIs(_choose_waiter(state, 100.0), evidence)

    def test_background_ratio_turn_survives_evidence(self):
        evidence = _waiter("evidence", "curve_quotes", at=99.0)
        decode = _waiter("decode", "decode_get_transaction")
        background = _waiter("background", "slot_coverage")
        state = self._state([decode, evidence, background])
        state.decode_grants_since_background = 99
        self.assertIs(_choose_waiter(state, 100.0), background)

    def test_evidence_oldest_first_aligns_dual_pair(self):
        # Caller-fair ordering diverged between providers; oldest
        # first picks the same waiter on both sides of a dual pair.
        first = _waiter("evidence", "curve_quotes", at=98.0)
        second = _waiter("evidence", "mint_authorities", at=99.0)
        state = self._state([second, first])
        state.evidence_grant_history.append((99.0, "curve_quotes"))
        self.assertIs(_choose_waiter(state, 100.0), first)


class _Provider:
    def __init__(self, provider_id):
        self.provider_id = provider_id


def _authority_obs(provider_id, slot, supply="100"):
    return {
        "provider_id": provider_id, "slot": slot,
        "owner_program": "Tokenkeg", "mint_authority": None,
        "freeze_authority": None, "supply_raw": supply, "decimals": 6,
        "initialized": True, "token_2022_extensions_present": False,
    }


class AlignedRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_authority_aligned_retry_on_pure_dispersion(self):
        calls = []

        async def fake_fetch(session, provider, mint, *, priority="background",
                             min_context_slot=None, aged=False):
            calls.append((provider.provider_id, priority, min_context_slot))
            if min_context_slot is not None:
                return _authority_obs(provider.provider_id, min_context_slot + 1)
            slot = 100 if provider.provider_id == "a" else 400
            return _authority_obs(provider.provider_id, slot)

        with patch("collector.mint_authorities.fetch_mint_account", fake_fetch), \
                patch("collector.mint_authorities.persist_mint_observation",
                      new=AsyncMock()):
            result = await observe_mint_with_quorum(
                object(), object(), [_Provider("a"), _Provider("b")],
                "mint", priority="evidence")
        self.assertEqual(result["status"], "available")
        self.assertLessEqual(result["slot_spread"], 32)
        # Exactly one extra grant, on the lagging provider, aligned.
        self.assertEqual(len(calls), 3)
        self.assertEqual(calls[-1], ("a", "evidence", 400))

    async def test_authority_temporal_disagreement_aligned_retry(self):
        calls = []

        async def fake_fetch(session, provider, mint, *, priority="background",
                             min_context_slot=None, aged=False):
            calls.append(provider.provider_id)
            if min_context_slot is not None:
                return _authority_obs(provider.provider_id, min_context_slot + 1, "200")
            slot = 100 if provider.provider_id == "a" else 400
            supply = "100" if provider.provider_id == "a" else "200"
            return _authority_obs(provider.provider_id, slot, supply)

        with patch("collector.mint_authorities.fetch_mint_account", fake_fetch), \
                patch("collector.mint_authorities.persist_mint_observation",
                      new=AsyncMock()):
            result = await observe_mint_with_quorum(
                object(), object(), [_Provider("a"), _Provider("b")], "mint")
        self.assertEqual(result["status"], "available")
        self.assertEqual(len(calls), 3)

    async def test_batch_aligned_retry_and_conflict_no_retry(self):
        a = [RpcAccountEvidence("m", "owner", b"same", 100)]
        b = [RpcAccountEvidence("m", "owner", b"same", 300)]
        retry = [RpcAccountEvidence("m", "owner", b"same", 301)]
        with patch("collector.pump_fee_evidence._rpc_multiple_accounts",
                   new=AsyncMock(side_effect=[a, b, retry])) as mock:
            result = await fetch_dual_rpc_account_batch(
                object(), addresses=["m"], rpc_a="https://a.example",
                rpc_b="https://b.example", max_slot_gap=32,
                priority="evidence")
        self.assertEqual(result["m"][0].slot, 301)
        self.assertEqual(mock.call_count, 3)
        self.assertEqual(mock.call_args_list[-1].args[4], 300)
        self.assertEqual(
            mock.call_args_list[-1].kwargs["priority"], "evidence")

        conflict_b = [RpcAccountEvidence("m", "owner", b"other", 300)]
        converged = [RpcAccountEvidence("m", "owner", b"other", 301)]
        with patch("collector.pump_fee_evidence._rpc_multiple_accounts",
                   new=AsyncMock(side_effect=[a, conflict_b, converged])) as mock:
            result = await fetch_dual_rpc_account_batch(
                object(), addresses=["m"], rpc_a="https://a.example",
                rpc_b="https://b.example", max_slot_gap=32)
        self.assertEqual(result["m"][0].data, b"other")
        self.assertEqual(mock.call_count, 3)
        same_a = [RpcAccountEvidence("m", "owner", b"same", 300)]
        with patch("collector.pump_fee_evidence._rpc_multiple_accounts",
                   new=AsyncMock(side_effect=[same_a, conflict_b])) as mock:
            with self.assertRaisesRegex(
                    PumpFeeEvidenceError, "state_conflict"):
                await fetch_dual_rpc_account_batch(
                    object(), addresses=["m"], rpc_a="https://a.example",
                    rpc_b="https://b.example", max_slot_gap=32)
        self.assertEqual(mock.call_count, 2)

    async def test_curve_aligned_retry(self):
        def state(slot):
            return CurveState(
                mint="mint", address="curve", slot=slot,
                virtual_token_reserves=1, virtual_quote_reserves=2,
                real_token_reserves=3, real_quote_reserves=4,
                token_total_supply=5, complete=False, creator="c",
                quote_mint=None)

        calls = []

        async def fake_rpc(session, provider_id, url, bearer, mint, *,
                           priority="background", min_context_slot=None, aged=False):
            calls.append((provider_id, priority, min_context_slot))
            if min_context_slot is not None:
                return state(min_context_slot + 2)
            return state(100 if provider_id == "a" else 500)

        env = {
            "SOLANA_PROVIDER_A_ID": "a",
            "SOLANA_PROVIDER_A_HTTP": "https://a.example",
            "SOLANA_PROVIDER_B_ID": "b",
            "SOLANA_PROVIDER_B_HTTP": "https://b.example",
        }
        with patch.dict("os.environ", env, clear=True), \
                patch("collector.pumpfun_curve_quotes._rpc_curve", fake_rpc):
            result = await fetch_quorum_curve(
                object(), "mint", priority="evidence")
        self.assertEqual(len(calls), 3)
        self.assertEqual(calls[-1], ("a", "evidence", 500))
        self.assertEqual(result.provider_a_slot, 502)


class ActivityAndRouterSqlTests(unittest.TestCase):
    def test_known_nonquotable_reads_both_poll_states(self):
        self.assertIn("pump_quote_poll_state", KNOWN_NONQUOTABLE_EXISTS_SQL)
        self.assertIn("pumpswap_quote_poll_state",
                      KNOWN_NONQUOTABLE_EXISTS_SQL)
        self.assertIn("pumpswap_special_fee_mode_not_supported",
                      KNOWN_NONQUOTABLE_EXISTS_SQL)

    def test_activity_is_liquid_pair_max_in_latest_window(self):
        sql = activity_buys_m5_sql("q")
        self.assertIn("MAX(ms.buys_m5)", sql)
        self.assertIn("ms.liquidity_usd>=50", sql)
        self.assertIn("interval '60 seconds'", sql)
        with self.assertRaises(ValueError):
            activity_buys_m5_sql("q; DROP")

    def test_dead_lease_eviction_by_buys_m5(self):
        # buys_m5<40 cannot reach ub>=20 with partial sampling,
        # regardless of a nonzero unique-buyer count.
        self.assertIn("buys_m5 < 40", HOT_ROUTER_SQL)
        self.assertIn("buys_m5 >= 120", HOT_ROUTER_SQL)

    def test_exhausted_coverage_is_known_irrecoverable(self):
        self.assertIn("watched_notifications_retry_exhausted%",
                      KNOWN_IRRECOVERABLE_SQL)

    def test_migration_115_adds_unique_buyers_as_of(self):
        path = (Path(__file__).resolve().parents[1] / "migrations"
                / "115_candidate_unique_buyers_as_of.sql")
        self.assertTrue(path.exists())
        self.assertIn("unique_buyers_as_of", path.read_text())
        from collector.migrate import REQUIRED_SCHEMA_COLUMNS
        self.assertIn(("paper_candidate_queue", "unique_buyers_as_of"),
                      REQUIRED_SCHEMA_COLUMNS)

    def test_pumpswap_universe_includes_mature_awaiting(self):
        self.assertIn("'awaiting_engine_input','awaiting_evidence'",
                      PUMPSWAP_QUOTE_CANDIDATE_SQL)
        self.assertIn("candles_1m_count>=35", PUMPSWAP_QUOTE_CANDIDATE_SQL)
        self.assertIn("MAX(ms.buys_m5)", PUMPSWAP_QUOTE_CANDIDATE_SQL)

    def test_curve_candidate_activity_inside_tier(self):
        self.assertIn("MAX(ms.buys_m5)", CURVE_QUOTE_CANDIDATE_SQL)


class JupiterDelayTierTests(unittest.TestCase):
    def test_hot_failure_retries_at_15_not_full_poll(self):
        self.assertEqual(
            next_quote_cycle_period(4, 4, 60, hot_seen=True,
                                    hot_failed=True, cycle_failed=True),
            15)
        self.assertEqual(
            next_quote_cycle_period(4, 4, 60, hot_seen=True,
                                    rate_limited=True),
            60)
        self.assertEqual(
            next_quote_cycle_period(2, 4, 60, cycle_failed=True), 60)

    def test_sleep_anchored_at_cycle_start(self):
        self.assertEqual(quote_cycle_sleep_seconds(15, 6), 9)
        self.assertEqual(quote_cycle_sleep_seconds(15, 20), 0)

    def test_tier_maturity_before_young_complete(self):
        sql = QUOTE_CANDIDATE_SQL
        mature = sql.index("THEN 1")
        young = sql.index("THEN 3")
        self.assertLess(mature, young)
        self.assertIn("candles_1m_count>=35", sql)
        self.assertIn("MAX(ms.buys_m5)", sql)


class ClaimSqlTests(unittest.TestCase):
    def test_terminal_claim_ordered_hot_mature_mint_slot(self):
        order = COVERAGE_PAIR_CLAIM_SQL[
            COVERAGE_PAIR_CLAIM_SQL.rindex("ORDER BY"):]
        # Batch 31 bounded-pool claim: near-gate, hot, starved
        # attempt, then mint/slot (maturity ranks in the pool).
        self.assertLess(order.index("pairs.near_gate_tier"),
                        order.index("pairs.hot_tier"))
        self.assertLess(order.index("pairs.hot_tier"),
                        order.index("pairs.mint"))
        self.assertLess(order.index("pairs.mint"),
                        order.index("pairs.slot"))
        self.assertIn("FOR UPDATE OF r SKIP LOCKED",
                      COVERAGE_PAIR_CLAIM_SQL)
        self.assertIn("retry_exhausted=FALSE", COVERAGE_PAIR_CLAIM_SQL)

    def test_hot_activity_first_inside_decode_share(self):
        sql = PENDING_RETRY_CLAIM_SQL
        self.assertIn("collector_decoded_event_sources", sql)
        self.assertLess(sql.index("awaiting_engine_input"),
                        sql.index("awaiting_evidence"))
        # Same gates/share: batch limit, max-age, attempts unchanged.
        self.assertIn("LIMIT $1", sql)
        self.assertIn("decode_attempts < 20", sql)
        self.assertIn("retry_exhausted=FALSE", sql)


class SlotCoverageSelectionTests(unittest.TestCase):
    def test_rpc_and_recheck_selections_are_disjoint(self):
        self.assertIn("NOT EXISTS (SELECT 1 FROM collector_mint_slot_pairs",
                      slot_coverage.RPC_SELECTION_SQL)
        self.assertIn("EXISTS (SELECT 1 FROM collector_mint_slot_pairs",
                      slot_coverage.RECHECK_SELECTION_SQL)
        self.assertNotIn(
            "NOT EXISTS (SELECT 1 FROM collector_mint_slot_pairs",
            slot_coverage.RECHECK_SELECTION_SQL)

    def test_backoff_by_gap_reason(self):
        rpc = slot_coverage.RPC_SELECTION_SQL
        for reason in ("block_unavailable",
                       "provider_block_disagreement",
                       "block_shape_incomplete"):
            self.assertIn(reason, rpc)
        self.assertIn("interval '5 minutes'", rpc)
        self.assertIn("interval '30 minutes'", rpc)
        self.assertIn("watched_notifications_retry_exhausted%",
                      slot_coverage.RECHECK_SELECTION_SQL)

    def test_exhausted_gap_reason_named_with_count(self):
        self.assertEqual(
            slot_coverage._not_terminal_gap_reason(3),
            "watched_notifications_retry_exhausted:3")
        self.assertEqual(
            slot_coverage._not_terminal_gap_reason(0),
            "watched_notifications_not_terminal")

    def test_unknown_fallback_kind_never_falls_back(self):
        provider = slot_coverage.FallbackProvider(
            "mystery", "https://mystery.example", kind=None)
        result = asyncio.run(
            slot_coverage._charge_fallback_budget(object(), provider))
        self.assertFalse(result)
        provider = slot_coverage.FallbackProvider(
            "mystery", "https://mystery.example", kind="unknown-kind")
        result = asyncio.run(
            slot_coverage._charge_fallback_budget(object(), provider))
        self.assertFalse(result)


class _FakeConn:
    def __init__(self, used):
        self.used = used
        self.executed = []

    def transaction(self):
        conn = self

        class _Tx:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *args):
                return False
        return _Tx()

    async def execute(self, sql, *args):
        self.executed.append((sql, args))
        return "OK"

    async def fetchval(self, sql, *args):
        return self.used


class _FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        conn = self.conn

        class _Acquire:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *args):
                return False
        return _Acquire()


class QuotaChargeTests(unittest.IsolatedAsyncioTestCase):
    async def test_unknown_kind_never_charges(self):
        provider = HolderProvider("x", "https://x.example", "mystery")
        self.assertFalse(await _charge_holder_budget(object(), provider))
        self.assertFalse(await _charge_holder_budget(
            object(), provider, {"getBlock": 1}))

    async def test_charge_is_advisory_locked_and_cap_checked(self):
        conn = _FakeConn(used=399_999)
        provider = HolderProvider(
            "orbitflare", "https://o.example", "orbitflare")
        # 399_999 + 2 > 400_000 cap: refused, nothing inserted.
        self.assertFalse(await _charge_holder_budget(
            _FakePool(conn), provider))
        self.assertTrue(any("pg_advisory_xact_lock" in sql
                            for sql, _ in conn.executed))
        self.assertFalse(any("INSERT INTO collector_holder_provider_usage"
                             in sql for sql, _ in conn.executed))

        conn = _FakeConn(used=0)
        self.assertTrue(await _charge_holder_budget(
            _FakePool(conn), provider))
        inserts = [sql for sql, _ in conn.executed
                   if "INSERT INTO collector_holder_provider_usage" in sql]
        self.assertEqual(len(inserts), 2)

    def test_census_fallback_kind_has_named_cost_and_cap(self):
        self.assertIn("solana-public", HOLDER_CENSUS_COSTS)
        from collector.holder_samples import HOLDER_CAP_ENV
        self.assertIn("solana-public", HOLDER_CAP_ENV)


class SnapshotFairnessTests(unittest.TestCase):
    def test_oldest_polled_first_within_priority(self):
        # Batch 32 lane split: hot lane, bounded near-gate lane,
        # then the oldest-first rotation lane keeps every
        # remaining slot in the same 30-mint batch.
        order = CLAIM_TOKENS_SQL[CLAIM_TOKENS_SQL.rindex("ORDER BY"):]
        self.assertLess(order.index("lane"),
                        order.index("priority"))
        self.assertLess(order.index("priority"),
                        order.index("last_polled_at"))
        self.assertLess(order.index("last_polled_at"),
                        order.index("score"))
        self.assertIn("LIMIT $2", CLAIM_TOKENS_SQL)
        self.assertIn("lane_rank<=12", CLAIM_TOKENS_SQL)


if __name__ == "__main__":
    unittest.main()
