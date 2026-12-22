"""Hot evidence coherence block 2026-12-19 (migration 122).

One test class per diagnosed incoherence: census not nulled, dual
witness atomic pairs + API revalidation, shared quote claim,
decision-quote source-aware scheduling, graph identity completeness,
adaptive hot activity, heartbeat reception/persistence separation.
"""
import asyncio
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector import holder_samples as hs
from collector import pumpfun_curve_quotes as curve
from collector import worker
from collector.acceptance import summarize_quote_attempts
from collector.api import _census_revalidation
from collector.provider_pair import (
    healthy_provider_ids, pair_slot_dispersion, provider_pair_healthy,
)

NOW = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
ROOT = Path(__file__).resolve().parents[2]


class _Acquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


class _Pool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return _Acquire(self.conn)


class CensusNotNulledTests(unittest.TestCase):
    def test_sample_upsert_never_nulls_census(self):
        source = Path(hs.__file__).read_text()
        upsert = source[source.index("async def _upsert_holder_sample"):]
        upsert = upsert[:upsert.index("\nasync def ", 10)]
        self.assertNotIn("census_", upsert)

    def test_migration_122_registered(self):
        migration = (ROOT / "collector/migrations"
                     / "122_hot_evidence_coherence.sql").read_text()
        for needle in ("census_supply_raw", "claim_token",
                       "claim_expires_at", "last_attempt_source",
                       "program_id"):
            self.assertIn(needle, migration)
        migrate = (ROOT / "collector/migrate.py").read_text()
        self.assertIn("122_hot_evidence_coherence.sql", migrate)


class _TxConn:
    def __init__(self):
        self.executes = []
        self.in_tx = False

    def transaction(self):
        conn = self

        class _Tx:
            async def __aenter__(self):
                conn.in_tx = True

            async def __aexit__(self, *exc):
                conn.in_tx = False
                return False

        return _Tx()

    async def execute(self, sql, *args):
        self.executes.append((sql, args, self.in_tx))
        return "UPDATE 1"


def _sample(provider_id, slot=100):
    return {
        "mint": "mint", "provider_id": provider_id, "slot": slot,
        "observed_at": NOW, "owner_program": "prog",
        "supply_raw": "1000000", "account_count": 20,
        "mapped_owner_count": 20, "mapped_account_count": 20,
        "owner_mapping_coverage_pct": "100.0000",
        "top10_account_balance_pct": "79.0000",
        "accounts": [{"token_account": f"a{i}", "owner": "o",
                      "amount_raw": "1000"} for i in range(20)],
    }


class AtomicPairPersistTests(unittest.IsolatedAsyncioTestCase):
    async def test_sample_pair_one_transaction_with_lock(self):
        conn = _TxConn()
        await hs.persist_holder_sample_pair(
            _Pool(conn), [_sample("alchemy"), _sample("orbitflare")])
        self.assertTrue(all(in_tx for _sql, _a, in_tx in conn.executes))
        locks = [sql for sql, _a, _t in conn.executes
                 if "pg_advisory_xact_lock" in sql]
        self.assertEqual(len(locks), 1)
        upserts = [sql for sql, _a, _t in conn.executes
                   if "holder" in sql and "INSERT" in sql.upper()]
        self.assertGreaterEqual(len(upserts), 2)

    async def test_sample_pair_rejects_same_witness(self):
        with self.assertRaises(ValueError):
            await hs.persist_holder_sample_pair(
                _Pool(_TxConn()), [_sample("alchemy"), _sample("alchemy")])

    async def test_partial_quorum_persists_neither_side(self):
        providers = [SimpleNamespace(provider_id="alchemy"),
                     SimpleNamespace(provider_id="orbitflare")]
        fetch = AsyncMock(side_effect=[
            _sample("alchemy"), hs.HolderSampleError("boom")])
        with patch.object(hs, "fetch_holder_sample", fetch), \
             patch.object(hs, "persist_holder_sample_pair",
                          new=AsyncMock()) as persist:
            result = await hs.observe_holder_sample_with_quorum(
                object(), object(), providers, "mint", "prog", "1000000")
        persist.assert_not_awaited()
        self.assertEqual(result["status"], "partial")

    async def test_disagreement_persists_pair_for_api_revalidation(self):
        providers = [SimpleNamespace(provider_id="alchemy"),
                     SimpleNamespace(provider_id="orbitflare")]
        other = _sample("orbitflare", slot=200)
        fetch = AsyncMock(side_effect=[_sample("alchemy"), other])
        with patch.object(hs, "fetch_holder_sample", fetch), \
             patch.object(hs, "persist_holder_sample_pair",
                          new=AsyncMock()) as persist:
            result = await hs.observe_holder_sample_with_quorum(
                object(), object(), providers, "mint", "prog", "1000000")
        persist.assert_awaited_once()
        self.assertNotEqual(result["status"], "available")


class CensusOrderTests(unittest.IsolatedAsyncioTestCase):
    async def test_sequential_solana_first_both_attempted_charged_first(self):
        order, charges = [], []

        async def fake_charge(pool, provider, *a, **k):
            charges.append(provider.provider_id)
            return True

        async def fake_fetch(session, provider, mint, program, supply):
            order.append(provider.provider_id)
            if provider.provider_id == "solana-public":
                raise hs.HolderSampleError("down")
            return {"mint": mint, "provider_id": provider.provider_id,
                    "accounted_raw": "990000", "account_count": 500,
                    "slot": 100, "supply_raw": supply, "observed_at": NOW}

        providers = [hs.HolderProvider("orbitflare", "https://o", "orbitflare"),
                     hs.HolderProvider("solana-public", "https://s", "solana-public")]
        with patch.object(hs, "_charge_holder_budget",
                          side_effect=fake_charge), \
             patch.object(hs, "_census_fresh_existing",
                          AsyncMock(return_value=False)), \
             patch.object(hs, "_load_related_set",
                          AsyncMock(return_value=("creator", set(), "d" * 64))), \
             patch.object(hs, "fetch_holder_census",
                          side_effect=fake_fetch), \
             patch.object(hs, "_persist_holder_census_pair",
                          new=AsyncMock()) as persist:
            result = await hs._observe_holder_census(
                object(), object(), providers, "mint", "prog",
                "1000000", [{"amount_raw": "100000"}])
        # solana-public first despite input order; both attempted
        # even though the first failed; charges precede fetches.
        self.assertEqual(sorted(order), ["orbitflare", "solana-public"])
        self.assertEqual(sorted(charges), ["orbitflare", "solana-public"])
        self.assertNotEqual(result["status"], "available")
        persist.assert_not_awaited()  # partial census persists neither


class CensusRevalidationTests(unittest.TestCase):
    def row(self, witness, slot=100, accounted="990000",
            supply="1000000", census_supply="1000000", age=10):
        return {
            "census_provider_id": witness, "census_status": "available",
            "census_reason": None,
            "census_observed_at": NOW - timedelta(seconds=age),
            "census_accounted_raw": accounted, "census_slot": slot,
            "census_supply_raw": census_supply, "supply_raw": supply,
            "census_related_raw": "0",
            "census_related_digest": "d" * 64,
        }

    def test_ok_pair(self):
        ok, reason, accounted, related, digest = _census_revalidation(
            [self.row("solana-public"), self.row("orbitflare", slot=120)],
            NOW)
        self.assertTrue(ok, reason)
        self.assertEqual(accounted, "990000")

    def test_same_witness_rejected(self):
        ok, reason, *_ = _census_revalidation(
            [self.row("orbitflare"), self.row("orbitflare")], NOW)
        self.assertFalse(ok)
        self.assertEqual(reason, "census_witness_not_distinct")

    def test_spread_over_32_rejected(self):
        ok, reason, *_ = _census_revalidation(
            [self.row("a", slot=100), self.row("b", slot=133)], NOW)
        self.assertFalse(ok)
        self.assertIn("slot_spread", reason)

    def test_accounted_tolerance_over_half_pp_rejected(self):
        ok, reason, *_ = _census_revalidation(
            [self.row("a", accounted="990000"),
             self.row("b", accounted="980000")], NOW)
        self.assertFalse(ok)
        self.assertIn("accounted_tolerance", reason)

    def test_supply_mismatch_and_null_rejected(self):
        ok, reason, *_ = _census_revalidation(
            [self.row("a", census_supply="999999"), self.row("b")], NOW)
        self.assertEqual((ok, reason), (False, "census_supply_mismatch"))
        ok, reason, *_ = _census_revalidation(
            [self.row("a", census_supply=None), self.row("b")], NOW)
        self.assertEqual((ok, reason), (False, "census_fields_missing"))

    def test_stale_over_120s_rejected(self):
        ok, reason, *_ = _census_revalidation(
            [self.row("a", age=121), self.row("b")], NOW)
        self.assertEqual((ok, reason), (False, "census_stale"))


class QuoteClaimTests(unittest.IsolatedAsyncioTestCase):
    async def test_claim_winner_and_loser_sql(self):
        class Conn:
            def __init__(self, won):
                self.won, self.sql, self.args = won, None, None

            async def fetchval(self, sql, *args):
                self.sql, self.args = sql, args
                return args[1] if self.won else None

        conn = Conn(True)
        token = await curve.claim_quote_fetch(
            _Pool(conn), "mint", source="poller")
        self.assertIsNotNone(token)
        self.assertIn("claim_expires_at IS NULL", conn.sql)
        self.assertIn("last_attempt_source", conn.sql)
        self.assertEqual(conn.args[3], curve.QUOTE_CLAIM_TTL_SECONDS)
        loser = await curve.claim_quote_fetch(
            _Pool(Conn(False)), "mint", source="decision_endpoint")
        self.assertIsNone(loser)

    async def test_claim_loser_zero_rpc(self):
        with patch.object(curve, "claim_quote_fetch",
                          new=AsyncMock(return_value=None)), \
             patch.object(curve, "_observe_curve_mint_claimed",
                          new=AsyncMock()) as inner:
            outcome = await curve.observe_curve_mint(
                object(), object(), "mint", hot=True)
        self.assertEqual(outcome, curve.QUOTE_CLAIM_HELD)
        inner.assert_not_awaited()

    async def test_record_claim_held_is_noop_and_decision_pushes_90(self):
        conn = _TxConn()
        await curve.record_quote_poll_result(
            _Pool(conn), "mint", curve.QUOTE_CLAIM_HELD,
            source="poller")
        self.assertEqual(conn.executes, [])
        await curve.record_quote_poll_result(
            _Pool(conn), "mint", "rpc_timeout", hot=True,
            source="decision_endpoint", claim_token="tok")
        _sql, args, _tx = conn.executes[-1]
        self.assertEqual(args[2], 90)  # refresh/next seconds
        self.assertEqual(args[5], "decision_endpoint")
        self.assertEqual(args[6], "tok")

    def test_acceptance_claim_held_counted_honestly(self):
        summary = summarize_quote_attempts([
            {"venue": "curve", "source": "poller",
             "outcome": "quote_claim_held", "duplicate": True},
            {"venue": "curve", "source": "decision_endpoint",
             "outcome": "served_fresh", "age_ms": 500},
        ])
        self.assertEqual(summary["quote_claim_held"], 1)
        self.assertGreaterEqual(summary["duplicate_poller_endpoint"], 1)

    def test_pumpswap_candidate_sql_source_aware_claim_guard(self):
        from collector import pumpswap_quotes
        sql = pumpswap_quotes.PUMPSWAP_QUOTE_CANDIDATE_SQL
        self.assertIn("claim_expires_at", sql)
        self.assertIn("decision_endpoint", sql)


class GraphIdentityTests(unittest.TestCase):
    def src(self, provider_id):
        return SimpleNamespace(provider_id=provider_id)

    def test_identity_not_count(self):
        a, b, c = self.src("publicnode"), self.src("solana-public"), \
            self.src("alchemy")
        self.assertTrue(worker.decode_pair_complete(
            [(a, {}), (b, {})], {"publicnode", "solana-public"}))
        self.assertFalse(worker.decode_pair_complete(
            [(a, {}), (c, {})], {"publicnode", "solana-public"}))
        reason = worker.decode_pending_reason(
            [(a, {}), (c, {})], {"publicnode", "solana-public"})
        self.assertIn("tiebreaker_without_ab_complete", reason)
        self.assertIn("solana-public", reason)


class HotActivityTests(unittest.TestCase):
    def test_allocation_matrix(self):
        # Rotating focus 6+0 (2026-12-19): both in deficit, the
        # focus mint takes the whole budget and rotation alternates.
        self.assertEqual(worker.hot_activity_allocation(6, False, False),
                         (6, 0))
        self.assertEqual(
            worker.hot_activity_allocation(6, False, False,
                                           focus_primary=False),
            (0, 6))
        # Focus meets / other in deficit: budget to the deficit
        # mint regardless of rotation.
        self.assertEqual(worker.hot_activity_allocation(6, True, False),
                         (0, 6))
        self.assertEqual(
            worker.hot_activity_allocation(6, True, False,
                                           focus_primary=False),
            (0, 6))
        self.assertEqual(worker.hot_activity_allocation(6, False, True),
                         (6, 0))
        self.assertEqual(
            worker.hot_activity_allocation(6, False, True,
                                           focus_primary=False),
            (6, 0))
        # Both meet: focus rotation still applies (freshness).
        self.assertEqual(worker.hot_activity_allocation(6, True, True),
                         (6, 0))
        self.assertEqual(
            worker.hot_activity_allocation(6, True, True,
                                           focus_primary=False),
            (0, 6))
        self.assertEqual(worker.hot_activity_allocation(6, True, None),
                         (6, 0))
        # Graph finalization slot inside total: activity + 1 graph;
        # sum unchanged (30/min rolling cap since 2026-12-20).
        for total in (5, 6):
            for primary_meets in (False, True):
                for secondary_meets in (False, True, None):
                    for focus in (True, False):
                        primary, secondary = \
                            worker.hot_activity_allocation(
                                total, primary_meets, secondary_meets,
                                focus_primary=focus)
                        self.assertEqual(primary + secondary, total)
                        self.assertIn(0, (primary, secondary))
        self.assertEqual(worker.HOT_ACTIVITY_SIGNATURES_PER_CYCLE, 7)
        self.assertEqual(worker.HOT_ACTIVITY_POLL_SECONDS, 15)

    def test_near_miss_sticky_focus(self):
        # Aggressive coincidence (2026-12-20): proximity is proven
        # fraction of the unchanged gate; unknown counts as zero.
        self.assertEqual(worker.hot_gate_proximity(8, 20), 1.0)
        self.assertEqual(worker.hot_gate_proximity(0, 0), 0.0)
        self.assertEqual(worker.hot_gate_proximity(None, "x"), 0.0)
        self.assertAlmostEqual(worker.hot_gate_proximity(6, 20), 0.875)
        # Near-miss (organic 6, unique 20) holds focus against
        # rotation; the far mint does not steal it.
        near = worker.hot_gate_proximity(6, 20)
        far = worker.hot_gate_proximity(1, 5)
        self.assertEqual(worker.hot_focus_index([far, near], 0), 1)
        self.assertEqual(worker.hot_focus_index([near, far], 1), 0)
        # Both far: rotation (current) stands.
        self.assertEqual(worker.hot_focus_index([far, far], 1), 1)
        # Tie at near-miss: rotation stands (no coin flip).
        self.assertEqual(worker.hot_focus_index([near, near], 1), 1)
        # Already meeting the gate does not hold focus: allocation
        # redirects to the deficit mint.
        self.assertEqual(worker.hot_focus_index([1.0, far], 1), 1)
        self.assertEqual(worker.hot_focus_index([], 0), 0)

    def test_merge_pages_fail_closed(self):
        cutoff = 1000.0
        page_a = [
            {"signature": "s1", "slot": 10, "blockTime": 1100, "err": None},
            {"signature": "s2", "slot": 11, "blockTime": None, "err": None},
            {"signature": "s3", "slot": 12, "blockTime": 1100, "err": None},
            {"signature": "s4", "slot": 13, "blockTime": 900, "err": None},
            {"signature": "s5", "slot": 14, "blockTime": 1100,
             "err": {"x": 1}},
        ]
        page_b = [
            {"signature": "s1", "slot": 10, "blockTime": 1100, "err": None},
            {"signature": "s3", "slot": 99, "blockTime": 1100, "err": None},
        ]
        merged = worker.merge_signature_pages([page_a, page_b],
                                              cutoff=cutoff)
        # blockTime preserved for the deficit age bound.
        self.assertEqual(merged, [("s1", 10, 1100.0)])

    def test_merge_pages_keeps_oldest_block_time(self):
        # Age must never be understated when pages disagree on
        # blockTime for the same signature/slot.
        page_a = [{"signature": "s1", "slot": 10, "blockTime": 1100,
                   "err": None}]
        page_b = [{"signature": "s1", "slot": 10, "blockTime": 1090,
                   "err": None}]
        self.assertEqual(
            worker.merge_signature_pages([page_a, page_b], cutoff=1000.0),
            [("s1", 10, 1090.0)])
        self.assertEqual(
            worker.merge_signature_pages([page_b, page_a], cutoff=1000.0),
            [("s1", 10, 1090.0)])
        # Deficit bound constant: todo age <=25 s in organic deficit.
        self.assertEqual(
            worker.HOT_ACTIVITY_DEFICIT_MAX_AGE_SECONDS, 25)

    def test_hot_loop_limit_two(self):
        source = Path(worker.__file__).read_text()
        loop = source[source.index("async def hot_activity_loop"):]
        loop = loop[:loop.index("\nasync def ", 10)]
        self.assertIn("LIMIT 2", loop)
        # Focus rotates every cycle and deficit age bound is wired.
        self.assertIn("focus_mint", loop)
        self.assertIn("organic_deficit=", loop)

    def test_daemon_prepersist_after_hot_evaluation(self):
        # C1 (2026-12-19): non-hot WATCH prepersist must not sit
        # between the hot prefetch and hot evaluation; it runs at
        # the hot->non-hot transition.
        source = (ROOT / "engine/src/bin/paper_runtime_daemon.rs") \
            .read_text()
        fn = source[source.index("fn process_candidate_preselection"):]
        fn = fn[:fn.index("\nfn unhealthy_context")]
        self.assertEqual(fn.count("prepersist_nonhot_watch("), 1)
        self.assertGreater(
            fn.index("prepersist_nonhot_watch("),
            fn.index("if !candidate_is_hot && !nonhot_prefetched"))
        self.assertGreater(
            fn.index("prepersist_nonhot_watch("),
            fn.index("let hot_prefetch_ms"))


class HeartbeatHubTests(unittest.IsolatedAsyncioTestCase):
    async def test_coalescing_latest_slot_received_at_lowest(self):
        hub = worker.FeedPersistenceHub(object(), workers=1)
        with patch.object(worker, "update_heartbeat",
                          new=AsyncMock()) as update:
            hub.offer_heartbeat("a", 100, NOW)
            hub.offer_heartbeat("a", 90, NOW + timedelta(seconds=1))
            hub.offer_heartbeat("a", 105, NOW + timedelta(seconds=2))
            flushed = await hub.flush_heartbeats(force=True)
            self.assertEqual(flushed, 1)
            update.assert_awaited_once()
            args, kwargs = update.await_args
            self.assertEqual(args[2], 105)
            self.assertEqual(kwargs["received_at"],
                             NOW + timedelta(seconds=2))
            self.assertEqual(kwargs["lowest_slot"], 90)
            # Writer bound: immediate unforced flush is a no-op.
            hub.offer_heartbeat("a", 106, NOW + timedelta(seconds=3))
            self.assertEqual(await hub.flush_heartbeats(), 0)
        await hub.aclose(drain_timeout=0.1)

    async def test_invalidate_discards_pending(self):
        hub = worker.FeedPersistenceHub(object(), workers=1)
        with patch.object(worker, "update_heartbeat",
                          new=AsyncMock()) as update:
            hub.offer_heartbeat("a", 100, NOW)
            hub.invalidate("a")
            self.assertEqual(await hub.flush_heartbeats(force=True), 0)
            update.assert_not_awaited()
        await hub.aclose(drain_timeout=0.1)

    async def test_flush_parallel_per_provider_failure_isolated(self):
        hub = worker.FeedPersistenceHub(object(), workers=1)
        started = []

        both_started = asyncio.Event()

        async def fake_update(pool, provider_id, slot, *,
                              received_at, lowest_slot):
            started.append(provider_id)
            if len(started) == 2:
                both_started.set()
            # Barrier: a sequential flush would deadlock here
            # (first provider waiting for the second to start).
            await asyncio.wait_for(both_started.wait(), timeout=2)
            if provider_id == "b":
                raise RuntimeError("db down")

        with patch.object(worker, "update_heartbeat",
                          side_effect=fake_update):
            hub.offer_heartbeat("a", 100, NOW)
            hub.offer_heartbeat("b", 101, NOW)
            flushed = await hub.flush_heartbeats(force=True)
        self.assertEqual(sorted(started), ["a", "b"])
        self.assertEqual(flushed, 1)  # b failed, a still flushed
        await hub.aclose(drain_timeout=0.1)

    async def test_log_queue_saturation_and_dedup(self):
        hub = worker.FeedPersistenceHub(object(), queue_size=1, workers=1)
        # Stop workers from draining: never start them by patching.
        with patch.object(hub, "ensure_started", lambda: None):
            item = {"dedup_key": ("a", "sig", "prog"),
                    "provider_id": "a"}
            self.assertTrue(hub.enqueue_log(item))
            self.assertTrue(hub.enqueue_log(dict(item)))  # dedup
            self.assertFalse(hub.enqueue_log(
                {"dedup_key": ("a", "sig2", "prog"), "provider_id": "a"}))
            self.assertEqual(hub.saturation_count, 1)

    def test_update_heartbeat_uses_received_at(self):
        source = Path(worker.__file__).read_text()
        fn = source[source.index("async def update_heartbeat"):]
        fn = fn[:fn.index("\nclass FeedPersistenceHub")]
        self.assertIn("last_heartbeat_at", fn)
        self.assertIn("received", fn)


class ProviderDispersionTests(unittest.TestCase):
    def feed(self, provider_id, slot, age=2):
        return {"provider_id": provider_id, "connected": True,
                "integrity_blocked": False,
                "last_heartbeat_at": NOW - timedelta(seconds=age),
                "last_slot": slot}

    def test_dispersion_over_32_not_healthy(self):
        feeds = [self.feed("a", 1000), self.feed("b", 1033)]
        self.assertEqual(pair_slot_dispersion(feeds, ("a", "b")), 33)
        self.assertFalse(provider_pair_healthy(feeds, ("a", "b"), now=NOW))
        self.assertEqual(healthy_provider_ids(feeds, ("a", "b"), now=NOW),
                         ())

    def test_dispersion_at_32_and_age_bound(self):
        feeds = [self.feed("a", 1000), self.feed("b", 1032)]
        self.assertTrue(provider_pair_healthy(feeds, ("a", "b"), now=NOW))
        feeds[1] = self.feed("b", 1032, age=31)
        self.assertFalse(provider_pair_healthy(feeds, ("a", "b"), now=NOW))

    def test_missing_slot_fail_closed(self):
        feeds = [self.feed("a", 1000), self.feed("b", None)]
        self.assertIsNone(pair_slot_dispersion(feeds, ("a", "b")))
        self.assertFalse(provider_pair_healthy(feeds, ("a", "b"), now=NOW))


class DecisionEndpointSharedGateTests(unittest.IsolatedAsyncioTestCase):
    async def test_inside_75s_window_409_zero_fetch(self):
        from aiohttp import web
        from collector import api

        mint = "So11111111111111111111111111111111111111112"
        size = int(curve.QUOTE_SIZE_SOL * curve.LAMPORTS_PER_SOL)

        class _Request:
            match_info = {"mint": mint}
            query = {"size_lamports": str(size)}
            app = {api.POOL_KEY: object()}

            async def read(self):
                return b""

        api._curve_decision_quote_last_success.clear()
        with patch.object(api, "authenticate_internal_paper",
                          new=AsyncMock(return_value=None)), \
             patch.object(api, "_persisted_decision_quote",
                          new=AsyncMock(return_value=None)), \
             patch.object(api, "record_acceptance_event",
                          new=AsyncMock(return_value=None)) as acceptance, \
             patch.object(curve, "shared_quote_last_attempt_age_seconds",
                          new=AsyncMock(return_value=10.0)), \
             patch.object(curve, "observe_curve_mint",
                          new=AsyncMock(return_value="ok")) as observe:
            with self.assertRaises(web.HTTPConflict) as ctx:
                await api.internal_paper_curve_round_trip_quote(_Request())
        self.assertIn("quote_claim_held", ctx.exception.text)
        observe.assert_not_awaited()
        self.assertTrue(acceptance.await_args.kwargs["duplicate"])


class GraphFinalizationFetchTests(unittest.IsolatedAsyncioTestCase):
    async def test_only_missing_provider_spends_rpc(self):
        a = SimpleNamespace(provider_id="publicnode")
        b = SimpleNamespace(provider_id="solana-public")
        calls = []

        async def fake_fetch(session, provider, signature, slot=None,
                             caller=None):
            calls.append(provider.provider_id)
            return {"slot": slot}

        with patch.object(worker, "fetch_transaction",
                          side_effect=fake_fetch):
            result = await worker.fetch_transactions_from_providers(
                object(), a, {"publicnode": a, "solana-public": b},
                "sig-finalize-1",
                prehydrated={"publicnode": {"slot": 100}},
                slot=100, caller="hot_activity_decode",
                only_provider_ids={"solana-public"})
        self.assertEqual(calls, ["solana-public"])
        self.assertEqual({p.provider_id for p, _tx in result},
                         {"publicnode", "solana-public"})


if __name__ == "__main__":
    unittest.main()
