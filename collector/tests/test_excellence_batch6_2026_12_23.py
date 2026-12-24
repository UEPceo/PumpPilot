"""Batch 6 (2026-12-23): resilient discovery, cheap queue graph,
hot coincidence ledger, retention second wave, LIVE dry bridge.

Safety invariants under test: thresholds/gates unchanged, expiry
never empties the queue during a discovery outage, retention never
touches decoded/graph/launches/ledger, and the dry bridge cannot
sign or broadcast (no such import exists in the module).
"""
import asyncio
import inspect
import json
import unittest
from pathlib import Path

from collector import candidate_discovery as cd
from collector import live_dry_bridge as dry
from collector.derived_retention import (
    DERIVED_TABLES, delete_batch_sql, derived_retention_policy_from_env,
    inventory_sql,
)
from collector.hot_coincidence import (
    HotCoincidenceTracker, component_ledger, format_hot_coincidence,
)
from collector.migrate import (
    CONCURRENT_MULTI_INDEX_MIGRATIONS, concurrent_multi_index_names,
    split_concurrent_index_statements,
)

ROOT = Path(__file__).resolve().parents[2]
MIGRATIONS = ROOT / "collector" / "migrations"

COUNTS = {
    "awaiting": 2, "eligible_complete": 1, "quotable": 1,
    "mature_complete": 1, "quotable_mature": 1, "quotable_young": 0,
    "unknown_quotable": 0, "known_nonquotable": 0,
    "coverage_complete": 1, "known_irrecoverable": 0, "partial": 1,
    "partial_creator_slot_no_created_at": 0,
    "partial_missing_creator": 1, "partial_missing_slot": 1,
    "no_launch_row": 0, "candles_ge_35": 1, "candles_ge_35_complete": 1,
}


def _row(mint="Mint1111111111111111111111111111111111111"):
    return {
        "mint": mint, "last_seen": None, "last_slot": 10,
        "snapshot_id": 1, "price_usd": "0.01", "liquidity_usd": "1000",
        "market_data_age_ms": 1000, "dual_provider_flow_events": 10,
        "unique_buyers_5m": 25, "unique_sellers_5m": 2,
        "candles_1m_count": 40, "graph_edge_count": 3,
        "graph_connected_wallets": 2, "graph_event_count": 5,
        "graph_relation_types": 2, "graph_evidence_count": 4,
        "graph_latest_event_age_ms": 500,
        "launch_completeness": "complete",
        "checkpoint_completeness": "partial",
        "sell_quote_available": None, "sell_quote_age_ms": None,
        "sell_depth_to_position_ratio": None,
        "sell_price_impact_pct": None, "creator_sold_supply_pct": None,
        "related_wallet_sold_supply_pct": None, "top1_holder_pct": None,
        "top5_holder_pct": None, "top10_holder_pct": None,
    }


class _FakeTransaction:
    async def __aenter__(self):
        return None

    async def __aexit__(self, *exc):
        return False


class _DiscoveryConn:
    """Refresh succeeds; the new-mint scan can be forced to time out."""

    def __init__(self, *, fail_new=False):
        self.fail_new = fail_new
        self.fetch_scopes = []
        self.fetch_limits = {}
        self.upserts = []
        self.execute_sql = []

    async def fetch(self, sql, *args, timeout=None):
        scope = "refresh" if "discovery_scope:refresh" in sql else "new"
        self.fetch_scopes.append(scope)
        self.fetch_limits[scope] = args[2]
        if scope == "new" and self.fail_new:
            raise TimeoutError("heavy aggregate timeout")
        return [_row()] if scope == "refresh" else [_row("NewMint111111111111111111111111111111111")]

    async def executemany(self, sql, args):
        self.upserts.extend(args)

    async def execute(self, sql, *args, **kwargs):
        self.execute_sql.append(sql)
        return "UPDATE 0"

    async def fetchrow(self, sql, *args, **kwargs):
        return dict(COUNTS)

    async def fetchval(self, sql, *args):
        return 1

    def transaction(self):
        return _FakeTransaction()


class _Pool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        conn = self.conn

        class _Acquire:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *exc):
                return False

        return _Acquire()


class ResilientDiscoveryTests(unittest.TestCase):
    def setUp(self):
        cd._HOT_ELIGIBILITY_COUNTS_CACHE.clear()
        cd._LAST_HOT_ROUTE_AT = None
        cd._LAST_DISCOVERY_SUCCESS_AT = None
        cd._DISCOVERY_CONSECUTIVE_FAILURES = 0

    def tearDown(self):
        cd._HOT_ELIGIBILITY_COUNTS_CACHE.clear()
        cd._LAST_HOT_ROUTE_AT = None
        cd._LAST_DISCOVERY_SUCCESS_AT = None
        cd._DISCOVERY_CONSECUTIVE_FAILURES = 0

    def test_new_scan_timeout_keeps_hot_refresh_and_routes(self):
        # Criterion: heavy query forced to timeout, hot maintained,
        # funnel does not collapse (refresh committed + router ran).
        conn = _DiscoveryConn(fail_new=True)
        with self.assertRaises(cd.DiscoveryStageError) as ctx:
            asyncio.run(cd.discover_candidates(_Pool(conn)))
        self.assertEqual(ctx.exception.stage, "fetch_new")
        self.assertIn("fetch_refresh", ctx.exception.timings_ms)
        self.assertEqual(conn.fetch_scopes, ["refresh", "new"])
        self.assertEqual(len(conn.upserts), 1)  # refresh committed
        self.assertIn(cd.HOT_ROUTER_SQL, conn.execute_sql)
        self.assertIsNotNone(cd._LAST_DISCOVERY_SUCCESS_AT)

    def test_refresh_and_new_are_separate_scopes_with_limits(self):
        conn = _DiscoveryConn()
        total = asyncio.run(cd.discover_candidates(_Pool(conn), limit=100))
        self.assertEqual(total, 2)
        self.assertEqual(conn.fetch_scopes, ["refresh", "new"])
        self.assertEqual(conn.fetch_limits, {"refresh": 70, "new": 30})
        readiness = json.loads(conn.upserts[0][12])
        self.assertIn("as_of_ms", readiness["onchain_graph"])
        self.assertEqual(readiness["discovery_scope"], "refresh")
        self.assertFalse(readiness["discovery_degraded"])

    def test_degraded_scope_is_refresh_only_reduced_and_marked(self):
        conn = _DiscoveryConn(fail_new=True)
        total = asyncio.run(cd.discover_candidates(
            _Pool(conn), limit=100, degraded=True))
        self.assertEqual(total, 1)
        self.assertEqual(conn.fetch_scopes, ["refresh"])
        self.assertEqual(conn.fetch_limits["refresh"],
                         cd.DISCOVERY_DEGRADED_LIMIT)
        readiness = json.loads(conn.upserts[0][12])
        self.assertTrue(readiness["discovery_degraded"])
        # Absent evidence stays marked, never fabricated.
        self.assertIn("checkpoint_risk_sell_quote", readiness)
        self.assertTrue(cd.discovery_degraded(
            cd.DISCOVERY_DEGRADED_AFTER_FAILURES))
        self.assertFalse(cd.discovery_degraded(1))

    def test_expiry_suspended_while_discovery_unhealthy(self):
        conn = _DiscoveryConn()
        cd.note_discovery_success(now=1000.0)
        for _ in range(3):
            cd.note_discovery_failure()
        expired = asyncio.run(cd.expire_stale_candidates(conn, now=2000.0))
        self.assertEqual(expired, 0)
        self.assertEqual(conn.execute_sql, [])  # queue not emptied

    def test_expiry_never_touches_active_hot_lease(self):
        conn = _DiscoveryConn()
        asyncio.run(cd.expire_stale_candidates(conn))
        sql = conn.execute_sql[0]
        self.assertIn("candidate_state='awaiting_engine_input'", sql)
        self.assertIn("hot_since_at", sql)

    def test_loop_logs_stage_and_degraded_next(self):
        source = inspect.getsource(cd.discovery_loop)
        self.assertIn("stage=%s", source)
        self.assertIn("degraded_next=%s", source)
        self.assertIn("discovery_degraded(failures)", source)


class CheapQueueGraphTests(unittest.TestCase):
    def test_queue_reads_persisted_graph_with_explicit_age(self):
        from collector.api import internal_candidate_queue
        source = inspect.getsource(internal_candidate_queue)
        self.assertNotIn("FROM wallet_graph_edges", source)
        self.assertIn("persisted_discovery_snapshot", source)
        self.assertIn("'age_ms'", source)
        self.assertIn("'stale'", source)
        self.assertIn("unknown_legacy_row", source)


class HotCoincidenceTests(unittest.TestCase):
    def test_ledger_names_stale_missing_and_producer(self):
        components = {
            "token_snapshot": {"status": "partial",
                               "observed_at_ms": 1_000_000},
            "token_control_and_ownership_risk": {
                "status": "missing", "observed_at_ms": None,
                "missing_reason": "no_holder_sample"},
        }
        ledger = component_ledger(components, generated_at_ms=1_200_000)
        snap = ledger["token_snapshot"]
        self.assertTrue(snap["stale"])
        self.assertEqual(snap["producer"], "market_observer")
        self.assertEqual(snap["overdue_ms"], 80_000)
        risk = ledger["token_control_and_ownership_risk"]
        self.assertTrue(risk["missing"])
        self.assertEqual(risk["producer"], "token_risk")
        line = format_hot_coincidence(
            "Mint11111111", ledger, blockers=["token_snapshot"],
            recoveries=[])
        self.assertIn("hot_coincidence", line)
        self.assertIn("token_risk:no_holder_sample", line)

    def test_tracker_measures_due_to_fresh_latency(self):
        tracker = HotCoincidenceTracker()
        stale = component_ledger(
            {"ohlcv_history": {"status": "partial",
                               "observed_at_ms": 0 + 1}},
            generated_at_ms=400_000)
        self.assertEqual(tracker.observe(
            "MintA", stale, generated_at_ms=400_000), [])
        fresh = component_ledger(
            {"ohlcv_history": {"status": "available",
                               "observed_at_ms": 460_000}},
            generated_at_ms=460_000)
        recoveries = tracker.observe(
            "MintA", fresh, generated_at_ms=460_000)
        self.assertEqual(len(recoveries), 1)
        self.assertEqual(recoveries[0]["producer"], "gecko_ohlcv")
        self.assertEqual(recoveries[0]["basis"], "due_at")
        self.assertEqual(recoveries[0]["due_to_fresh_ms"],
                         460_000 - (1 + 300_000))


class RetentionSecondWaveTests(unittest.TestCase):
    EXPECTED = {
        "collector_holder_sample_observations": 720,
        "collector_mint_authority_observations": 720,
        "collector_venue_vault_observations": 720,
        "pumpfun_read_observations": 336,
        "collector_jito_tip_floor_observations": 720,
        "collector_capital_flow_events": 336,
        "collector_capital_flow_windows": 336,
        "launch_checkpoints": 720,
        "collector_mint_slot_coverage": 720,
        "paper_candidate_queue": 168,
        "collector_runtime_trade_event_journal": 168,
        "collector_pump_trade_events": 336,
    }

    def test_second_wave_windows_and_floors(self):
        policy = derived_retention_policy_from_env({})
        for name, hours in self.EXPECTED.items():
            self.assertEqual(policy.windows_hours[name], hours, name)
        for env_var in ("COLLECTOR_MINT_EVIDENCE_RETENTION_HOURS",
                        "COLLECTOR_CAPITAL_FLOW_RETENTION_HOURS",
                        "COLLECTOR_TRADE_JOURNAL_RETENTION_HOURS",
                        "COLLECTOR_PUMP_TRADE_RETENTION_HOURS"):
            with self.assertRaises(RuntimeError, msg=env_var):
                derived_retention_policy_from_env({env_var: "24"})

    def test_guards_protect_queue_cursor_and_intents(self):
        by_name = {t.name: t for t in DERIVED_TABLES}
        for name in ("collector_holder_sample_observations",
                     "collector_mint_authority_observations",
                     "collector_venue_vault_observations",
                     "launch_checkpoints",
                     "collector_mint_slot_coverage"):
            self.assertIn("paper_candidate_queue",
                          delete_batch_sql(by_name[name]), name)
        journal = delete_batch_sql(
            by_name["collector_runtime_trade_event_journal"])
        self.assertIn("candidate.slot <= ref.last_slot", journal)
        queue = delete_batch_sql(by_name["paper_candidate_queue"])
        self.assertIn("candidate.candidate_state = 'expired'", queue)
        self.assertIn("paper_localnet_candidate_intents", queue)

    def test_never_prunes_decoded_graph_launches_or_ledger(self):
        names = {t.name for t in DERIVED_TABLES}
        for protected in ("collector_decoded_events",
                          "collector_decoded_event_sources",
                          "wallet_graph_edges", "wallet_graph_evidence",
                          "collector_wallet_funding_links",
                          "token_launches", "paper_positions",
                          "paper_fills", "paper_decisions",
                          "live_executions", "live_closed_trade_outcomes"):
            self.assertNotIn(protected, names)

    def test_inventory_sql_is_size_and_oldest_age(self):
        for table in DERIVED_TABLES:
            sql = inventory_sql(table)
            self.assertIn("pg_total_relation_size", sql)
            self.assertIn("oldest_age_hours", sql)
            self.assertIn(table.age_column, sql)

    def test_migration_148_indexes_match_registry(self):
        name = "148_retention_second_wave_age_indexes.sql"
        sql = (MIGRATIONS / name).read_text()
        registered = concurrent_multi_index_names(name)
        self.assertEqual(
            registered, CONCURRENT_MULTI_INDEX_MIGRATIONS[name])
        statements = split_concurrent_index_statements(sql)
        self.assertEqual(len(statements), len(registered))
        for index_name in registered:
            self.assertIn(
                f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {index_name}",
                sql)
        with self.assertRaises(RuntimeError):
            split_concurrent_index_statements("DROP TABLE x;")

    def test_backup_excludes_second_wave_keeps_journal_and_queue(self):
        script = (ROOT / "deployment" / "apply_vps_update.sh").read_text()
        for table in self.EXPECTED:
            if table in ("paper_candidate_queue",
                         "collector_runtime_trade_event_journal"):
                self.assertNotIn(f"--exclude-table-data={table}", script)
            else:
                self.assertIn(f"--exclude-table-data={table}", script)
        docs = (ROOT / "docs" / "DATA_RETENTION.md").read_text()
        self.assertIn("Batch 6", docs)
        self.assertIn("COLLECTOR_MINT_EVIDENCE_RETENTION_HOURS", docs)


def _decision(leg="buy"):
    decision = {
        "decision_id": "decision-1", "decided_at_ms": 1_000_000,
        "idempotency_key": "dry-bridge-test-key-0001",
        "account_id": "12345678-1234-5678-1234-567812345678",
        "wallet": "Wallet111111111111111111111111111111111",
        "venue": "pumpswap", "leg": leg,
        "pool": "Pool1111111111111111111111111111111111111",
        "input_mint": "So11111111111111111111111111111111111111112",
        "output_mint": "Mint1111111111111111111111111111111111111",
        "input_amount_raw": "30000000", "minimum_output_raw": "1000",
        "unsigned_plan": {"route": "unsigned", "amount": 30000000},
    }
    if leg == "sell":
        decision["closes_execution_id"] = \
            "87654321-4321-8765-4321-876543218765"
        decision["input_mint"], decision["output_mint"] = \
            decision["output_mint"], decision["input_mint"]
    return decision


class _DryConn:
    def __init__(self):
        self.touched = False

    def transaction(self):
        self.touched = True
        return _FakeTransaction()


class LiveDryBridgeTests(unittest.TestCase):
    def setUp(self):
        self.reserved = []
        self.transitions = []
        self._orig_reserve = dry.reserve_execution_with_event
        self._orig_transition = dry.transition_execution_with_event

        async def fake_reserve(conn, request, *, provider):
            self.reserved.append(request)
            return {"execution_id": request["execution_id"],
                    "status": "planned", "idempotent_replay": False}

        async def fake_transition(conn, execution_id, expected, nxt,
                                  **kwargs):
            self.transitions.append((expected, nxt, kwargs))
            return nxt

        dry.reserve_execution_with_event = fake_reserve
        dry.transition_execution_with_event = fake_transition

    def tearDown(self):
        dry.reserve_execution_with_event = self._orig_reserve
        dry.transition_execution_with_event = self._orig_transition

    def test_flag_off_by_default_touches_nothing(self):
        conn = _DryConn()
        result = asyncio.run(dry.run_dry_bridge(conn, _decision(),
                                                environ={}))
        self.assertEqual(result["status"], "disabled")
        self.assertFalse(conn.touched)
        self.assertEqual(self.reserved, [])

    def test_decision_reserve_gates_terminal_stop_no_signing(self):
        async def passing(name):
            async def gate(conn, request):
                return {"gate": name, "passed": True, "reason": "ok"}
            return gate

        async def run():
            return await dry.run_dry_bridge(
                _DryConn(), _decision(),
                environ={dry.DRY_BRIDGE_FLAG: "true"},
                kill_switch_gate=await passing("kill_switch"),
                risk_gate=await passing("live_risk"),
                preflight_gate=await passing("preflight"),
                now_ms=lambda: 1_000_250)

        result = asyncio.run(run())
        self.assertEqual(result["status"], "dry_terminal")
        self.assertTrue(result["gates_passed"])
        self.assertEqual(result["decision_to_intent_ms"], 250)
        self.assertFalse(result["signing_performed"])
        self.assertFalse(result["broadcast_performed"])
        seal = self.reserved[0]["request_evidence"]
        self.assertTrue(seal["dry_run"])
        self.assertEqual(seal["bridge"], dry.DRY_BRIDGE_VERSION)
        expected, nxt, kwargs = self.transitions[0]
        self.assertEqual((expected, nxt), ("planned", "failed"))
        self.assertEqual(kwargs["failure_code"],
                         dry.DRY_TERMINAL_FAILURE_CODE)
        self.assertEqual(kwargs["event_type"], "gate_passed")

    def test_kill_switch_denial_still_terminal_and_named(self):
        async def engaged(conn, request):
            return {"gate": "kill_switch", "passed": False,
                    "reason": "live_gate_kill_switch_engaged"}

        result = asyncio.run(dry.run_dry_bridge(
            _DryConn(), _decision(leg="sell"),
            environ={dry.DRY_BRIDGE_FLAG: "1"},
            kill_switch_gate=engaged, now_ms=lambda: 1_000_100))
        self.assertFalse(result["gates_passed"])
        self.assertEqual(result["denial_reason"],
                         "live_gate_kill_switch_engaged")
        # Exit intent was durable (reserved) before any gate/quote.
        self.assertEqual(self.reserved[0]["leg"], "sell")
        self.assertEqual(self.transitions[0][2]["event_type"],
                         "gate_denied")

    def test_terminal_replay_is_idempotent(self):
        async def fake_reserve(conn, request, *, provider):
            return {"execution_id": request["execution_id"],
                    "status": "failed", "idempotent_replay": True}

        dry.reserve_execution_with_event = fake_reserve
        result = asyncio.run(dry.run_dry_bridge(
            _DryConn(), _decision(),
            environ={dry.DRY_BRIDGE_FLAG: "true"},
            now_ms=lambda: 1_000_100))
        self.assertEqual(result["status"], "dry_terminal")
        self.assertTrue(result["idempotent_replay"])
        self.assertEqual(self.transitions, [])

    def test_default_preflight_fails_closed(self):
        verdict = asyncio.run(dry._preflight_not_configured(None, {}))
        self.assertFalse(verdict["passed"])

    def test_recovery_retires_planned_reports_unknown_no_rebroadcast(self):
        class Conn:
            async def fetch(self, sql, *args):
                assert "dry_run" in sql
                return [
                    {"execution_id":
                     "12345678-1234-5678-1234-567812345678",
                     "status": "planned", "leg": "sell"},
                    {"execution_id":
                     "87654321-4321-8765-4321-876543218765",
                     "status": "unknown", "leg": "sell"},
                ]

        result = asyncio.run(dry.recover_dry_intents(Conn()))
        self.assertEqual(len(result["recovered_planned"]), 1)
        self.assertEqual(len(result["unknown"]), 1)
        self.assertFalse(result["broadcast_performed"])
        self.assertEqual(self.transitions[0][2]["failure_code"],
                         dry.DRY_RECOVERY_FAILURE_CODE)

    def test_dry_route_builds_no_signer_or_broadcast(self):
        source = Path(dry.__file__).read_text()
        imports = [line for line in source.splitlines()
                   if line.startswith(("import ", "from "))]
        joined = "\n".join(imports).lower()
        for forbidden in ("turnkey", "signer", "jito", "sender",
                          "live_execution import", "aiohttp", "rpc"):
            self.assertNotIn(forbidden, joined)
        self.assertNotIn("send_transaction", source)
        self.assertNotIn("sign_transaction", source)
        compose = (ROOT / "deployment" / "docker-compose.yml").read_text()
        self.assertNotIn("live_dry_bridge", compose)
        self.assertNotIn(dry.DRY_BRIDGE_FLAG, compose)


if __name__ == "__main__":
    unittest.main()
