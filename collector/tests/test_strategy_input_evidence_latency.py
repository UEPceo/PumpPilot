"""Latency guards for the per-mint strategy-input evidence envelope.

On 2026-12-16 the envelope blew its 15 s client budget per mint (candidate
prefetch 77 s for 20 mints, entry_authorized=false, zero calibration
trades): decoded-event signature probes had no index, the latest-checkpoint
and latest-observation reads scanned per-mint history, and several
dual-provider counts used COUNT(DISTINCT ...) over ANY(...) instead of the
bounded per-provider EXISTS probes proven in the calibration fix (#574).
These tests pin the query shapes and the concurrent-index registrations so
the slow forms cannot silently return.
"""
from pathlib import Path

from collector.migrate import CONCURRENT_INDEX_MIGRATIONS, concurrent_index_name

ROOT = Path(__file__).resolve().parents[1]
API = (ROOT / "api.py").read_text(encoding="utf-8")
EVIDENCE = (ROOT / "strategy_evidence.py").read_text(encoding="utf-8")
RUNTIME = (ROOT.parent / "engine" / "src" / "bin" / "paper_runtime_daemon.rs").read_text(encoding="utf-8")

EXPECTED_INDEXES = {
    "088_decoded_events_signature_index.sql": "idx_decoded_events_signature_event",
    "089_launch_checkpoints_mint_index.sql": "idx_launch_checkpoints_mint_captured",
    "090_mint_authority_provider_latest_index.sql": "idx_mint_authority_mint_provider_latest",
    "091_holder_sample_provider_latest_index.sql": "idx_holder_sample_mint_provider_latest",
    "092_balance_deltas_mint_time_index.sql": "idx_balance_deltas_mint_observed",
    "093_graph_evidence_edge_provider_index.sql": "idx_wallet_graph_evidence_edge_provider",
}


def test_evidence_indexes_registered_concurrent() -> None:
    for migration, index_name in EXPECTED_INDEXES.items():
        assert (ROOT / "migrations" / migration).exists(), migration
        assert CONCURRENT_INDEX_MIGRATIONS[migration] == index_name
        assert concurrent_index_name(migration) == index_name
        sql = (ROOT / "migrations" / migration).read_text(encoding="utf-8")
        assert "CREATE INDEX CONCURRENTLY IF NOT EXISTS" in sql
        assert index_name in sql


def test_market_snapshot_read_is_two_bounded_branches() -> None:
    # The boolean-expression ORDER BY sorted every snapshot of the mint.
    assert "WITH fresh AS" in API
    assert "observed_at >= now()-interval '75 seconds'" in API
    assert ") DESC, observed_at DESC,snapshot_id DESC LIMIT 1" not in API


def test_candles_best_pair_avoids_window_function() -> None:
    handler = API.split("async def _internal_strategy_input_evidence_uncached", 1)[1]
    handler = handler.split("\nasync def ", 1)[0]
    assert "row_number() OVER (PARTITION BY pair_address" not in handler
    # Pair selection is the shared sticky SQL (gecko_ohlcv), so the
    # envelope reads the pair the OHLCV claim polls.
    assert 'sticky_best_pair_sql("$1")' in handler
    gecko = (ROOT / "gecko_ohlcv.py").read_text(encoding="utf-8")
    assert "SELECT DISTINCT ON (pair_address)" in gecko
    assert "sticky.candle_count>0" in gecko


def test_latest_observations_are_lateral_probes() -> None:
    # DISTINCT ON over (mint, provider) scanned all observations of the mint.
    handler = API.split("async def _internal_strategy_input_evidence_uncached", 1)[1]
    handler = handler.split("\nasync def ", 1)[0]
    assert "SELECT DISTINCT ON (provider_id)" not in handler
    assert handler.count("JOIN LATERAL") >= 2
    assert "provider_id=wanted.provider_id" in API


def test_dual_provider_counts_are_exists_probes() -> None:
    # launch_flow in api.py plus first-block/flows in strategy_evidence.py.
    assert "COUNT(DISTINCT provider_id)\n                      FROM collector_decoded_event_sources" not in API
    assert "COUNT(DISTINCT s.provider_id)" not in EVIDENCE
    assert "($3::text[])[1]" in API and "($3::text[])[2]" in API
    assert EVIDENCE.count("($4::text[])[1]") == 2
    assert EVIDENCE.count("($4::text[])[2]") == 2


def test_prior_supplies_distinct_bounded() -> None:
    assert "SELECT DISTINCT mint, provider_id, supply_raw::text" in EVIDENCE


def test_db_load_indexes_registered_concurrent() -> None:
    # 2026-12-16 evening: retention delete:expired timed out >60 s per cycle
    # (no index for decode_status='expired' by last_decode_attempt_at) and
    # account-scoped decision reads seq-scanned paper_decisions.
    expected = {
        "094_raw_expired_attempt_index.sql": "idx_collector_raw_expired_attempt",
        "095_paper_decisions_account_time_index.sql": "idx_paper_decisions_account_observed",
    }
    for migration, index_name in expected.items():
        assert (ROOT / "migrations" / migration).exists(), migration
        assert CONCURRENT_INDEX_MIGRATIONS[migration] == index_name
        sql = (ROOT / "migrations" / migration).read_text(encoding="utf-8")
        assert "CREATE INDEX CONCURRENTLY IF NOT EXISTS" in sql
        assert index_name in sql
    expired_sql = (ROOT / "migrations" / "094_raw_expired_attempt_index.sql").read_text(encoding="utf-8")
    assert "last_decode_attempt_at" in expired_sql
    assert "decode_status = 'expired'" in expired_sql


def test_cohort_rows_cached_per_account() -> None:
    # Identical closed-trade cohort for all 20 candidates of a cycle: one
    # read per account per TTL, failures never cached (fetch before store).
    assert "_COHORT_CACHE_TTL_SECONDS = 60.0" in API
    assert "lambda conn: _fetch_cohort_rows(conn, requested_account_id)" in API
    helper = API.split("async def _fetch_cohort_rows", 1)[1].split("\nasync def ", 1)[0]
    assert helper.index("await conn.fetch") < helper.index("_cohort_cache[account_id] =")


def test_evidence_handler_parallel_bounded_and_timed() -> None:
    # 2026-12-16 evening: ~25 sequential reads on one connection blew the
    # 15 s client budget per mint under DB load (prefetch ~76 s/cycle)
    # although no single query averaged over 500 ms. Sections now run
    # concurrently under a global slot cap reserving pool headroom.
    assert "EVIDENCE_DB_SLOTS = 8" in API
    assert "app[EVIDENCE_DB_SLOTS_KEY] = asyncio.Semaphore(EVIDENCE_DB_SLOTS)" in API
    handler = API.split("async def _internal_strategy_input_evidence_uncached", 1)[1]
    handler = handler.split("\nasync def ", 1)[0]
    assert handler.count("asyncio.gather(") >= 2
    assert "_evidence_section(pool, slots, timings," in handler
    assert "pool=pool, db_slots=slots, timings=timings" in handler
    assert "strategy_input_evidence_slow" in handler
    assert "EVIDENCE_SLOW_LOG_MS" in handler
    # 2026-12-16/17 root cause: the sell-depth ladder (five paced Jupiter
    # requests, serialized globally) was awaited unbounded after the slow
    # log and outside timings, so envelopes queued behind each other's
    # ladders and degraded on the daemon's 15 s client timeout invisibly.
    # The wait is now budgeted from the envelope start, timed as its own
    # section, and the slow log sits after it with pending sections.
    assert 'timings["auth"]' in handler
    assert 'timings["sell_depth"]' in handler
    assert "EVIDENCE_ENVELOPE_BUDGET_SECONDS" in handler
    assert "wait_seconds=wait_seconds" in handler
    # 2026-12-17: waiting the full budget per batch kept prefetch ~65 s;
    # the ladder wait is capped short and background interest (FIFO =
    # candidate score order) populates the cache for later cycles.
    assert "LADDER_WAIT_CAP_SECONDS" in handler
    sell_depth = (ROOT / "sell_depth.py").read_text(encoding="utf-8")
    assert "LADDER_WAIT_CAP_SECONDS = 2.0" in sell_depth
    assert "MAX_PENDING_INTEREST" in sell_depth
    assert "sell_depth_ladder_stats" in sell_depth
    assert handler.index("quote_sell_depth_ladder") < handler.index(
        "strategy_input_evidence_slow"
    )
    assert "pending=%s" in handler
    # account validation fails fast, before the heavy sections
    assert handler.index("requested_account_id = uuid.UUID") < handler.index("_sec_launch")
    assert "asyncio.gather(" in EVIDENCE
    assert "_priors_group(), _first_block_group(), _window_group(), _flows_group()," in EVIDENCE


def test_calibration_counts_parallel_with_pool() -> None:
    calibration = (ROOT / "calibration_status.py").read_text(encoding="utf-8")
    assert "asyncio.gather(" in calibration
    assert "pool=pool" in API
    assert "COUNT_TIMEOUT_SECONDS = 3" in calibration


def test_fetch_rows_bounded_concurrency_and_equivalence() -> None:
    import asyncio
    import time
    from datetime import datetime, timedelta, timezone

    from collector.strategy_evidence import fetch_strategy_evidence_rows

    class FakeConn:
        def __init__(self, pool):
            self.pool = pool

        async def _respond(self, query):
            self.pool.active += 1
            self.pool.peak = max(self.pool.peak, self.pool.active)
            try:
                await asyncio.sleep(0.05)
            finally:
                self.pool.active -= 1
            if "prior_count" in query:
                return {"prior_count": 0}
            if "complete_count" in query:
                return {"complete_count": 0, "other_count": 0}
            if "liquidity_quote::text AS liquidity_quote" in query:
                return None
            return []

        async def fetchrow(self, query, *args):
            return await self._respond(query)

        async def fetch(self, query, *args):
            return await self._respond(query)

    class FakePool:
        def __init__(self):
            self.active = 0
            self.peak = 0

        def acquire(self):
            pool = self

            class _Ctx:
                async def __aenter__(self):
                    return FakeConn(pool)

                async def __aexit__(self, *exc):
                    return False

            return _Ctx()

    now = datetime.now(timezone.utc)
    pool = FakePool()
    timings: dict = {}
    started = time.monotonic()
    fetched = asyncio.run(fetch_strategy_evidence_rows(
        mint="mint", creator="creator", created_at=now - timedelta(minutes=10),
        created_slot=100, provider_ids=["a", "b"], holder_owners=["h1"],
        pair_address="pair", quote_mint="So11111111111111111111111111111111111111112",
        now=now, pool=pool, db_slots=asyncio.Semaphore(3), timings=timings,
    ))
    elapsed = time.monotonic() - started
    assert fetched["prior_count"] == 0
    assert fetched["funding_query_ok"] is True
    assert fetched["first_block_truncated"] is False
    # 9 reads x 50 ms sequential would be 450 ms; bounded parallel is faster
    # and never exceeds the slot cap.
    assert pool.peak <= 3
    assert pool.peak >= 2
    assert elapsed < 0.40
    assert timings["prior_count"] >= 40
    assert "evidence_rows" not in timings  # handler-level timing, not row fetch


def test_candles_section_is_bounded_index_probes() -> None:
    # Candles bounded-probe guard. 2026-12-16 slow-section log: candles=4440 ms of total_ms=4509, most
    # mints past the 15 s budget. DISTINCT ON over the mint's whole snapshot
    # history (067 is pair-led, no skip scan) plus a mint-led candle scan
    # heap-fetching interleaved pairs. Now: materialised 30-minute slice
    # (099 partial covering) and a pair-led covering probe (100).
    expected = {
        "099_market_snapshots_recent_pair_index.sql": "idx_market_snapshots_recent_pair",
        "100_ohlcv_candles_pair_covering_index.sql": "idx_ohlcv_candles_pair_covering",
    }
    for migration, index_name in expected.items():
        assert (ROOT / "migrations" / migration).exists(), migration
        assert CONCURRENT_INDEX_MIGRATIONS[migration] == index_name
        sql = (ROOT / "migrations" / migration).read_text(encoding="utf-8")
        assert "CREATE INDEX CONCURRENTLY IF NOT EXISTS" in sql
        assert index_name in sql
    recent_sql = (ROOT / "migrations" / "099_market_snapshots_recent_pair_index.sql").read_text(encoding="utf-8")
    assert "(token_mint, observed_at DESC)" in recent_sql
    assert "INCLUDE (pair_address, liquidity_usd)" in recent_sql
    assert "WHERE target_is_base = TRUE AND price_usd > 0 AND liquidity_usd > 0" in recent_sql
    candles_sql = (ROOT / "migrations" / "100_ohlcv_candles_pair_covering_index.sql").read_text(encoding="utf-8")
    assert "(pair_address, timeframe_seconds, candle_opened_at DESC)" in candles_sql
    assert "INCLUDE (token_mint, open_usd, high_usd, low_usd, close_usd, volume_usd," in candles_sql

    handler = API.split("async def _internal_strategy_input_evidence_uncached", 1)[1]
    handler = handler.split("\nasync def ", 1)[0]
    # Shared sticky-pair SQL: materialised 30-minute slice lives in
    # gecko_ohlcv.sticky_best_pair_sql, used as a scalar subquery so
    # the candle probe stays pair-led on the covering index.
    assert 'c.pair_address=({sticky_best_pair_sql("$1")})' in handler
    assert "JOIN best_pair b ON b.pair_address=c.pair_address" not in handler
    assert "c.candle_opened_at <= now()-interval '60 seconds'" in handler
    gecko = (ROOT / "gecko_ohlcv.py").read_text(encoding="utf-8")
    assert "WITH recent AS MATERIALIZED" in gecko
    # The standalone OHLCV endpoint shares the same sticky selection.
    endpoint = API.split("async def internal_ohlcv_candles", 1)[1]
    endpoint = endpoint.split("\nasync def ", 1)[0]
    assert 'sticky_best_pair_sql("$1")' in endpoint
    assert "row_number() OVER (PARTITION BY s.pair_address" not in endpoint


def test_account_risk_cached_and_coalesced_per_account() -> None:
    # Second-slowest section (186 ms): recovery re-read every position,
    # fill and order key per mint although it is identical per account in
    # a cycle. Coalesce concurrent reads, cache 30 s, never cache failure;
    # record_entry re-checks live account state at the ledger.
    import asyncio
    import uuid

    import collector.api as api

    calls = 0

    async def fake_recover(pool, account_id):
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.02)
        return {
            "account": {
                "account_id": str(account_id), "account_mode": "research",
                "paused": False, "entries_frozen": False,
                "max_single_position_fraction": "0.1",
                "max_aggregate_exposure_fraction": "0.1",
            },
            "risk": {
                "equity_realized_only_sol": "10",
                "daily_realized_pnl_24h_sol": "0",
                "risk_fraction": "0.001", "stop_distance_fraction": "0.1",
                "open_cost_basis_exposure_sol": "0",
            },
            "reconciliation": {}, "source": "test",
        }

    async def run():
        account_id = uuid.uuid4()
        results = await asyncio.gather(*(
            api._account_risk_snapshot(None, account_id) for _ in range(20)
        ))
        assert all(data is not None for data, _ in results)
        again = await api._account_risk_snapshot(None, account_id)
        assert again[0] is not None
        return account_id

    original = api.recover_account_snapshot
    api.recover_account_snapshot = fake_recover
    try:
        account_id = asyncio.run(run())
    finally:
        api.recover_account_snapshot = original
        api._account_risk_cache.pop(account_id, None)
        api._account_risk_inflight.pop(account_id, None)
    assert calls == 1


def test_ohlcv_provenance_is_newest_fetch_with_per_row_bounds() -> None:
    # observed_at_ms is when the candle set was last observed (newest
    # fetch), not the oldest fetch in the window; the per-row bounds that
    # keep stale rows fail-closed stay in place (every fetch <=900 s,
    # newest opened_at <=240 s; the Rust decoder also rejects >900 s).
    assert "max(int(row[\"fetched_at\"].timestamp() * 1000) for row in ordered_candles)" in API
    assert "min(int(row[\"fetched_at\"].timestamp() * 1000) for row in ordered_candles)" not in API
    assert "0 <= (now - row[\"fetched_at\"]).total_seconds() <= 900" in API
    assert "0 <= (now - ordered_candles[-1][\"candle_opened_at\"]).total_seconds() <= 240" in API



def test_strategy_input_envelope_exposes_bounded_signature_trace_and_clock_domains() -> None:
    handler = API.split("async def _internal_strategy_input_evidence_uncached", 1)[1]
    handler = handler.split("\nasync def ", 1)[0]
    assert 'trace_id = uuid.uuid4().hex' in handler
    assert '"trace_clock_domain": "collector_process_monotonic_for_durations_utc_wall_for_timestamps"' in handler
    assert '"server_duration_ms": evidence_total_ms' in handler
    assert '"server_timings_ms": timings' in handler
    assert '"event_trace": event_trace' in handler
    assert 'LIMIT 12' in handler
    assert 'collector_decoded_event_sources' in handler
    assert 'collector_event_balance_deltas' in handler
    assert 'd.direction_consistent=TRUE' in handler
    assert 'collector_raw_notifications' in handler
    assert "'collector_received_at_ms'" in handler
    assert "'transaction_fetched_at_ms'" in handler
    assert 'COUNT(DISTINCT source.provider_id)=cardinality($2::text[])' in API


def test_strategy_input_trace_declares_verified_clock_domains() -> None:
    handler = API.split("async def _internal_strategy_input_evidence_uncached", 1)[1]
    handler = handler.split("\nasync def ", 1)[0]
    assert 'time.monotonic()' in handler
    assert 'request_received_at_ms = int(datetime.now(timezone.utc).timestamp() * 1000)' in handler
    assert 'generated_at_ms = int(datetime.now(timezone.utc).timestamp() * 1000)' in handler
    assert 'trace_clock_domain' in handler
    assert '"trace_timestamp_clock_domains"' in handler
    assert '"transaction_fetched_at_ms": "postgres_utc_wall"' in handler
    assert '"monotonic_clock_host_boot_id": API_HOST_BOOT_ID' in handler
    assert '"monotonic_clock_time_namespace_id": API_TIME_NAMESPACE_ID' in handler
    assert '"request_received_monotonic_ns": request_received_monotonic_ns' in handler
    assert '"stream_received_monotonic_ns": "collector_linux_clock_monotonic"' in handler
    assert '"time_namespace_id": "linux_time_namespace_id"' in handler
    assert '"collector_received_at_ms": "collector_host_utc_wall"' in handler
    assert 'strategy_input_trace trace_id=%s' in handler



def test_signature_trace_includes_per_notification_pipeline_spans() -> None:
    migration = ROOT / "migrations" / "138_yellowstone_per_signature_pipeline_timing.sql"
    assert migration.exists()
    sql = migration.read_text(encoding="utf-8")
    for column in (
        "yellowstone_raw_persist_batch_us",
        "yellowstone_raw_persist_batch_size",
        "yellowstone_slot_offset",
        "yellowstone_stream_received_monotonic_ns",
        "yellowstone_host_boot_id",
        "yellowstone_time_namespace_id",
        "yellowstone_queue_dispatch_us",
        "yellowstone_queue_wait_us",
        "yellowstone_decode_semaphore_wait_us",
        "yellowstone_pre_hydration_setup_us",
        "yellowstone_hydration_us",
        "yellowstone_decode_persist_us",
        "yellowstone_decode_started_at",
        "yellowstone_decode_completed_at",
    ):
        assert column in sql
        assert column in API
    assert '"event_trace_digest": event_trace_digest' in API
    assert "'slot_offset_max'" in API
    assert "'stream_received_monotonic_ns'" in API
    assert "'time_namespace_id'" in API
    assert "'decode_attempts_max'" in API
    assert '"event_indices": _json_value(row["event_indices"])' in API
    assert '"program_ids": _json_value(row["program_ids"])' in API
    assert "'queue_wait_us_max'" in API
    assert "'decode_semaphore_wait_us_max'" in API
    assert "'pre_hydration_setup_us_max'" in API
    assert "'decode_attempt_db_elapsed_ms_max'" in API
    assert "'hydration_us_max'" in API
    assert "'decode_persist_us_max'" in API


def test_launch_slot_coverage_is_part_of_strategy_evidence_contract() -> None:
    evidence = (ROOT / "strategy_evidence.py").read_text(encoding="utf-8")
    assert "'global'::text AS coverage_scope" in evidence
    assert "'mint'::text AS coverage_scope" in evidence
    assert "def build_launch_slot_coverage(" in evidence
    assert '"missing_row"' in evidence
    assert '"unavailable_no_created_slot"' in evidence
    assert '"launch_slot_coverage": launch_slot_coverage' in API
    assert 'collector_launch_slot_coverage_json = json_raw_value(' in RUNTIME
    assert '"launch_slot_coverage"' in RUNTIME


def test_ladder_prewarm_intention_and_source_lag_recalculated() -> None:
    handler = API.split("async def _internal_strategy_input_evidence_uncached", 1)[1]
    handler = handler.split("\nasync def ", 1)[0]
    # Prewarm intention: hot + Jupiter-admissible registers ladder
    # interest with wait_seconds=0 right after phase 1, before
    # phase 2; the bounded-wait sell-depth call joins the same
    # fetch/cache (no extra Jupiter turns).
    assert '"hot_candidate"' in handler
    assert "sell_depth_prewarm" in handler
    assert "wait_seconds=0" in handler
    assert handler.index("wait_seconds=0") < handler.index("# Phase 2")
    assert handler.index("wait_seconds=0") < handler.index("wait_seconds=wait_seconds")
    # One admissibility definition for prewarm and venue selection.
    assert handler.count("_jupiter_quote_admissible(") == 2
    # source_lag_ms recalculated at envelope generation, before
    # canonicalisation/digest, not at component-build time.
    assert '_snapshot_data["source_lag_ms"] = _source_lag_ms' in handler
    assert handler.index("generated_at_ms = int(datetime.now") < handler.index(
        "canonical_components = _json_value(components)")
    assert handler.index('_snapshot_data["source_lag_ms"]') < handler.index(
        "canonical_components = _json_value(components)")


def test_jupiter_quote_admissible_matches_entry_bars() -> None:
    from datetime import datetime, timedelta, timezone

    import collector.api as api

    now = datetime.now(timezone.utc)
    quote = {
        "observed_at": now - timedelta(seconds=5),
        "network_fees_complete": True,
        "transfer_fee_complete": True,
        "buy_out_amount_raw": "1000000",
        "sell_out_amount_raw": "99000000",
        "quote_size_lamports": 100_000_000,
        "network_fee_total_lamports": 60_000,
        "buy_network_fees": {"signature_fee_lamports": 5000,
                             "priority_fee_lamports": 25000},
        "sell_network_fees": {"signature_fee_lamports": 5000,
                              "priority_fee_lamports": 25000},
        "buy_price_impact_pct": "0.5",
        "sell_price_impact_pct": "0.5",
    }
    admissible, age_ms = api._jupiter_quote_admissible(quote, now)
    assert admissible is True and 4_000 <= age_ms <= 6_000
    # Inadmissible variants never prewarm / never select Jupiter:
    # stale, impact over the bar, fees incomplete, missing quote.
    assert api._jupiter_quote_admissible(
        {**quote, "observed_at": now - timedelta(seconds=121)}, now)[0] is False
    assert api._jupiter_quote_admissible(
        {**quote, "sell_price_impact_pct": "5.1"}, now)[0] is False
    assert api._jupiter_quote_admissible(
        {**quote, "network_fees_complete": False}, now)[0] is False
    assert api._jupiter_quote_admissible(None, now) == (False, None)
