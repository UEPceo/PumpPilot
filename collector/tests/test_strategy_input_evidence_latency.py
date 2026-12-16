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
    handler = API.split("async def internal_strategy_input_evidence", 1)[1]
    handler = handler.split("\nasync def ", 1)[0]
    assert "row_number() OVER (PARTITION BY pair_address" not in handler
    assert "SELECT DISTINCT ON (pair_address)" in handler


def test_latest_observations_are_lateral_probes() -> None:
    # DISTINCT ON over (mint, provider) scanned all observations of the mint.
    handler = API.split("async def internal_strategy_input_evidence", 1)[1]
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
    assert "cohort_rows = await _fetch_cohort_rows(conn, requested_account_id)" in API
    helper = API.split("async def _fetch_cohort_rows", 1)[1].split("\nasync def ", 1)[0]
    assert helper.index("await conn.fetch") < helper.index("_cohort_cache[account_id] =")
