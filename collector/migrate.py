"""Apply ordered PostgreSQL migrations exactly once."""
from __future__ import annotations

import asyncio
import random
import os
from pathlib import Path

import asyncpg

from .database_url_guard import validated_database_url


# CREATE INDEX CONCURRENTLY cannot run inside a transaction. Map each such
# migration to the index name it must leave valid. A previous attempt may have
# been killed mid-build and left an invalid index of that same name.
CONCURRENT_INDEX_MIGRATIONS = {
    "052_retry_queue_fairness_index.sql": "idx_collector_raw_retry_fair",
    "058_raw_notification_received_at_index.sql": "idx_collector_raw_received_at",
    "059_decoded_events_observed_at_index.sql": "idx_collector_decoded_events_observed_at",
    "067_market_snapshot_ohlcv_lookup_index.sql": "idx_market_snapshots_ohlcv_lookup",
    "080_pump_trade_event_confirmed_feed_index.sql": "idx_pump_trade_events_confirmed_feed",
    "081_pump_trade_event_unindexed_feed_index.sql": "idx_pump_trade_events_unindexed_feed",
    "083_raw_status_received_index.sql": "idx_collector_raw_status_received",
    "084_decoded_event_sources_dual_provider_index.sql": "idx_decoded_event_sources_dual_provider",
    "085_decoded_events_observed_covering_index.sql": "idx_decoded_events_observed_covering",
    "086_curve_quotes_quorum_observed_index.sql": "idx_curve_quotes_quorum_observed",
    "087_market_snapshots_observed_index.sql": "idx_market_snapshots_observed",
    "088_decoded_events_signature_index.sql": "idx_decoded_events_signature_event",
    "089_launch_checkpoints_mint_index.sql": "idx_launch_checkpoints_mint_captured",
    "090_mint_authority_provider_latest_index.sql": "idx_mint_authority_mint_provider_latest",
    "091_holder_sample_provider_latest_index.sql": "idx_holder_sample_mint_provider_latest",
    "092_balance_deltas_mint_time_index.sql": "idx_balance_deltas_mint_observed",
    "093_graph_evidence_edge_provider_index.sql": "idx_wallet_graph_evidence_edge_provider",
    "094_raw_expired_attempt_index.sql": "idx_collector_raw_expired_attempt",
    "095_paper_decisions_account_time_index.sql": "idx_paper_decisions_account_observed",
    "099_market_snapshots_recent_pair_index.sql": "idx_market_snapshots_recent_pair",
    "100_ohlcv_candles_pair_covering_index.sql": "idx_ohlcv_candles_pair_covering",
    "107_decoded_events_mint_slot_anchor_index.sql": "idx_decoded_events_mint_slot_anchor",
    "118_discovery_flow_and_preselection_indexes.sql": "idx_decoded_events_mint_flow_time",
    "119_preselection_bootstrap_index.sql": "idx_strategy_obs_bootstrap_snapshot",
    "120_shadow_label_window_index.sql": "idx_strategy_obs_observed_ms",
    "121_shadow_quality_window_index.sql": "idx_shadow_outcomes_quality_window",
    # Age indexes for derived-table retention deletes (2026-12-19).
    "125_shadow_outcomes_observed_index.sql": "idx_shadow_outcomes_observed_ms",
    "126_ohlcv_candle_opened_index.sql": "idx_ohlcv_candles_candle_opened",
    "127_transfer_received_index.sql": "idx_transfer_observations_received",
    # FK-check indexes for derived-retention deletes (2026-12-20: the
    # unindexed FK checks seq-scanned shadow outcomes per deleted
    # snapshot and every retention cycle timed out).
    "128_shadow_entry_snapshot_index.sql": "idx_shadow_outcomes_entry_snapshot",
    "129_shadow_exit_snapshot_index.sql": "idx_shadow_outcomes_exit_snapshot",
    "130_candidate_latest_snapshot_index.sql": "idx_candidate_queue_latest_snapshot",
    "131_shadow_entry_candle_index.sql": "idx_shadow_outcomes_entry_candle",
    "132_shadow_exit_candle_index.sql": "idx_shadow_outcomes_exit_candle",
    # Journal-backed latest-per-mint checkpoint verification (migration 141).
    "141_trade_event_journal_mint_latest_index.sql":
        "collector_runtime_trade_event_journal_mint_latest_idx",
    # Batch 20 sticky-pair fallback by mint.
    "154_batch20_ohlcv_poll_state_mint_index.sql":
        "idx_ohlcv_poll_state_mint_polled",
    # Telemetry provider/received_at window (2026-12-25 balance fix).
    # Renumbered 155 -> 157 on the 2026-12-27 main merge: main already owns
    # 155_candidate_first_hot_at.sql and 156_curve_market_observations.sql.
    "157_decoded_sources_provider_received_index.sql":
        "idx_decoded_sources_provider_received",
}
# DROP INDEX CONCURRENTLY also cannot run inside a transaction, and a file
# holding several drops cannot run as one multi-statement string either
# (PostgreSQL wraps it in an implicit transaction). Map each such migration
# to the index names it must leave absent; the runner drops them one by one
# and verifies absence. The .sql file carries the same statements for
# operators applying them by hand.
CONCURRENT_DROP_INDEX_MIGRATIONS = {
    # Redundant raw-table indexes: every index is maintained on every one of
    # the ~4,700 inserts/min. collector_raw_pending_idx is a partial subset
    # of idx_collector_raw_status_received (083); collector_raw_retry_idx and
    # collector_raw_retry_active_idx predate idx_collector_raw_retry_fair
    # (052), whose partial predicate and column order match the retry claim
    # exactly. No live query needs the three dropped shapes.
    "097_raw_redundant_indexes_drop.sql": (
        "collector_raw_pending_idx",
        "collector_raw_retry_idx",
        "collector_raw_retry_active_idx",
    ),
    "123_unused_indexes_drop.sql": (
        "collector_ohlcv_candles_pair_time_idx",
        "paper_strategy_observations_account_time_idx",
    ),
    # 2026-12-19 disk incident: 0 scans since Postgres start, ~2.4 GB
    # maintained on every insert/delete. idx_collector_raw_retry_fair
    # alone is 1.9 GB; the two-phase retry claim no longer orders by
    # (provider_id, last_decode_attempt_at), so nothing picks it.
    "124_unused_indexes_drop_2026_12_19.sql": (
        "idx_collector_raw_retry_fair",
        "collector_transfer_observations_destination_time_idx",
        "paper_strategy_shadow_outcomes_mint_time_idx",
        "collector_transfer_observations_wallet_time_idx",
        "collector_event_sources_signature_idx",
        "paper_decisions_mint_time_idx",
    ),
    # 124 dropped it, but apply_vps_update.sh still required it, so it
    # was recreated by hand during the 2026-12-20 deploy. The script
    # no longer requires it; drop it again.
    "135_raw_retry_fair_index_drop_again.sql": (
        "idx_collector_raw_retry_fair",
    ),
    # 135 dropped it, but the repair loop below still listed 052 in
    # CONCURRENT_INDEX_MIGRATIONS and recreated it (778 MB) on every
    # migrator run, so deploy verification (index must stay absent)
    # failed rc=1 after an otherwise healthy recreate
    # (2026-12-23). The repair loop now skips superseded indexes;
    # drop the recreated copy once more.
    "149_raw_retry_fair_index_drop_final.sql": (
        "idx_collector_raw_retry_fair",
    ),
}
# Indexes a later drop migration superseded. Their create migration
# stays registered so a fresh install still applies it in order
# (CREATE INDEX CONCURRENTLY cannot run in the transactional path),
# but the post-apply repair loop must never recreate an index a
# drop migration removed: absence is its correct final state.
SUPERSEDED_INDEXES = frozenset(
    index_name
    for index_names in CONCURRENT_DROP_INDEX_MIGRATIONS.values()
    for index_name in index_names
)
# Migrations building several indexes concurrently (batch 6,
# migration 148): one CREATE INDEX CONCURRENTLY per statement, run
# one by one like the concurrent drops, because a multi-statement
# string wraps them in an implicit transaction where CONCURRENTLY
# is illegal. The .sql file carries the same statements for
# operators applying them by hand.
CONCURRENT_MULTI_INDEX_MIGRATIONS = {
    "148_retention_second_wave_age_indexes.sql": (
        "idx_holder_sample_observed",
        "idx_mint_authority_observed",
        "idx_venue_vault_observed",
        "idx_pumpfun_read_fetched",
        "idx_capital_flow_events_received",
        "idx_capital_flow_windows_end",
        "idx_mint_slot_coverage_last_seen",
        "idx_candidate_queue_expired_updated",
        "idx_trade_event_journal_persisted",
        "idx_pump_trade_events_received",
    ),
    # Batch 8: partial covering indexes for hyperactive-creator
    # funding membership / branch-capped UNION probes.
    "150_funding_links_covering_indexes.sql": (
        "idx_funding_links_source_dest_dual",
        "idx_funding_links_dest_source_dual",
    ),
    "152_batch11_indexes.sql": (
        "idx_decoded_sources_mint_relation_received",
        "idx_funding_links_transfer_out_dual",
        "idx_launch_repair_updated",
    ),
}
REQUIRED_SCHEMA_COLUMNS = (
    ("collector_jupiter_route_quotes", "buy_transaction_sha256"),
    ("collector_jupiter_route_quotes", "sell_transaction_sha256"),
    ("paper_calibration_mode", "enabled"),
    ("paper_decisions", "calibration_mode"),
    # Migration 159 (cohort bootstrap P1-P3): labels, lane singleton and
    # the P2 shadow registry. Code that reads/writes them must never
    # start against a pre-159 schema.
    ("paper_decisions", "cohort_source"),
    ("paper_decisions", "edge_exception"),
    ("paper_positions", "cohort_source"),
    ("paper_edge_outcomes", "cohort_source"),
    ("paper_strategy_observations", "cohort_source"),
    ("paper_strategy_observations", "edge_exception"),
    ("paper_localnet_candidate_intents", "cohort_source"),
    ("paper_localnet_candidate_intents", "edge_exception"),
    ("paper_bootstrap_mode", "enabled"),
    ("paper_bootstrap_shadow_observations", "veto_codes"),
    ("paper_positions", "calibration_mode"),
    ("paper_strategy_observations", "calibration_mode"),
    ("paper_candidate_queue", "unique_buyers_as_of"),
    # Migration 122 (hot-evidence coherence): census supply proof,
    # shared quote claim and graph-evidence program key. Code that
    # writes/reads them must never start against a pre-122 schema.
    ("collector_holder_sample_observations", "census_supply_raw"),
    ("pump_quote_poll_state", "claim_token"),
    ("pump_quote_poll_state", "claim_expires_at"),
    ("pump_quote_poll_state", "last_attempt_source"),
    ("wallet_graph_evidence", "program_id"),
    # Durable LIVE attempt expiry and immutable closed round-trip outcomes.
    ("live_executions", "last_valid_block_height"),
    ("live_executions", "recent_blockhash"),
    ("live_closed_trade_outcomes", "rent_still_locked_lamports"),
    # Signature-correlated Yellowstone latency diagnostics (migration 138).
    ("collector_raw_notifications", "yellowstone_raw_persist_batch_us"),
    ("collector_raw_notifications", "yellowstone_raw_persist_batch_size"),
    ("collector_raw_notifications", "yellowstone_slot_offset"),
    ("collector_raw_notifications", "yellowstone_stream_received_monotonic_ns"),
    ("collector_raw_notifications", "yellowstone_host_boot_id"),
    ("collector_raw_notifications", "yellowstone_time_namespace_id"),
    # Fork-aware durable CurveMirror checkpoint (migration 139).
    ("collector_runtime_trade_event_cursors", "checkpoint_version"),
    ("collector_runtime_trade_event_cursors", "snapshot_generation"),
    ("collector_runtime_trade_event_cursors", "safe_prefix_slot"),
    ("collector_runtime_trade_event_cursors", "safe_prefix_transaction_index"),
    ("collector_runtime_trade_event_cursors", "safe_prefix_event_index"),
    ("collector_runtime_trade_event_cursors", "safe_prefix_valid"),
    ("collector_runtime_trade_event_cursors", "checkpoint_invalidated"),
    ("collector_runtime_trade_event_cursors", "invalidation_reason"),
    ("collector_runtime_trade_event_cursors", "provider_quorum_state"),
    ("collector_runtime_trade_event_cursors", "slot_coverage_state"),
    ("collector_runtime_trade_event_cursors", "checkpoint_updated_at"),
    ("collector_raw_notifications", "yellowstone_queue_dispatch_us"),
    ("collector_raw_notifications", "yellowstone_queue_wait_us"),
    ("collector_raw_notifications", "yellowstone_decode_semaphore_wait_us"),
    ("collector_raw_notifications", "yellowstone_pre_hydration_setup_us"),
    ("collector_raw_notifications", "yellowstone_hydration_us"),
    ("collector_raw_notifications", "yellowstone_decode_persist_us"),
    ("collector_raw_notifications", "yellowstone_decode_started_at"),
    ("collector_raw_notifications", "yellowstone_decode_completed_at"),
    # Ingestion latency anchors (migration 166): the decode attempt
    # path stamps first-claim / hydration-ready / decoded-commit
    # instants; code writing them must never start pre-166.
    ("collector_raw_notifications", "decode_first_claimed_at"),
    ("collector_raw_notifications", "hydration_ready_at"),
    ("collector_raw_notifications", "decoded_committed_at"),
    # Global finalized slot evidence persistence (migration 140).
    ("collector_global_finalized_slot_scans", "range_digest"),
    ("collector_global_finalized_slot_scans", "produced_slots"),
    ("collector_global_finalized_slot_scans", "gap_reason"),
    ("collector_global_finalized_slot_scans", "diagnostics"),
    ("collector_global_finalized_slot_scans", "provider_finalized_slots"),
    ("collector_global_finalized_slot_scans", "block_operator_ids"),
    ("collector_global_finalized_slot_scans", "block_endpoint_hosts"),
    ("collector_global_finalized_slot_evidence", "evidence_digest"),
    ("collector_global_finalized_slot_evidence", "block_operator_ids"),
    ("collector_global_finalized_slot_evidence", "block_endpoint_hosts"),
    ("collector_global_finalized_slot_evidence", "provider_finalized_slots"),
    ("collector_global_finalized_slot_evidence", "terminal_outcomes"),
    ("collector_global_finalized_slot_evidence", "provider_event_sets"),
    ("collector_global_finalized_slot_skips", "after_blockhash"),
    # Isolated post-anchor CurveMirror research epoch (migration 142).
    ("collector_runtime_trade_event_cursors", "active_epoch_id"),
    ("collector_runtime_trade_event_cursors", "epoch_anchor_slot"),
    ("collector_runtime_trade_event_cursors", "epoch_anchor_blockhash"),
    ("collector_runtime_trade_event_cursors", "epoch_mint_scope_policy"),
    ("collector_runtime_trade_event_cursors", "epoch_consumer_authorized"),
    ("collector_runtime_trade_event_cursors", "epoch_status"),
    ("collector_runtime_trade_event_epochs", "epoch_id"),
    ("collector_runtime_trade_event_epochs", "runtime_id"),
    ("collector_runtime_trade_event_epochs", "anchor_slot"),
    ("collector_runtime_trade_event_epochs", "anchor_blockhash"),
    ("collector_runtime_trade_event_epochs", "anchor_evidence_digest"),
    ("collector_runtime_trade_event_epochs", "block_provider_ids"),
    ("collector_runtime_trade_event_epochs", "block_operator_ids"),
    ("collector_runtime_trade_event_epochs", "block_endpoint_hosts"),
    ("collector_runtime_trade_event_epochs", "provider_finalized_slots"),
    ("collector_runtime_trade_event_epochs", "mint_scope_policy"),
    ("collector_runtime_trade_event_epochs", "consumer_authorized"),
    ("collector_runtime_trade_event_epochs", "status"),
    ("collector_runtime_trade_event_epochs", "snapshot_generation_at_bootstrap"),
    # Global cross-process RPC pacing (migration 144): code that
    # claims a shared provider slot must never start pre-144, or it
    # would fail closed on every RPC instead of pacing globally.
    ("rpc_provider_pacing", "provider_id"),
    ("rpc_provider_pacing", "next_request_at"),
    ("rpc_provider_pacing", "cooldown_until"),
    ("rpc_provider_pacing", "consecutive_429_events"),
    ("rpc_provider_pacing", "last_429_at"),
    # Persisted launch-repair backoff (migration 151): repair code
    # gates candidates on next_attempt_at, so it must never start
    # against a pre-151 schema and silently lose the backoff.
    ("launch_repair_progress", "attempt_count"),
    ("launch_repair_progress", "consecutive_failures"),
    ("launch_repair_progress", "next_attempt_at"),
    ("launch_repair_progress", "last_attempt_at"),
    ("launch_repair_progress", "failed_reason"),
    # LR-B anticipatory pre-repair (migration 177): the repair loop
    # logs every LR-B attempt and reads the hourly cap from this
    # table, so it must never start pre-177 and silently lose the
    # attribution (or the cap) the experiment is judged by.
    ("launch_repair_lr_b_attempts", "mint"),
    ("launch_repair_lr_b_attempts", "attempted_at"),
    ("launch_repair_lr_b_attempts", "outcome_reason"),
    ("launch_repair_lr_b_attempts", "completed"),
    # Batch 12 (migration 153): ticket queue, provider views,
    # signature lease, delta views, demand shadow.
    ("rpc_slot_tickets", "ticket_id"),
    ("collector_provider_decode_views", "view_status"),
    ("collector_signature_decode_leases", "leased_until"),
    ("collector_event_balance_delta_views", "provider_id"),
    ("demand_shadow_snapshots", "shadow_authorizes"),
    # Immutable research-only Jito assignment and finalized landing
    # evidence (migration 167): the opt-in experiment scheduler must
    # never start pre-167 and write into a schema that lacks the
    # sealed, append-only experiment tables.
    ("jito_landing_experiment_assignments", "assignment_sha256"),
    ("jito_landing_experiment_assignments", "matched_pair_id"),
    ("jito_landing_experiment_assignments", "mint"),
    ("jito_landing_experiment_assignments", "market_context_sha256"),
    ("jito_landing_experiment_assignments", "observed_at_ms"),
    ("jito_landing_experiment_observations", "landing_evidence"),
    ("jito_landing_experiment_observations", "manifest_digest"),
    ("jito_landing_experiment_observations", "realized_net_pnl_lamports"),
)

ORDINARY_STATEMENT_TIMEOUT = "30s"
LONG_STATEMENT_TIMEOUT = "30min"

# Transactional migrations whose cost is proportional to the rows already
# present when they first apply, on tables fed by ingestion or observation
# that can hold millions of rows by then: a validated CHECK/FK addition
# (PostgreSQL scans the whole table), a primary-key rebuild, or a
# non-concurrent index build. The ordinary 30-second budget cannot cover
# those on a populated install (2026-12-16 VPS deploy: 077 cancelled at
# 30 s validating its CHECK over 4.6 M raw-notification rows), so they run
# with the same 30-minute server-side limit as concurrent index builds,
# scoped with SET LOCAL so the ordinary budget returns at commit.
#
# Not listed: migrations that only create new tables (and indexes on them,
# still empty), metadata-only ADD COLUMN without a validated constraint,
# and changes to small control/ledger tables bounded by trades rather than
# ingestion. Listing an already-recorded migration is harmless: recorded
# migrations never re-run, so the older entries only protect installs
# restored from a backup older than the migration itself.
LONG_RUNNING_MIGRATIONS = frozenset({
    # Non-concurrent index builds on collector_raw_notifications.
    "002_raw_retry_state.sql",
    "005_retry_exhaustion.sql",
    # Validated CHECK / primary-key rebuild on wallet funding links.
    "024_onchain_transfer_evidence.sql",
    # Validated CHECK additions on ingestion-grown observation tables.
    "032_ohlcv_provider_identity.sql",
    "038_exact_quote_in_capital_flow_status.sql",
    "044_pumpfun_curve_net_quote_payload.sql",
    "046_pump_fee_evidence_failure_reason.sql",
    "047_retry_exhaustion_reason.sql",
    "049_shadow_ohlcv_label_provenance.sql",
    "054_jupiter_unsigned_order_transactions.sql",
    "057_mint_extension_controls.sql",
    "062_raw_notification_expired_status.sql",
    "068_paper_calibration_mode.sql",
    # Bootstrap cohort labels: validated CHECKs on paper_strategy_observations
    # and the other intent -> decision -> position -> outcome tables.
    "159_bootstrap_cohort.sql",
    # Foreign-key validation plus index build on pumpfun_curve_quotes.
    "042_pump_fee_quote_link.sql",
    # Non-concurrent index builds on decoded events / wallet graph evidence.
    "051_candidate_discovery_supporting_indexes.sql",
    # CHECK-validated column on collector_raw_notifications, plus a
    # non-concurrent index on collector_pump_trade_events.
    "077_yellowstone_transaction_index.sql",
    # Non-concurrent index build on collector_pump_trade_events.
    "078_pump_trade_event_fee_recipient.sql",
    # Backfill + unique index build on wallet_graph_evidence.
    "122_hot_evidence_coherence.sql",
    # FK validation scans over shadow outcomes (millions of rows).
    "134_provenance_fk_validate.sql",
})


def concurrent_index_name(migration_name: str) -> str | None:
    return CONCURRENT_INDEX_MIGRATIONS.get(migration_name)


def concurrent_drop_index_names(migration_name: str) -> tuple[str, ...] | None:
    return CONCURRENT_DROP_INDEX_MIGRATIONS.get(migration_name)


def concurrent_multi_index_names(migration_name: str) -> tuple[str, ...] | None:
    return CONCURRENT_MULTI_INDEX_MIGRATIONS.get(migration_name)


def split_concurrent_index_statements(sql: str) -> list[str]:
    """CREATE INDEX CONCURRENTLY statements from a multi-index file.

    Comment lines are dropped; every remaining statement must be a
    concurrent index build, anything else fails closed instead of
    running DDL the registry did not review.
    """
    body = "\n".join(
        line for line in sql.splitlines()
        if not line.strip().startswith("--"))
    statements = [part.strip() for part in body.split(";") if part.strip()]
    for statement in statements:
        if not statement.upper().startswith("CREATE INDEX CONCURRENTLY"):
            raise RuntimeError("concurrent_multi_index_statement_rejected")
    return statements


async def apply_concurrent_drop_indexes(
    conn: asyncpg.Connection, index_names: tuple[str, ...],
) -> None:
    """Drop redundant indexes without blocking collector writes.

    Idempotent (IF EXISTS) so a killed previous attempt simply re-runs;
    absence is verified afterwards, fail-closed.
    """
    for index_name in index_names:
        if not index_name.isidentifier():
            raise RuntimeError("concurrent_drop_index_name_rejected")
    await conn.execute(f"SET statement_timeout = '{LONG_STATEMENT_TIMEOUT}'")
    try:
        for index_name in index_names:
            print(f"dropping redundant index {index_name}", flush=True)
            await conn.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {index_name}")
    finally:
        await conn.execute(f"SET statement_timeout = '{ORDINARY_STATEMENT_TIMEOUT}'")
    for index_name in index_names:
        exists = await conn.fetchval(
            """
            SELECT EXISTS(
              SELECT 1 FROM pg_class AS index_class
              JOIN pg_namespace AS index_schema
                ON index_schema.oid = index_class.relnamespace
              WHERE index_schema.nspname = current_schema()
                AND index_class.relname = $1
            )
            """,
            index_name,
        )
        if exists:
            raise RuntimeError(f"{index_name} still exists after concurrent drop")


def is_long_running_migration(migration_name: str) -> bool:
    return migration_name in LONG_RUNNING_MIGRATIONS


def statement_timeout_for(migration_name: str) -> str:
    """Server-side statement budget for one transactional migration."""
    if is_long_running_migration(migration_name):
        return LONG_STATEMENT_TIMEOUT
    return ORDINARY_STATEMENT_TIMEOUT


async def apply_transactional_migration(
    conn: asyncpg.Connection, migration_name: str, sql: str,
) -> None:
    """Apply one ordinary migration and record it in the same transaction.

    Long-running migrations raise statement_timeout with SET LOCAL, so the
    30-minute budget dies with the transaction and the ordinary 30-second
    budget is back in force for the next migration either way.
    """
    for attempt in range(6):
        try:
            await _apply_transactional_once(conn, migration_name, sql)
            return
        except Exception as exc:
            # Deadlock/lock-timeout vs live writers (migration 142,
            # 2026-12-22): migration yields and retries; writers win.
            if getattr(exc, "sqlstate", None) not in ("40P01", "55P03") or attempt == 5:
                raise
            delay = min(30.0, 2.0 ** attempt) + random.uniform(0, 1)
            print(f"migration {migration_name} lock retry {attempt+1} in {delay:.1f}s", flush=True)
            await asyncio.sleep(delay)


async def _apply_transactional_once(conn, migration_name, sql):
    async with conn.transaction():
        await conn.execute("SET LOCAL lock_timeout = '5s'")
        if is_long_running_migration(migration_name):
            print(
                f"applying {migration_name} with {LONG_STATEMENT_TIMEOUT} "
                "statement_timeout (large-table migration)",
                flush=True,
            )
            await conn.execute(
                f"SET LOCAL statement_timeout = '{LONG_STATEMENT_TIMEOUT}'"
            )
        await conn.execute(sql)
        await conn.execute(
            "INSERT INTO schema_migrations(version) VALUES($1)", migration_name
        )


async def apply_concurrent_index(
    conn: asyncpg.Connection, sql: str, index_name: str,
) -> None:
    """Build one large index without blocking collector writes.

    If a previous attempt was interrupted, PostgreSQL may leave an invalid
    index with the target name; remove only that invalid index before retrying.
    """
    if not index_name.isidentifier():
        raise RuntimeError("concurrent_index_name_rejected")
    index_state = await conn.fetchrow(
        """
        SELECT index_row.indisvalid AS is_valid
        FROM pg_class AS index_class
        JOIN pg_namespace AS index_schema ON index_schema.oid = index_class.relnamespace
        JOIN pg_index AS index_row ON index_row.indexrelid = index_class.oid
        WHERE index_schema.nspname = current_schema()
          AND index_class.relname = $1
        """,
        index_name,
    )

    # Ordinary migrations stay on a 30-second budget. These indexes scan the
    # large raw and decoded tables and need a separate server-side limit.
    await conn.execute(f"SET statement_timeout = '{LONG_STATEMENT_TIMEOUT}'")
    try:
        if index_state is not None and not index_state["is_valid"]:
            await conn.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {index_name}")
        print(f"building {index_name}; large tables can take several minutes", flush=True)
        await conn.execute(sql)
    finally:
        await conn.execute(f"SET statement_timeout = '{ORDINARY_STATEMENT_TIMEOUT}'")

    is_valid = await conn.fetchval(
        """
        SELECT index_row.indisvalid
        FROM pg_class AS index_class
        JOIN pg_namespace AS index_schema ON index_schema.oid = index_class.relnamespace
        JOIN pg_index AS index_row ON index_row.indexrelid = index_class.oid
        WHERE index_schema.nspname = current_schema()
          AND index_class.relname = $1
        """,
        index_name,
    )
    if not is_valid:
        raise RuntimeError(f"{index_name} was not created as a valid index")


async def apply_concurrent_multi_indexes(
    conn: asyncpg.Connection, sql: str, index_names: tuple[str, ...],
) -> None:
    """Build several large indexes concurrently, one statement at a time.

    Same invalid-index recovery and validity verification as
    apply_concurrent_index, per index; statements and registry must
    name exactly the same indexes or nothing runs.
    """
    statements = split_concurrent_index_statements(sql)
    if len(statements) != len(index_names):
        raise RuntimeError("concurrent_multi_index_count_mismatch")
    for index_name, statement in zip(index_names, statements):
        if not index_name.isidentifier() or index_name not in statement:
            raise RuntimeError("concurrent_multi_index_name_rejected")
        await apply_concurrent_index(conn, statement, index_name)


async def assert_required_schema(conn: asyncpg.Connection) -> None:
    """Fail closed when code-required columns are absent after migrations."""
    missing = []
    for table_name, column_name in REQUIRED_SCHEMA_COLUMNS:
        exists = await conn.fetchval(
            """SELECT EXISTS(
                 SELECT 1 FROM information_schema.columns
                 WHERE table_schema=current_schema()
                   AND table_name=$1 AND column_name=$2
               )""",
            table_name, column_name,
        )
        if not exists:
            missing.append(f"{table_name}.{column_name}")
    if missing:
        raise RuntimeError("schema_missing_required_columns:" + ",".join(missing))


async def main() -> None:
    database_url = validated_database_url(os.getenv("DATABASE_URL", ""))
    root = Path(__file__).with_name("migrations")
    # PostgreSQL statement_timeout below bounds ordinary SQL. The asyncpg
    # client timeout is disabled so a concurrent index or a long-running
    # large-table migration can use its 30-minute server-side limit without
    # being cut off at 30 seconds.
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2, command_timeout=None)
    try:
        async with pool.acquire() as conn:
            # Try-lock loop, never blocking pg_advisory_lock: a blocked
            # waiter keeps a snapshot/vxid alive and CREATE INDEX
            # CONCURRENTLY in the holder waits for it, deadlocking both
            # migrators (2026-12-19, api+collector). Short attempts die
            # and release their snapshot.
            waited = 0
            while not await conn.fetchval(
                    "SELECT pg_try_advisory_lock($1)", 731984205):
                if waited == 0:
                    print("waiting for migration lock", flush=True)
                await asyncio.sleep(2)
                waited += 2
                if waited > 2100:
                    raise RuntimeError("migration_lock_timeout")
            try:
                await conn.execute(
                    f"SET statement_timeout = '{ORDINARY_STATEMENT_TIMEOUT}'"
                )
                await conn.execute("""
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version TEXT PRIMARY KEY,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
            """)
                for path in sorted(root.glob("*.sql")):
                    exists = await conn.fetchval(
                        "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)",
                        path.name,
                    )
                    if exists:
                        continue

                    sql = path.read_text(encoding="utf-8")
                    drop_index_names = concurrent_drop_index_names(path.name)
                    multi_index_names = concurrent_multi_index_names(path.name)
                    index_name = concurrent_index_name(path.name)
                    if drop_index_names is not None:
                        await apply_concurrent_drop_indexes(conn, drop_index_names)
                        await conn.execute(
                            "INSERT INTO schema_migrations(version) VALUES($1)", path.name
                        )
                    elif multi_index_names is not None:
                        await apply_concurrent_multi_indexes(
                            conn, sql, multi_index_names)
                        await conn.execute(
                            "INSERT INTO schema_migrations(version) VALUES($1)", path.name
                        )
                    elif index_name is not None:
                        await apply_concurrent_index(conn, sql, index_name)
                        await conn.execute(
                            "INSERT INTO schema_migrations(version) VALUES($1)", path.name
                        )
                    else:
                        await apply_transactional_migration(conn, path.name, sql)
                    print(f"applied {path.name}", flush=True)
                for migration_name, index_name in CONCURRENT_INDEX_MIGRATIONS.items():
                    if index_name in SUPERSEDED_INDEXES:
                        # A later drop migration removed it on
                        # purpose; absence is correct, never repair
                        # it back into existence (batch 7).
                        continue
                    recorded = await conn.fetchval(
                        "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)",
                        migration_name,
                    )
                    valid = await conn.fetchval(
                        """
                        SELECT index_row.indisvalid
                        FROM pg_class AS index_class
                        JOIN pg_namespace AS index_schema
                          ON index_schema.oid = index_class.relnamespace
                        JOIN pg_index AS index_row ON index_row.indexrelid = index_class.oid
                        WHERE index_schema.nspname = current_schema()
                          AND index_class.relname = $1
                        """,
                        index_name,
                    )
                    if recorded and valid:
                        continue
                    sql = (root / migration_name).read_text(encoding="utf-8")
                    await apply_concurrent_index(conn, sql, index_name)
                    if not recorded:
                        await conn.execute(
                            "INSERT INTO schema_migrations(version) VALUES($1) ON CONFLICT DO NOTHING",
                            migration_name,
                        )
                for migration_name, all_index_names in \
                        CONCURRENT_MULTI_INDEX_MIGRATIONS.items():
                    # Superseded members stay absent (batch 7).
                    index_names = tuple(
                        name for name in all_index_names
                        if name not in SUPERSEDED_INDEXES)
                    if not index_names:
                        continue
                    recorded = await conn.fetchval(
                        "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)",
                        migration_name,
                    )
                    valid_flags = []
                    for index_name in index_names:
                        valid_flags.append(await conn.fetchval(
                            """
                            SELECT index_row.indisvalid
                            FROM pg_class AS index_class
                            JOIN pg_namespace AS index_schema
                              ON index_schema.oid = index_class.relnamespace
                            JOIN pg_index AS index_row ON index_row.indexrelid = index_class.oid
                            WHERE index_schema.nspname = current_schema()
                              AND index_class.relname = $1
                            """,
                            index_name,
                        ))
                    if recorded and all(valid_flags):
                        continue
                    sql = (root / migration_name).read_text(encoding="utf-8")
                    if len(index_names) != len(all_index_names):
                        # Rebuild only the non-superseded members.
                        statements = split_concurrent_index_statements(sql)
                        sql = ";\n".join(
                            statement for statement in statements
                            if any(name in statement
                                   for name in index_names))
                    await apply_concurrent_multi_indexes(
                        conn, sql, index_names)
                    if not recorded:
                        await conn.execute(
                            "INSERT INTO schema_migrations(version) VALUES($1) ON CONFLICT DO NOTHING",
                            migration_name,
                        )
                await assert_required_schema(conn)
            finally:
                await conn.fetchval("SELECT pg_advisory_unlock($1)", 731984205)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
