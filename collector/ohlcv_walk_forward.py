"""Closed-candle OHLCV walk-forward research using persisted real market data.

Signals use only completed GeckoTerminal 1-minute candles. Liquidity is joined
as-of each candle close from the latest DEX Screener observation at or before
that close; future liquidity observations are never used. Decoded on-chain
events are independently provider-quorum gated. The USD account is fictitious
and the module has no signing, transaction, or live-order path.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal as D
from pathlib import Path

import asyncpg

from collector.market_replay import Snapshot
from collector.replay_features import fetch_replay_event_history
from collector.strategy_research import run_walk_forward


async def fetch_closed_candles(
    database_url: str,
    *,
    since: datetime | None,
    limit: int,
    max_liquidity_age_seconds: int,
) -> list[dict]:
    pool = await asyncpg.create_pool(
        database_url, min_size=1, max_size=4, command_timeout=90
    )
    try:
        async with pool.acquire() as conn:
            return await conn.fetch(
                """SELECT
                     EXTRACT(EPOCH FROM
                       (c.candle_opened_at + c.timeframe_seconds * interval '1 second')
                     )::bigint AS candle_id,
                     c.token_mint,c.pair_address,
                     c.candle_opened_at + c.timeframe_seconds * interval '1 second'
                       AS candle_closed_at,
                     c.open_usd,c.high_usd,c.low_usd,c.close_usd,c.volume_usd,
                     liq.liquidity_usd,liq.observed_at AS liquidity_observed_at
                   FROM collector_ohlcv_candles c
                   LEFT JOIN LATERAL (
                     SELECT s.liquidity_usd,s.observed_at
                     FROM collector_market_snapshots s
                     WHERE s.token_mint=c.token_mint
                       AND s.pair_address=c.pair_address
                       AND s.source='dexscreener'
                       AND s.target_is_base=TRUE
                       AND s.liquidity_usd>0
                       AND s.observed_at <=
                         c.candle_opened_at + c.timeframe_seconds * interval '1 second'
                       AND s.observed_at >=
                         c.candle_opened_at + c.timeframe_seconds * interval '1 second'
                         - ($2::int * interval '1 second')
                     ORDER BY s.observed_at DESC,s.snapshot_id DESC
                     LIMIT 1
                   ) liq ON TRUE
                   WHERE c.provider='geckoterminal'
                     AND c.timeframe_seconds=60
                     AND c.candle_opened_at + c.timeframe_seconds * interval '1 second'
                         <= now() - interval '15 seconds'
                     AND ($1::timestamptz IS NULL OR
                          c.candle_opened_at + c.timeframe_seconds * interval '1 second' >= $1)
                   ORDER BY candle_closed_at ASC,c.token_mint ASC,c.pair_address ASC
                   LIMIT $3""",
                since, max_liquidity_age_seconds, limit + 1,
            )
    finally:
        await pool.close()


def load_ohlcv_series(
    rows: list[dict], *, max_liquidity_age_seconds: int = 180
) -> tuple[dict[tuple[str, str], list[Snapshot]], dict]:
    grouped: dict[tuple[str, str], list[Snapshot]] = defaultdict(list)
    counts = {
        "rows_seen": len(rows),
        "rows_loaded": 0,
        "missing_or_stale_liquidity": 0,
        "invalid_ohlcv": 0,
        "duplicate_candles": 0,
    }
    seen: set[tuple[str, str, datetime]] = set()
    for row in rows:
        closed_at = row.get("candle_closed_at")
        liquidity_at = row.get("liquidity_observed_at")
        if (not isinstance(closed_at, datetime) or closed_at.tzinfo is None
                or not isinstance(liquidity_at, datetime) or liquidity_at.tzinfo is None
                or liquidity_at > closed_at
                or (closed_at - liquidity_at).total_seconds() > max_liquidity_age_seconds):
            counts["missing_or_stale_liquidity"] += 1
            continue
        try:
            opened, high, low, close, volume, liquidity = (
                D(str(row[key])) for key in (
                    "open_usd", "high_usd", "low_usd", "close_usd",
                    "volume_usd", "liquidity_usd",
                )
            )
        except Exception:
            counts["invalid_ohlcv"] += 1
            continue
        if (any(not value.is_finite() for value in
                (opened, high, low, close, volume, liquidity))
                or min(opened, high, low, close, liquidity) <= 0 or volume < 0
                or high < max(opened, close, low)
                or low > min(opened, close, high)):
            counts["invalid_ohlcv"] += 1
            continue
        mint, pair = row.get("token_mint"), row.get("pair_address")
        if not isinstance(mint, str) or not mint or not isinstance(pair, str) or not pair:
            counts["invalid_ohlcv"] += 1
            continue
        key = (mint, pair, closed_at)
        if key in seen:
            counts["duplicate_candles"] += 1
            continue
        seen.add(key)
        candle_id = int(row.get("candle_id") or closed_at.timestamp())
        grouped[(mint, pair)].append(
            Snapshot(candle_id, mint, pair, closed_at, close, liquidity, volume)
        )
        counts["rows_loaded"] += 1
    for series in grouped.values():
        series.sort(key=lambda item: item.observed_at)
    return dict(grouped), counts


def dataset_digest(rows: list[dict]) -> str:
    fields = (
        "candle_id", "token_mint", "pair_address", "candle_closed_at",
        "open_usd", "high_usd", "low_usd", "close_usd", "volume_usd",
        "liquidity_usd", "liquidity_observed_at",
    )
    canonical = "\n".join(
        "|".join(str(row.get(field)) for field in fields) for row in rows
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def apply_execution_evidence_promotion_gate(report: dict) -> dict:
    """Separate OHLCV research success from promotion-grade execution evidence.

    The current replay uses indicative candle closes, backward-as-of displayed
    liquidity and fixed fee/slippage assumptions. It has no size-specific
    executable quotes, reconciled fills, or complete launch-failure cohort.
    Those inputs can support research screening but cannot promote a strategy.
    """
    if not isinstance(report, dict):
        raise TypeError("walk_forward_report_must_be_object")
    research_status = report.get("status", "unknown")
    report["research_status"] = research_status
    report["promotion_eligible"] = False
    report["promotion_gate"] = {
        "status": "blocked",
        "eligible": False,
        "blockers": [
            "historical_size_specific_execution_quotes_missing",
            "priority_fee_and_jito_costs_not_reconciled_per_fill",
            "creator_and_token_2022_transfer_costs_not_reconciled_per_fill",
            "launch_failures_and_unsellable_tokens_not_in_complete_cohort",
            "actual_entry_exit_fills_not_reconciled",
        ],
        "required_evidence": [
            "causal_historical_quotes_at_allocator_notional",
            "complete_network_priority_tip_and_token_transfer_costs",
            "failed_launches_rugs_and_unsellable_exit_outcomes",
            "strict_temporal_train_test_split_with_reconciled_round_trips",
        ],
    }
    report["execution_cost_model"] = {
        "type": "fixed_research_assumptions",
        "promotion_grade": False,
        "execution_quotes": False,
        "per_fill_fee_schedule": False,
        "per_fill_priority_fee": False,
        "per_fill_jito_tip": False,
        "per_fill_token_2022_transfer_fee": False,
        "per_fill_sell_depth_and_impact": False,
    }
    if research_status == "passed":
        # A passing screening statistic must never look like a promoted tier.
        report["status"] = "research_only_not_promotable"
    return report


async def run(args) -> int:
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise RuntimeError("DATABASE_URL is required; never pass credentials as CLI arguments")
    since = None
    if args.since:
        since = datetime.fromisoformat(args.since)
        if since.tzinfo is None or since.utcoffset() is None:
            raise ValueError("--since must include a timezone offset")
        since = since.astimezone(timezone.utc)

    rows = await fetch_closed_candles(
        database_url, since=since, limit=args.max_candles,
        max_liquidity_age_seconds=args.max_liquidity_age_seconds,
    )
    if len(rows) > args.max_candles:
        raise RuntimeError("ohlcv_candle_limit_reached; narrow --since or increase --max-candles")
    series, quality = load_ohlcv_series(
        rows, max_liquidity_age_seconds=args.max_liquidity_age_seconds
    )
    all_snapshots = [item for values in series.values() for item in values]
    mints = sorted({key[0] for key in series})
    events: list[dict] = []
    if all_snapshots:
        conn = await asyncpg.connect(database_url, command_timeout=90)
        try:
            events = await fetch_replay_event_history(
                conn, mints,
                min(item.observed_at for item in all_snapshots),
                max(item.observed_at for item in all_snapshots),
                max_events=args.max_events,
            )
        finally:
            await conn.close()

    report = run_walk_forward(
        series, events,
        starting_balance_usd=D(str(args.starting_balance_usd)),
        position_fraction=D(str(args.position_fraction)),
        fee_bps=D(str(args.fee_bps)),
        base_slippage_bps=D(str(args.base_slippage_bps)),
        impact_multiplier=D(str(args.impact_multiplier)),
        max_slippage_bps=D(str(args.max_slippage_bps)),
        max_gap_seconds=args.max_gap_seconds,
        min_train_trades=args.min_train_trades,
        min_volume_ratio=D(str(args.min_volume_ratio)),
        volume_lookback=args.volume_lookback,
    )
    report = apply_execution_evidence_promotion_gate(report)
    report.update({
        "service": "pumppilot-closed-ohlcv-walk-forward",
        "mode": "real_closed_geckoterminal_1m_ohlcv_fictitious_usd_paper",
        "market_data": {
            "price_source": "geckoterminal_closed_1m_ohlcv",
            "liquidity_source": "dexscreener_backward_asof_snapshot",
            "liquidity_max_age_seconds": args.max_liquidity_age_seconds,
            "liquidity_join_uses_future_data": False,
            "ohlcv_volume_confirmation_ratio": str(args.min_volume_ratio),
            "ohlcv_volume_lookback_candles": args.volume_lookback,
            "decoded_onchain_event_rows": len(events),
            "distinct_mints": len(mints),
            "distinct_pairs": len(series),
            "candle_quality": quality,
            "dataset_sha256": dataset_digest(rows),
        },
        "execution": {
            "fictitious_balance_only": True,
            "execution_quotes": False,
            "signing": False,
            "transaction_submission": False,
            "live_orders": False,
        },
        "warning": (
            "OHLCV close-based momentum research with a historical volume confirmation "
            "and backward-as-of displayed liquidity. GeckoTerminal candles and DEX "
            "Screener liquidity are not executable quotes or guaranteed fills. "
            "Insufficient evidence fails closed; no profitability is implied."
        ),
    })
    output = Path(args.output_dir)
    output.mkdir(parents=True, exist_ok=True)
    path = output / "closed-ohlcv-walk-forward.json"
    path.write_text(json.dumps(report, indent=2, sort_keys=True, default=str), encoding="utf-8")
    print(json.dumps(report, indent=2, sort_keys=True, default=str))
    return 0 if report.get("research_status") == "passed" else 3


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--since", help="UTC ISO-8601 lower bound, including timezone")
    parser.add_argument("--max-candles", type=int, default=5_000_000)
    parser.add_argument("--max-events", type=int, default=500_000)
    parser.add_argument("--max-liquidity-age-seconds", type=int, default=180)
    parser.add_argument("--max-gap-seconds", type=int, default=180)
    parser.add_argument("--volume-lookback", type=int, default=5)
    parser.add_argument("--min-volume-ratio", type=D, default=D("1.0"))
    parser.add_argument("--min-train-trades", type=int, default=100)
    parser.add_argument("--starting-balance-usd", type=D, default=D("10000"))
    parser.add_argument("--position-fraction", type=D, default=D("0.01"))
    parser.add_argument("--fee-bps", type=D, default=D("25"))
    parser.add_argument("--base-slippage-bps", type=D, default=D("20"))
    parser.add_argument("--impact-multiplier", type=D, default=D("0.25"))
    parser.add_argument("--max-slippage-bps", type=D, default=D("500"))
    args = parser.parse_args()
    if (args.max_candles < 1 or args.max_events < 1 or args.max_liquidity_age_seconds < 1
            or args.max_gap_seconds < 1 or args.volume_lookback < 1
            or args.min_train_trades < 10):
        parser.error("limits and lookbacks must be positive; min training trades must be >=10")
    if args.min_volume_ratio < 0 or args.starting_balance_usd <= 0:
        parser.error("volume ratio must be non-negative and starting balance positive")
    if not D(0) < args.position_fraction <= D("0.01"):
        parser.error("position fraction must be in (0, 0.01]")
    if any(value < 0 for value in
           (args.fee_bps, args.base_slippage_bps, args.impact_multiplier, args.max_slippage_bps)):
        parser.error("fees and slippage parameters must be non-negative")
    return args


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run(parse_args())))
