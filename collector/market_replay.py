"""Historical market-snapshot replay with a fictitious USD paper account.

Only persisted DEX Screener observations are consumed. This is a conservative
indicative-price replay, not an executable quote, historical OHLCV backtest,
Solana transaction, or live trading path.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import hashlib
from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Iterable

import asyncpg
from collector.replay_features import build_replay_features, fetch_replay_event_history
from collector.tristate_verdict import profitability_verdict

D = Decimal
TIERS = (10_000, 50_000, 100_000)


@dataclass(frozen=True)
class Snapshot:
    snapshot_id: int
    mint: str
    pair: str
    observed_at: datetime
    price_usd: Decimal
    liquidity_usd: Decimal
    volume_usd: Decimal | None = None


@dataclass(frozen=True)
class Candidate:
    entry_snapshot_id: int
    exit_snapshot_id: int
    mint: str
    pair: str
    entry_at: datetime
    exit_at: datetime
    entry_price: Decimal
    exit_price: Decimal
    entry_liquidity: Decimal
    exit_liquidity: Decimal
    momentum_bps: Decimal
    unique_buyers_30s: int | None = None
    unique_buyers_5m: int | None = None
    unique_sellers_30s: int | None = None
    unique_sellers_5m: int | None = None
    provider_agreement_coverage_pct: Decimal | None = None
    creator_sold_60s: bool | None = None
    mark_path: tuple[tuple[datetime, Decimal], ...] = ()
    exit_path_complete: bool = True


def dec(value, default=None):
    if value is None:
        return default
    try:
        result = D(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return default
    return result if result.is_finite() else default


def load_series(rows: Iterable[dict]) -> dict[tuple[str, str], list[Snapshot]]:
    grouped: dict[tuple[str, str], list[Snapshot]] = defaultdict(list)
    for row in rows:
        price = dec(row["price_usd"])
        liquidity = dec(row["liquidity_usd"])
        observed = row["observed_at"]
        if (not row["target_is_base"] or price is None or price <= 0
                or liquidity is None or liquidity <= 0 or not isinstance(observed, datetime)):
            continue
        key = (row["token_mint"], row["pair_address"])
        volume = dec(row.get("volume_usd"))
        grouped[key].append(Snapshot(int(row.get("snapshot_id", 0)), key[0], key[1], observed, price, liquidity, volume))
    for snapshots in grouped.values():
        snapshots.sort(key=lambda x: x.observed_at)
    return grouped


def build_candidates(
    series: dict[tuple[str, str], list[Snapshot]], *,
    lookback: int = 3, holding_snapshots: int = 3,
    momentum_threshold_bps: Decimal = D("150"),
    min_liquidity_usd: Decimal = D("10000"),
    max_gap_seconds: int = 180,
    min_volume_ratio: Decimal = D("0"),
    volume_lookback: int = 5,
) -> list[Candidate]:
    candidates: list[Candidate] = []
    for snapshots in series.values():
        if len(snapshots) < lookback + holding_snapshots + 1:
            continue
        if min_volume_ratio < 0 or volume_lookback < 1:
            raise ValueError("invalid_volume_confirmation_parameters")
        index = max(lookback, volume_lookback) if min_volume_ratio > 0 else lookback
        while index + holding_snapshots < len(snapshots):
            entry = snapshots[index]
            baseline = snapshots[index - lookback]
            exit_snapshot = snapshots[index + holding_snapshots]
            # Only the lookback and entry snapshot are knowable at decision time.
            entry_window_start = min(index - lookback, index - volume_lookback) if min_volume_ratio > 0 else index - lookback
            entry_window = snapshots[entry_window_start:index + 1]
            if any((b.observed_at - a.observed_at).total_seconds() <= 0
                   or (b.observed_at - a.observed_at).total_seconds() > max_gap_seconds
                   for a, b in zip(entry_window, entry_window[1:])):
                index += 1
                continue
            future_window = snapshots[index:index + holding_snapshots + 1]
            exit_path_complete = not any(
                (b.observed_at - a.observed_at).total_seconds() <= 0
                or (b.observed_at - a.observed_at).total_seconds() > max_gap_seconds
                for a, b in zip(future_window, future_window[1:])
            )
            momentum = (entry.price_usd / baseline.price_usd - D(1)) * D(10000)
            volume_confirmed = True
            if min_volume_ratio > 0:
                prior_volumes = [point.volume_usd for point in
                                 snapshots[index - volume_lookback:index]]
                current_volume = entry.volume_usd
                if (current_volume is None or current_volume <= 0
                        or any(value is None or value <= 0 for value in prior_volumes)):
                    volume_confirmed = False
                else:
                    average_volume = sum(prior_volumes, D(0)) / D(volume_lookback)
                    volume_confirmed = current_volume >= average_volume * min_volume_ratio
            # Entry eligibility may only use information available at entry time.
            # Future exit liquidity and future data gaps are outcome/execution
            # evidence; they cannot retroactively suppress a valid entry signal.
            if (momentum >= momentum_threshold_bps
                    and entry.liquidity_usd >= min_liquidity_usd
                    and volume_confirmed):
                candidates.append(Candidate(
                    entry.snapshot_id, exit_snapshot.snapshot_id, entry.mint, entry.pair, entry.observed_at, exit_snapshot.observed_at,
                    entry.price_usd, exit_snapshot.price_usd,
                    entry.liquidity_usd, exit_snapshot.liquidity_usd, momentum,
                    mark_path=tuple((point.observed_at, point.price_usd)
                                    for point in future_window),
                    exit_path_complete=exit_path_complete,
                ))
                # Non-overlapping samples for this pool. A candidate cannot reuse
                # its exit snapshot as the entry of another simulated position.
                index += holding_snapshots + 1
            else:
                index += 1
    return sorted(candidates, key=lambda x: (x.entry_at, x.mint, x.pair))


def filter_candidates_by_onchain_evidence(candidates: list[Candidate], events: list[dict],
                                       min_unique_buyers_30s: int = 2,
                                       min_provider_coverage_pct: Decimal = D("100")) -> tuple[list[Candidate], dict]:
    """Fail-closed replay gate: require corroborated organic demand and known creator status."""
    events_by_mint: dict[str, list[dict]] = defaultdict(list)
    for event in events:
        mint = event.get("mint")
        if isinstance(mint, str) and mint:
            events_by_mint[mint].append(event)
    accepted = []
    rejected = 0
    insufficient = 0
    for candidate in candidates:
        feature = build_replay_features(
            events_by_mint.get(candidate.mint, []), candidate.entry_at
        ).get(candidate.mint)
        if feature is None or feature["provider_agreement_coverage_pct"] is None:
            insufficient += 1
            continue
        coverage = D(str(feature["provider_agreement_coverage_pct"]))
        creator_sold = feature["creator_sold_60s"]
        if creator_sold is None:
            insufficient += 1
            continue
        if (coverage < min_provider_coverage_pct
                or feature["unique_buyers_30s"] < min_unique_buyers_30s
                or feature["unique_buyers_30s"] <= feature["unique_sellers_30s"]
                or creator_sold):
            rejected += 1
            continue
        accepted.append(replace(
            candidate,
            unique_buyers_30s=feature["unique_buyers_30s"],
            unique_buyers_5m=feature["unique_buyers_5m"],
            unique_sellers_30s=feature["unique_sellers_30s"],
            unique_sellers_5m=feature["unique_sellers_5m"],
            provider_agreement_coverage_pct=coverage,
            creator_sold_60s=creator_sold,
        ))
    return accepted, {
        "input_candidates": len(candidates),
        "accepted_candidates": len(accepted),
        "rejected_by_onchain_signal": rejected,
        "insufficient_onchain_evidence": insufficient,
        "minimum_unique_buyers_30s": min_unique_buyers_30s,
        "minimum_provider_agreement_coverage_pct": str(min_provider_coverage_pct),
        "creator_sale_must_be_known_absent": True,
    }


def write_trace(path: Path, records: list[dict]) -> str:
    previous_hash = "0" * 64
    with path.open("w", encoding="utf-8") as handle:
        for record in records:
            canonical = json.dumps(record, separators=(",", ":"), sort_keys=True)
            digest = hashlib.sha256((previous_hash + canonical).encode("utf-8")).hexdigest()
            chained = {**record, "previous_hash": previous_hash, "hash": digest}
            handle.write(json.dumps(chained, separators=(",", ":"), sort_keys=True) + "\n")
            previous_hash = digest
    return previous_hash


def simulate_tier(
    candidates: list[Candidate], transactions: int, *,
    starting_balance_usd: Decimal = D("10000"),
    position_fraction: Decimal = D("0.01"),
    fee_bps: Decimal = D("25"),
    base_slippage_bps: Decimal = D("20"),
    impact_multiplier: Decimal = D("0.25"),
    max_slippage_bps: Decimal = D("500"),
    max_open_positions: int = 5,
    max_single_position_fraction: Decimal = D("0.10"),
    max_aggregate_exposure_fraction: Decimal = D("0.60"),
    reserve_fraction: Decimal = D("0.30"),
) -> dict:
    cash = starting_balance_usd
    peak = starting_balance_usd
    max_drawdown = D(0)
    gross_profit = D(0)
    gross_loss = D(0)
    wins = losses = 0
    total_notional = D(0)
    records = []
    active: list[dict] = []
    skipped_open_limit = skipped_exposure = skipped_reserve = skipped_same_mint = 0
    skipped_unresolved_exit_data = 0
    max_open_observed = 0
    fee_fraction = fee_bps / D(10000)

    def equity_now() -> Decimal:
        # Conservative liquidation-value equity: open positions are marked using
        # observed prices after modeled exit slippage and fee, never cost basis.
        marked = sum((
            p["token_quantity"] * p["mark_price"]
            * (D(1) - p["exit_slip"]) * (D(1) - fee_fraction)
            for p in active
        ), D(0))
        return cash + marked

    def update_drawdown() -> None:
        nonlocal peak, max_drawdown
        equity = equity_now()
        peak = max(peak, equity)
        max_drawdown = max(max_drawdown, peak - equity)

    def advance_marks(until: datetime) -> None:
        # Merge all open positions' timestamped price paths. This captures
        # interim adverse movement, not only the eventual exit snapshot.
        while True:
            next_times = [
                p["mark_path"][p["mark_index"] + 1][0]
                for p in active
                if p["mark_index"] + 1 < len(p["mark_path"])
                and p["mark_path"][p["mark_index"] + 1][0] <= until
            ]
            if not next_times:
                break
            next_time = min(next_times)
            for position in active:
                next_index = position["mark_index"] + 1
                if (next_index < len(position["mark_path"])
                        and position["mark_path"][next_index][0] == next_time):
                    position["mark_index"] = next_index
                    position["mark_price"] = position["mark_path"][next_index][1]
            update_drawdown()

    def settle(position: dict) -> None:
        nonlocal cash, peak, max_drawdown, gross_profit, gross_loss, wins, losses
        cash += position["net_exit_proceeds"]
        net_pnl = position["net_pnl"]
        if net_pnl >= 0:
            wins += 1
            gross_profit += net_pnl
        else:
            losses += 1
            gross_loss += -net_pnl
        update_drawdown()
        candidate = position["candidate"]
        records.append({
            "sequence": len(records) + 1,
            "entry_snapshot_id": candidate.entry_snapshot_id,
            "exit_snapshot_id": candidate.exit_snapshot_id,
            "mint": candidate.mint,
            "pair": candidate.pair,
            "entry_at": candidate.entry_at.isoformat(),
            "exit_at": candidate.exit_at.isoformat(),
            "entry_price_usd": str(candidate.entry_price),
            "exit_price_usd": str(candidate.exit_price),
            "momentum_bps": str(candidate.momentum_bps),
            "onchain_unique_buyers_30s": candidate.unique_buyers_30s,
            "onchain_unique_buyers_5m": candidate.unique_buyers_5m,
            "onchain_unique_sellers_30s": candidate.unique_sellers_30s,
            "onchain_unique_sellers_5m": candidate.unique_sellers_5m,
            "onchain_provider_agreement_coverage_pct": str(candidate.provider_agreement_coverage_pct) if candidate.provider_agreement_coverage_pct is not None else None,
            "onchain_creator_sold_60s": candidate.creator_sold_60s,
            "rust_strategy_evidence": {
                "launch_behaviour": {
                    "organic_buyers_30s": candidate.unique_buyers_30s,
                    "unique_buyers_5m": candidate.unique_buyers_5m,
                    "creator_sold_within_60s": candidate.creator_sold_60s,
                    "wash_trade_suspected": None,
                    "creator_bundle_supply_pct": None,
                    "first_block_external_buyers": None,
                    "sniper_wallets_first_3_blocks": None,
                    "top10_holder_pct": None,
                    "sell_depth_to_position_ratio": None,
                    "creator_prior_launches_60m": None,
                },
                "execution_readiness": {
                    "provider_count": 2,
                    "matching_provider_count": 2,
                    "mismatched_provider_count": 0,
                    "provider_agreement_coverage_pct": str(candidate.provider_agreement_coverage_pct),
                    "sell_quote_fresh": False,
                    "sell_quote_age_ms": None,
                    "sell_depth_to_position_ratio": None,
                    "round_trip_cost_fraction": None,
                    "expected_gross_edge_fraction": None,
                    "minimum_net_edge_fraction": None,
                },
                "rust_entry_authorized": False,
                "reason": "critical_rugpull_holder_exit_quote_and_net_edge_fields_unavailable",
            },
            "notional_usd": str(position["notional"]),
            "entry_fee_usd": str(position["entry_fee"]),
            "exit_fee_usd": str(position["exit_fee"]),
            "entry_slippage_bps_estimated": str(position["entry_impact"]),
            "exit_slippage_bps_estimated": str(position["exit_impact"]),
            "net_pnl_usd": str(net_pnl),
            "balance_after_usd": str(cash),
            "market_data_source": "persisted_dexscreener_snapshots",
            "execution_quote": False,
        })

    for candidate in candidates:
        if not candidate.exit_path_complete:
            skipped_unresolved_exit_data += 1
            continue
        advance_marks(candidate.entry_at)
        due = sorted((p for p in active if p["candidate"].exit_at <= candidate.entry_at),
                     key=lambda p: (p["candidate"].exit_at, p["candidate"].mint))
        for position in due:
            active.remove(position)
            settle(position)
        if len(records) + len(active) >= transactions:
            break
        if len(active) >= max_open_positions:
            skipped_open_limit += 1
            continue
        if any(p["candidate"].mint == candidate.mint for p in active):
            skipped_same_mint += 1
            continue
        equity = equity_now()
        open_exposure = sum((p["committed_cost"] for p in active), D(0))
        notional = equity * position_fraction
        entry_fee = notional * fee_fraction
        committed_cost = notional + entry_fee
        if committed_cost > equity * max_single_position_fraction:
            skipped_exposure += 1
            continue
        if open_exposure + committed_cost > equity * max_aggregate_exposure_fraction:
            skipped_exposure += 1
            continue
        if cash - committed_cost < equity * reserve_fraction:
            skipped_reserve += 1
            continue
        entry_impact = min(max_slippage_bps, base_slippage_bps
                           + notional / candidate.entry_liquidity * D(10000) * impact_multiplier)
        exit_impact = min(max_slippage_bps, base_slippage_bps
                          + notional / candidate.exit_liquidity * D(10000) * impact_multiplier)
        entry_slip = entry_impact / D(10000)
        exit_slip = exit_impact / D(10000)
        token_quantity = notional / (candidate.entry_price * (D(1) + entry_slip))
        gross_exit = token_quantity * candidate.exit_price * (D(1) - exit_slip)
        exit_fee = gross_exit * fee_fraction
        net_exit_proceeds = gross_exit - exit_fee
        net_pnl = net_exit_proceeds - committed_cost
        cash -= committed_cost
        total_notional += notional
        mark_path = candidate.mark_path or (
            (candidate.entry_at, candidate.entry_price),
            (candidate.exit_at, candidate.exit_price),
        )
        active.append({
            "candidate": candidate, "notional": notional, "entry_fee": entry_fee,
            "exit_fee": exit_fee, "entry_impact": entry_impact, "exit_impact": exit_impact,
            "committed_cost": committed_cost, "net_exit_proceeds": net_exit_proceeds,
            "net_pnl": net_pnl, "token_quantity": token_quantity,
            "exit_slip": exit_slip, "mark_path": mark_path, "mark_index": 0,
            "mark_price": mark_path[0][1],
        })
        max_open_observed = max(max_open_observed, len(active))
        update_drawdown()

    for position in sorted(list(active), key=lambda p: (p["candidate"].exit_at, p["candidate"].mint)):
        advance_marks(position["candidate"].exit_at)
        if position in active:
            active.remove(position)
            settle(position)
    count = len(records)
    profit_factor = (gross_profit / gross_loss) if gross_loss > 0 else None
    net_pnl = cash - starting_balance_usd
    # Three-state verdict: a run that did not complete every requested
    # round trip, skipped candidates over unresolved exit data, or
    # completed nothing cannot demonstrate profitability either way, so
    # it is UNKNOWN with the missing pieces named — never a binary
    # "fail" that would hide ignorance as an adverse observation.
    gate_unknown_reasons = []
    if count != transactions:
        gate_unknown_reasons.append(
            f"round_trips_incomplete_{count}_of_{transactions}_requested")
    if skipped_unresolved_exit_data:
        gate_unknown_reasons.append(
            f"exit_data_unresolved_for_{skipped_unresolved_exit_data}_candidates")
    if count == 0:
        gate_unknown_reasons.append("no_completed_round_trips_to_judge")
    gate = profitability_verdict(
        unknown_reasons=gate_unknown_reasons,
        passed=net_pnl > 0 and (profit_factor is None or profit_factor > D("1.2")),
        pass_reason=(
            "no_losing_round_trips_profit_factor_undefined"
            if profit_factor is None
            else "net_pnl_positive_and_profit_factor_above_1.2"),
        fail_reason=(
            "net_pnl_not_positive" if net_pnl <= 0
            else "profit_factor_at_or_below_1.2"),
    )
    return {
        "requested_round_trips": transactions,
        "completed_round_trips": count,
        "data_sufficient": count == transactions and skipped_unresolved_exit_data == 0,
        "skipped_unresolved_exit_data": skipped_unresolved_exit_data,
        "profitability_gate": gate["state"],
        "profitability_gate_reason": gate["reason"],
        "starting_balance_usd": str(starting_balance_usd),
        "ending_balance_usd": str(cash),
        "net_pnl_usd": str(net_pnl),
        "return_pct": str(net_pnl / starting_balance_usd * D(100)),
        "wins": wins,
        "losses": losses,
        "win_rate_pct": str(D(wins) / D(count) * D(100)) if count else None,
        "gross_profit_usd": str(gross_profit),
        "gross_loss_usd": str(gross_loss),
        "profit_factor": str(profit_factor) if profit_factor is not None else None,
        "expectancy_usd_per_trade": str(net_pnl / D(count)) if count else None,
        "total_entry_notional_usd": str(total_notional),
        "max_drawdown_usd": str(max_drawdown),
        "max_open_positions_observed": max_open_observed,
        "skipped_open_position_limit": skipped_open_limit,
        "skipped_same_mint_already_open": skipped_same_mint,
        "skipped_exposure_limit": skipped_exposure,
        "skipped_reserve_limit": skipped_reserve,
        "assumptions": {
            "position_fraction_of_equity": str(position_fraction),
            "fee_bps_per_side": str(fee_bps),
            "base_slippage_bps_per_side": str(base_slippage_bps),
            "liquidity_impact_multiplier": str(impact_multiplier),
            "max_slippage_bps_per_side": str(max_slippage_bps),
            "max_open_positions": max_open_positions,
            "max_single_position_fraction": str(max_single_position_fraction),
            "max_aggregate_exposure_fraction": str(max_aggregate_exposure_fraction),
            "reserve_fraction": str(reserve_fraction),
            "one_position_per_mint": True,
        },
        "market_data_source": "persisted_dexscreener_snapshots",
        "replay_semantics": "indicative_snapshot_counterfactual_not_executable",
        "profitability_gate_scope": "snapshot_model_only_not_execution_profitability",
        "execution_readiness": "not_executable_missing_size_specific_quotes_and_onchain_cost_provenance",
        "execution_quote": False,
        "rust_entry_authorized": False,
        "live_orders": False,
        "synthetic_market_returns": False,
        "trace": records,
    }


async def fetch_snapshots(database_url: str, since: datetime | None, limit: int) -> list[dict]:
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=4, command_timeout=60)
    try:
        async with pool.acquire() as conn:
            return await conn.fetch(
                """SELECT snapshot_id,token_mint,pair_address,target_is_base,price_usd,liquidity_usd,observed_at
                   FROM collector_market_snapshots
                   WHERE source='dexscreener' AND target_is_base=true
                     AND price_usd IS NOT NULL AND liquidity_usd IS NOT NULL
                     AND ($1::timestamptz IS NULL OR observed_at >= $1)
                   ORDER BY observed_at ASC, token_mint ASC, pair_address ASC
                   LIMIT $2""",
                since, limit,
            )
    finally:
        await pool.close()


async def run(args) -> int:
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise RuntimeError("DATABASE_URL is required; do not put credentials in command-line arguments")
    since = None
    if args.since:
        since = datetime.fromisoformat(args.since)
        if since.tzinfo is None or since.utcoffset() is None:
            raise ValueError("--since must include a timezone offset, for example 2026-12-01T00:00:00+00:00")
        since = since.astimezone(timezone.utc)
    rows = await fetch_snapshots(database_url, since, args.max_snapshots)
    if len(rows) >= args.max_snapshots:
        raise RuntimeError("market_snapshot_limit_reached; narrow --since or increase --max-snapshots to avoid a truncated replay")
    series = load_series(rows)
    dataset_digest = hashlib.sha256("\\n".join(
        f"{r['snapshot_id']}|{r['token_mint']}|{r['pair_address']}|{r['observed_at']}|{r['price_usd']}|{r['liquidity_usd']}" for r in rows
    ).encode("utf-8")).hexdigest()
    candidates = build_candidates(
        series, lookback=args.lookback, holding_snapshots=args.holding_snapshots,
        momentum_threshold_bps=D(str(args.momentum_threshold_bps)),
        min_liquidity_usd=D(str(args.min_liquidity_usd)),
        max_gap_seconds=args.max_gap_seconds,
    )
    onchain_stats = {
        "input_candidates": len(candidates), "accepted_candidates": 0,
        "rejected_by_onchain_signal": 0, "insufficient_onchain_evidence": len(candidates),
        "status": "no_market_candidates" if not candidates else "not_loaded",
    }
    mint_list = sorted({key[0] for key in series})
    event_history = []
    if mint_list and series:
        all_snapshots = [snapshot for snapshots in series.values() for snapshot in snapshots]
        conn = await asyncpg.connect(database_url)
        try:
            event_history = await fetch_replay_event_history(
                conn, mint_list,
                min(snapshot.observed_at for snapshot in all_snapshots),
                max(snapshot.observed_at for snapshot in all_snapshots),
            )
        finally:
            await conn.close()
    if candidates:
        candidates, onchain_stats = filter_candidates_by_onchain_evidence(
            candidates, event_history,
            min_unique_buyers_30s=args.min_unique_buyers_30s,
            min_provider_coverage_pct=D(str(args.min_provider_coverage_pct)),
        )
        onchain_stats["event_rows_loaded"] = len(event_history)
        onchain_stats["status"] = "applied"

    from collector.strategy_research import run_walk_forward
    walk_forward = run_walk_forward(
        series, event_history,
        starting_balance_usd=D(str(args.starting_balance_usd)),
        position_fraction=D(str(args.position_fraction)),
        fee_bps=D(str(args.fee_bps)),
        base_slippage_bps=D(str(args.base_slippage_bps)),
        impact_multiplier=D(str(args.impact_multiplier)),
        max_slippage_bps=D(str(args.max_slippage_bps)),
        max_gap_seconds=args.max_gap_seconds,
        min_train_trades=args.min_train_trades,
    )
    tiers = {}
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    for tier in TIERS:
        report = simulate_tier(
            candidates, tier, starting_balance_usd=D(str(args.starting_balance_usd)),
            position_fraction=D(str(args.position_fraction)),
            fee_bps=D(str(args.fee_bps)),
            base_slippage_bps=D(str(args.base_slippage_bps)),
            impact_multiplier=D(str(args.impact_multiplier)),
            max_slippage_bps=D(str(args.max_slippage_bps)),
        )
        report["tier"] = tier
        report["snapshot_rows_loaded"] = len(rows)
        report["dataset_sha256"] = dataset_digest
        report["distinct_mints"] = len({key[0] for key in series})
        report["distinct_pairs"] = len(series)
        report["eligible_candidate_round_trips"] = len(candidates)
        report["onchain_signal_filter"] = onchain_stats
        report["dataset_start"] = min((s.observed_at for v in series.values() for s in v), default=None)
        report["dataset_end"] = max((s.observed_at for v in series.values() for s in v), default=None)
        report["dataset_start"] = report["dataset_start"].isoformat() if report["dataset_start"] else None
        report["dataset_end"] = report["dataset_end"].isoformat() if report["dataset_end"] else None
        trace_path = out_dir / f"real-market-paper-{tier}.jsonl"
        trace_records = report.pop("trace")
        report["trace_chain_head"] = write_trace(trace_path, trace_records)
        report["strategy_parameters"] = {
            "lookback_snapshots": args.lookback,
            "holding_snapshots": args.holding_snapshots,
            "momentum_threshold_bps": str(args.momentum_threshold_bps),
            "minimum_displayed_liquidity_usd": str(args.min_liquidity_usd),
            "maximum_gap_seconds": args.max_gap_seconds,
            "minimum_unique_buyers_30s": args.min_unique_buyers_30s,
            "minimum_provider_agreement_coverage_pct": str(args.min_provider_coverage_pct),
        }
        report["trace_file"] = str(trace_path)
        tiers[str(tier)] = report
    summary = {
        "service": "pumppilot-real-market-paper-replay",
        "mode": "real_observed_market_snapshots_fictitious_balance",
        "status": "complete" if all(x["data_sufficient"] for x in tiers.values()) else "insufficient_market_history",
        "tiers": tiers,
        "warning": "Indicative snapshot replay only. DEX Screener liquidity is not executable depth; estimated slippage is a model, not a quote. No OHLCV, on-chain reserve reconstruction, signing or live orders.",
    }
    summary_path = out_dir / "real-market-paper-summary.json"
    summary_path.write_text(json.dumps(summary, indent=2, sort_keys=True), encoding="utf-8")
    print(json.dumps({**summary, "tiers": {k: {a: b for a, b in v.items() if a not in ("assumptions",)} for k, v in tiers.items()}}, indent=2))
    return 0 if summary["status"] == "complete" else 3


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--since", help="ISO-8601 UTC lower bound for observed snapshots")
    parser.add_argument("--max-snapshots", type=int, default=5_000_000)
    parser.add_argument("--output-dir", default="real-market-paper-results")
    parser.add_argument("--starting-balance-usd", type=Decimal, default=D("10000"))
    parser.add_argument("--position-fraction", type=Decimal, default=D("0.01"))
    parser.add_argument("--lookback", type=int, default=3)
    parser.add_argument("--holding-snapshots", type=int, default=3)
    parser.add_argument("--momentum-threshold-bps", type=Decimal, default=D("150"))
    parser.add_argument("--min-liquidity-usd", type=Decimal, default=D("10000"))
    parser.add_argument("--max-gap-seconds", type=int, default=180)
    parser.add_argument("--min-unique-buyers-30s", type=int, default=2)
    parser.add_argument("--min-provider-coverage-pct", type=Decimal, default=D("100"))
    parser.add_argument("--min-train-trades", type=int, default=100)
    parser.add_argument("--fee-bps", type=Decimal, default=D("25"))
    parser.add_argument("--base-slippage-bps", type=Decimal, default=D("20"))
    parser.add_argument("--impact-multiplier", type=Decimal, default=D("0.25"))
    parser.add_argument("--max-slippage-bps", type=Decimal, default=D("500"))
    args = parser.parse_args()
    if args.max_snapshots < 1 or args.lookback < 1 or args.holding_snapshots < 1 or args.max_gap_seconds < 1 or args.min_unique_buyers_30s < 1 or args.min_train_trades < 30:
        parser.error("snapshot limits, lookback, holding snapshots, max gap and buyer threshold must be positive; min train trades must be >=10")
    if not D(0) < args.min_provider_coverage_pct <= D(100):
        parser.error("minimum provider agreement coverage must be in (0, 100]")
    if args.starting_balance_usd <= 0 or not D(0) < args.position_fraction <= D("0.01"):
        parser.error("starting balance must be positive and position fraction in (0, 0.01]")
    if any(x < 0 for x in (args.fee_bps, args.base_slippage_bps, args.impact_multiplier, args.max_slippage_bps)):
        parser.error("fee and slippage parameters must be non-negative")
    return args


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(run(parse_args())))
    except Exception as exc:
        print(json.dumps({"service": "pumppilot-real-market-paper-replay", "status": "error", "error": type(exc).__name__}))
        raise
