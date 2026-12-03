"""Read-only, reproducible export and accounting audit for a PumpPilot paper account.

This report does not infer causal loss reasons. It separates realized paper fills,
decision opportunities, and counterfactual shadow labels so they cannot be mixed.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from collections import Counter, defaultdict
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import asyncpg


def _json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, dict):
        return {str(k): _json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(v) for v in value]
    return value


def _object(value: Any) -> dict:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (ValueError, TypeError):
            return {}
    return value if isinstance(value, dict) else {}


def _decimal(value: Any) -> Decimal:
    try:
        result = Decimal(str(value))
    except Exception:
        return Decimal(0)
    return result if result.is_finite() else Decimal(0)


def build_report(account: dict, positions: list[dict], fills: list[dict],
                 decisions: list[dict], shadow: list[dict]) -> dict:
    fills_by_position: dict[str, list[dict]] = defaultdict(list)
    for fill in fills:
        fills_by_position[str(fill["position_id"])].append(fill)

    trade_rows = []
    closed = [p for p in positions if p["status"] == "closed"]
    pnl_values = []
    gross_profit = Decimal(0)
    gross_loss = Decimal(0)
    total_fees = Decimal(0)
    unclassified_loss = Decimal(0)
    sell_slippage = []
    exit_intent_loss_distribution: dict[str, Decimal] = defaultdict(Decimal)
    reconciliation_failures = 0

    for position in sorted(positions, key=lambda p: (str(p.get("opened_at")), str(p["position_id"]))):
        rows = sorted(fills_by_position.get(str(position["position_id"]), []),
                      key=lambda f: (str(f.get("occurred_at")), int(f.get("fill_index", 0))))
        buys = [f for f in rows if f["side"] == "buy"]
        sells = [f for f in rows if f["side"] == "sell"]
        buy_fees = sum((_decimal(f["fee_sol"]) for f in buys), Decimal(0))
        sell_fees = sum((_decimal(f["fee_sol"]) for f in sells), Decimal(0))
        sell_pnl = sum((_decimal(f["realized_net_pnl_sol"]) for f in sells), Decimal(0))
        position_pnl = _decimal(position.get("realized_net_pnl_sol"))
        delta = position_pnl - sell_pnl
        if position["status"] == "closed" and (not sells or abs(delta) > Decimal("0.000000000001")):
            reconciliation_failures += 1
        decision = _object(position.get("decision") or {})
        evidence = _object(decision.get("evidence") or {})
        if position["status"] == "closed":
            pnl_values.append(position_pnl)
            if position_pnl > 0:
                gross_profit += position_pnl
            elif position_pnl < 0:
                gross_loss += -position_pnl
                unclassified_loss += -position_pnl
            for sell in sells:
                sell_pnl_value = _decimal(sell.get("realized_net_pnl_sol"))
                if sell_pnl_value < 0:
                    reason = sell.get("exit_reason") or "unknown"
                    exit_intent_loss_distribution[str(reason)] += -sell_pnl_value
            total_fees += buy_fees + sell_fees
            sell_slippage.extend(_decimal(f["slippage_fraction"]) for f in sells)
        trade_rows.append({
            "position_id": position["position_id"],
            "mint": position["mint"],
            "status": position["status"],
            "mode": position["position_mode"],
            "opened_at": _json_value(position.get("opened_at")),
            "closed_at": _json_value(position.get("closed_at")),
            "decision": _json_value(decision),
            "evidence": _json_value(evidence),
            "fills": _json_value(rows),
            "buy_fill_count": len(buys),
            "sell_fill_count": len(sells),
            "buy_fees_sol": str(buy_fees),
            "sell_fees_sol": str(sell_fees),
            "realized_net_pnl_sol": str(position_pnl),
            "sell_fill_pnl_sum_sol": str(sell_pnl),
            "pnl_reconciliation_delta_sol": str(delta),
            "exit_reason_breakdown": _json_value({
                str(reason): {
                    "sell_fill_count": sum(1 for fill in sells if (fill.get("exit_reason") or "unknown") == reason),
                    "negative_realized_pnl_sol": str(sum(
                        (-_decimal(fill.get("realized_net_pnl_sol")) for fill in sells
                         if (fill.get("exit_reason") or "unknown") == reason
                         and _decimal(fill.get("realized_net_pnl_sol")) < 0),
                        Decimal(0),
                    )),
                }
                for reason in sorted({str(fill.get("exit_reason") or "unknown") for fill in sells})
            }),
            "loss_attribution_status": (
                "exit_intent_recorded_not_causal"
                if sells and all(fill.get("exit_reason") for fill in sells)
                else "unclassified_exit_reason_missing"
            ),
        })

    wins = sum(1 for value in pnl_values if value > 0)
    losses = sum(1 for value in pnl_values if value < 0)
    total_pnl = sum(pnl_values, Decimal(0))
    profit_factor = gross_profit / gross_loss if gross_loss > 0 else None
    starting_capital = _decimal(account.get("starting_capital_sol"))
    realized_equity = starting_capital
    realized_peak = starting_capital
    realized_max_drawdown = Decimal(0)
    for position in sorted(closed, key=lambda p: (str(p.get("closed_at")), str(p["position_id"]))):
        realized_equity += _decimal(position.get("realized_net_pnl_sol"))
        realized_peak = max(realized_peak, realized_equity)
        realized_max_drawdown = max(realized_max_drawdown, realized_peak - realized_equity)

    action_counts = Counter(str(row["action"]) for row in decisions)
    shadow_groups: dict[tuple[int, str], list[dict]] = defaultdict(list)
    for row in shadow:
        shadow_groups[(int(row["horizon_seconds"]), str(row["decision_action"]))].append(row)
    shadow_summary = []
    for (horizon, action), rows in sorted(shadow_groups.items()):
        returns = [_decimal(row["shadow_return_fraction"]) for row in rows]
        shadow_summary.append({
            "horizon_seconds": horizon,
            "decision_action": action,
            "samples": len(rows),
            "mean_shadow_return_fraction": str(sum(returns, Decimal(0)) / len(returns)),
            "label_type": "counterfactual_snapshot_path_not_executable_pnl",
        })

    return {
        "schema_version": 1,
        "report_type": "read_only_paper_account_attribution",
        "account": _json_value(account),
        "data_sources": {
            "realized": "paper_positions_and_paper_fills",
            "opportunities": "paper_strategy_observations",
            "counterfactual": "paper_strategy_shadow_outcomes",
        },
        "summary": {
            "positions_total": len(positions),
            "positions_closed": len(closed),
            "positions_open": len(positions) - len(closed),
            "closed_wins": wins,
            "closed_losses": losses,
            "closed_zero_pnl": len(closed) - wins - losses,
            "win_rate_pct": str(Decimal(wins) * 100 / len(closed)) if closed else None,
            "realized_net_pnl_sol": str(total_pnl),
            "realized_return_on_starting_capital_pct": (
                str(total_pnl / starting_capital * 100) if starting_capital > 0 else None
            ),
            "realized_close_sequence_max_drawdown_sol": str(realized_max_drawdown),
            "profit_factor": str(profit_factor) if profit_factor is not None else None,
            "fees_sol": str(total_fees),
            "unclassified_loss_sol": str(unclassified_loss),
            "sell_fill_slippage_fraction_mean": (
                str(sum(sell_slippage, Decimal(0)) / len(sell_slippage)) if sell_slippage else None
            ),
            "closed_position_pnl_reconciliation_failures": reconciliation_failures,
            "realized_metrics_reconciliation_valid": reconciliation_failures == 0,
            "exit_intent_loss_distribution_sol": {
                reason: str(amount) for reason, amount in sorted(exit_intent_loss_distribution.items())
            },
            "loss_cause_attribution": "not_causal_root_cause_exit_intent_only",
        },
        "opportunity_counts": dict(sorted(action_counts.items())),
        "opportunities": _json_value(decisions),
        "shadow_outcomes": shadow_summary,
        "trades": trade_rows,
        "integrity": {
            "closed_position_pnl_must_equal_sum_of_sell_fill_realized_pnl": True,
            "counterfactual_labels_excluded_from_realized_metrics": True,
            "missing_exit_reason_is_not_guessed": True,
        },
    }


async def export_account(database_url: str, account_id: str) -> dict:
    account_uuid = UUID(account_id)
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=3, command_timeout=30)
    try:
        async with pool.acquire() as conn:
            account = await conn.fetchrow(
                """SELECT account_id,account_mode,label,starting_capital_sol,created_at,
                          paused,entries_frozen
                   FROM paper_accounts WHERE account_id=$1""", account_uuid
            )
            if account is None:
                raise ValueError("paper_account_not_found")
            positions = await conn.fetch(
                """SELECT p.position_id,p.mint,p.position_mode,p.status,p.opened_at,p.closed_at,
                          p.realized_net_pnl_sol,p.remaining_token_quantity,p.remaining_cost_basis_sol,
                          d.action,d.score,d.research_mode,d.stages_passed,d.stages_total,
                          d.reasons,d.evidence,d.engine_version,d.observed_at
                   FROM paper_positions p
                   JOIN paper_decisions d ON d.decision_id=p.decision_id
                   WHERE p.account_id=$1 ORDER BY p.opened_at,p.position_id""", account_uuid
            )
            position_ids = [row["position_id"] for row in positions]
            fills = []
            if position_ids:
                fills = await conn.fetch(
                    """SELECT f.position_id,f.fill_index,f.side,f.filled_size_sol,f.token_quantity,
                              f.effective_price,f.fee_sol,f.slippage_fraction,
                              f.realized_net_pnl_sol,f.exit_reason,f.exit_context,f.occurred_at
                       FROM paper_fills f JOIN paper_positions p ON p.position_id=f.position_id
                       WHERE p.account_id=$1 ORDER BY f.position_id,f.occurred_at,f.fill_index""",
                    account_uuid
                )
            decisions = await conn.fetch(
                """SELECT observation_id,mint,action,score,research_mode,stages_passed,
                          stages_total,reasons,evidence,engine_version,observed_at_ms
                   FROM paper_strategy_observations WHERE account_id=$1
                   ORDER BY observed_at_ms,observation_id""", account_uuid
            )
            shadow = await conn.fetch(
                """SELECT horizon_seconds,decision_action,shadow_return_fraction
                   FROM paper_strategy_shadow_outcomes WHERE account_id=$1
                   ORDER BY observed_at_ms,observation_id,horizon_seconds""", account_uuid
            )
        position_rows = []
        for row in positions:
            item = dict(row)
            item["decision"] = {
                "action": item.pop("action"),
                "score": item.pop("score"),
                "research_mode": item.pop("research_mode"),
                "stages_passed": item.pop("stages_passed"),
                "stages_total": item.pop("stages_total"),
                "reasons": item.pop("reasons"),
                "evidence": item.pop("evidence"),
                "engine_version": item.pop("engine_version"),
                "observed_at": item.pop("observed_at"),
            }
            position_rows.append(item)
        return build_report(dict(account), position_rows,
                            [dict(r) for r in fills], [dict(r) for r in decisions],
                            [dict(r) for r in shadow])
    finally:
        await pool.close()


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--account-id", required=True)
    parser.add_argument("--output", help="JSON output path; defaults to stdout")
    args = parser.parse_args()
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise SystemExit("DATABASE_URL is required")
    report = await export_account(database_url, args.account_id)
    rendered = json.dumps(_json_value(report), indent=2, ensure_ascii=False, sort_keys=True)
    if args.output:
        Path(args.output).write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)


if __name__ == "__main__":
    asyncio.run(main())
