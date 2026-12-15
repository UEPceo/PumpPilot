"""Read-only, cost-exact edge study over Pump ``TradeEvent`` evidence.

Purpose: decide with data which entry hypotheses deserve PAPER time and which
must be killed. It never places orders, never writes to the database and
never relaxes a gate; its only output is a JSON report.

Method
* Events per mint ordered by (slot, transaction_index, event_index) -- the
  slot-local replay order of migration 077; rows without a transaction index
  sort after indexed rows in the same slot. Every entry is simulated
  on the reserves *after* a configurable latency delay (slots), never on the
  signal event itself (no look-ahead).
* Exact constant-product curve math in integer lamports with protocol +
  creator fees (ceil rounding, like ``pumpfun_curve_quotes``); when the entry
  event carries ``fee_basis_points``/``creator_fee_basis_points`` (migration
  076) those observed values are used, else the configured defaults. Block0
  fee when
  the fill lands in the mint's creation slot, plus fixed lamport costs per
  side (network + priority + tip).
* Exits on net sell value: take-profit, stop-loss, time stop, or the last
  observed reserves (flagged ``censored``).
* Chronological train/test split by mint first-seen slot. Wallet selection
  for ``smart_wallet_follow`` uses train only. Verdicts use test only.
* Newey-West HAC standard error over trades ordered by entry; LCB at 95%
  one-sided. Kill criteria: too few trades, LCB <= 0, or not better than the
  random-entry control.

Usage
  python -m collector.edge_event_study --jsonl events.jsonl --out report.json
  python -m collector.edge_event_study --database-url "$DATABASE_URL" --since-hours 72
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import math
import sys
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from typing import Any, Iterable

INITIAL_REAL_TOKEN_RESERVES = 793_100_000_000_000  # 793.1M tokens, 6 decimals
LAMPORTS_PER_SOL = 1_000_000_000


@dataclass(frozen=True)
class CostModel:
    protocol_fee_bps: int = 95
    creator_fee_bps: int = 30
    block0_fee_bps: int = 100
    network_fee_lamports: int = 5_000
    priority_fee_lamports: int = 1_000_000
    tip_lamports: int = 100_000

    def fixed_per_side(self) -> int:
        return self.network_fee_lamports + self.priority_fee_lamports + self.tip_lamports


@dataclass(frozen=True)
class StudyConfig:
    size_lamports: int = 100_000_000  # 0.1 SOL
    delay_slots: int = 1
    take_profit: float = 0.35
    stop_loss: float = 0.20
    max_hold_seconds: int = 600
    train_fraction: float = 0.6
    min_test_trades: int = 30
    hac_lags: int = 5
    z: float = 1.645
    breadth_buyers: int = 8
    breadth_window_seconds: int = 30
    smart_top_k: int = 25
    smart_min_trades: int = 3
    graduation_progress: float = 0.70
    random_entry_rate: float = 0.02
    costs: CostModel = field(default_factory=CostModel)


def _fee(amount: int, bps: int) -> int:
    return (amount * bps + 9_999) // 10_000 if amount > 0 and bps > 0 else 0


def buy_tokens(vsol: int, vtok: int, real_tok: int, lamports: int, fee_bps: int) -> int:
    pool_in = lamports - _fee(lamports, fee_bps)
    if pool_in <= 0 or vsol <= 0 or vtok <= 0:
        return 0
    k = vsol * vtok
    new_sol = vsol + pool_in
    new_tok = (k + new_sol - 1) // new_sol
    out = vtok - new_tok
    return out if 0 < out <= real_tok else 0


def sell_lamports(vsol: int, vtok: int, tokens: int, fee_bps: int) -> int:
    if tokens <= 0 or vsol <= 0 or vtok <= 0:
        return 0
    k = vsol * vtok
    new_tok = vtok + tokens
    new_sol = (k + new_tok - 1) // new_tok
    gross = max(0, vsol - new_sol)
    return max(0, gross - _fee(gross, fee_bps))


def _int(v: Any) -> int:
    return int(v) if v is not None else 0


def normalize(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "signature": row.get("signature"), "slot": _int(row["slot"]), "event_index": _int(row.get("event_index")),
        "mint": row["mint"], "user": row.get("user_wallet") or row.get("user"), "is_buy": bool(row["is_buy"]),
        "sol_amount": _int(row.get("sol_amount")), "token_amount": _int(row.get("token_amount")),
        "vsol": _int(row["virtual_sol_reserves"]), "vtok": _int(row["virtual_token_reserves"]),
        "real_tok": _int(row["real_token_reserves"]),
        "ts": _int(row.get("event_timestamp", row.get("timestamp"))),
        "tx_index": _int(row["transaction_index"]) if row.get("transaction_index") is not None else None,
        "fee_bps": (_int(row["fee_basis_points"]) + _int(row["creator_fee_basis_points"]))
                   if row.get("fee_basis_points") is not None and row.get("creator_fee_basis_points") is not None
                   else None,
    }


def group_by_mint(rows: Iterable[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    seen: set[tuple] = set()
    by_mint: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for raw in rows:
        e = normalize(raw)
        key = (e["signature"], e["event_index"])  # dedupe multi-provider rows
        if e["signature"] is not None and key in seen:
            continue
        seen.add(key)
        by_mint[e["mint"]].append(e)
    for events in by_mint.values():
        events.sort(key=lambda e: (e["slot"], e["tx_index"] is None,
                                   e["tx_index"] or 0, e["event_index"]))
    return dict(by_mint)


def simulate(events: list[dict[str, Any]], signal_i: int, cfg: StudyConfig) -> dict[str, Any] | None:
    """Enter after latency on the first event with slot >= signal slot + delay."""
    target = events[signal_i]["slot"] + cfg.delay_slots
    entry_i = next((j for j in range(signal_i, len(events)) if events[j]["slot"] >= target), None)
    if entry_i is None:
        return None
    entry = events[entry_i]
    creation_slot = events[0]["slot"]
    c = cfg.costs
    fee_bps = entry.get("fee_bps")
    if fee_bps is None:
        fee_bps = c.protocol_fee_bps + c.creator_fee_bps
    buy_bps = fee_bps + (c.block0_fee_bps if entry["slot"] == creation_slot else 0)
    tokens = buy_tokens(entry["vsol"], entry["vtok"], entry["real_tok"], cfg.size_lamports, buy_bps)
    if tokens <= 0:
        return None
    cost = cfg.size_lamports + c.fixed_per_side()
    # Observed reserves never include our own fill: shift them by our impact
    # so the exit is quoted against a curve that already holds our buy.
    pool_in = cfg.size_lamports - _fee(cfg.size_lamports, buy_bps)

    def exit_value(e: dict[str, Any]) -> int:
        return sell_lamports(e["vsol"] + pool_in, e["vtok"] - tokens, tokens, fee_bps) - c.fixed_per_side()

    reason, exit_e = "censored", entry
    value = exit_value(entry)
    for j in range(entry_i + 1, len(events)):
        e = events[j]
        if e["vtok"] <= tokens:
            continue
        value = exit_value(e)
        ret = value / cost - 1
        exit_e = e
        if ret >= cfg.take_profit:
            reason = "take_profit"
            break
        if ret <= -cfg.stop_loss:
            reason = "stop_loss"
            break
        if e["ts"] - entry["ts"] >= cfg.max_hold_seconds:
            reason = "time_stop"
            break
        if e["real_tok"] == 0:
            reason = "graduated"
            break
    return {
        "mint": entry.get("mint"), "entry_slot": entry["slot"], "entry_ts": entry["ts"],
        "exit_slot": exit_e["slot"], "exit_reason": reason, "net_return": value / cost - 1,
    }


# ---- hypotheses -----------------------------------------------------------

def signal_early_breadth(events, cfg, _ctx) -> int | None:
    t0 = events[0]["ts"]
    buyers: set[str] = set()
    for i, e in enumerate(events):
        if e["ts"] - t0 > cfg.breadth_window_seconds:
            return None
        if e["is_buy"]:
            buyers.add(e["user"])
            if len(buyers) >= cfg.breadth_buyers:
                return i
    return None


def signal_graduation(events, cfg, _ctx) -> int | None:
    for i, e in enumerate(events):
        progress = 1 - e["real_tok"] / INITIAL_REAL_TOKEN_RESERVES
        if e["real_tok"] > 0 and progress >= cfg.graduation_progress:
            return i
    return None


def signal_smart_wallet(events, _cfg, ctx) -> int | None:
    smart = ctx.get("smart_wallets") or set()
    return next((i for i, e in enumerate(events) if e["is_buy"] and e["user"] in smart), None)


def signal_random(events, cfg, _ctx) -> int | None:
    for i, e in enumerate(events):
        h = hashlib.sha256(f"{e['mint']}:{i}".encode()).digest()
        if int.from_bytes(h[:8], "big") / 2**64 < cfg.random_entry_rate:
            return i
    return None


HYPOTHESES = {
    "early_buyer_breadth": signal_early_breadth,
    "smart_wallet_follow": signal_smart_wallet,
    "graduation_proximity": signal_graduation,
    "random_entry_control": signal_random,
}


def select_smart_wallets(train: dict[str, list[dict[str, Any]]], cfg: StudyConfig) -> set[str]:
    """Wallets with best realized SOL PnL on closed train positions (sells - buys)."""
    flows: dict[str, dict[str, list[int]]] = defaultdict(lambda: defaultdict(lambda: [0, 0, 0]))
    for mint, events in train.items():
        for e in events:
            f = flows[e["user"]][mint]
            if e["is_buy"]:
                f[0] += e["sol_amount"]
                f[2] += e["token_amount"]
            else:
                f[1] += e["sol_amount"]
                f[2] -= e["token_amount"]
    scored = []
    for wallet, mints in flows.items():
        closed = [(b, s) for b, s, open_tok in mints.values() if b > 0 and s > 0 and open_tok <= 0]
        if len(closed) < cfg.smart_min_trades:
            continue
        pnl = sum(s - b for b, s in closed)
        if pnl > 0:
            scored.append((pnl, wallet))
    scored.sort(reverse=True)
    return {w for _, w in scored[: cfg.smart_top_k]}


# ---- statistics -----------------------------------------------------------

def hac_summary(returns: list[float], lags: int, z: float) -> dict[str, Any]:
    n = len(returns)
    if n == 0:
        return {"n": 0, "mean": None, "hac_se": None, "lcb": None, "win_rate": None}
    mean = sum(returns) / n
    d = [r - mean for r in returns]
    var = sum(x * x for x in d) / n
    L = min(lags, n - 1)
    for lag in range(1, L + 1):
        w = 1 - lag / (L + 1)
        var += 2 * w * sum(d[t] * d[t - lag] for t in range(lag, n)) / n
    se = math.sqrt(max(var, 0.0) / n) if n > 1 else None
    return {
        "n": n, "mean": mean, "hac_se": se, "lcb": mean - z * se if se is not None else None,
        "win_rate": sum(r > 0 for r in returns) / n,
    }


def verdict(test: dict[str, Any], control_mean: float | None, cfg: StudyConfig) -> str:
    if test["n"] < cfg.min_test_trades or test["lcb"] is None:
        return "insufficient_evidence"
    if test["lcb"] <= 0:
        return "kill_lcb_not_positive"
    if control_mean is not None and test["mean"] <= control_mean:
        return "kill_not_better_than_random"
    return "paper_candidate"


def run_study(rows: Iterable[dict[str, Any]], cfg: StudyConfig | None = None) -> dict[str, Any]:
    cfg = cfg or StudyConfig()
    by_mint = group_by_mint(rows)
    ordered = sorted(by_mint, key=lambda m: (by_mint[m][0]["slot"], m))
    cut = int(len(ordered) * cfg.train_fraction)
    train = {m: by_mint[m] for m in ordered[:cut]}
    test = {m: by_mint[m] for m in ordered[cut:]}
    ctx = {"smart_wallets": select_smart_wallets(train, cfg)}
    results: dict[str, Any] = {}
    for name, fn in HYPOTHESES.items():
        split_stats = {}
        for split_name, split in (("train", train), ("test", test)):
            trades = []
            for events in split.values():
                i = fn(events, cfg, ctx)
                if i is not None:
                    t = simulate(events, i, cfg)
                    if t is not None:
                        trades.append(t)
            trades.sort(key=lambda t: (t["entry_slot"], t["mint"]))
            stats = hac_summary([t["net_return"] for t in trades], cfg.hac_lags, cfg.z)
            reasons: dict[str, int] = defaultdict(int)
            for t in trades:
                reasons[t["exit_reason"]] += 1
            stats["exit_reasons"] = dict(reasons)
            split_stats[split_name] = stats
        results[name] = split_stats
    control = results["random_entry_control"]["test"]["mean"]
    for name, r in results.items():
        r["verdict"] = "control" if name == "random_entry_control" else verdict(r["test"], control, cfg)
    return {
        "schema": "edge_event_study.v1",
        "mints": {"total": len(ordered), "train": len(train), "test": len(test)},
        "smart_wallets_selected": len(ctx["smart_wallets"]),
        "config": asdict(cfg),
        "hypotheses": results,
        "live_trading": "blocked",  # this tool never changes gates
    }


async def _load_db(url: str, since_hours: int, max_rows: int) -> list[dict[str, Any]]:
    try:
        import asyncpg
    except ImportError as exc:
        raise RuntimeError("asyncpg_required_for_postgres_mode") from exc
    conn = await asyncpg.connect(url, command_timeout=180, server_settings={
        "default_transaction_read_only": "on",
        "statement_timeout": "170000",
        "idle_in_transaction_session_timeout": "5000",
    })
    try:
        rows = await conn.fetch(
            """SELECT DISTINCT ON (signature, event_index)
                      signature, event_index, transaction_index, slot, mint, user_wallet,
                      is_buy, sol_amount, token_amount, virtual_sol_reserves,
                      virtual_token_reserves, real_token_reserves, event_timestamp,
                      fee_basis_points, creator_fee_basis_points
               FROM collector_pump_trade_events
               WHERE received_at >= now() - make_interval(hours => $1)
                 AND (quote_mint IS NULL OR quote_mint IN
                      ('11111111111111111111111111111111','So11111111111111111111111111111111111111112'))
               ORDER BY signature, event_index,
                        (transaction_index IS NULL), received_at
               LIMIT $2""", since_hours, max_rows + 1)
        if len(rows) > max_rows:
            raise RuntimeError("edge_study_row_cap_reached_narrow_time_range")
        return [dict(r) for r in rows]
    finally:
        await conn.close()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument("--jsonl")
    src.add_argument("--database-url")
    p.add_argument("--since-hours", type=int, default=72)
    p.add_argument("--max-rows", type=int, default=2_000_000)
    p.add_argument("--size-sol", type=float, default=0.1)
    p.add_argument("--delay-slots", type=int, default=1)
    p.add_argument("--out")
    a = p.parse_args(argv)
    if a.jsonl:
        with open(a.jsonl, encoding="utf-8") as fh:
            rows = [json.loads(line) for line in fh if line.strip()]
    else:
        rows = asyncio.run(_load_db(a.database_url, a.since_hours, a.max_rows))
    cfg = StudyConfig(size_lamports=int(a.size_sol * LAMPORTS_PER_SOL), delay_slots=a.delay_slots)
    report = json.dumps(run_study(rows, cfg), indent=2, default=str)
    if a.out:
        with open(a.out, "w", encoding="utf-8") as fh:
            fh.write(report)
    else:
        sys.stdout.write(report + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
