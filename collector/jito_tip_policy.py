"""Read-only Jito landed-tip floor parsing and net-edge-constrained planning.

The public tip-floor percentiles are market observations, not inclusion
probabilities or guarantees. This module never sends transactions and refuses
to recommend a tip without route-specific, empirically calibrated landing
probabilities and a positive incremental expected value.
"""
from __future__ import annotations

import json
import math
import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR
from typing import Any

JITO_TIP_FLOOR_URL = "https://bundles.jito.wtf/api/v1/bundles/tip_floor"
LAMPORTS_PER_SOL = Decimal(1_000_000_000)
MAX_TIP_FLOOR_RESPONSE_BYTES = 256_000
PERCENTILE_FIELDS = {
    "p25": "landed_tips_25th_percentile",
    "p50": "landed_tips_50th_percentile",
    "p75": "landed_tips_75th_percentile",
    "p95": "landed_tips_95th_percentile",
    "p99": "landed_tips_99th_percentile",
}


class JitoTipPolicyError(ValueError):
    pass


def load_jito_tip_floor_probe_config(env=None) -> tuple[bool, float, int]:
    """Read-only tip-floor sampler settings; disabled unless explicitly enabled."""
    env = os.environ if env is None else env
    raw = str(env.get("JITO_TIP_FLOOR_PROBE_ENABLED", "false")).strip().lower()
    if raw not in {"true", "false", "1", "0"}:
        raise RuntimeError("jito_tip_floor_probe_enabled_invalid")
    enabled = raw in {"true", "1"}
    if not enabled:
        return False, 60.0, 3
    try:
        interval = float(env.get("JITO_TIP_FLOOR_PROBE_INTERVAL_SECONDS", "60"))
        timeout = int(env.get("JITO_TIP_FLOOR_PROBE_TIMEOUT_SECONDS", "3"))
    except (TypeError, ValueError) as exc:
        raise RuntimeError("jito_tip_floor_probe_timing_invalid") from exc
    if not math.isfinite(interval) or not 30 <= interval <= 600:
        raise RuntimeError("jito_tip_floor_probe_interval_out_of_range")
    if not 1 <= timeout <= 10:
        raise RuntimeError("jito_tip_floor_probe_timeout_out_of_range")
    return enabled, interval, timeout


@dataclass(frozen=True)
class JitoTipFloorSnapshot:
    observed_at: datetime
    percentile_lamports: dict[str, int]
    ema_p50_lamports: int


@dataclass(frozen=True)
class JitoTipPlan:
    status: str
    reason: str
    route_mode: str
    requested_percentile: str
    selected_percentile: str | None
    tip_lamports: int
    max_economic_tip_lamports: int
    p_landed_without_tip: Decimal
    p_landed_with_tip: Decimal
    expected_incremental_value_lamports: int
    snapshot_age_ms: int


def _decimal(value: Any, field: str) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        raise JitoTipPolicyError(f"{field}_invalid")
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise JitoTipPolicyError(f"{field}_invalid") from None
    if not result.is_finite() or result < 0:
        raise JitoTipPolicyError(f"{field}_invalid")
    return result


def _sol_to_lamports(value: Any, field: str) -> int:
    amount = _decimal(value, field) * LAMPORTS_PER_SOL
    return int(amount.to_integral_value(rounding=ROUND_CEILING))


def _parse_time(value: Any) -> datetime:
    if not isinstance(value, str) or not value:
        raise JitoTipPolicyError("tip_floor_timestamp_missing")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise JitoTipPolicyError("tip_floor_timestamp_invalid") from None
    if parsed.tzinfo is None:
        raise JitoTipPolicyError("tip_floor_timestamp_timezone_missing")
    return parsed.astimezone(timezone.utc)


async def fetch_jito_tip_floor(
    session: Any,
    *,
    now: datetime,
    max_age_seconds: int = 30,
    timeout_seconds: int = 3,
) -> JitoTipFloorSnapshot:
    """Fetch the public Jito REST snapshot with bounded bytes and freshness checks."""
    if (isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, int)
            or timeout_seconds <= 0):
        raise JitoTipPolicyError("timeout_seconds_invalid")
    async with session.get(
        JITO_TIP_FLOOR_URL, timeout=timeout_seconds,
    ) as response:
        if response.status != 200:
            raise JitoTipPolicyError("tip_floor_http_status_invalid")
        raw = await response.content.read(MAX_TIP_FLOOR_RESPONSE_BYTES + 1)
    if len(raw) > MAX_TIP_FLOOR_RESPONSE_BYTES:
        raise JitoTipPolicyError("tip_floor_response_too_large")
    try:
        payload = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise JitoTipPolicyError("tip_floor_json_invalid") from None
    return parse_jito_tip_floor_payload(
        payload, now=now, max_age_seconds=max_age_seconds,
    )


def parse_jito_tip_floor_payload(
    payload: Any,
    *,
    now: datetime,
    max_age_seconds: int = 30,
    max_future_skew_seconds: int = 5,
) -> JitoTipFloorSnapshot:
    """Parse Jito's REST array, choose its newest row and enforce freshness."""
    if not isinstance(now, datetime) or now.tzinfo is None:
        raise JitoTipPolicyError("clock_must_be_timezone_aware")
    if (isinstance(max_age_seconds, bool) or not isinstance(max_age_seconds, int)
            or max_age_seconds <= 0):
        raise JitoTipPolicyError("max_age_seconds_invalid")
    if (isinstance(max_future_skew_seconds, bool)
            or not isinstance(max_future_skew_seconds, int)
            or max_future_skew_seconds < 0):
        raise JitoTipPolicyError("future_skew_seconds_invalid")
    if not isinstance(payload, list) or not payload:
        raise JitoTipPolicyError("tip_floor_payload_empty_or_invalid")
    rows: list[tuple[datetime, dict[str, Any]]] = []
    for row in payload:
        if not isinstance(row, dict):
            raise JitoTipPolicyError("tip_floor_row_invalid")
        rows.append((_parse_time(row.get("time")), row))
    observed_at, row = max(rows, key=lambda item: item[0])
    now_utc = now.astimezone(timezone.utc)
    age = now_utc - observed_at
    if age > timedelta(seconds=max_age_seconds):
        raise JitoTipPolicyError("tip_floor_stale")
    if age < -timedelta(seconds=max_future_skew_seconds):
        raise JitoTipPolicyError("tip_floor_timestamp_in_future")

    values = {
        key: _sol_to_lamports(row.get(field), field)
        for key, field in PERCENTILE_FIELDS.items()
    }
    ema = _sol_to_lamports(row.get("ema_landed_tips_50th_percentile"),
                           "ema_landed_tips_50th_percentile")
    ordered = [values[key] for key in ("p25", "p50", "p75", "p95", "p99")]
    if ordered != sorted(ordered):
        raise JitoTipPolicyError("tip_floor_percentiles_not_monotonic")
    return JitoTipFloorSnapshot(observed_at, values, ema)


async def persist_jito_tip_floor_snapshot(pool: Any, snapshot: JitoTipFloorSnapshot) -> None:
    """Persist one validated public tip-floor observation idempotently.

    These observations are descriptive market data only. Callers must not use
    them as route-specific landing probabilities or as an executable tip plan.
    """
    if not isinstance(snapshot, JitoTipFloorSnapshot):
        raise JitoTipPolicyError("tip_floor_snapshot_invalid")
    values = snapshot.percentile_lamports
    ordered = [values.get(key) for key in ("p25", "p50", "p75", "p95", "p99")]
    if (any(isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in ordered)
            or ordered != sorted(ordered)
            or isinstance(snapshot.ema_p50_lamports, bool)
            or not isinstance(snapshot.ema_p50_lamports, int)
            or snapshot.ema_p50_lamports < 0
            or snapshot.observed_at.tzinfo is None):
        raise JitoTipPolicyError("tip_floor_snapshot_invalid")
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO collector_jito_tip_floor_observations
               (observed_at,p25_lamports,p50_lamports,p75_lamports,p95_lamports,
                p99_lamports,ema_p50_lamports)
               VALUES($1,$2,$3,$4,$5,$6,$7)
               ON CONFLICT(observed_at) DO NOTHING""",
            snapshot.observed_at,
            values["p25"], values["p50"], values["p75"], values["p95"],
            values["p99"], snapshot.ema_p50_lamports,
        )


def plan_jito_tip(
    snapshot: JitoTipFloorSnapshot,
    *,
    now: datetime,
    route_mode: str,
    requested_percentile: str,
    net_edge_lamports: int,
    p_landed_without_tip: Decimal | str | float,
    p_landed_with_tip: Decimal | str | float,
    max_tip_lamports: int,
    max_snapshot_age_seconds: int = 30,
) -> JitoTipPlan:
    """Choose a quote-only tip only when measured uplift pays for the tip.

    Economic cap = edge * (P(land|tip)-P(land|no-tip)) / P(land|tip).
    This compares expected net value with/without tipping, assuming the
    transaction's tip is paid only when the transaction lands. Callers must
    calibrate both probabilities for the same route, urgency, regime and
    percentile; the Jito floor itself does not provide these probabilities.
    """
    if route_mode not in ("send_bundle", "send_transaction"):
        raise JitoTipPolicyError("jito_route_mode_invalid")
    if requested_percentile not in PERCENTILE_FIELDS:
        raise JitoTipPolicyError("jito_percentile_invalid")
    for name, value in (("net_edge_lamports", net_edge_lamports),
                        ("max_tip_lamports", max_tip_lamports),
                        ("max_snapshot_age_seconds", max_snapshot_age_seconds)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise JitoTipPolicyError(f"{name}_invalid")
    if max_snapshot_age_seconds == 0:
        raise JitoTipPolicyError("max_snapshot_age_seconds_invalid")
    if now.tzinfo is None:
        raise JitoTipPolicyError("clock_must_be_timezone_aware")
    age_ms = int((now.astimezone(timezone.utc) - snapshot.observed_at).total_seconds() * 1000)
    if age_ms < -5_000 or age_ms > max_snapshot_age_seconds * 1000:
        raise JitoTipPolicyError("tip_floor_snapshot_not_fresh")
    p0 = _decimal(p_landed_without_tip, "p_landed_without_tip")
    p1 = _decimal(p_landed_with_tip, "p_landed_with_tip")
    if p0 > 1 or p1 > 1:
        raise JitoTipPolicyError("landing_probability_out_of_range")
    economic_cap = 0
    if net_edge_lamports > 0 and p1 > p0 and p1 > 0:
        economic_cap = int(
            (Decimal(net_edge_lamports) * (p1 - p0) / p1)
            .to_integral_value(rounding=ROUND_FLOOR)
        )
    cap = min(economic_cap, max_tip_lamports)
    if cap <= 0:
        return JitoTipPlan(
            "disabled", "no_positive_measured_incremental_value", route_mode,
            requested_percentile, None, 0, economic_cap, p0, p1, 0, age_ms,
        )
    # Do not silently downgrade to a different percentile: p1 is calibrated
    # for the requested percentile only. A lower tier needs its own measured
    # landing-probability pair and a separate plan request.
    if snapshot.percentile_lamports[requested_percentile] > cap:
        return JitoTipPlan(
            "disabled", "market_tip_floor_exceeds_net_edge_cap", route_mode,
            requested_percentile, None, 0, economic_cap, p0, p1, 0, age_ms,
        )
    selected = requested_percentile
    tip = snapshot.percentile_lamports[selected]
    incremental = int((p1 - p0) * Decimal(net_edge_lamports) - p1 * Decimal(tip))
    if incremental <= 0:
        return JitoTipPlan(
            "disabled", "tip_has_no_positive_incremental_expectancy", route_mode,
            requested_percentile, None, 0, economic_cap, p0, p1, 0, age_ms,
        )
    return JitoTipPlan(
        "quote_only", "within_net_edge_and_empirical_landing_cap", route_mode,
        requested_percentile, selected, tip, economic_cap, p0, p1, incremental, age_ms,
    )
