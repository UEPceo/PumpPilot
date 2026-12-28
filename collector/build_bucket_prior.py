"""Offline constructor for the educational-prior artifact (F1).

Builds a versioned ``BucketPrior`` artifact from counterfactual
shadow outcomes (``paper_strategy_shadow_outcomes``) exactly as the
2026-12-27 design specifies:

* pooled across regimes — the shadow rows carry no regime/setup
  evidence (measured: 0 of ~134k rows), so a per-bucket prior would
  be fabrication, not learning;
* primary horizon 900 s (the 300 s pool centres identically; the
  design measurement covers both);
* source window at most 14 days — older shadow data is archaeology;
* gross shadow returns winsorized to [-0.99, +2.0] (unclipped price
  ratios of dead pairs are meaningless), then netted with the repo's
  own cost treatment: the flat 2.06% round-trip haircut asserted by
  the strategy-evidence tests plus a prudent 0.5% exit-slippage
  allowance — the same treatment the design measurement used, which
  centres the current pool near **-3.0% per trade**: a faithful
  prior today is a negative prior;
* kappa pseudo-values = the deterministic equispaced quantiles of
  the net pool (no RNG: the artifact is auditable value by value),
  kappa = 5 by default and hard-capped at 10 (MIN_SAMPLES/3 of the
  learner — a prior alone can never reach the estimation minimum).

The artifact is a *belief*, never evidence: it is stored in
``paper_edge_prior_artifacts`` (migration 160), read only by the
daemon's shadow estimator, and has no route to the learner ledger
or the walk-forward graduation gate. Building one is an operator
act: run this script, review the printed artifact like a small PR,
and only then re-run with ``--insert``.

Data access mirrors shadow_walk_forward.py: Postgres via
``DATABASE_URL`` (single bounded read-only SELECT; run only when
the VPS is idle) or ``--input-json`` for a fully offline build from
an export. Credentials are never accepted as CLI arguments.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import math
import os
import sys
import time
from decimal import Decimal
from pathlib import Path

SOURCE = "synthetic_prior"
TABLE = "paper_strategy_shadow_outcomes"
DEFAULT_HORIZON_SECONDS = 900
DEFAULT_WINDOW_DAYS = 14
DEFAULT_KAPPA = 5
MAX_KAPPA = 10
ROUND_TRIP_HAIRCUT = 0.0206
EXIT_SLIPPAGE_HAIRCUT = 0.005
WINSOR_MIN = -0.99
WINSOR_MAX = 2.0
MAX_ROWS = 1_000_000

FETCH_POOL_SQL = """SELECT account_id, observation_id, horizon_seconds,
       observed_at_ms, shadow_return_fraction
FROM paper_strategy_shadow_outcomes
WHERE horizon_seconds = $1
  AND observed_at_ms >= $2 AND observed_at_ms < $3
ORDER BY observed_at_ms ASC, observation_id ASC
LIMIT $4"""


def validate_kappa(kappa: int) -> int:
    """kappa is bounded by construction, never clamped in silence."""
    if isinstance(kappa, bool) or not isinstance(kappa, int) or not 1 <= kappa <= MAX_KAPPA:
        raise ValueError(
            f"kappa_out_of_bounds: expected an integer in [1, {MAX_KAPPA}], got {kappa!r}")
    return kappa


def _finite_fraction(value) -> float | None:
    """Return ``value`` as a finite float, or None when unusable.

    The two data paths hand the constructor different numeric types:
    the JSON export yields int/float, while asyncpg returns the
    ``numeric`` column ``shadow_return_fraction`` as ``Decimal``.
    Both are accepted with identical strictness — bools, non-numeric
    values and non-finite values (including Decimal NaN/Infinity)
    are never usable. The conversion is the plain ``float()`` of the
    exact value, so a Decimal row and its float twin produce the
    identical pool and dataset digest.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        return None
    result = float(value)
    return result if math.isfinite(result) else None


def net_pool(rows: list[dict], *, horizon_seconds: int,
             window_start_ms: int, window_end_ms: int) -> tuple[list[float], dict]:
    """Validate, window-filter and net the raw shadow rows.

    Returns the net return pool (chronological) and the rejection
    accounting. A row is rejected — never clipped or imputed — when
    it is outside the horizon/window, non-finite, or below -1 (a
    price-path return under -100% is corrupt data, not a trade).
    Surviving gross values are winsorized to the design band and
    netted with the flat cost haircuts.
    """
    haircut = ROUND_TRIP_HAIRCUT + EXIT_SLIPPAGE_HAIRCUT
    pool: list[float] = []
    counts = {"rows_seen": 0, "rows_used": 0, "rejected_window": 0,
              "rejected_horizon": 0, "rejected_invalid": 0, "winsorized": 0}
    for row in rows:
        counts["rows_seen"] += 1
        if row.get("horizon_seconds") != horizon_seconds:
            counts["rejected_horizon"] += 1
            continue
        observed = row.get("observed_at_ms")
        if (isinstance(observed, bool) or not isinstance(observed, int)
                or not window_start_ms <= observed < window_end_ms):
            counts["rejected_window"] += 1
            continue
        gross = _finite_fraction(row.get("shadow_return_fraction"))
        if gross is None or gross < -1.0 or gross > 100.0:
            counts["rejected_invalid"] += 1
            continue
        clipped = min(max(gross, WINSOR_MIN), WINSOR_MAX)
        if clipped != gross:
            counts["winsorized"] += 1
        pool.append(clipped - haircut)
        counts["rows_used"] += 1
    return pool, counts


def equispaced_quantiles(values: list[float], kappa: int) -> list[float]:
    """Deterministic equispaced quantiles of the pool.

    The pseudo-values carry the pool's real dispersion (a constant
    pseudo-sample would make the HAC estimate None by design of the
    statistics module — fabricated certainty self-destructs).
    """
    validate_kappa(kappa)
    if len(values) < kappa:
        raise ValueError(
            f"pool_too_small: {len(values)} net values for kappa {kappa}")
    ordered = sorted(values)
    n = len(ordered)
    pseudo = []
    for i in range(kappa):
        position = (i + 0.5) / kappa * (n - 1)
        lower = math.floor(position)
        upper = math.ceil(position)
        fraction = position - lower
        pseudo.append(ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction)
    return pseudo


def dataset_digest(rows: list[dict], *, horizon_seconds: int,
                   window_start_ms: int, window_end_ms: int) -> str:
    """SHA-256 over the canonical used-row fields, order-independent."""
    def _usable(row) -> bool:
        if row.get("horizon_seconds") != horizon_seconds:
            return False
        observed = row.get("observed_at_ms")
        if (not isinstance(observed, int)
                or not window_start_ms <= observed < window_end_ms):
            return False
        fraction = _finite_fraction(row.get("shadow_return_fraction"))
        return fraction is not None and -1.0 <= fraction <= 100.0

    used = [row for row in rows if _usable(row)]
    ordered = sorted(
        used,
        key=lambda r: (str(r.get("account_id")), str(r.get("observation_id"))),
    )
    canonical = "\n".join(
        "|".join([
            str(row.get("account_id")), str(row.get("observation_id")),
            str(row.get("horizon_seconds")), str(row.get("observed_at_ms")),
            repr(_finite_fraction(row["shadow_return_fraction"])),
        ])
        for row in ordered
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_artifact(rows: list[dict], *, kappa: int = DEFAULT_KAPPA,
                   horizon_seconds: int = DEFAULT_HORIZON_SECONDS,
                   window_days: int = DEFAULT_WINDOW_DAYS,
                   built_at_ms: int | None = None) -> tuple[dict, dict]:
    """Build the artifact document from raw shadow rows (pure)."""
    validate_kappa(kappa)
    if window_days < 1 or window_days > 14:
        raise ValueError("window_out_of_bounds: the design caps the source window at 14 days")
    built = built_at_ms if built_at_ms is not None else int(time.time() * 1000)
    window_end_ms = built
    window_start_ms = built - window_days * 86_400_000
    pool, counts = net_pool(
        rows, horizon_seconds=horizon_seconds,
        window_start_ms=window_start_ms, window_end_ms=window_end_ms)
    pseudo = equispaced_quantiles(pool, kappa)
    prior_mean = sum(pseudo) / kappa
    artifact = {
        "source": SOURCE,
        "scope": "regime",
        "regime": None,
        "status": "active",
        "artifact_version": None,  # assigned by the ledger on insert
        "kappa": kappa,
        "pseudo_values": pseudo,
        "prior_mean": prior_mean,
        "built_at_ms": built,
        "dataset": {
            "table": TABLE,
            "horizon_seconds": horizon_seconds,
            "window_start_ms": window_start_ms,
            "window_end_ms": window_end_ms,
            "window_days": window_days,
            "n_rows": counts["rows_used"],
            "round_trip_haircut": ROUND_TRIP_HAIRCUT,
            "exit_slippage_haircut": EXIT_SLIPPAGE_HAIRCUT,
            "winsor_min": WINSOR_MIN,
            "winsor_max": WINSOR_MAX,
            "digest": dataset_digest(
                rows, horizon_seconds=horizon_seconds,
                window_start_ms=window_start_ms, window_end_ms=window_end_ms),
        },
    }
    return artifact, counts


async def fetch_pool_rows(database_url: str, *, horizon_seconds: int,
                          window_start_ms: int, window_end_ms: int,
                          limit: int = MAX_ROWS) -> list[dict]:
    """Single bounded read-only SELECT; run only when the VPS is idle."""
    import asyncpg  # Lazy: pure construction and tests must not need asyncpg.

    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2)
    try:
        async with pool.acquire() as conn:
            async with conn.transaction(readonly=True):
                records = await conn.fetch(
                    FETCH_POOL_SQL, horizon_seconds,
                    window_start_ms, window_end_ms, limit)
    finally:
        await pool.close()
    if len(records) >= limit:
        raise RuntimeError("shadow_row_limit_reached; narrow the window")
    return [dict(record) for record in records]


async def insert_artifact(database_url: str, artifact: dict) -> int:
    """Insert as the new active artifact, superseding the previous one.

    The version is assigned by the ledger (max + 1) inside the same
    transaction, so concurrent constructor runs cannot collide.
    Returns the assigned version.
    """
    import asyncpg

    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=2)
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    """UPDATE paper_edge_prior_artifacts
                       SET status='superseded',
                           status_reason='superseded_by_new_artifact',
                           updated_at=now()
                       WHERE status='active'"""
                )
                version = await conn.fetchval(
                    """INSERT INTO paper_edge_prior_artifacts
                       (version, source, scope, regime, kappa, pseudo_values,
                        prior_mean, dataset, built_at_ms, status)
                       SELECT COALESCE(MAX(version), 0) + 1,
                              $1, $2, $3, $4, $5::jsonb, $6, $7::jsonb, $8, 'active'
                       FROM paper_edge_prior_artifacts
                       RETURNING version""",
                    artifact["source"], artifact["scope"], artifact["regime"],
                    artifact["kappa"], json.dumps(artifact["pseudo_values"]),
                    artifact["prior_mean"], json.dumps(artifact["dataset"]),
                    artifact["built_at_ms"],
                )
    finally:
        await pool.close()
    return int(version)


def load_rows_from_json(path: Path) -> list[dict]:
    text = path.read_text(encoding="utf-8").strip()
    if not text:
        return []
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        parsed = None
    if isinstance(parsed, list):
        return parsed
    if isinstance(parsed, dict):
        return [parsed]
    return [json.loads(line) for line in text.splitlines() if line.strip()]


async def run(args) -> int:
    built_at_ms = int(time.time() * 1000)
    window_start_ms = built_at_ms - args.window_days * 86_400_000
    if args.input_json:
        rows = load_rows_from_json(Path(args.input_json))
        source = f"json_export:{args.input_json}"
    else:
        database_url = os.environ.get("DATABASE_URL")
        if not database_url:
            raise RuntimeError(
                "DATABASE_URL is required unless --input-json is given; "
                "never pass credentials as CLI arguments")
        rows = await fetch_pool_rows(
            database_url, horizon_seconds=args.horizon,
            window_start_ms=window_start_ms, window_end_ms=built_at_ms)
        source = f"postgres:{TABLE}"
    artifact, counts = build_artifact(
        rows, kappa=args.kappa, horizon_seconds=args.horizon,
        window_days=args.window_days, built_at_ms=built_at_ms)
    artifact["dataset"]["source"] = source
    print(json.dumps({"counts": counts, "artifact": artifact},
                     indent=2, sort_keys=True))
    if args.output:
        Path(args.output).write_text(
            json.dumps(artifact, indent=2, sort_keys=True), encoding="utf-8")
        print(f"artifact written to {args.output}", file=sys.stderr)
    if args.insert:
        database_url = os.environ.get("DATABASE_URL")
        if not database_url:
            raise RuntimeError("--insert requires DATABASE_URL")
        version = await insert_artifact(database_url, artifact)
        print(f"artifact inserted as version {version} (active)", file=sys.stderr)
    return 0


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-json",
                        help="Offline export (JSON array or NDJSON) instead of Postgres")
    parser.add_argument("--horizon", type=int, default=DEFAULT_HORIZON_SECONDS,
                        help="Shadow horizon seconds (default 900, the design's primary)")
    parser.add_argument("--window-days", type=int, default=DEFAULT_WINDOW_DAYS,
                        help="Source window in days (default and maximum 14)")
    parser.add_argument("--kappa", type=int, default=DEFAULT_KAPPA,
                        help=f"Pseudo-sample size (default {DEFAULT_KAPPA}, hard max {MAX_KAPPA})")
    parser.add_argument("--output", help="Also write the artifact JSON to this path")
    parser.add_argument("--insert", action="store_true",
                        help="Insert as the new active artifact (supersedes the current one)")
    args = parser.parse_args()
    try:
        validate_kappa(args.kappa)
    except ValueError as exc:
        parser.error(str(exc))
    if args.window_days < 1 or args.window_days > 14:
        parser.error("--window-days must be within [1, 14]")
    if args.horizon < 1:
        parser.error("--horizon must be positive")
    return args


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run(parse_args())))
