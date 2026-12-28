"""Hourly intensity profile: redistribute a fixed work budget by CET hour.

Approved by the operator on 2026-12-28 ("implementa el resto de
medidas"): the collector's uniform cycles spend the same effort at
13:00 CET -- the historical trough -- as at 09:00, when candidate
supply is ~3x higher. This module carries ONE versioned table of
per-hour multipliers (Europe/Madrid) and the bounded scaling helpers
the consumers share:

* candidate discovery (evaluation feed): the per-cycle limit scales
  WITH the multiplier;
* snapshot hydration: the rotation-lane due age scales AGAINST it
  (hot and near-gate lanes keep their own evidence-critical ages);
* graduated shadow (M3): the cycle limit scales with it and the
  re-evaluation spacing against it.

The table is a redistribution, not an increase: its mean is 1.0, so
the daily totals stay what they were, and every multiplier sits
inside [MULTIPLIER_FLOOR, MULTIPLIER_CAP] -- the floor is the
dead-window guarantee: no hour ever drops to zero coverage by
design (the 2026-12-27 midday window came from a coupling failure,
and this profile must never be able to recreate one on purpose).

Data base (measured on production 2026-12-28, read-only, bounded
statement_timeout): candidate first_seen and token launches per CET
hour over 7 days (combined supply index), strategy observations
over 3 days (flat ~40-50k/h: the system side is uniform today),
first_hot_at over its first ~24 h, and the 20 historical deep
evaluations (13/20 at 01:00-05:00, 7/20 at 19:00-21:00 CET), which
motivated the modest x1.15 night tilt for 19:00-04:00 before
clamping. Full derivation in docs/HOURLY_INTENSITY_PROFILE.md.

Rollback is one env var: COLLECTOR_HOURLY_PROFILE_MODE=off makes
every consumer see multiplier 1.0, bit-identical to the pre-profile
behaviour.
"""
from __future__ import annotations

import os
from datetime import datetime
from zoneinfo import ZoneInfo

PROFILE_VERSION = "2026-12-28.v1"
PROFILE_TIMEZONE = "Europe/Madrid"
_CET = ZoneInfo(PROFILE_TIMEZONE)

# Hard bounds for every table entry and every scaled result's driver.
# The floor is what keeps a trough hour covered; the cap is what
# keeps a peak hour inside the free-tier pacing and DB contention
# envelope the uniform cycles already respect.
MULTIPLIER_FLOOR = 0.5
MULTIPLIER_CAP = 1.5

# Multipliers by CET hour (index 0 = 00:00-00:59). Mean is 1.0 by
# construction (see the derivation in the module docstring): peaks
# 06:00-09:00 and 21:00-22:00 at the cap side, troughs 12:00-14:00
# and 02:00-05:00 at the floor side, US-session evening lifted by
# the night tilt.
MULTIPLIERS_CET: tuple[float, ...] = (
    1.00, 0.95, 0.72, 0.66, 0.59, 0.69,  # 00-05
    1.44, 1.32, 1.37, 1.44, 0.91, 0.69,  # 06-11
    0.72, 0.68, 0.57, 0.79, 1.03, 1.05,  # 12-17
    1.18, 1.13, 1.26, 1.44, 1.44, 0.92,  # 18-23
)


def _validate_table(table: tuple[float, ...]) -> None:
    """Fail closed at import if a future edit breaks the invariants.

    A malformed profile must never reach a consumer: wrong length,
    an out-of-bounds entry, or a mean that drifts from 1.0 (which
    would silently turn redistribution into a budget change) all
    stop the collector at startup instead of skewing the cycles.
    """
    if len(table) != 24:
        raise ValueError("hourly_profile_table_length_invalid")
    for value in table:
        if not MULTIPLIER_FLOOR <= value <= MULTIPLIER_CAP:
            raise ValueError("hourly_profile_multiplier_out_of_bounds")
    mean = sum(table) / len(table)
    if not 0.98 <= mean <= 1.02:
        raise ValueError("hourly_profile_mean_not_neutral")


_validate_table(MULTIPLIERS_CET)


def profile_enabled(environ: dict | None = None) -> bool:
    """Env master switch; default on, explicit off only.

    Mirrors the graduated shadow convention: anything but an
    explicit false value keeps the profile active, and the mode is
    read from the caller's environ when one is passed (the shadow
    cycle threads its own environ through for tests).
    """
    raw = (environ or os.environ).get("COLLECTOR_HOURLY_PROFILE_MODE")
    if raw is None:
        return True
    return raw.strip().lower() not in {"false", "0", "no", "off"}


def cet_hour(now: datetime | None = None) -> int:
    """Europe/Madrid hour (0-23) for an aware datetime (default: now)."""
    moment = now or datetime.now(_CET)
    if moment.tzinfo is None:
        raise ValueError("hourly_profile_now_must_be_aware")
    return moment.astimezone(_CET).hour


def multiplier_for_hour(hour: int) -> float:
    """Table lookup for a CET hour; the pure core of the profile."""
    if not 0 <= int(hour) <= 23:
        raise ValueError("hourly_profile_hour_out_of_range")
    return MULTIPLIERS_CET[int(hour)]


def current_multiplier(*, now: datetime | None = None,
                       environ: dict | None = None) -> float:
    """Active multiplier: 1.0 when the profile is off (pre-profile
    behaviour), else the table entry for the current CET hour."""
    if not profile_enabled(environ):
        return 1.0
    return multiplier_for_hour(cet_hour(now))


def scaled_work(base: int, *, minimum: int, maximum: int,
                now: datetime | None = None,
                environ: dict | None = None) -> int:
    """Scale a per-cycle work quantum WITH the multiplier.

    Used for cycle limits (discovery candidates, shadow mints):
    peak hours judge more per cycle, trough hours fewer, and the
    caller's bounds keep the result inside the range the consumer
    already validates for its env-configured base.
    """
    value = round(int(base) * current_multiplier(now=now, environ=environ))
    return max(int(minimum), min(int(maximum), value))


def scaled_due_seconds(base: float, *, minimum: float, maximum: float,
                       now: datetime | None = None,
                       environ: dict | None = None) -> float:
    """Scale a due age AGAINST the multiplier.

    Used for freshness spacings (snapshot rotation due age, shadow
    re-evaluation minutes): peak hours refresh sooner, trough hours
    wait longer, so the same daily request/DB budget lands where
    the opportunities historically are.
    """
    multiplier = current_multiplier(now=now, environ=environ)
    value = float(base) / multiplier
    return max(float(minimum), min(float(maximum), value))
