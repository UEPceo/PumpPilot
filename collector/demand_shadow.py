"""Demand-floor shadow telemetry (batch 12, 2026-12-23).

Measurement only: counts how many hot snapshots would pass
alternative demand floors so the operator can tell missing
opportunities from over-strict filters with data. Nothing here
feeds the gate, ranking or decision quote; every snapshot is
persisted with shadow_authorizes=false (DB CHECK) and the live
gate stays organic>=8 / unique>=20.
"""
from __future__ import annotations

ORGANIC_FLOORS = (5, 6, 7, 8)
UNIQUE_FLOORS = (14, 16, 18, 20)
LIVE_ORGANIC_MIN = 8
LIVE_UNIQUE_MIN = 20


def _count(value) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def shadow_floors(organic_buyers_30s, unique_buyers_5m) -> dict:
    """Pass/fail per alternative floor; unknown stays unknown."""
    organic = _count(organic_buyers_30s)
    unique = _count(unique_buyers_5m)
    floors = {}
    for organic_min in ORGANIC_FLOORS:
        for unique_min in UNIQUE_FLOORS:
            key = f"o{organic_min}_u{unique_min}"
            if organic is None or unique is None:
                floors[key] = None
            else:
                floors[key] = bool(
                    organic >= organic_min and unique >= unique_min)
    return {
        "floors": floors,
        "live_gate_pass": floors[f"o{LIVE_ORGANIC_MIN}_u{LIVE_UNIQUE_MIN}"],
        "deficit_organic": (
            None if organic is None
            else max(0, LIVE_ORGANIC_MIN - organic)),
        "deficit_unique": (
            None if unique is None
            else max(0, LIVE_UNIQUE_MIN - unique)),
        "shadow_authorizes": False,
    }
