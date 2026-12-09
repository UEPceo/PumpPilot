"""Operator CLI for the global LIVE kill switch (audit 2026-12-09 §6 F1).

``engage`` halts LIVE entries immediately: it disarms every live control
and freezes every paper account in one transaction. ``release`` clears only
the latch and requires ``--confirm``; it does NOT unfreeze paper accounts
(operator unpause / risk review per account) and does NOT re-arm live
controls (separate audited arming path, not yet implemented). ``status``
reports the latch state. Every transition is logged at CRITICAL by the
server module and appended to ``live_kill_switch_events``.

This CLI never signs, broadcasts, moves funds or arms LIVE.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os

import asyncpg

from .live_kill_switch import (
    engage_kill_switch, get_kill_switch_status, release_kill_switch,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    engage = subparsers.add_parser("engage", help="halt LIVE entries immediately")
    engage.add_argument("--operator-id", required=True)
    engage.add_argument("--reason", required=True)
    release = subparsers.add_parser("release", help="explicit re-arm of the latch only")
    release.add_argument("--operator-id", required=True)
    release.add_argument("--reason", required=True)
    release.add_argument(
        "--confirm", action="store_true",
        help="explicit acknowledgement that the latch is being released",
    )
    subparsers.add_parser("status", help="report the latch state")
    return parser.parse_args()


async def main() -> None:
    args = parse_args()
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise SystemExit("DATABASE_URL is required")
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=1, command_timeout=15)
    try:
        try:
            if args.command == "engage":
                result = await engage_kill_switch(
                    pool, operator_id=args.operator_id, reason=args.reason,
                )
            elif args.command == "release":
                result = await release_kill_switch(
                    pool, operator_id=args.operator_id, reason=args.reason,
                    confirm=args.confirm,
                )
            else:
                result = await get_kill_switch_status(pool)
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
    finally:
        await pool.close()
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    asyncio.run(main())
