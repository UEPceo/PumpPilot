"""Issue a one-time device pairing code from an operator-controlled environment."""
from __future__ import annotations

import argparse
import asyncio
import os
import secrets
import uuid

import asyncpg

from .auth import ALLOWED_SCOPES, hash_secret


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    issue = sub.add_parser("issue")
    issue.add_argument("--scopes", default="graph:read,wallet:read,market:read,assistant:chat,strategy:read,events:read")
    issue.add_argument("--ttl-minutes", type=int, default=10)
    return parser.parse_args()


async def issue(args):
    scopes = sorted(set(part.strip() for part in args.scopes.split(",") if part.strip()))
    if not scopes or any(scope not in ALLOWED_SCOPES for scope in scopes):
        raise SystemExit("scopes must be selected from graph:read, wallet:read, market:read, assistant:chat, strategy:read, strategy:control, lab:read, lab:write, events:read")
    if not 1 <= args.ttl_minutes <= 30:
        raise SystemExit("pairing code TTL must be between 1 and 30 minutes")
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise SystemExit("DATABASE_URL is required")
    code = secrets.token_urlsafe(32)
    conn = await asyncpg.connect(database_url, command_timeout=15)
    try:
        await conn.execute(
            """INSERT INTO collector_pairing_codes
               (id,code_hash,scopes,expires_at)
               VALUES($1,$2,$3,now()+($4 * interval '1 minute'))""",
            uuid.uuid4(), hash_secret(code), scopes, args.ttl_minutes,
        )
    finally:
        await conn.close()
    print("One-time pairing code (display once; do not commit or log it):")
    print(code)
    print(f"Scopes: {','.join(scopes)} | expires in {args.ttl_minutes} minutes")


async def main():
    args = parse_args()
    if args.command == "issue":
        await issue(args)


if __name__ == "__main__":
    asyncio.run(main())
