"""Apply database migrations before the process Compose asked to run.

`docker compose up` treats a one-shot migrate container that already exited 0
as satisfied and does not run new SQL. API and collector images therefore have
to migrate themselves, or they start against a schema older than their code.
"""
from __future__ import annotations

import os
import sys


def parse_module_command(argv: list[str]) -> tuple[str, list[str]]:
    """Return the collector module and arguments from a container command."""
    args = list(argv)
    if args and args[0].endswith("runtime_entry.py"):
        args = args[1:]
    if len(args) >= 3 and os.path.basename(args[0]).startswith("python") and args[1] == "-m":
        module = args[2]
        extra = args[3:]
    elif args and args[0].startswith("collector."):
        module = args[0]
        extra = args[1:]
    else:
        raise SystemExit("collector_runtime_command_unrecognized")
    if module == "collector.runtime_entry" or not _allowed_module(module):
        raise SystemExit(
            "collector_runtime_module_not_allowed: "
            f"{module!r} is not an allowed entrypoint; "
            "use 'python -m collector.<name>' where <name> is a single valid "
            "identifier (exactly one dot, no '.py' suffix, e.g. collector.api)"
        )
    return module, extra


def _allowed_module(module: str) -> bool:
    if not module.startswith("collector.") or module.count(".") != 1:
        return False
    name = module.split(".", 1)[1]
    return name.isidentifier() and name != "__init__"


async def _verify_schema_head() -> None:
    import asyncio
    from pathlib import Path

    import asyncpg

    from collector.database_url_guard import validated_database_url

    expected = {p.name for p in Path(__file__).with_name("migrations").glob("*.sql")}
    deadline = asyncio.get_running_loop().time() + float(
        os.getenv("PUMPPILOT_SCHEMA_WAIT_SECONDS", "900"))
    while True:
        try:
            conn = await asyncpg.connect(
                validated_database_url(os.getenv("DATABASE_URL", "")),
                timeout=5, command_timeout=5)
            try:
                applied = {r[0] for r in await conn.fetch(
                    "SELECT version FROM schema_migrations")}
            finally:
                await conn.close()
            if expected <= applied:
                return
            missing = sorted(expected - applied)
        except Exception as exc:  # DB not up yet / table absent
            missing = [f"unreachable:{type(exc).__name__}"]
        if asyncio.get_running_loop().time() > deadline:
            raise SystemExit(f"schema_head_not_applied missing={missing[:5]}")
        await asyncio.sleep(2)


def main(argv: list[str] | None = None) -> None:
    module, extra = parse_module_command(sys.argv if argv is None else argv)
    # Import after parsing so a rejected command does not open a database connection.
    import asyncio

    if module == "collector.migrate" or os.getenv("PUMPPILOT_RUN_MIGRATIONS") == "1":
        from collector.migrate import main as migrate_main

        asyncio.run(migrate_main())
    else:
        # Single-migrator rule (2026-12-19): api/collector migrating in
        # parallel deadlocked on concurrent index builds. Services
        # verify the schema head and wait for the migrate service.
        asyncio.run(_verify_schema_head())
    if module == "collector.migrate":
        return
    os.execv(sys.executable, [sys.executable, "-m", module, *extra])


if __name__ == "__main__":
    main()
