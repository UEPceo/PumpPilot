"""Guard: integration tests must never run against production DB.

2026-12-25: a full collector test discover inside the production
collector container inherited DATABASE_URL pointing at the live
database; integration tests disabled feeds until restored. From
now on integration tests only run when an explicit test database
URL is provided via PUMPPILOT_TEST_DATABASE_URL and its database
name contains "test". The production DATABASE_URL alone never
enables them.
"""
from __future__ import annotations

import os
from urllib.parse import urlparse


def integration_database_url() -> str | None:
    url = os.getenv("PUMPPILOT_TEST_DATABASE_URL", "").strip()
    if not url:
        # CI service container: explicit CI flag + loopback +
        # test-only password. Production containers have none of
        # these, so their DATABASE_URL never enables tests.
        candidate = os.getenv("DATABASE_URL", "").strip()
        parsed = urlparse(candidate)
        if (os.getenv("CI") == "true"
                and parsed.hostname in ("localhost", "127.0.0.1")
                and "test-only" in (parsed.password or "")):
            return candidate
        return None
    parsed = urlparse(url)
    db_name = (parsed.path or "").lstrip("/").lower()
    if parsed.scheme not in ("postgres", "postgresql"):
        return None
    if "test" not in db_name:
        return None
    if parsed.hostname not in ("localhost", "127.0.0.1", "postgres"):
        return None
    return url
