"""Runtime guard for DATABASE_URL (audit §6 F7).

The deploy script already refuses a DATABASE_URL that does not target the
Compose PostgreSQL service, but nothing in the runtime did: any process that
read DATABASE_URL from the environment would silently connect to whatever
database it named. A stray or malicious override in deployment/.env could
point the API, collector or migrations at a remote/research database while
the operator believed the VPS PostgreSQL volume was the source of truth.

This guard is the runtime layer of that same rule. Long-running services
(api, collector worker, migrate, localnet worker) validate the URL at
startup and refuse to start when it points anywhere unexpected. Error
messages never include the URL itself, so credentials cannot leak into logs.
"""
from __future__ import annotations

import os
from urllib.parse import urlsplit

# Hosts that are always acceptable: the Compose service name and loopback.
# Everything else is a remote database and needs an explicit opt-in.
_LOCAL_HOSTS = {"postgres", "localhost", "127.0.0.1", "::1"}


def validated_database_url(raw: str | None, *, allow_remote: bool | None = None) -> str:
    """Return ``raw`` unchanged when it targets an allowed database.

    Rules:
    - empty/missing: rejected (``DATABASE_URL is required``);
    - scheme must be ``postgres`` or ``postgresql``;
    - host ``postgres`` (the Compose service) must use port 5432 when a port
      is given; loopback hosts may use any port for local development;
    - any other host is rejected unless remote databases are explicitly
      allowed with ``PUMPPILOT_ALLOW_REMOTE_DATABASE=true`` (or
      ``allow_remote=True`` passed by the caller).

    The raw URL is never included in an error message.
    """
    if raw is None or not str(raw).strip():
        raise RuntimeError("DATABASE_URL is required")
    url = str(raw).strip()
    try:
        parsed = urlsplit(url)
    except ValueError:
        raise RuntimeError("database_url_invalid") from None
    if parsed.scheme not in {"postgres", "postgresql"}:
        raise RuntimeError("database_url_scheme_invalid")
    host = (parsed.hostname or "").lower()
    if not host:
        raise RuntimeError("database_url_host_missing")
    if allow_remote is None:
        allow_remote = os.getenv("PUMPPILOT_ALLOW_REMOTE_DATABASE", "").strip().lower() == "true"
    if host in _LOCAL_HOSTS:
        if host == "postgres":
            try:
                port = parsed.port
            except ValueError:
                raise RuntimeError("database_url_port_invalid") from None
            if port is not None and port != 5432:
                raise RuntimeError("database_url_compose_postgres_port_invalid")
        return url
    if not allow_remote:
        raise RuntimeError("database_url_remote_host_not_allowed")
    return url
