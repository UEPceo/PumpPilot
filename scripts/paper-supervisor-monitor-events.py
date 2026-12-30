#!/usr/bin/env python3
"""Emit transition-only monitor events from the existing host supervisor timer.

This is the host-side producer for the repository's documented exception
monitor categories. It uses only stdlib, a durable local state file and the
existing HMAC-protected internal API. It never mutates trading/runtime state.
"""
from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

API_PATH = "/internal/v1/monitor/events"
FEED_STALE_SECONDS = 90.0  # same threshold used by collector container healthcheck
FUNNEL_ZERO_SECONDS = 10 * 60
FUNNEL_CRITICAL_SECONDS = 30 * 60
DISK_PROJECTION_WARNING_DAYS = 7.0
DISK_PROJECTION_CRITICAL_DAYS = 1.0
DISK_TREND_MIN_SECONDS = 6 * 60 * 60
MAX_DISK_SAMPLES = 180
SEVERITY_RANK = {"info": 0, "warning": 1, "critical": 2}


def utc_iso(timestamp: float | None = None) -> str:
    return datetime.fromtimestamp(timestamp or time.time(), timezone.utc).isoformat()


def load_dotenv_value(path: Path, key: str) -> str:
    if not path.is_file():
        return ""
    prefix = key + "="
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or not line.startswith(prefix):
            continue
        value = line[len(prefix):].strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        return value
    return ""


def run_compose(compose: list[str], *args: str, timeout: int = 12) -> subprocess.CompletedProcess[str]:
    command = [*compose, *args]
    try:
        return subprocess.run(
            command, text=True, capture_output=True, timeout=timeout, check=False,
        )
    except subprocess.TimeoutExpired:
        return subprocess.CompletedProcess(command, 124, "", "compose_command_timeout")
    except OSError as error:
        return subprocess.CompletedProcess(command, 127, "", type(error).__name__)


def parse_compose_ps(raw: str) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    stripped = raw.strip()
    if not stripped:
        return result
    try:
        parsed = json.loads(stripped)
        if isinstance(parsed, list):
            return [item for item in parsed if isinstance(item, dict)]
        if isinstance(parsed, dict):
            return [parsed]
    except json.JSONDecodeError:
        pass
    for line in stripped.splitlines():
        try:
            item = json.loads(line)
            if isinstance(item, dict):
                result.append(item)
        except json.JSONDecodeError:
            continue
    return result


def host_disk_snapshot(root: str = "/") -> dict[str, int]:
    usage = shutil.disk_usage(root)
    return {"total": int(usage.total), "used": int(usage.used), "free": int(usage.free)}


def project_disk_days(samples: list[dict[str, Any]], now: float) -> float | None:
    valid = [
        item for item in samples
        if isinstance(item, dict)
        and isinstance(item.get("ts"), (int, float))
        and isinstance(item.get("used"), int)
        and isinstance(item.get("total"), int)
    ]
    if len(valid) < 2:
        return None
    latest = max(valid, key=lambda item: float(item["ts"]))
    earliest = min(
        (item for item in valid if now - float(item["ts"]) >= DISK_TREND_MIN_SECONDS),
        key=lambda item: float(item["ts"]),
        default=None,
    )
    if earliest is None or int(earliest["total"]) != int(latest["total"]):
        return None
    elapsed = float(latest["ts"]) - float(earliest["ts"])
    growth_per_second = (int(latest["used"]) - int(earliest["used"])) / elapsed if elapsed > 0 else 0
    if growth_per_second <= 0:
        return None
    return max(0.0, int(latest["total"]) - int(latest["used"])) / growth_per_second / 86400.0


def collect_db_snapshot(compose: list[str]) -> dict[str, Any]:
    result = run_compose(compose, "exec", "-T", "collector", "python", "-m", "collector.monitor_snapshot", timeout=15)
    if result.returncode != 0:
        return {"ok": False, "error": "collector_snapshot_command_failed"}
    try:
        value = json.loads(result.stdout.strip().splitlines()[-1])
    except (ValueError, IndexError):
        return {"ok": False, "error": "collector_snapshot_invalid_json"}
    return value if isinstance(value, dict) else {"ok": False, "error": "collector_snapshot_invalid_shape"}


def current_conditions(
    *,
    disk_days: float | None,
    containers: list[dict[str, Any]],
    db: dict[str, Any],
    diagnostic_exit: int,
    compose_ok: bool,
) -> dict[str, dict[str, Any]]:
    conditions: dict[str, dict[str, Any]] = {}
    if disk_days is not None and disk_days <= DISK_PROJECTION_WARNING_DAYS:
        severity = "critical" if disk_days <= DISK_PROJECTION_CRITICAL_DAYS else "warning"
        conditions["disk_projection"] = {
            "severity": severity, "title": "Proyección de disco",
            "summary": f"Al ritmo observado, el volumen raíz podría agotarse en aproximadamente {disk_days:.1f} días.",
            "entity": {"kind": "host", "id": "root-volume"},
        }
    if compose_ok:
        for item in containers:
            state = str(item.get("State", item.get("state", ""))).strip().lower()
            status = str(item.get("Status", item.get("status", ""))).strip().lower()
            if state == "dead" or status.startswith("dead"):
                service = str(item.get("Service") or item.get("Names") or item.get("Name") or "unknown")[:160]
                key = "container_dead:" + service
                conditions[key] = {
                    "severity": "critical", "title": "Contenedor en estado Dead",
                    "summary": f"El contenedor {service} está en estado Dead. Revisa el supervisor del VPS.",
                    "entity": {"kind": "container", "id": service},
                }
    if db.get("ok") is True:
        for feed in db.get("feeds", []):
            provider = str(feed.get("provider_id", "unknown"))[:160]
            age_value = feed.get("age_seconds")
            age = float(age_value) if age_value is not None else None
            connected = bool(feed.get("connected"))
            if not connected or age is None or age > FEED_STALE_SECONDS:
                age_text = f"{age:.0f} segundos" if age is not None else "edad desconocida"
                conditions["feed_stale:" + provider] = {
                    "severity": "warning", "title": "Feed Solana sin heartbeat fresco",
                    "summary": f"El proveedor {provider} no está conectado o su heartbeat tiene {age_text}.",
                    "entity": {"kind": "provider", "id": provider},
                }
    if diagnostic_exit != 0 or not compose_ok or db.get("ok") is not True:
        reason = "diagnostic_exit" if diagnostic_exit else (
            "compose_snapshot_failed" if not compose_ok else str(db.get("error", "database_snapshot_failed"))
        )
        conditions["monitor_exception"] = {
            "severity": "warning", "title": "Excepción del supervisor",
            "summary": f"El ciclo de supervisión no pudo completar todas sus comprobaciones ({reason}).",
            "entity": {"kind": "monitor", "id": "paper-supervisor"},
        }
    return conditions


def zero_funnel_condition(
    db: dict[str, Any], zero_since: float | None, now: float,
) -> tuple[dict[str, Any] | None, float | None]:
    if db.get("ok") is not True:
        return None, zero_since
    if int(db.get("received_10m", 0)) > 0:
        return None, None
    last_age = db.get("last_received_age_seconds")
    if last_age is not None:
        zero_duration = max(0.0, float(last_age))
        next_zero_since = None
    else:
        next_zero_since = float(zero_since) if zero_since is not None else now
        zero_duration = max(0.0, now - next_zero_since)
    if zero_duration < FUNNEL_ZERO_SECONDS:
        return None, next_zero_since
    severity = "critical" if zero_duration >= FUNNEL_CRITICAL_SECONDS else "warning"
    return {
        "severity": severity,
        "title": "Funnel de recepción sin eventos",
        "summary": f"No se reciben notificaciones raw desde hace al menos {zero_duration / 60:.0f} minutos.",
        "entity": {"kind": "collector", "id": "raw-ingestion"},
    }, next_zero_since


def make_event(event_type: str, key: str, alert: dict[str, Any], alert_id: str, now: float) -> dict[str, Any]:
    severity = str(alert["severity"])
    identity = hashlib.sha256(key.encode("utf-8")).hexdigest()[:20]
    return {
        "schema_version": 1,
        "event_type": event_type,
        "severity": severity,
        "occurred_at": utc_iso(now),
        "source": "monitor",
        "title": str(alert["title"])[:120],
        "summary": str(alert["summary"])[:800],
        "entity": alert.get("entity"),
        "dedupe_key": f"host-supervisor:{identity}:{alert_id}:{event_type}:{severity}",
        "requires_ack": severity != "info",
        "alert_id": alert_id,
    }


def transition_events(
    active: dict[str, Any],
    conditions: dict[str, dict[str, Any]],
    now: float,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    next_active = json.loads(json.dumps(active))
    events: list[dict[str, Any]] = []
    for key, condition in conditions.items():
        previous = next_active.get(key)
        if previous is None:
            alert_id = str(uuid.uuid4())
            next_active[key] = {**condition, "alert_id": alert_id}
            events.append(make_event("monitor.alert.opened", key, condition, alert_id, now))
        elif SEVERITY_RANK[condition["severity"]] > SEVERITY_RANK.get(previous.get("severity"), -1):
            alert_id = str(previous["alert_id"])
            next_active[key] = {**condition, "alert_id": alert_id}
            events.append(make_event("monitor.alert.escalated", key, condition, alert_id, now))
        else:
            # Keep the original opening evidence and do not spam changed samples.
            next_active[key] = {**previous, "summary": condition["summary"]}
    for key in list(next_active):
        if key in conditions:
            continue
        previous = next_active.pop(key)
        recovered = {
            "severity": previous.get("severity", "warning"),
            "title": previous.get("title", "Alerta de PumpPilot"),
            "summary": f"Condición recuperada: {previous.get('title', 'alerta')}.",
            "entity": previous.get("entity"),
        }
        events.append(make_event(
            "monitor.alert.recovered", key, recovered, str(previous["alert_id"]), now,
        ))
    return events, next_active


def sign_and_post(secret: str, api_base: str, event: dict[str, Any], timeout: float = 4.0) -> None:
    body = json.dumps(event, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    timestamp = str(int(time.time()))
    nonce = secrets.token_urlsafe(24)
    digest = hashlib.sha256(body).hexdigest()
    canonical = f"{timestamp}\n{nonce}\nPOST\n{API_PATH}\n{digest}"
    signature = hmac.new(secret.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()
    request = urllib.request.Request(
        api_base.rstrip("/") + API_PATH,
        data=body,
        headers={
            "Content-Type": "application/json",
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        },
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        if response.status != 200:
            raise RuntimeError(f"monitor_ingest_http_{response.status}")
        payload = json.loads(response.read().decode("utf-8"))
        if payload.get("status") != "persisted":
            raise RuntimeError("monitor_ingest_unexpected_response")


def load_state(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"version": 1, "active": {}, "disk_samples": [], "zero_funnel_since": None}
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or value.get("version") != 1 or not isinstance(value.get("active"), dict):
        raise ValueError("monitor_state_corrupt")
    value.setdefault("disk_samples", [])
    value.setdefault("zero_funnel_since", None)
    value.setdefault("pending_events", [])
    return value


def save_state(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".monitor-state.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(value, handle, separators=(",", ":"), sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default="/opt/PumpPilot")
    parser.add_argument("--report-dir", default="/var/lib/pumppilot-supervisor")
    parser.add_argument("--diagnostic-exit", type=int, default=0)
    args = parser.parse_args()
    root = Path(args.root)
    report_dir = Path(args.report_dir)
    env_file = root / "deployment" / ".env"
    secret = os.environ.get("PUMPPILOT_MONITOR_EVENT_SECRET") or load_dotenv_value(env_file, "PUMPPILOT_MONITOR_EVENT_SECRET")
    if len(secret.encode("utf-8")) < 32:
        print("Monitor event publishing disabled: configure PUMPPILOT_MONITOR_EVENT_SECRET (>=32 chars).")
        return 0

    compose = ["docker", "compose"]
    if env_file.is_file():
        compose.extend(["--env-file", str(env_file)])
    compose.extend(["-f", str(root / "deployment" / "docker-compose.yml")])
    state_path = report_dir / "monitor-state.json"
    try:
        state = load_state(state_path)
    except Exception as error:
        print(f"Monitor state unavailable; refusing to overwrite it ({type(error).__name__}).", file=sys.stderr)
        return 2

    now = time.time()
    disk = host_disk_snapshot("/")
    samples = [item for item in state.get("disk_samples", []) if now - float(item.get("ts", 0)) <= 14 * 86400]
    samples.append({"ts": now, "used": disk["used"], "total": disk["total"]})
    samples = samples[-MAX_DISK_SAMPLES:]
    disk_days = project_disk_days(samples, now)

    ps = run_compose(compose, "ps", "-a", "--format", "json")
    compose_ok = ps.returncode == 0
    containers = parse_compose_ps(ps.stdout) if compose_ok else []
    compose_ok = compose_ok and bool(containers)
    db = collect_db_snapshot(compose) if compose_ok else {"ok": False, "error": "compose_snapshot_failed"}

    conditions = current_conditions(
        disk_days=disk_days,
        containers=containers,
        db=db,
        diagnostic_exit=args.diagnostic_exit,
        compose_ok=compose_ok,
    )

    # A failed/insufficient observation is UNKNOWN, not recovery. Preserve
    # the last known state for the affected subsystem until it can be checked.
    for key, previous in state["active"].items():
        if key.startswith("container_dead:") and not compose_ok:
            conditions.setdefault(key, previous)
        if (key.startswith("feed_stale:") or key == "funnel_zero") and db.get("ok") is not True:
            conditions.setdefault(key, previous)
        if key == "disk_projection" and disk_days is None:
            conditions.setdefault(key, previous)

    funnel_condition, zero_since = zero_funnel_condition(
        db, state.get("zero_funnel_since"), now,
    )
    if funnel_condition is not None:
        conditions["funnel_zero"] = funnel_condition

    events, next_active = transition_events(state["active"], conditions, now)
    state["active"] = next_active
    state["disk_samples"] = samples
    state["zero_funnel_since"] = zero_since
    state["last_checked_at"] = utc_iso(now)
    state["pending_events"] = list(state.get("pending_events", [])) + events
    save_state(state_path, state)

    api_base = os.environ.get("PUMPPILOT_MONITOR_EVENT_URL", "http://127.0.0.1:8080")
    while state["pending_events"]:
        event = state["pending_events"][0]
        try:
            sign_and_post(secret, api_base, event)
        except (OSError, ValueError, RuntimeError, urllib.error.URLError) as error:
            print(f"Monitor event publish failed ({type(error).__name__}); event remains queued.", file=sys.stderr)
            return 1
        state["pending_events"].pop(0)
        save_state(state_path, state)

    print(f"Monitor snapshot complete: {len(conditions)} active condition(s), {len(events)} transition event(s).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
