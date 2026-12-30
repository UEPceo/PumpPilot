#!/usr/bin/env bash
# Build a private, read-only PAPER diagnostic snapshot for the supervisor endpoint.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPORT_DIR="${PUMPPILOT_SUPERVISOR_REPORT_DIR:-/var/lib/pumppilot-supervisor}"
mkdir -p "$REPORT_DIR"
chmod 0750 "$REPORT_DIR"
umask 027

exec 9>"$REPORT_DIR/.lock"
if ! flock -n 9; then
  echo "A PAPER supervisor report is already running." >&2
  exit 0
fi

STAMP="$(date -u +'%Y%m%dT%H%M%SZ')"
TMP="$(mktemp "$REPORT_DIR/.latest.XXXXXX")"
trap 'rm -f "$TMP"' EXIT

{
  printf 'PumpPilot PAPER read-only supervision report\n'
  printf 'Generated UTC: %s\n' "$(date -u +'%Y-%m-%dT%H:%M:%SZ')"
  printf 'Host: %s\n' "$(hostname)"
  printf '\n'
  DIAGNOSTIC_EXIT=0
  bash "$ROOT/scripts/paper-runtime-vps-diagnostic.sh" || DIAGNOSTIC_EXIT=$?
} >"$TMP" 2>&1 || true

# Defense in depth: remove common credential forms before any report is served.
sed -E \
  -e 's#(https?://)[^/@ ]+:[^/@ ]+@#\1[REDACTED]@#g' \
  -e 's/(Bearer )[A-Za-z0-9._~+\/-]+/\1[REDACTED]/g' \
  -e 's/((token|secret|password|api[_-]?key|authorization)[=: ]+)[^ ,;]+/\1[REDACTED]/Ig' \
  -e 's/([?&](api[-_]?key|token|secret|password)=)[^& ]+/\1[REDACTED]/Ig' \
  "$TMP" >"$REPORT_DIR/latest.txt.tmp"
chmod 0640 "$REPORT_DIR/latest.txt.tmp"
mv -f "$REPORT_DIR/latest.txt.tmp" "$REPORT_DIR/latest.txt"
cp "$REPORT_DIR/latest.txt" "$REPORT_DIR/paper-$STAMP.txt"
chmod 0640 "$REPORT_DIR/paper-$STAMP.txt"
find "$REPORT_DIR" -maxdepth 1 -type f -name 'paper-*.txt' -mtime +3 -delete
trap - EXIT
rm -f "$TMP"
echo "PAPER supervisor snapshot written: $REPORT_DIR/latest.txt"

# The five-minute supervisor timer is also the canonical host-monitor producer.
# It publishes only opened/escalated/recovered transitions through the signed
# internal API; a missing secret leaves ingestion disabled without affecting
# the read-only diagnostic report.
if command -v python3 >/dev/null 2>&1; then
  python3 "$ROOT/scripts/paper-supervisor-monitor-events.py" \
    --root "$ROOT" --report-dir "$REPORT_DIR" --diagnostic-exit "${DIAGNOSTIC_EXIT:-0}" \
    || echo "WARNING: monitor event cycle failed; inspect supervisor logs." >&2
fi
