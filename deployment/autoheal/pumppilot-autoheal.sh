#!/bin/bash
# pumppilot-autoheal: host-side watchdog for the PumpPilot stack.
#
# Purpose (operator order 2027-01-01): if a bot service wedges
# (container alive but unhealthy) or crash-loops, restart it
# autonomously FROM THE VPS, with a bounded budget and backoff,
# a persistent event log, and escalation instead of insistence
# when the budget runs out. It exists because Docker's restart
# policies only react to process exit, never to `unhealthy`,
# and nothing else on the host consumed the healthchecks.
#
# HARD LIMITS (by construction; enforced by
# collector/tests/test_autoheal_guardrails.py in CI):
#   * The ONLY docker verbs used are `ps`, `inspect`, `restart`
#     and `start`, and only against the closed whitelist below.
#   * Never unpauses accounts, never runs SQL, never touches
#     the kill switch, LIVE flags or deployment/.env.
#   * Never removes anything: no compose down/rm, no volumes,
#     no prune. Never reboots the host or dockerd.
#   * Budget exhausted -> the service is left as it is and an
#     ALERT is written for a human. No fourth restart, ever,
#     inside the window.
#
# Behaviour per check (the systemd timer runs this every 60 s):
#   * A whitelisted service unhealthy in 3 consecutive checks
#     (~3 min, far above every start_period), or exited with a
#     non-zero code in 2 consecutive checks, becomes actionable.
#   * Action = one `docker restart` (or `start` if exited),
#     allowed only inside the budget: at most 3 restarts per
#     service per rolling hour, with cooldowns of 1, 5 and 15
#     minutes after the 1st, 2nd and 3rd restart.
#   * AUTOHEAL_DRY_RUN=1 (the installed default) only logs what
#     WOULD be done; budgets are not consumed in dry-run.
#
# State lives in /var/lib/pumppilot-autoheal (flat files per
# service + events.log + alerts.log), so every action survives
# recreations of the containers it watches -- the history that
# `docker inspect` RestartCount cannot provide.
set -u

CONF_FILE="${AUTOHEAL_CONF:-/etc/pumppilot-autoheal.conf}"
DRY_RUN=1
if [ -f "$CONF_FILE" ]; then
  # shellcheck disable=SC1090
  . "$CONF_FILE"
  DRY_RUN="${AUTOHEAL_DRY_RUN:-1}"
fi

STATE_DIR="${AUTOHEAL_STATE_DIR:-/var/lib/pumppilot-autoheal}"
DOCKER_BIN="${AUTOHEAL_DOCKER_BIN:-docker}"
PROJECT="pumppilot"
SERVICES="api collector paper-runtime paper-runtime-research localnet-paper-worker-research"
WINDOW_SECONDS=3600
MAX_RESTARTS=3
UNHEALTHY_CHECKS=3
EXITED_CHECKS=2

mkdir -p "$STATE_DIR"
EVENTS_LOG="$STATE_DIR/events.log"
ALERTS_LOG="$STATE_DIR/alerts.log"
NOW="$(date +%s)"

log_event() {
  local line
  line="$(date -u +%Y-%m-%dT%H:%M:%SZ) $1"
  echo "$line" >> "$EVENTS_LOG"
  logger -t pumppilot-autoheal -- "$1" 2>/dev/null || true
}

log_alert() {
  local line
  line="$(date -u +%Y-%m-%dT%H:%M:%SZ) ALERT $1"
  echo "$line" >> "$ALERTS_LOG"
  echo "$line" >> "$EVENTS_LOG"
  logger -p err -t pumppilot-autoheal -- "ALERT $1" 2>/dev/null || true
}

read_num() {
  local f="$1" v
  v="$(cat "$f" 2>/dev/null || echo 0)"
  case "$v" in ''|*[!0-9-]*) echo 0 ;; *) echo "$v" ;; esac
}

cooldown_for() {
  # Cooldown after the n-th restart inside the window.
  case "$1" in
    1) echo 60 ;;
    2) echo 300 ;;
    *) echo 900 ;;
  esac
}

for svc in $SERVICES; do
  dir="$STATE_DIR/$svc"
  mkdir -p "$dir"
  cid="$("$DOCKER_BIN" ps -aq \
    --filter "label=com.docker.compose.project=$PROJECT" \
    --filter "label=com.docker.compose.service=$svc" 2>/dev/null \
    | head -n 1)"
  if [ -z "$cid" ]; then
    # Missing container: that is the stack unit's/boot's problem
    # (compose up), not a restart problem. Record transitions
    # only, once per episode.
    if [ ! -f "$dir/missing_logged" ]; then
      log_event "service=$svc state=missing action=none reason=container_absent"
      touch "$dir/missing_logged"
    fi
    continue
  fi
  rm -f "$dir/missing_logged"
  health="$("$DOCKER_BIN" inspect \
    -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' \
    "$cid" 2>/dev/null || echo unknown)"
  status="$("$DOCKER_BIN" inspect -f '{{.State.Status}}' "$cid" \
    2>/dev/null || echo unknown)"
  exit_code="$("$DOCKER_BIN" inspect -f '{{.State.ExitCode}}' "$cid" \
    2>/dev/null || echo 0)"
  case "$exit_code" in ''|*[!0-9-]*) exit_code=0 ;; esac

  unhealthy_count="$(read_num "$dir/unhealthy_count")"
  exited_count="$(read_num "$dir/exited_count")"
  if [ "$health" = "unhealthy" ]; then
    unhealthy_count=$((unhealthy_count + 1))
  else
    if [ "$unhealthy_count" -ge "$UNHEALTHY_CHECKS" ] \
       && [ "$health" = "healthy" ]; then
      log_event "service=$svc state=healthy action=none reason=recovered_without_restart"
    fi
    unhealthy_count=0
    rm -f "$dir/actionable_logged"
  fi
  echo "$unhealthy_count" > "$dir/unhealthy_count"
  if [ "$status" = "exited" ] && [ "$exit_code" != "0" ]; then
    exited_count=$((exited_count + 1))
  else
    exited_count=0
  fi
  echo "$exited_count" > "$dir/exited_count"

  actionable=0
  verb=""
  if [ "$unhealthy_count" -ge "$UNHEALTHY_CHECKS" ]; then
    actionable=1
    verb="restart"
  elif [ "$exited_count" -ge "$EXITED_CHECKS" ]; then
    actionable=1
    verb="start"
  fi
  [ "$actionable" -eq 1 ] || continue

  if [ ! -f "$dir/actionable_logged" ]; then
    log_event "service=$svc state=$health/$status action=pending reason=actionable_threshold_reached"
    touch "$dir/actionable_logged"
  fi

  # Budget: restarts inside the rolling window.
  history="$dir/restart_history"
  touch "$history"
  cutoff=$((NOW - WINDOW_SECONDS))
  kept=""
  while IFS= read -r ts; do
    case "$ts" in ''|*[!0-9]*) continue ;; esac
    if [ "$ts" -ge "$cutoff" ]; then kept="$kept $ts"; fi
  done < "$history"
  # shellcheck disable=SC2086
  set -- $kept
  restarts_in_window=$#
  last_restart=0
  for ts in $kept; do last_restart="$ts"; done

  if [ "$restarts_in_window" -ge "$MAX_RESTARTS" ]; then
    alert_epoch="$(read_num "$dir/alert_epoch")"
    if [ $((NOW - alert_epoch)) -ge "$WINDOW_SECONDS" ]; then
      log_alert "service=$svc state=$health/$status action=none reason=restart_budget_exhausted restarts_in_window=$restarts_in_window"
      echo "$NOW" > "$dir/alert_epoch"
    fi
    continue
  fi

  cooldown="$(cooldown_for $((restarts_in_window + 1)))"
  if [ "$restarts_in_window" -ge 1 ] \
     && [ "$NOW" -lt $((last_restart + cooldown)) ]; then
    continue  # inside cooldown; the threshold log above stands
  fi

  if [ "$DRY_RUN" = "1" ]; then
    if [ ! -f "$dir/dry_logged" ]; then
      log_event "service=$svc state=$health/$status action=would_$verb reason=dry_run"
      touch "$dir/dry_logged"
    fi
    continue
  fi
  rm -f "$dir/dry_logged" "$dir/actionable_logged"

  if "$DOCKER_BIN" "$verb" "$cid" >/dev/null 2>&1; then
    echo "$NOW" >> "$history"
    echo 0 > "$dir/unhealthy_count"
    echo 0 > "$dir/exited_count"
    log_event "service=$svc state=$health/$status action=${verb}ed reason=autoheal_budget_$((restarts_in_window + 1))_of_$MAX_RESTARTS"
  else
    log_alert "service=$svc state=$health/$status action=$verb reason=docker_command_failed"
  fi
done
