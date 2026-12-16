#!/usr/bin/env bash
# Backup rotation for deployment/apply_vps_update.sh.
#
# Incident 2026-12-16: every deploy wrote a verified pg_dump under
# /var/backups/pumppilot and nothing ever deleted one. Six deploys in four
# days accumulated 25 GB and, together with raw-table growth, filled the
# VPS disk and killed Postgres, the collector, the API and the paper
# runtimes. Rotation is therefore part of the deploy, not operator hygiene.
#
# prune_pumppilot_backups <dir> <keep> <max_gib>
#   Deletes oldest pumppilot-<UTC timestamp>-* regular files in <dir> until
#   at most <keep> remain and their total size fits <max_gib> GiB. The newest
#   backup is always kept, even if it alone exceeds the cap: rotation must
#   never leave the host with zero backups. Symlinks and files that do not
#   match the backup naming scheme are never touched.
prune_pumppilot_backups() {
  local dir="$1" keep="$2" max_gib="$3"
  local max_bytes=$((max_gib * 1024 * 1024 * 1024))
  local -a files=()
  local f
  while IFS= read -r f; do
    files+=("$f")
  done < <(
    find "$dir" -maxdepth 1 -type f \
      -name 'pumppilot-????????T??????Z-*' -printf '%T@ %p\n' \
      | sort -rn | cut -d' ' -f2-
  )
  local total=0 kept=0 size
  for f in "${files[@]}"; do
    size="$(stat -c '%s' "$f")"
    if (( kept < keep && (kept == 0 || total + size <= max_bytes) )); then
      kept=$((kept + 1))
      total=$((total + size))
    else
      echo "Pruning old PostgreSQL backup: $f"
      rm -f -- "$f"
    fi
  done
}
