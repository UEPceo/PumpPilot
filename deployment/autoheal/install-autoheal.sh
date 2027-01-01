#!/bin/bash
# Installs the PumpPilot VPS self-healing layer (2027-01-01):
#   * pumppilot-autoheal watchdog (timer, every 60 s), installed
#     in DRY-RUN mode: it logs what it WOULD restart and changes
#     nothing until the operator flips AUTOHEAL_DRY_RUN to 0 in
#     /etc/pumppilot-autoheal.conf after the dry-run window.
#   * pumppilot-stack boot unit (enabled, not started here: it
#     takes effect on the next boot).
# Idempotent. Uninstall: disable both units, remove the files
# listed below and /var/lib/pumppilot-autoheal if desired.
set -euo pipefail

SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SRC_DIR/../.." && pwd)"

install -m 0755 "$SRC_DIR/pumppilot-autoheal.sh" \
  /usr/local/bin/pumppilot-autoheal.sh
install -m 0644 "$REPO_DIR/deployment/systemd/pumppilot-autoheal.service" \
  /etc/systemd/system/pumppilot-autoheal.service
install -m 0644 "$REPO_DIR/deployment/systemd/pumppilot-autoheal.timer" \
  /etc/systemd/system/pumppilot-autoheal.timer
install -m 0644 "$REPO_DIR/deployment/systemd/pumppilot-stack.service" \
  /etc/systemd/system/pumppilot-stack.service

mkdir -p /var/lib/pumppilot-autoheal
if [ ! -f /etc/pumppilot-autoheal.conf ]; then
  printf 'AUTOHEAL_DRY_RUN=1\n' > /etc/pumppilot-autoheal.conf
  chmod 0644 /etc/pumppilot-autoheal.conf
fi

systemctl daemon-reload
systemctl enable --now pumppilot-autoheal.timer
systemctl enable pumppilot-stack.service
echo "autoheal installed (dry-run=$(grep -c 'AUTOHEAL_DRY_RUN=1' /etc/pumppilot-autoheal.conf || true)) timer=$(systemctl is-active pumppilot-autoheal.timer) stack_unit=$(systemctl is-enabled pumppilot-stack.service)"
