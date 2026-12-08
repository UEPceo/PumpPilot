#!/usr/bin/env bash
# setup-tailscale.sh — Instala Tailscale a nivel de host en la VPS de PumpPilot
# y crea un usuario limitado para operar /opt/PumpPilot con Docker.
#
# Uso (en la VPS, con sudo):
#   bash deployment/setup-tailscale.sh --hostname pumppilot-vps
#   TS_AUTHKEY=tskey-auth-... bash deployment/setup-tailscale.sh --hostname pumppilot-vps
#
# Notas de seguridad:
# - No toca Docker, PostgreSQL, deployment/.env, ni ningún flag LIVE.
# - No guarda ninguna clave en el repo. TS_AUTHKEY solo se pasa por entorno,
#   nunca se escribe en un fichero ni se pega en el chat.
# - No da root para el día a día: crea el usuario pumppilot-ops, grupo docker.
# - Idempotente: se puede volver a correr sin romper una instalación existente.
# - Solo Debian/Ubuntu con systemd. Falla cerrado en cualquier error.

set -euo pipefail

HOSTNAME="pumppilot-vps"
OPS_USER="pumppilot-ops"

while [ $# -gt 0 ]; do
  case "$1" in
    --hostname)
      HOSTNAME="$2"; shift 2 ;;
    --user)
      OPS_USER="$2"; shift 2 ;;
    -h|--help)
      echo "Uso: bash setup-tailscale.sh [--hostname pumppilot-vps] [--user pumppilot-ops]"
      exit 0 ;;
    *)
      echo "Opción desconocida: $1" >&2
      exit 1 ;;
  esac
done

if [ "$(id -u)" -ne 0 ]; then
  echo "Hay que correrlo con sudo / como root." >&2
  exit 1
fi

# 1. Instalar Tailscale si no está
if ! command -v tailscale >/dev/null 2>&1; then
  echo "Instalando Tailscale..."
  curl -fsSL https://tailscale.com/install.sh | sh
else
  echo "Tailscale ya instalado: $(tailscale version | head -n 1)"
fi

systemctl enable --now tailscaled

# 2. Unirse a la tailnet
if tailscale status >/dev/null 2>&1; then
  echo "Tailscale ya conectado."
  tailscale status || true
else
  echo "Uniendo a la tailnet como $HOSTNAME..."
  if [ -n "${TS_AUTHKEY:-}" ]; then
    tailscale up --hostname="$HOSTNAME" --authkey="$TS_AUTHKEY"
  else
    echo "Sin TS_AUTHKEY: se abrirá el login interactivo."
    tailscale up --hostname="$HOSTNAME"
  fi
  # No activar Tailscale SSH: verificado en la VPS el 8 dic 2026, con --ssh
  # activado intercepta el puerto 22 y bloquea el login por clave de
  # pumppilot-ops. Se usa el SSH normal de OpenSSH con authorized_keys.
  tailscale set --ssh=false || true
fi

# 3. Usuario limitado para operar PumpPilot
if ! id "$OPS_USER" >/dev/null 2>&1; then
  echo "Creando usuario $OPS_USER..."
  useradd -m -s /bin/bash -G docker "$OPS_USER"
else
  echo "Usuario $OPS_USER ya existe."
  usermod -aG docker "$OPS_USER" || true
fi

mkdir -p "/home/$OPS_USER/.ssh"
chmod 700 "/home/$OPS_USER/.ssh"
touch "/home/$OPS_USER/.ssh/authorized_keys"
chmod 600 "/home/$OPS_USER/.ssh/authorized_keys"
chown -R "$OPS_USER:$OPS_USER" "/home/$OPS_USER/.ssh"

# 4. Verificación — solo TCP / estado, nunca ping
echo ""
echo "=== Verificación ==="
tailscale status || true
echo ""
echo "IP Tailscale (IPv4):"
tailscale ip -4 || true
echo ""
echo "Usuario SSH listo: $OPS_USER"
echo "Añade la clave pública en /home/$OPS_USER/.ssh/authorized_keys (permisos 600)."
echo "Usa a partir de ahora la IP 100.x / nombre Tailscale, no la IP pública."
echo "API PumpPilot sigue solo en 127.0.0.1:8080. No expongas el 22 ni el 8080 a internet."
