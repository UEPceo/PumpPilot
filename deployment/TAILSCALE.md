# Tailscale — acceso remoto a la VPS de PumpPilot

## Qué es esto

Acceso a la VPS por red privada Tailscale, no por SSH expuesto a internet.

- La VPS se une a la tailnet del propietario con Tailscale instalado **a nivel de host**, no como contenedor Docker. Así da acceso SSH al host y a Docker, que es lo que necesitan Muse y los demás ingenieros.
- Muse se une a la misma tailnet como cliente, con el nombre de dispositivo `muse`. Solo hace conexiones salientes, no acepta ninguna, no aloja nada y no enruta tráfico para otros.
- La API de PumpPilot sigue solo en `127.0.0.1:8080` y PostgreSQL sin puerto publicado. Tailscale no los expone; solo permite llegar a la VPS por su IP privada `100.x` para luego usar SSH / `docker compose` en local.
- Alcance: solo PAPER. Nunca LIVE, nunca claves de Turnkey, seeds ni fondos. No se toca el volumen de PostgreSQL sin backup previo, y nunca se fusiona nada sin aprobación por PR.

## Lo que ya está preparado por Muse

1. Muse ha iniciado el alta en Tailscale y está pendiente de aprobación del propietario. Enlace de aprobación (válido 5 días):
   https://login.tailscale.com/a/gd54755d18d2a3198
   Sin esa aprobación en la consola de Tailscale, Muse no está en la red.
2. Script de instalación para la VPS: `deployment/setup-tailscale.sh` (en este PR / en este paquete).
3. Este runbook.

## Paso 1 — Propietario: aprobar a Muse en Tailscale

1. Abrir el enlace de arriba y aprobar el dispositivo `muse`.
2. Confirmar en la consola de Tailscale que `muse` aparece como conectado.
3. Decirle a Muse que ya está aprobado. Muse lo verifica con `tailscale status`.

## Paso 2 — Propietario: instalar Tailscale en la VPS (una sola vez)

Necesita un acceso inicial a la VPS por SSH / consola del proveedor, porque Tailscale aún no está instalado ahí. Es el único paso que no puede hacer Muse desde fuera.

En la VPS, como root o con sudo:

```bash
cd /opt/PumpPilot
# Opción A: usar el script del repo (recomendado)
bash deployment/setup-tailscale.sh --hostname pumppilot-vps

# Opción B: manual, si se prefiere no usar el script
curl -fsSL https://tailscale.com/install.sh | sh
tailscale up --hostname=pumppilot-vps
```

El script:
- instala Tailscale si no está (Debian/Ubuntu),
- arranca `tailscaled`,
- pide login interactivo o usa `TS_AUTHKEY` si se pasa por entorno (nunca guardarla en el repo ni en el chat),
- deja Tailscale SSH desactivado (verificado el 8 dic 2026: con `--ssh` intercepta el puerto 22 y bloquea el login por clave de `pumppilot-ops`; se usa el SSH normal de OpenSSH),
- crea el usuario limitado `pumppilot-ops` (sin root para el día a día, grupo `docker`),
- verifica `tailscale status` y `tailscale ip -4`.

Anotar la IP Tailscale de la VPS (empieza por `100.`) y su nombre MagicDNS, por ejemplo `pumppilot-vps`. Esa es la dirección que usará Muse a partir de ahora. No usar la IP pública para SSH una vez esté Tailscale.

## Paso 3 — Propietario: crear el usuario SSH para Muse

Si no se usó el script, o para dar acceso a otra persona:

```bash
sudo useradd -m -s /bin/bash -G docker pumppilot-ops
sudo mkdir -p /home/pumppilot-ops/.ssh
sudo chmod 700 /home/pumppilot-ops/.ssh
# Añadir la clave pública de Muse / del ingeniero a authorized_keys, permisos 600
# Nunca pegar claves privadas en el chat ni en el repo.
sudo chown -R pumppilot-ops:pumppilot-ops /home/pumppilot-ops/.ssh
```

Muse no tiene aún una clave SSH propia para la VPS. El propietario debe crearla / recibirla por un canal seguro y poner solo la parte pública en `authorized_keys`. La clave privada nunca se comparte por chat.

Una vez hecho, decirle a Muse:
- nombre Tailscale o IP `100.x` de la VPS,
- usuario SSH (`pumppilot-ops`),
- y cómo le llega la clave (o que la VPS ya la tiene puesta).

## Paso 4 — Muse: verificar el acceso

Muse, ya dentro de la tailnet, verifica solo con TCP, nunca con ping (no atraviesa el túnel):

```bash
/opt/hatch/bin/tailscale status
# y luego una conexión TCP a la VPS por el proxy de Tailscale, puerto 22
```

Si la conexión TCP al puerto 22 responde, el acceso SSH está listo. A partir de ahí Muse ejecuta en la VPS solo lo autorizado, dentro de `/opt/PumpPilot`, con `docker compose`, y siempre avisando antes de cualquier cambio.

## Otros ingenieros

El mismo patrón, persona a persona, sin compartir credenciales:

1. Cada ingeniero instala Tailscale en su máquina y se une a la misma tailnet, con su propio dispositivo aprobado por el propietario.
2. El propietario le crea su propio usuario SSH en la VPS (o le da acceso con su clave pública en su propio `authorized_keys`), con grupo `docker` si necesita Docker, sin root.
3. Cada uno usa la IP / nombre Tailscale de la VPS, nunca la IP pública.
4. Para revocar a alguien: eliminar su dispositivo en la consola de Tailscale y borrar su usuario SSH / su clave en la VPS.

Recomendado en la consola de Tailscale: ACL que solo permita SSH a `pumppilot-vps` a los dispositivos etiquetados / usuarios del equipo, y deniegue el resto por defecto.

## Revocar a Muse

1. En la consola de Tailscale, eliminar el dispositivo `muse`.
2. En la VPS, borrar su usuario SSH o su clave de `authorized_keys`.
3. Muse ejecuta `tailscale down`, que borra su identidad local.

## Qué NO hacer

- No guardar `TS_AUTHKEY`, claves SSH privadas, `deployment/.env`, ni secretos de Turnkey / RPC en el repo, en un PR ni en el chat.
- No exponer el puerto 22 a internet ni el puerto 8080 de la API.
- No usar la IP pública de la VPS para trabajar una vez esté Tailscale.
- No activar LIVE, ni tocar Turnkey Mainnet, ni mezclar la base Neon de investigación con la PostgreSQL de la VPS.
- No instalar otro cliente Tailscale en la VM de Muse ni arrancar `tailscaled` manualmente; solo el cliente integrado `/opt/hatch/bin/tailscale`.
