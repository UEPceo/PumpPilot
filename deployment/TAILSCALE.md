# Tailscale — acceso remoto a la VPS de PumpPilot

## Qué es esto

Acceso a la VPS por red privada Tailscale, no por SSH expuesto a internet.

- La VPS se une a la tailnet del propietario con Tailscale instalado **a nivel de host**, no como contenedor Docker. Así da acceso SSH al host y a Docker, que es lo que necesitan Muse y los demás ingenieros.
- Muse se une a la misma tailnet como cliente, con el nombre de dispositivo `muse`. Solo hace conexiones salientes, no acepta ninguna, no aloja nada y no enruta tráfico para otros.
- La API de PumpPilot sigue solo en `127.0.0.1:8080` y PostgreSQL sin puerto publicado. Tailscale no los expone; solo permite llegar a la VPS por su IP privada `100.x` para luego usar SSH / `docker compose` en local.
- Alcance: solo PAPER. Nunca LIVE, nunca claves de Turnkey, seeds ni fondos. No se toca el volumen de PostgreSQL sin backup previo, y nunca se fusiona nada sin aprobación por PR.

## Estado actual (verificado el 8 dic 2026)

Todo lo de esta sección ya está hecho; se conserva como registro, no como
tarea pendiente.

1. Muse está aprobado y conectado a la tailnet como dispositivo `muse`
   (IP `100.87.226.71`, estado `Connected` verificado el 8 dic 2026). El
   enlace de aprobación de esta sección ya no es necesario.
2. La VPS está instalada con Tailscale a nivel de host como `pumppilot-vps`
   (IP `100.105.105.41`, Ubuntu 24.04, host `vmi3814641`, `/opt/PumpPilot`).
3. Tailscale SSH está desactivado (`tailscale set --ssh=false`): con `--ssh`
   intercepta el puerto 22 y bloquea el login por clave; se usa el SSH
   normal de OpenSSH.
4. La clave Ed25519 de Muse está instalada como usuario `pumppilot-ops`
   (grupo `docker`) y el login SSH por Tailscale está verificado desde el 8
   dic 2026 a las 22:29. No hace falta crear otra clave ni otro usuario para
   Muse.
5. Script de instalación para la VPS: `deployment/setup-tailscale.sh`.
6. Este runbook.

## Paso 1 — Propietario: aprobar a Muse en Tailscale

Ya hecho el 8 dic 2026 (ver "Estado actual" arriba). Si Muse aparece como
desconectado en la consola, es un problema de conectividad, no de
aprobación: revisar `tailscale status` en ambos extremos antes de tocar la
aprobación.

## Paso 2 — Propietario: instalar Tailscale en la VPS (una sola vez)

Ya hecho el 8 dic 2026 (ver "Estado actual" arriba). Los pasos siguientes
se conservan solo para reinstalar desde cero o para otra VPS.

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

Ya hecho para Muse el 8 dic 2026 (ver "Estado actual" arriba). Los pasos
siguientes son solo para dar acceso a otra persona:

```bash
# Para otra persona: crear su propio usuario (no reutilizar pumppilot-ops)
sudo useradd -m -s /bin/bash -G docker <usuario>
sudo mkdir -p /home/<usuario>/.ssh
sudo chmod 700 /home/<usuario>/.ssh
# Añadir solo la clave pública del ingeniero a authorized_keys, permisos 600
# Nunca pegar claves privadas en el chat ni en el repo.
sudo chown -R <usuario>:<usuario> /home/<usuario>/.ssh
```

La clave privada nunca se comparte por chat; el propietario la recibe por
un canal seguro y pone solo la parte pública en `authorized_keys`.

Una vez hecho, decirle al ingeniero:
- nombre Tailscale o IP `100.x` de la VPS,
- su usuario SSH,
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
