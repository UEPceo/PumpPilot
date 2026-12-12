# PAPER read-only supervision

This adds a small, read-only reporting path. It does not unpause PAPER, change account flags, execute trades, sign transactions, or expose PostgreSQL.

## Components

- `paper-supervisor-report.sh` runs the existing bounded VPS diagnostic and writes a credential-scrubbed snapshot.
- `pumppilot-paper-supervisor.timer` refreshes the snapshot every 5 minutes.
- `paper-supervisor-http.py` serves only `/latest.txt` and `/healthz`, bound to `127.0.0.1:8765`. It has no POST/PUT/DELETE handlers and no directory listing.
- Tailscale Serve can publish that loopback-only endpoint to the tailnet over HTTPS. Tailnet ACLs remain the access boundary.

## Install on the VPS

Run after the code is deployed to `/opt/PumpPilot`:

```bash
cd /opt/PumpPilot
sudo groupadd --system pumppilot-monitor 2>/dev/null || true
sudo install -d -o root -g pumppilot-monitor -m 0750 /var/lib/pumppilot-supervisor
sudo install -m 0755 scripts/paper-supervisor-report.sh /usr/local/bin/pumppilot-paper-supervisor-report
sudo install -m 0644 deployment/systemd/pumppilot-paper-supervisor.service /etc/systemd/system/
sudo install -m 0644 deployment/systemd/pumppilot-paper-supervisor.timer /etc/systemd/system/
sudo install -m 0644 deployment/systemd/pumppilot-paper-supervisor-http.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl start pumppilot-paper-supervisor.service
sudo systemctl enable --now pumppilot-paper-supervisor.timer
sudo systemctl enable --now pumppilot-paper-supervisor-http.service
```

The report service invokes the repository script directly from `/opt/PumpPilot`; the install to `/usr/local/bin` is optional and is only a convenience copy.

## Publish through Tailscale

First confirm that the endpoint is local and read-only:

```bash
curl --fail http://127.0.0.1:8765/healthz
curl --fail http://127.0.0.1:8765/latest.txt | head -n 30
```

Then publish it through Tailscale Serve (HTTPS, tailnet-only):

```bash
sudo tailscale serve --bg http://127.0.0.1:8765
sudo tailscale serve status
```

Restrict access to the VPS in the tailnet ACL/grants to the owner's devices only. Do not enable Funnel, do not open a public firewall port, and do not enable Tailscale SSH or add the monitor account to the Docker group. If the installed Tailscale CLI presents a different Serve syntax, use `tailscale serve --help` and preserve the same loopback-only target.

The tailnet URL shown by `tailscale serve status` exposes only:
- `/latest.txt`: the latest sanitized diagnostic snapshot.
- `/healthz`: a fixed health response.

## Verify and operate

```bash
sudo systemctl status pumppilot-paper-supervisor.timer pumppilot-paper-supervisor-http.service --no-pager
sudo systemctl list-timers pumppilot-paper-supervisor.timer --no-pager
sudo journalctl -u pumppilot-paper-supervisor.service -n 30 --no-pager
```

To fetch from another device on the tailnet, open the HTTPS hostname reported by `tailscale serve status` with path `/latest.txt`. Share that report here when you want a detailed review.

## Security and limitations

- The HTTP process runs as `nobody`, can read only the report directory, and binds to loopback.
- The report directory is not indexed; only the fixed latest report path is served.
- The timer runs every 5 minutes. It stores a rolling 3-day local history.
- The report is diagnostic evidence, not a control plane. There are no remote commands or mutation endpoints.
- ChatGPT cannot directly join a private Tailscale network from this conversation. The endpoint makes the report available to your authorized tailnet devices; you can share the report here for analysis.
- Do not share the Tailscale auth key, API credentials, database URL, or any signing material.
