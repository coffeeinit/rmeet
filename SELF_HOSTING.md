# Self-hosting Meet v1 — secure, simple, one server

One Rust binary serves the web app, signaling, SFU media, STUN
config and (auto-launched) TURN. No accounts, no database, no
third-party service required. Rooms live in memory; restart =
clean slate.

## Option A — Docker (recommended for a VPS)

```bash
git clone <your copy> meet && cd meet
PUBLIC_IP=<VPS public IP> \
TURN_CREDENTIAL=<strong random password> \
MEET_PROD=1 \
docker compose up -d --build
```

The image runs as a non-root user and includes coturn, which the
server auto-launches for TURN relay. Put HTTPS in front (below) —
browsers require a secure context for camera/mic.

## Option B — bare binary

```bash
./run.sh                      # builds frontend if needed, runs server
MEET_HTTPS=1 ./run.sh         # + self-signed HTTPS :3443 (LAN/phone)
```

For a public deployment build once and run under systemd:

```bash
cargo build --release --bin meet-server
sudo install -m755 target/release/meet-server /usr/local/bin/
```

```ini
# /etc/systemd/system/meet.service
[Unit]
Description=Meet SFU
After=network-online.target
[Service]
Environment=PUBLIC_IP=<VPS public IP>
Environment=MEET_PROD=1
Environment=MEET_HTTPS=0
# Secrets via a root-only file, not the unit:
EnvironmentFile=/etc/meet/secrets.env
ExecStart=/usr/local/bin/meet-server
Restart=on-failure
DynamicUser=yes
NoNewPrivileges=yes
ProtectSystem=strict
PrivateTmp=yes
[Install]
WantedBy=multi-user.target
```

`/etc/meet/secrets.env` (chmod 600): `TURN_CREDENTIAL=...`,
optionally `MEET_ADMIN_TOKEN=...` (delete any room) and
`MEET_METRICS_TOKEN=...` (protect `/metrics`).

## HTTPS + domain (reverse proxy)

Camera/mic need HTTPS. Easiest: Caddy gets a real certificate
automatically:

```
meet.example.com {
    reverse_proxy 127.0.0.1:3000
}
```

Nginx equivalent: proxy `/` to `127.0.0.1:3000` with WebSocket
upgrade headers for `/signal`, plus certbot for TLS. The proxy
carries only web + signaling; **media is UDP direct to
`PUBLIC_IP:40000..40003`** (SFU shard range, or via TURN), it never goes through the proxy.

## Firewall ports

| Port | Proto | What |
|---|---|---|
| 443 | TCP | HTTPS via reverse proxy |
| 3000 | TCP | app HTTP (only if no proxy; else bind local) |
| 40000–40003 | UDP | SFU media shards (`UDP_PORT` + `MEET_SFU_SHARDS`, default 4; `MEET_SFU_SHARDS=1` = 40000 only) |
| 3478 | UDP+TCP | TURN (`coturn`) |
| 49152–49200 | UDP | TURN relay range |

```bash
sudo ufw allow 443/tcp
sudo ufw allow 40000:40003/udp
sudo ufw allow 3478
sudo ufw allow 49152:49200/udp
```

## Security defaults (built in)

- **Room delete needs the host token** issued at creation (stored
  in the creator's browser) or `MEET_ADMIN_TOKEN`. Knowing a room
  code is not enough. Host actions (admit/mute-all/lock/remove)
  likewise require the host session.
- **Only created rooms are joinable** — random codes 404 everywhere.
- **Caps**: 10 meetings/server, 1024 participants/room, 2048
  waiting guests (env-tunable, see CAPACITY.md for tier math
  and honest media-CPU sizing at webinar scale).
- **Rate limits**: per-IP HTTP + room-creation limits, per-connection
  signaling message budget, 64 KB WebSocket message cap, 256 KB
  HTTP body cap, bounded signaling channels (backpressure).
- **Headers**: strict CSP (same-origin only), `X-Frame-Options:
  DENY`, `nosniff`, `Referrer-Policy: no-referrer`,
  Permissions-Policy (camera/mic/display-capture self only), HSTS.
- **Tokens**: 128-bit from OS entropy, constant-time comparison.
- **`MEET_PROD=1`** refuses to start with the documented dev TURN
  password or a short admin token. Secrets come from env only;
  auto-launched coturn gets a generated credential when
  `TURN_CREDENTIAL` is unset, in a 0600 temp config.
- **Input validation**: room-code format, name/chat/caption length
  caps + control-char stripping, reaction allowlist, SDP parsed
  only after room/token validation.
- `/metrics` is open by default for local Prometheus; set
  `MEET_METRICS_TOKEN` (header `x-metrics-token`) before exposing it.

## Small box: 4 vCPU / 4 GB / 230 GB

Set `MEET_LOW_RAM=1` (512 participants/room default cap, smaller
queues/buffers, 2 signaling workers; explicit caps still win).
Measured signaling RSS: idle ~5 MB, 10 rooms x 100 peak ~27 MB,
1024-room peak ~46 MB on the default profile — RAM is not the
ceiling; media CPU (SFU shards, one room per shard thread) and egress bandwidth are.
See CAPACITY.md for the 4 GB vs 8 GB table and recording-storage
math (230 GB ≈ 178 hours at 2.5 Mbps if recordings are stored
centrally; by default they download to the host's browser).
Optional guardrails: systemd `MemoryMax=3G` / Docker
`mem_limit: 3g` leaves room for OS + coturn on a 4 GB box.

## Honest limits

- No accounts: anyone with a room link can knock; the host admits.
  Lock the room once everyone is in. For private meetings share
  links over a trusted channel.
- Media is DTLS-SRTP encrypted browser↔SFU, but the SFU forwards
  decrypted frames in memory (standard SFU model, like Meet/Zoom
  server-side). It is not end-to-end encrypted between participants.
- One node: restart drops rooms/calls. No clustering yet (edge
  hooks exist). TURN on the same box can't fix total client
  isolation (e.g. some phone hotspots) — the VPS deployment above
  is exactly the fix for that.
- Keep the box patched; coturn relay ports are the main abuse
  surface, hence credentials + `MEET_PROD=1` + firewall range.
