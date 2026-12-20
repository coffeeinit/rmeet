# FINAL — Meet v1.0.0 (frozen 2026-12-20)

This is the last v1 build. No more iterations planned: everything
below is in the zip, verified as listed, and the "parked" list at
the end is deliberately **not** in v1. Reopen only for a real need
(a busy second room, a public deployment, a bug from real use).

One server, one command, self-hosted:

```bash
./run.sh                                  # http://<LAN-IP>:3000
MEET_HTTPS=1 ./run.sh                     # https://<LAN-IP>:3443 (phone camera, accept cert warning once)
# or explicit:
cargo run --release --bin meet-server
# or Docker (one container, coturn included, host networking):
PUBLIC_IP=<reachable IP> TURN_CREDENTIAL=<strong> MEET_PROD=1 docker compose up -d --build
```

## What was built

Google Meet-like web app, Rust SFU + Vue 3/Vite frontend served by
the same Rust binary (JS ~40 KB gzip, no UI library).

**Flow:** home (New meeting / enter code / list of created rooms
with Join+Delete) → link `/room/abc-defg-hij` → lobby preview
(name, mic/cam) → host joins directly (creator never knocks own
room), guests Ask to join → host waiting queue in People panel
(one badge, per-person Accept/Reject, Allow all / Reject all —
no popup stack) → in-call grid, active speaker, bottom pill
controls, chat (simple best-effort share channel, not a reliable
messenger), people panel, raise hand, reactions, captions
(browser speech), host mute-all/lock/remove, record meeting
(host browser MediaRecorder → .webm download, recording
indicator broadcast to all), copy link, fullscreen, PiP,
shortcuts (m/e/h/c/f), device settings, weak-network toggle,
stats. Desktop Meet layout + mobile (safe-area, 44px targets,
swipeable controls, 2-column grid), accessibility (aria,
live regions, focus-visible, reduced-motion).

**Media design (separate channels end to end):**
- Audio / video / screen are separate tracks, queues, budgets.
  Audio protected: degradation ladder drops video 720→360→180→
  off, then screen fps; audio untouched, no freeze frames
  (bounded pacing queues drop stale video instead of buffering).
- Simulcast 180p/360p/720p (150k/500k/1.5M), per-viewer layer
  by bandwidth + tile + speaker; last-N=9 video, top-3 audio,
  dynacast (pause unwatched layers), keyframe-gated layer switch.
- Webinar tiers: ≤100 all-talk meeting; 101–500 large room
  (360p cap); 501–1024 webinar (speaker 180p + screen + top-3
  audio, ~570 kbps/viewer). Small room = everyone talks, big
  room = few talk, rest watch — automatic.
- Packet path: dedup (seq bitmap, one-layer-only forwarding),
  1 decrypt → shared Arc frame → encrypt per viewer, buffer
  pools, RTX/NACK + PLI coalescing (≤1/500ms), seq rewrite,
  DSCP EF, Opus FEC+DTX, pacing + audio>screen>video priority,
  batch UDP I/O (`sendmmsg`/`recvmmsg`, default on Linux),
  8 MB socket buffers, index maps instead of linear scans,
  poll gating for idle viewers.
- **SFU sharding by room (final addition):** `MEET_SFU_SHARDS`
  media threads (default `min(cores,4)`, clamp 1–8), shard *i*
  on UDP `UDP_PORT+i` (default 40000–40003 — open that range in
  the firewall), each room pinned to the least-loaded shard at
  creation (10 rooms over 4 shards = 3/3/2/2, verified). Track
  propagation stays shard-local, no cross-shard packet hop.
  A taken shard port degrades to fewer shards with a warning;
  `MEET_SFU_SHARDS=1` is the old single-thread layout. One room
  still lives on one shard thread (see honest limits).
- STUN by default (Google), TURN via env or auto-launched
  coturn when installed (one command still gets relay),
  self-signed HTTPS mode for phone camera without a tunnel.
- Edge/cascade hooks exist (allocator demand messages, edge
  pick) but multi-node transport is **not** wired (parked).

**Capacity (Jana's spec):** max **10 meetings**, max **1024
participants per room** (`MEET_MAX_ROOMS` / `MEET_MAX_PARTICIPANTS`).
Only created rooms are joinable — random links/codes 404.

**Security:** host-token room delete (or `MEET_ADMIN_TOKEN`),
128-bit OS-entropy tokens, constant-time compare, per-IP HTTP
rate limits, per-connection signaling budgets, 64 KB WS /
256 KB body caps, input cleaning + length caps, CSP + frame
DENY + nosniff + referrer + permissions-policy + COOP + HSTS,
`MEET_PROD=1` refuses dev TURN password/short admin token,
secrets env-only, optional `MEET_METRICS_TOKEN`, resume tokens
(rotated, revoked on remove) so a cut guest rejoins without
re-knocking, half-open ghost reaping (WS ping 20s/timeout 45s),
client auto-reconnect with backoff. Docker: non-root, coturn in
image, healthcheck. See `SELF_HOSTING.md`.

**Squeeze for 4–8 GB RAM / 4–8 vCPU / 230 GB:** fat LTO +
strip (binary 7.8 MB), WebSocket buffers capped 4 KB (the
128 KB/conn default was most of peak RAM), zero-copy refcounted
broadcasts, hand-built presence JSON capped at 200 listed,
bounded queues everywhere, per-room lock sharding, pre-gzipped
assets + ETag/304, glibc arena/trim tuning, bounded tokio
workers, `MEET_LOW_RAM=1` profile (512/room, shallower queues).
Measured: idle RSS ~5.3 MB; 10×100 signaling peak ~26 MB;
1024-room signaling peak ~46 MB (~40 KB/conn). 230 GB ≈ 178
recording hours at 2.5 Mbps if stored centrally (default:
host-browser download). RAM is not the ceiling on 4 GB;
media CPU per room and egress NIC are. Full table: `CAPACITY.md`.

## Verified (final build, release, shared ~1.5-CPU VM — floors)

- `cargo check --all-targets` warning-free, clippy clean,
  **31/31 tests** (allocator tiers/ladder/dedup/pacer/PLI,
  1024-webinar caps, security, shard pick + env rules).
- `tools/sim_1024.py` PASS 4.16s: 11th room rejected, 1023
  guests knock 0.36s, accept-all, presence = 1024, chat
  fan-out, 1025th `room_full`, host-token delete.
- `tools/sim_100.py` PASS 0.58s (with `MEET_MAX_PARTICIPANTS=100`).
- `tools/loadtest.py rooms` 10×100 PASS 0.78s total.
- `tools/test_host_record_waiting.py` PASS: host auto-join,
  10 simultaneous knocks as one queue, decide-all 10/10 both
  ways, recording indicator host-only, security headers.
- `tools/netchaos_test.py` PASS 16.7s: abrupt cuts, graceful
  leaves, knock/chat during churn, resume without re-knock,
  host cut/reconnect race, slow user under flood (50 ms probe),
  half-open ghost reaped, mass cut converges, no ghosts.
- Sharding: default 4 shards up, metrics `meet_sfu_shards 4`,
  10 rooms distributed 3/3/2/2; `MEET_SFU_SHARDS=1` fallback
  PASS; blocked shard port → warning + degrade, server healthy.
- Earlier load numbers (`LOADTEST.md`): HTTP ~12.5k req/s raw
  (per-IP limiter caps on purpose), allocator all-1024 plans
  13.5 ms per 250 ms tick, packet microbench 11–135M ops/s
  (~180× headroom over full-webinar ~60k pkt/s).
- Clean-unzip compile + smoke verified for this zip.

## Honest limits (unchanged, read before deploying)

- **Real UDP media / TURN relay / phone camera were never
  verified in the build VM** (sandbox blocks UDP). Signaling,
  presence, chat, policy are verified at 1024; media forwarding
  numbers are design bounds from allocator caps, not a
  1024-peer load test. First real check is your laptop + phone
  (two browsers at `127.0.0.1:3000`, then `MEET_HTTPS=1` phone
  on normal Wi-Fi; iPhone-hotspot client isolation can block
  UDP even with coturn on the same laptop — a VPS fixes that).
- One room = one shard thread: a 100-person meeting
  (~1,300 consumers ≈ 2.6 cores of forwarding) or a 1024
  webinar saturates its shard before RAM/NIC. Sharding helps
  multiple rooms, not one giant room.
- No accounts (host token is the identity), SFU media is not
  end-to-end encrypted (DTLS-SRTP to server, like Meet/Zoom
  default), recording is client-side only, captions depend on
  browser SpeechRecognition, hard internet cut auto-recovers
  signaling/chat but the media peer may need a reload.
- Dev defaults are for LAN/learning: set `MEET_PROD=1`, strong
  `TURN_CREDENTIAL`/`MEET_ADMIN_TOKEN`, real domain + HTTPS
  (Caddy/nginx in `SELF_HOSTING.md`) before public exposure.
  Firewall: TCP 3000 (or 443 via proxy), UDP 40000–40003
  (shard range), UDP+TCP 3478 + UDP 49152–49200 for TURN.

## Parked — could do later, NOT in v1

- VP9/AV1 SVC (publisher uplink saving; Safari/encode caveats)
- WHIP/WHEP ingest/egress interop (OBS in, CDN out)
- Multi-node edge cascade transport (hooks exist; one room
  split across shards/nodes needs forwarding-table design)
- Accounts/calendar, breakout rooms, whiteboard, polls/Q&A,
  PSTN dial-in
- Server-side/cloud recording (storage + consent design)
- End-to-end encryption (insertable streams / SFrame)
- WASM background blur / noise suppression ML

Docs: `README.md` (run + env), `SELF_HOSTING.md` (VPS/Docker/
domain/firewall), `CAPACITY.md` (10×1024 math + sizing),
`LOADTEST.md`, `NETCHAOS.md`, `OPTIMIZATIONS.md`,
`MEET_AUDIT.md`, research notes (`RESEARCH.md`,
`GITHUB_RESEARCH.md`, `PLAN.md`).
