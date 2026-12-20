# Meet v1.0.0 FINAL — Rust SFU + Vue (frozen 2026-12-20, see FINAL.md)

Google Meet-like learning app. Separate **audio / video / screen**
channels end to end. Audio is protected: weak network drops video
layers -> video off -> screen reduced, audio untouched, no freeze
(bounded pacing queues drop stale video).

## Run
```bash
# frontend (Vue+Vite, dist/ already built in zip)
cd frontend && npm install && npm run build && cd ..
# server (serves frontend/dist, else embedded fallback client)
cargo run --release --bin meet-server
# open http://127.0.0.1:3000  (camera needs localhost or HTTPS)
```
Env: `PORT=3000 UDP_PORT=40000 MEET_SFU_SHARDS=4 (default min(cores,4), clamp 1-8; shard i uses UDP_PORT+i, open that UDP range) PUBLIC_IP=127.0.0.1 MEET_BATCH_IO=0 (opt-out; batch I/O on by default on Linux)
MEET_REGION=local MEET_DIST=frontend/dist
STUN_URLS=stun:... TURN_URLS=turn:host:3478?transport=udp,turn:host:3478?transport=tcp
TURN_USERNAME=meet TURN_CREDENTIAL=...`
Browsers fetch `GET /config` -> `{iceServers:[STUN..., TURN...],
turn_configured}` and use it for RTCPeerConnection. Without TURN_URLS
the server prints a startup warning: ICE will fail for hotspot /
strict-NAT peers (the trycloudflare tunnel carries HTTPS + signaling
only; media is UDP direct to `PUBLIC_IP:40000..40003` with default 4 SFU shards).

## Flow
Home: New meeting -> room link `/room/abc-defg-hij`, copy/share,
join by code/link. Lobby: preview, mic/cam toggles, name, Ask to
join. Host gets join-request popup Accept/Reject; guest waits.
In call: grid, active-speaker highlight, bottom pill controls
(mic/camera/screen/chat/people/leave), room code + copy, stats,
weak-network simulator toggle.

## Architecture
- `crates/sfu-core` pure policy: 3-phase allocator (prioritize ->
  last-N=9/top-3 audio -> fit simulcast layers in budget),
  degradation ladder, dedup seq bitmap, PLI coalescer, pacer
  (audio>screen>video, stale-video drop), buffer pool, RTX cache
  model, seq-rewrite model, edge pick + cascade demand hooks.
- `crates/meet-server` str0m 0.26 SFU sharded by room (`MEET_SFU_SHARDS` threads, one UDP port each, room pinned to least-loaded shard at creation),
  axum HTTP + WebSocket signaling/lobby, Prometheus `/metrics`.
- `frontend/` Vue 3 + Vite, custom CSS, no UI library.
  Bundle: JS ~101KB / ~39KB gzip, CSS ~10KB / ~2.8KB gzip.

## Optimizations (all combined in v1)
Dedup (seq bitmap + one-layer-only forwarding), 1 decrypt ->
shared Arc frame -> 1 encrypt per viewer, buffer pools, PLI
coalescing (1/500ms/source/layer), keyframe-gated layer switch,
pacing 2.5x + priority queues + stale drop, dynacast (pause
unwatched layers at publisher), last-N, top-3 audio, silence
suppression (Opus DTX) + in-band FEC, DSCP EF socket marking,
4MB socket buffers, UDP GRO attempt, sendmmsg/recvmmsg batch I/O
(on by default on Linux, `MEET_BATCH_IO=0` opts out, fallback clean), edge-ready allocator
+ cascade demand messages (loopback transport; multi-node cascade
transport not wired), metrics for every drop/forward class.

Honest limits: str0m frame API terminates SRTP/RTCP, so wire
seq/ts rewrite + RTX/NACK are inside str0m (models + policy in
sfu-core, not hand-rolled RTP). Video FEC not negotiated (RTX
wins at edge RTT; Opus FEC on). GSO code path documented in
batch_io.rs, not used for fan-out (pacing spreads bursts).
io_uring deliberately not used. Per-packet DSCP AF41 for video
needs cmsg; v1 marks socket EF. SVC not used (simulcast first).

## Tests
```bash
cargo test                      # sfu-core + security tests
python3 tools/sim_1024.py http://127.0.0.1:3000  # 10-meeting cap + 1024-participant signaling sim
python3 tools/test_host_record_waiting.py http://127.0.0.1:3000
# host auto-join (never Ask to join), 10-knock waiting queue +
# decide_all, recording indicator, security headers
MEET_WS_PING_SECS=1 MEET_WS_TIMEOUT_SECS=3 ./run.sh   # terminal 1
python3 tools/netchaos_test.py http://127.0.0.1:3000
# good/slow/internet-cut users: abrupt RST, half-open ghost reaping,
# guest resume without re-knock, host reconnect race, slow reader
# under flood, presence converges exact. See NETCHAOS.md.
# (Prod ping/timeout defaults: 20s/45s, env-tunable.)
cargo run --release --bin sfu_test_client -- http://127.0.0.1:3000
# headless: 2 str0m peers, A sends Opus, B must receive via SFU
```
Verified in build VM: compile release, unit tests, HTTP routes,
Vue dist serving, WebSocket lobby knock/accept/reject/chat.
NOT verified there: real browser camera/media — the VM sandbox
blocks UDP entirely (sendto = Operation not permitted), so run
sfu_test_client + two browsers locally to verify media live.


## Laptop + phone testing (LAN / public)
Server binds 0.0.0.0 and auto-detects your LAN IP (override: PUBLIC_IP=x.x.x.x).
It prints both URLs on startup. Phone on same Wi-Fi: open http://<LAN-IP>:3000
- BUT browsers block camera/mic on plain HTTP except localhost.
  Options: (1) tunnel: `cloudflared tunnel --url http://localhost:3000`
  or ngrok - gives HTTPS URL; media UDP still goes direct to PUBLIC_IP:40000,
  so set PUBLIC_IP to your LAN IP for same-Wi-Fi, or your public IP +
  router port-forward UDP 40000-40003 (shard range) + TCP 3000 for internet testing.
  (2) mkcert self-signed HTTPS reverse proxy (caddy) on LAN.
Firewall: allow TCP 3000 + UDP 40000-40003 (default shard range; `MEET_SFU_SHARDS=1` = only 40000).

## Rooms: list, delete, only-created-can-join
- `POST /rooms` create; `GET /rooms` list (code, created_at epoch,
  participants in call, host name); `GET /rooms/{code}` info or 404;
  `DELETE /rooms/{code}` closes the room: members/guests get
  `room_closed` over signaling, SFU media peers are disconnected,
  and the link stops being joinable. Delete requires the host token
  issued at creation (`x-host-token`, stored in the creator's
  browser) or `MEET_ADMIN_TOKEN` — knowing the code is not enough.
- Random links/codes/text are rejected everywhere: lobby checks
  `GET /rooms/{code}` first, WebSocket `hello` and `POST /join`
  validate code format + room existence and return
  `room_not_found` / `invalid_room_code` / `not_admitted` JSON errors
  shown in the UI. Rooms are never auto-created by joining.
  (Root cause fixed: join/hello used `entry().or_default()`, which
  silently created a room for any code, and an empty join_token
  matched the empty host_token.)
- Home page lists created rooms with Join/Delete; UI is Meet-style
  desktop (header, preview card, lobby split, bottom bar with
  time+code left / pill controls center / people+chat right,
  join-request toast bottom-left) and mobile-responsive
  (safe-area, 2-col grid, full-width lobby actions, 44px+ targets).

## Warning fixes (2026-12-20)
- `pending_layer` was written but never read: the allocator's desired
  layer is now recorded there and `write_frame` promotes it to
  `current_layer` only on that layer's keyframe.
- `Prop::Noop`/`Prop::Timeout` were never constructed (timeouts are
  handled inline in the SFU loop): variants and the now-unreachable
  `_` arm removed.
- `sfu_test_client`: duplicate `_ => {}` match arm removed.
  Whole workspace compiles warning-free (`cargo check --all-targets`).


## Phone test that actually connects (laptop + iPhone hotspot)
Symptom fixed here: page loads via trycloudflare, then
`ICE failed` + `DOMException: request is not allowed...`.
Two different causes: (1) ICE/media UDP to the SFU candidate
(hotspot IP, e.g. 172.20.10.3:40000) unreachable -> needs TURN relay;
(2) getUserMedia denied/insecure -> allow camera/mic in Safari site
settings (open the https link in Safari/Chrome, not an in-app
browser); the lobby now shows the reason, a Retry button, and
"Join without camera/mic" instead of hard-failing. Constraints are
`ideal` with simpler fallbacks (exact 720p30 throws
OverconstrainedError on many phones).

Exact run (3 terminals, keep all running, no Ctrl+C):
```bash
# 1) TURN relay (pick ONE)
PUBLIC_IP=172.20.10.3 docker compose up coturn        # docker
# or native:  sudo apt install coturn
coturn -c coturn.conf --external-ip=172.20.10.3       # native

# 2) SFU + web app, advertising hotspot IP + TURN to browsers
PUBLIC_IP=172.20.10.3 \
TURN_URLS='turn:172.20.10.3:3478?transport=udp,turn:172.20.10.3:3478?transport=tcp' \
TURN_USERNAME=meet TURN_CREDENTIAL=meet-dev-password \
cargo run --release --bin meet-server
# startup must print: TURN configured: turn:172.20.10.3:3478...

# 3) HTTPS tunnel for phone camera permission (new link every run)
cloudflared tunnel --url http://127.0.0.1:3000
```
Replace 172.20.10.3 with the IP the server prints / `ip a` shows.
Firewall if ufw is on:
`sudo ufw allow 3000/tcp && sudo ufw allow 40000:40003/udp && sudo ufw allow 3478 && sudo ufw allow 49152:49200/udp`
Laptop: open http://127.0.0.1:3000, New meeting, copy room link path.
Phone: open the NEW https://....trycloudflare.com link + same
`/room/<code>` path, allow camera/mic, Ask to join. Host accepts.
Verify TURN is really used: open the room link with `?ice=relay`
appended (forces relay-only ICE) — if that connects, TURN works.
All-in-docker alternative: `PUBLIC_IP=172.20.10.3 docker compose up --build`
(meet + coturn, host networking), then terminal 3 tunnel as above.

Honest limit: coturn on the same laptop only helps if the phone can
reach the laptop at all (3478/relay ports). If hotspot client
isolation blocks phone->laptop entirely, no local TURN can fix it:
use a normal Wi-Fi router (same LAN) or put coturn+SFU on a public
VPS with PUBLIC_IP=<VPS IP> and the ports above open. Change the
dev TURN password before any public deployment.


## STUN vs TURN (both in iceServers)
`GET /config` always returns STUN first, TURN appended when configured:
```json
{"iceServers":[
  {"urls":["stun:stun.l.google.com:19302","stun:stun1.l.google.com:19302"]},
  {"urls":["turn:<ip>:3478?transport=udp","turn:<ip>:3478?transport=tcp"],
   "username":"meet","credential":"..."}],
 "turn_configured":true}
```
- **STUN** (free, public, default on; override with `STUN_URLS=a,b`):
  tells the browser its public IP:port (server-reflexive candidate).
  Enough on normal home Wi-Fi. It relays **no media**.
- **TURN** (coturn, `TURN_URLS/TURN_USERNAME/TURN_CREDENTIAL`):
  relays the actual media when direct UDP is blocked/unreachable —
  phone hotspot, strict/symmetric NAT, CGNAT. This is what fixes
  `ICE failed` in the hotspot test; STUN alone cannot.
ICE tries host -> STUN (srflx) -> TURN (relay) candidates and picks
the first pair that connects; `?ice=relay` on the room link forces
relay-only to prove TURN works.

## ONE SERVER, one command (simple edition)
Everything is the single Rust binary: web app (Vue dist), signaling,
SFU media, STUN config, TURN, optional HTTPS.
```bash
./run.sh                      # builds frontend if needed, runs server
# or: cargo run --release --bin meet-server
MEET_HTTPS=1 ./run.sh         # + self-signed HTTPS on :3443 for phone
                              # camera without a tunnel (accept the
                              # browser warning once; cert SANs cover
                              # localhost + your LAN IP)
```
- TURN: if `coturn` is installed and TURN_URLS is unset, the server
  auto-launches coturn itself (generated config/credentials, killed
  on Ctrl-C) — no second terminal. Embedded Rust TURN (webrtc-rs
  `turn` crate) was evaluated and rejected for now: owning its
  listeners/auth/allocation lifecycle inside the SFU is heavy and
  churn-prone vs. the battle-tested coturn subprocess.
  `MEET_NO_TURN=1` disables auto-launch; explicit TURN_URLS wins.
- Phone on same Wi-Fi: open https://<LAN-IP>:3443, accept warning,
  camera works (secure context), media direct UDP or via auto-TURN.

## Meet basics added (simple edition)
Raise hand, emoji reactions, host mute-all / lock room / remove
participant, captions (browser SpeechRecognition, CC toggle),
client-side recording (MediaRecorder -> .webm download), people
panel with mic/cam/hand/host state, copy-link toast, fullscreen,
picture-in-picture, keyboard shortcuts (m/e/h/c/f), settings
(camera/mic/speaker select). See MEET_AUDIT.md for the full audit
vs Google Meet and what was deliberately skipped (accounts/
calendar, breakout, whiteboard, polls, PSTN, cloud recording).


## Final upgrade: 10 meetings, 1024 participants/room, secure self-hosting
- **10 meetings max, 1024 in a room**: webinar allocator tiers cap
  every viewer (<=100: last-N=9 up to 720p, ~5.1 Mbps/viewer;
  101-500: capped 360p, ~1.8 Mbps/viewer; >500: speaker+screen+
  top-3 audio at 180p, ~0.57 Mbps/viewer, ~584 Mbps egress for a
  full 1024 room with screen share). Presence/knock/chat fan-out
  is coalesced/batched so signaling scales; people panel has
  count + search. See **CAPACITY.md** for math, sizing, and the
  honest media-CPU limit. `tools/sim_1024.py` proves signaling
  (11th room rejected, host+1023 guests, presence/chat, 1025th
  rejected), stdlib only, no pip.
- **Secure by default**: host-token room delete, participant/guest/
  room caps, per-IP + per-connection rate limits, bounded signaling
  channels, CSP/security headers, OS-entropy tokens, input caps,
  `MEET_PROD=1` refuses dev secrets, optional admin/metrics tokens.
  Full guide: **SELF_HOSTING.md** (VPS, domain + Caddy/nginx,
  firewall ports, systemd/Docker, honest limits).
- **Rust quality**: `cargo clippy --all-targets` clean, warning-free,
  lock-poisoning recovery, no `unwrap()` in hot paths (one remains
  on a checked map access in hello), graceful bind/config errors.
- **UX**: loading/empty/error states with retry, aria labels +
  pressed states, focus-visible, reduced-motion, unread-chat and
  people-count badges, connection banner, persisted name, host
  token remembered per room (delete only your own rooms), mobile
  one-row swipeable controls.


## Host flow, waiting queue, recording
- **Creator/host never sees "Ask to join"**: New meeting -> lobby
  preview -> **Join now** (host token saved in this browser,
  localStorage, so reopening your own link in a new tab is still
  host). Guests opening the link knock and wait for admission.
- **Waiting queue, no popup stack**: knocks arrive batched; host
  sees one toast/badge with the count. Tap it -> People panel
  "Waiting to join" list: Accept/Reject per person, or
  **Allow all / Reject all** (one `decide_all` server message,
  cap still enforced per guest). Mobile: toast is full-width,
  waiting list scrolls inside the panel.
- **Recording (host only)**: one ⏺ Record meeting button in the
  call bar. Client-side MediaRecorder in the host's browser
  (screen/camera/remote video + mixed local/remote audio) ->
  `.webm` download on stop. Server broadcasts a `recording`
  state so **every participant sees ● REC**; guests cannot
  start/stop it; indicator clears if the host leaves.
  Server-side/cloud recording deliberately skipped (storage +
  transcoding + consent/retention policy; see MEET_AUDIT.md).
- **Webinar model**: small room = all talk (last-N=9, 720p);
  large room = few talk, rest watch (speaker+screen capped
  360p/180p, top-3 audio). See CAPACITY.md tiers.
## Squeeze pass: 4-8GB RAM / 4-8 vCPU / 230GB

Chat is a simple best-effort share channel (bounded drop-oldest
queue, no history/retry); budget goes to media/signaling.
Optimized: WS buffer caps (was 128KB+128KB per connection),
zero-copy broadcast payloads, hand-built fan-out JSON, presence
list capped at 200 (exact count), bounded queues everywhere,
glibc arena/trim tuning, capped tokio workers, fat LTO + strip
(binary 7.7MB). Measured: idle RSS ~5.3MB, 10x100 peak ~26MB,
1024-room signaling peak ~46MB (was ~339MB). `MEET_LOW_RAM=1`
for a 4GB box. Sizing table + recording-storage math:
CAPACITY.md; measurements: LOADTEST.md.
