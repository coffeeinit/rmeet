# Capacity — 10 meetings, up to 1024 participants per room

Design target (Jana): **max 10 meetings on the server**
(`MEET_MAX_ROOMS=10`), **up to 1024 participants in one room**
(`MEET_MAX_PARTICIPANTS=1024`), simple self-hosted, one server.

The trick that makes this feasible at all: the allocator caps what
each viewer receives, and the cap *shrinks as the room grows*
(webinar tiers). Cost scales with viewers × forwarded streams,
never publishers × viewers. All-see-all at 1024 would be ~1M
forwarded streams; tiered it is 1024 × 5 = 5,120.

## The model (Jana's hypothetical, exactly how tiers work)

- **Small room = everyone talks** (Meeting tier, ≤100): old model,
  last-N=9 video tiles up to 720p, top-3 audio, screen full size.
- **Large room = few talk, rest watch** (Large/Webinar tiers):
  active speakers + screen are forwarded to everyone at capped
  layers (360p, then 180p), top-3 audio protected, everyone else
  is a viewer until they speak/share. Nobody receives 1024 videos;
  nobody needs to. That asymmetry is the whole design.

## Allocator tiers (`crates/sfu-core`, by room size)

| Tier | Room size | Audio | Video forwarded | Screen | Per viewer worst case |
|---|---|---|---|---|---|
| Meeting | ≤100 | top-3 speakers (120 kbps) | last-N=9: 1×720p + 3×360p + 5×180p (3,750 kbps) | 1 × 1,200 kbps | **5,070 kbps** |
| Large | 101–500 | top-3 (120 kbps) | last-N=4, capped 360p: 1×500 + 3×150 (950 kbps) | capped 360p-class, 700 kbps | **1,770 kbps** |
| Webinar | 501–1024 | top-3, protected (120 kbps) | speaker only, 180p (150 kbps) | 180p-class, 300 kbps | **570 kbps** |

Audio is never degraded in any tier. On weak links the degradation
ladder still cuts video first (720→360→180→off), then screen;
the 120 kbps audio floor survives, so a huge room on bad networks
degrades to clear audio instead of freezing. Dynacast pauses
simulcast layers nobody in the tier demands, so publishers in a
webinar room mostly upload audio + 180p.

## Room egress math (server → viewers, worst case with screen share)

| Room | Tier | Per viewer | Room egress | Without screen |
|---|---|---|---|---|
| 10 | Meeting | 5,070 kbps | ~51 Mbps | ~39 Mbps |
| 100 | Meeting | 5,070 kbps | ~507 Mbps | ~387 Mbps |
| 250 | Large | 1,770 kbps | ~443 Mbps | ~268 Mbps |
| 500 | Large | 1,770 kbps | ~885 Mbps | ~535 Mbps |
| 1024 | Webinar | 570 kbps | **~584 Mbps** | ~276 Mbps |
| 1024 audio-only | Webinar | 120 kbps | ~123 Mbps | — |

Ingress stays small: dynacast means most of 1024 publishers upload
little or nothing (muted/camera-off viewers upload ~0; active
speakers upload simulcast). **Egress bandwidth is the ceiling,
not signaling.** A 1 Gbps VPS NIC holds one full 1024 webinar
(with screen) or ~2–3 large rooms; 10 simultaneous *full* rooms
is not a thing on one node — the 10-meeting cap is a count cap,
total media across rooms is bounded by NIC + CPU below.

## CPU — the honest part

Consumers (forwarded streams): 100-room = 1,300; 500-room =
4,000; 1024-room = 5,120. mediasoup's published unit is ~500
consumers/core. This SFU currently runs **one media thread**
(simple, predictable, no locks in the hot path) with plan caching
(one base plan per budget, reused by all unmentioned subscribers)
and adaptive policy ticks (250 ms / 500 ms / 1 s by room size).
Signaling and allocator scale to 1024 (verified below); **media
forwarding to 1024 real WebRTC peers is not load-tested** (build
VM blocks UDP) and will likely need SFU sharding by room/subscriber
group across cores before it is a guarantee. Provisioning guidance:
4 vCPU / 1 Gbps for a 100-person meeting or a few-hundred webinar;
8+ vCPU / 2–10 Gbps and a real load test before promising a
1024-person video webinar. Audio-heavy 1024 (town hall) is
bandwidth-trivial (~123 Mbps) and the realistic first target.

RAM (measured 2026-12-20 squeeze pass, release binary, this
shared ~1.5-CPU VM; see LOADTEST.md): idle RSS **~5.3 MB**;
10 rooms x 100 signaling peak **~26 MB**; one 1024-participant
room signaling peak **~46 MB** (~40 KB/connection incl. socket
buffers), retained after the room empties **~16 MB**. Before the
squeeze the same 1024 sim peaked at ~339 MB — the fixes were
WebSocket buffer caps (tungstenite defaults to 128 KB read +
128 KB write *per connection*), zero-copy refcounted broadcast
payloads, hand-built presence JSON capped at 200 listed
participants (exact `count` always sent), bounded queues
everywhere, glibc arena/trim tuning, and fewer tokio workers.
Media state per peer (str0m + bounded pacer queues + track
tables) dominates real calls and is *not* in those numbers:
budget roughly 0.2–0.5 MB per media peer plus pacer contents
(capped), i.e. a 100-person meeting is tens of MB, a 1024
webinar a few hundred MB — RAM is not the ceiling on 4 GB;
media CPU (per-room SFU shard thread) and egress NIC are.

## Signaling fan-out at 1024 (why it doesn't melt)

Naive presence (full list to everyone on every join) is O(N²)
frames of an O(N) payload. Instead:

- **Presence coalesced**: dirty-flag + latest-list-only flush,
  interval by room size (250 ms ≤100, 1 s ≤500, 2 s >500).
  Payload Arc-shared across all 1024 recipients.
- **Knocks batched**: `knock_batch` to the host every 100 ms —
  1023 individual knocks would overflow any bounded host channel.
- **Chat is a simple share channel** (not a reliable messenger):
  best-effort, no persistence/history/retry, bounded drop-oldest
  queue (256 msgs/room, 128 low-RAM), `chat_batch` every 100 ms
  (≤50 msgs/batch), 5 msgs/sec/connection budget. Under load chat
  sheds first; media and signaling keep the budget.
- **Presence list capped at 200** listed participants (host +
  hand-raised first, exact `count` always): full-list presence at
  1024 was a ~90 KB frame into every socket (~368 Mbps of
  signaling during churn at 2 s flush); capped ≈18 KB / 74 Mbps.
- Bounded channels everywhere; sends happen outside the lobby lock.

## Verified vs estimated

- ✅ **Signaling at 1024 + meeting cap**: `tools/sim_1024.py` —
  10 rooms created, 11th rejected `too_many_rooms`; host + 1023
  guests knock/accept, presence converges to 1024, sampled chat
  fan-out, 1025th rejected `room_full`, host-token delete.
  (Measured time in README after each release run.)
- ✅ **Allocator tiers**: unit tests for tier boundaries
  (100/101/500/501), 1024-participant plan caps (≤3 audio,
  ≤1 video at 180p, ≤1 screen at 180p-class), and
  `capacity_estimate` math per tier.
- ⚠️ **Media at 1024**: not load-tested with real WebRTC peers
  (build VM blocks UDP). Egress numbers are design bounds from
  allocator caps, not measured guarantees. First real checks:
  `sfu_test_client` (2 peers), a browser call, then scale up.

## Limits & backpressure (env-tunable)

| Env | Default | Meaning |
|---|---|---|
| `MEET_MAX_ROOMS` | 10 | meetings on the server |
| `MEET_MAX_PARTICIPANTS` | 1024 | admitted members per room (host incl.) |
| `MEET_MAX_GUESTS` | 2048 | knock queue per room |
| `MEET_RATE_LIMIT_PER_MIN` | 10000 | HTTP req/min/IP (1024 people may share one NAT IP) |
| `MEET_CREATE_PER_MIN` | 60 | room creations/min/IP |
| `MEET_WS_MSG_PER_SEC` | 300 | signaling msgs/sec/conn (burst 2×; host accept-all) |
| `MEET_LOW_RAM` | off | 4 GB profile: 512/room + 512 guests default caps, shallower queues, 2 workers, 1 MB UDP buffers |
| `MEET_SIG_QUEUE` | 128 (64 low-RAM) | per-connection signaling queue depth |
| `MEET_CHAT_QUEUE` | 256 (128 low-RAM) | per-room chat queue, drop-oldest |
| `MEET_WORKER_THREADS` | min(4,cores) (2 low-RAM) | tokio signaling/HTTP workers |
| `MEET_SFU_SHARDS` | min(cores,4), clamp 1-8 | SFU media threads, shard i on `UDP_PORT+i` |

Media pacing queues are bounded and drop stale video (>100 ms)
instead of buffering — no freeze, no bufferbloat. SFU is sharded
by room: `MEET_SFU_SHARDS` threads (default min(cores,4), clamp
1-8), shard i on `UDP_PORT+i`, each room pinned to the
least-loaded shard at creation (firewall: open the UDP range;
a taken shard port degrades to fewer shards with a warning,
`MEET_SFU_SHARDS=1` forces the old single-thread layout).

## Sizing for Jana's box: 4–8 vCPU, 4–8 GB RAM, 230 GB storage

| | 4 vCPU / 4 GB (`MEET_LOW_RAM=1`) | 8 vCPU / 8 GB (default) |
|---|---|---|
| Participants/room cap | 512 (env can raise) | 1024 |
| Meetings | 10 | 10 |
| Signaling RAM (measured) | idle ~5 MB, 10x100 peak ~27 MB | idle ~5 MB, 1024-room peak ~46 MB |
| Comfortable media | 1 meeting ≤100, or ~4-6 small rooms (≤25), or ≤512 webinar audio-heavy | 1 meeting ≤100 + small rooms alongside, ≤1024 webinar audio-heavy, 500 video webinar if NIC allows |
| CPU split | SFU shards up to 4 threads (rooms spread) + 2 signaling workers + coturn | SFU shards 4 threads + up to 4 signaling workers + coturn + headroom |
| Egress needed | 100-meeting ~507 Mbps worst case; webinar-512 ~290 Mbps | 1024 webinar ~584 Mbps worst case |
| Binary / disk | 7.7 MB binary; app+dist <50 MB | same |

Honest CPU note: media forwarding is **sharded by room**
(`MEET_SFU_SHARDS`, default min(cores,4)): 10 rooms spread over
4 shard threads, so multi-room media CPU scales near-linearly
with shards. One room still lives on one shard thread — at
~500 consumers/core (mediasoup's unit) a 100-person meeting
(1,300 consumers, ~2.6 cores of forwarding) or a 1024 webinar
saturates its single shard before RAM/NIC. Splitting one room
across shards needs cascade/forwarding-table work (parked).

## Recording storage (230 GB)

Recording is client-side (host browser MediaRecorder -> .webm
download), so recordings land on the host's device by default —
server disk is only used if you collect/store them centrally.
Math if you do store them (~200 GB usable after OS/app):

| Recording bitrate | GB/hour | Hours in 200 GB |
|---|---|---|
| Audio-only ~64 kbps | 0.03 | ~6,900 |
| 720p cam+screen ~1 Mbps | 0.45 | ~440 |
| Typical Meet-like ~2.5 Mbps | 1.13 | ~178 |
| High quality ~5 Mbps | 2.25 | ~89 |

230 GB is years of team meetings; rotate/delete by age and it is
never the constraint. No server-side recording storage is used
by the app itself.

## Sizing quick picks

- **Family/team (≤25)**: 2 vCPU / 2 GB / 100 Mbps — plenty.
- **Community (≤100)**: 4 vCPU / 4 GB / 1 Gbps VPS, TURN same box.
- **Webinar (≤500)**: 4–8 vCPU / 8 GB / 1 Gbps, screen share on.
- **Town hall (1024, audio-heavy)**: 4 vCPU / 1 Gbps is
  bandwidth-fine; load-test media CPU before the big day.
- **1024 video webinar**: 8+ vCPU / 2–10 Gbps, expect to shard
  the SFU; treat as a project, not a config change.
