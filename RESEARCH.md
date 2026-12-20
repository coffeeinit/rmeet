# Meet-like SFU Research — Uber / Zoom / Meet / Discord / LiveKit / mediasoup
Read 2026-12-20 for Jana's Rust learning project.
Central server streaming many users, low-to-high resolution sharing.

## 1. Zoom — MMR + SVC (the low-to-high res master)
Sources: aicassindra.com Zoom architecture reconstruction;
systemdesignmastery Zoom sheet; newsletter.systemdesign.one.
- Multimedia Router (MMR) = SFU: forwards packets, never decodes.
  Meeting Zones: Zone Controller (control) + MMRs (media).
- SVC: ONE layered stream per sender (base 180p + enhancement
  360p/720p/1080p, spatial+temporal). MMR drops layers per
  receiver by header. ~1.2 Mbps total layered stream vs
  simulcast sum. Uplink + sender CPU smaller than simulcast.
- Uplink pruning (dynacast-like): nobody viewing high layer ->
  sender stops encoding it.
- Cascade: regional MMRs exchange one copy per stream, fan out
  locally. Place participants, not meetings (nearest zone).
- Transport ladder: UDP -> TCP -> TLS 443 -> HTTPS proxy.
- Audio: forward only ~3 loudest (audio-level header).
- Numbers (reported): 300M daily participants Apr 2020;
  ~15 Tbps in / 30 Tbps out peak estimates; forward-vs-mix
  ~4,500 vs ~360,000 servers (why route, don't mix).
Lesson: SVC is the elegant low-to-high answer; browser support
(VP9/AV1) is the constraint. Simulcast first, SVC where supported.

## 2. Google Meet — beyond Jana's decoding
Source: prepflix Zoom/Meet design + Jana's own article.
- Signaling plane (WSS, KB/min) vs media plane (UDP SRTP, Mbps)
  split; room service sharded by meeting_id; SFU allocator by
  region+load.
- Simulcast layers: 720p 1.5Mbps / 360p 500k / 180p 150k;
  per-receiver allocation by TWCC bandwidth estimate + tile
  size + active speaker priority. Audio top-3 only.
- Fleet math: 5M concurrent -> 12.5 Tbps egress; 10Gbps NIC at
  50% -> ~2,000 participants/server -> ~2,500 SFUs. Packet rate
  ~560k pps/server — why SFUs are C++/Go/Rust, kernel-careful.
- 10-person gallery: SFU server ~21.5 Mbps in, ~30 Mbps out.
- Recording = bot participant -> object storage. MCU only at
  edges (PSTN, recording, broadcast).
Lesson: allocation algorithm (budget -> tiles by priority) is
the product; forwarding is commodity.

## 3. Uber — honest finding
No public Uber engineering article on WebRTC SFU found
(2026-12-20 search). Signals: Streaming Platform team building
WebRTC/Media-over-QUIC at internet edge for AV + multimedia AI
agents (job posts); Communications Platform for real-time
voice/chat; in-app VoIP since 2018 (1-1, privacy masking).
Uber lessons that DO transfer: geospatial sharding (H3 cells),
subscribe-only-to-visible (fan-out pruning = last-N/dynacast
instinct), edge placement, stateless services + Kafka events
for control plane. Their RTC is 1-1/edge streaming, not group
SFU — Zoom/Discord are the group references.

## 4. Discord — primary source, best numbers
Source: discord.com/blog 2.5M concurrent voice users.
- Homegrown C++ SFU, Elixir signaling (gateway+guilds+voice).
- 850+ voice servers, 13 regions, 2.6M concurrent, 220 Gbps
  egress, 120 Mpps. 1000-person channels, few speakers at once.
- Silence suppression: no packets when silent (VAD), seq rewrite.
- No ICE for native (direct to assigned server), IP privacy,
  DDoS failover by reassigning guild to new voice server,
  state reconstructed by signaling, zero-downtime SFU updates.
- Least-loaded server in region via etcd health/load reports.
Lesson: signaling owns state, SFU is disposable; failover =
reassign + reconstruct. Audio-first scaling is forgiving.

## 5. LiveKit — dynacast + adaptive stream
- Dynacast: layer subscriber count zero -> publisher stops
  encoding that layer; resumes in ~100s of ms.
- Adaptive stream: client reports tile size/visibility;
  hidden tiles paused. Bidirectional bandwidth loop.
- VP9/AV1 SVC L3T3_KEY; simulcast default VP8/H264.
- Cost scales with subscriptions (viewers x streams), not users.
Lesson: implement dynacast+adaptive early; biggest bandwidth
win after last-N.

## 6. mediasoup — capacity unit
- ~500 consumers per worker (1 core). Consumer = one outbound
  stream. All-see-all room: N(N-1) consumers; 23 users = 506.
- Audio+video both: 2N(N-1); 16 users = 480 consumers.
- Pipe transports cascade across workers/hosts/regions:
  one copy per stream per server, not per remote subscriber.
- Egress example: 40-person room, 600kbps avg forwarded,
  1560 consumers = 936 Mbps egress. NIC saturates before CPU.
Lesson for 4 vCPU node: ~2,000 consumers budget; with last-N=9
video + top-3 audio, 100-user room = ~100x12=1,200 consumers.
Feasible. Without last-N, 100 users = 9,900 — not feasible.

## Synthesis for Jana's Rust SFU
Central server, many users, low-to-high res:
1. One upload per user, simulcast 180/360/720 (VP8 first,
   VP9 SVC later), Opus audio with DTX/silence suppression.
2. Per-receiver layer allocation: TWCC estimate + tile size +
   speaker priority; degrade video before audio, always.
3. Last-N: max 9 video tiles + top-3 audio forwarded.
4. Dynacast: pause unwatched layers at publisher.
5. Spotlight/pin: high layer only for speaker/share.
6. Signaling owns room state; SFU disposable, restartable.
7. Cascade later: one copy per stream between nodes.
8. Transport: UDP first, TURN/TLS 443 fallback.
Capacity target single 4vCPU: 100-user room (last-N) or
~500-1000 audio-only; egress bandwidth is the ceiling.
